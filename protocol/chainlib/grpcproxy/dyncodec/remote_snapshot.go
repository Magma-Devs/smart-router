package dyncodec

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jhump/protoreflect/grpcreflect"
	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

// Why a request's block went unread for want of a method definition (MAG-4563). The lookup
// happens inside the parser, before any endpoint is chosen, so no per-endpoint metric sees it:
// these are counted per chain, by SnapshotRemote.UnreadBlockReason.
//
// A SnapshotRemote marks only the errors protodesc treats as failures whatever they are. A bare
// protoregistry.NotFound is returned as it is: protodesc compares it by identity, and puts a
// placeholder in for a type it cannot resolve only when the error IS NotFound, so a wrapped one
// would fail the whole file over a nested type the snapshot lacks.
var (
	// ErrNoSnapshot is no reflection snapshot held, and no upstream's last attempt to take one
	// failed: the requests after boot until the first is taken.
	ErrNoSnapshot = errors.New("no gRPC reflection snapshot held yet")
	// ErrNotInSnapshot is a lookup of the method that found the upstream does not describe it, from
	// the upstream or from a source's memory of its answer, or a lookup its source did not send
	// (ErrLookupNotSent).
	ErrNotInSnapshot = errors.New("method not in the gRPC reflection snapshot")
	// ErrUpstreamLookupFailed is a lookup of the method that failed (LookupFoundNothing false), or
	// no snapshot held because an upstream's last attempt to take one failed.
	ErrUpstreamLookupFailed = errors.New("gRPC reflection lookup on the upstream failed")

	// ErrUpstreamSaidNotDescribed marks an answer given from a lookup source's memory of the
	// upstream's own answer that it does not describe the name. LookupFoundNothing reads it as that
	// answer was read. A source marks such an answer with it, never with protoregistry.NotFound,
	// which protodesc compares by identity.
	ErrUpstreamSaidNotDescribed = errors.New("the upstream said it does not describe the name")
	// ErrLookupNotSent marks a lookup its source chose not to send the upstream (another lookup had
	// the upstream's reflection). The upstream did not fail it, so a snapshot's lookup that ends in it
	// reads not_in_snapshot, not upstream_lookup_failed (lookupError).
	ErrLookupNotSent = errors.New("the lookup was not sent to the upstream")

	// errSnapshotReadFailing marks an ErrUpstreamLookupFailed that holds no snapshot, so the
	// classification, as for ErrNoSnapshot, reads it alone (SnapshotRemote.UnreadBlockReason).
	errSnapshotReadFailing = errors.New("no snapshot held, the upstream's last snapshot read failed")
)

// Values SnapshotRemote.UnreadBlockReason returns: the reason label of the per-chain counter.
const (
	UnreadBlockNoSnapshot           = "no_snapshot"
	UnreadBlockNotInSnapshot        = "not_in_snapshot"
	UnreadBlockUpstreamLookupFailed = "upstream_lookup_failed"
)

// reasonOfError names, from a SnapshotRemote's error alone, why a request's block could not be read
// for want of a method definition, and returns "" for any other failure. A NotFound is
// not_in_snapshot: the snapshot does not hold the name and did not look it up, or answered from its
// memory of a recent lookup. The error alone does not say the definition is missing: the registry
// raises a bare NotFound of its own too, so SnapshotRemote.UnreadBlockReason, the classification,
// first asks the snapshot whether it holds the name, then whether a remembered lookup failed.
func reasonOfError(err error) string {
	switch {
	case errors.Is(err, ErrNoSnapshot):
		return UnreadBlockNoSnapshot
	case errors.Is(err, ErrUpstreamLookupFailed):
		return UnreadBlockUpstreamLookupFailed
	case errors.Is(err, ErrNotInSnapshot), errors.Is(err, protoregistry.NotFound):
		return UnreadBlockNotInSnapshot
	}
	return ""
}

// LookupFoundNothing reports whether a failed lookup's err says the upstream does not describe the
// name (protoregistry.NotFound, grpcreflect's not-found answer, or a source's memory of such an
// answer, ErrUpstreamSaidNotDescribed), rather than that the lookup failed. A
// GRPCReflectionSnapshot records a miss the same way, so a name it answers from memory keeps its
// reason. A protoset's not-found answer (grpcurl's, unexported) is not recognised: on a file url a
// name the protoset lacks reads as a failed lookup. On a hybrid url a name the protoset lacks is
// asked of the node's reflection, and reads as the node's answer.
func LookupFoundNothing(err error) bool {
	return errors.Is(err, protoregistry.NotFound) || grpcreflect.IsElementNotFoundError(err) ||
		errors.Is(err, ErrUpstreamSaidNotDescribed)
}

var _ ProtoFileRegistry = (*SnapshotRemote)(nil)

// errNoReflectionSource is what a SnapshotRemote without a source answers.
var errNoReflectionSource = errors.New("no gRPC reflection source to resolve descriptors from")

// snapshotLookupWait bounds the lookup of a name the snapshot does not hold, which
// goes to the upstream. GetParams has no context of its own, so this is the only
// bound.
var snapshotLookupWait = 10 * time.Second

// NewSnapshotRemote resolves descriptors from the reflection snapshots the router
// already holds for its upstreams — the ones client reflection is answered from.
// A nil source resolves nothing.
func NewSnapshotRemote(source grpcproxy.ReflectionSource) *SnapshotRemote {
	return &SnapshotRemote{source: source}
}

// SnapshotRemote is the gRPC listener's descriptor source for block parsing. It
// never relays: the relay path refuses ServerReflectionInfo as a streaming
// method, so the remote that relayed it booked a failed customer relay and a
// provider error on every parse that needed a descriptor, and the block was not
// parsed (MAG-4217).
//
// Nor does it wait for a first snapshot. One is taken with the descriptor warm-up,
// before an endpoint serves; with none held, a lookup starts one and fails at
// once, and that request's block is NOT_APPLICABLE rather than late.
type SnapshotRemote struct {
	source grpcproxy.ReflectionSource

	mu     sync.Mutex
	pinned grpcproxy.ReflectionSnapshot
}

// currentSnapshot is implemented by snapshots that know when they are due for
// replacement.
type currentSnapshot interface{ Current() bool }

// snapshot returns the pinned snapshot while it is current, else the one the
// source picks now. Pinning keeps the lookups of one resolution (a file, then its
// imports) on one snapshot. A snapshot that goes stale between two of them can
// still mix two; the Registry keeps the first build of each file, and block
// parsing reads only scalar request fields, so that is acceptable.
func (r *SnapshotRemote) snapshot() (grpcproxy.ReflectionSnapshot, error) {
	if r.source == nil {
		return nil, errNoReflectionSource
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if current, ok := r.pinned.(currentSnapshot); ok && current.Current() {
		return r.pinned, nil
	}
	// An ended context returns a held snapshot, or starts one and returns at once.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	snapshot, err := r.source.ReflectionSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	r.pinned = snapshot
	return snapshot, nil
}

func (r *SnapshotRemote) ProtoFileByPath(path string) (*descriptorpb.FileDescriptorProto, error) {
	snapshot, err := r.snapshot()
	if err != nil {
		return nil, err
	}
	fd, err := snapshot.FindFileByPath(path)
	if err != nil {
		return nil, err
	}
	return protodesc.ToFileDescriptorProto(fd), nil
}

// ProtoFileContainingSymbol returns the file declaring name, from the snapshot or a lookup of name
// on its upstream. A bare protoregistry.NotFound comes back as it is, as protodesc needs it (see
// the comment above ErrNoSnapshot); any other error is marked with its reason for
// SnapshotRemote.UnreadBlockReason.
func (r *SnapshotRemote) ProtoFileContainingSymbol(name protoreflect.FullName) (*descriptorpb.FileDescriptorProto, error) {
	snapshot, err := r.snapshot()
	if err != nil {
		return nil, r.noSnapshotError(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), snapshotLookupWait)
	defer cancel()
	d, err := snapshot.LookupDescriptor(ctx, name)
	if err != nil {
		return nil, lookupError(err)
	}
	return protodesc.ToFileDescriptorProto(d.ParentFile()), nil
}

// noSnapshotError marks the error of a source that gave no snapshot: upstream_lookup_failed when
// the source says an upstream's last attempt to take one failed, else no_snapshot. Either is marked
// whatever the source's error, NotFound included: with no snapshot nothing builds, so protodesc's
// placeholder for a NotFound has nothing to gain, and the reason is that none is held.
func (r *SnapshotRemote) noSnapshotError(err error) error {
	if source, ok := r.source.(grpcproxy.ReflectionSnapshotFailure); ok && source.ReflectionSnapshotFailing() {
		return fmt.Errorf("%w: %w: %w", ErrUpstreamLookupFailed, errSnapshotReadFailing, err)
	}
	return fmt.Errorf("%w: %w", ErrNoSnapshot, err)
}

// noSnapshotHeld reports whether err says the remote held no snapshot when the lookup ran.
func noSnapshotHeld(err error) bool {
	return errors.Is(err, ErrNoSnapshot) || errors.Is(err, errSnapshotReadFailing)
}

// lookupError marks the error of a snapshot's lookup with its reason, and returns a bare
// protoregistry.NotFound as it is. A lookup its source did not send (ErrLookupNotSent) is no failure
// of the upstream's: it reads not_in_snapshot, as a name the upstream does not describe does.
func lookupError(err error) error {
	switch {
	case err == protoregistry.NotFound: // identity, as protodesc compares it
		return err
	case LookupFoundNothing(err), errors.Is(err, ErrLookupNotSent):
		return fmt.Errorf("%w: %w", ErrNotInSnapshot, err)
	default:
		return fmt.Errorf("%w: %w", ErrUpstreamLookupFailed, err)
	}
}

// UnreadBlockReason names why resolving name through the remote failed with err for want of a
// method definition, or returns "" for any other failure: the reason label of
// smartrouter_grpc_request_block_unread_total (MAG-4563).
//
// It reads one snapshot, the one the remote holds pinned when it is called, for every check it
// makes. The protobuf resolver passes no per-call context, so nothing ties err to the snapshot its
// lookup read: while the pinned snapshot is not current (a partial one, or one past its TTL) each
// lookup re-pins the one the source picks then, a newer one, which starts with no memory of
// lookups, or another endpoint's. The reason is read from the snapshot held when the request is
// classified; across a snapshot refresh it can reflect the newer snapshot, so a remembered failed
// lookup can read not_in_snapshot or the reverse, and a method the newer snapshot holds reads no
// reason.
//
// A name that snapshot holds has no reason, whatever err is: its definition is not missing, so the
// failure came after the lookup found it. That covers the registry's own bare NotFound: it keeps
// the first build of each file it built for the process's life, so a method a node's newer build
// of that file adds (a chain upgrade, two providers on different builds) is found in the snapshot
// and not in the registry. It stays the caller's error line and counts nothing. An error that says
// no snapshot was held is read alone: the snapshot still pinned is an older one, not one the
// request read.
//
// A NotFound the snapshot answered from its memory of a lookup that failed is
// upstream_lookup_failed, as that lookup was: the error stays a bare NotFound for protodesc, so the
// snapshot is asked (grpcproxy.LookupFailureMemory).
func (r *SnapshotRemote) UnreadBlockReason(name protoreflect.FullName, err error) string {
	var snapshot grpcproxy.ReflectionSnapshot
	if !noSnapshotHeld(err) {
		r.mu.Lock()
		snapshot = r.pinned
		r.mu.Unlock()
	}
	if snapshot != nil {
		if _, heldErr := snapshot.FindDescriptorByName(name); heldErr == nil {
			return ""
		}
	}
	reason := reasonOfError(err)
	if reason != UnreadBlockNotInSnapshot || !errors.Is(err, protoregistry.NotFound) {
		return reason
	}
	if memory, ok := snapshot.(grpcproxy.LookupFailureMemory); ok && memory.LookupFailedLately(name) {
		return UnreadBlockUpstreamLookupFailed
	}
	return reason
}

// HeldDescriptorByName returns name's descriptor from the snapshot the remote holds now, without
// asking the upstream for a name the snapshot lacks (Registry.HeldDescriptorByName).
func (r *SnapshotRemote) HeldDescriptorByName(name protoreflect.FullName) (protoreflect.Descriptor, error) {
	snapshot, err := r.snapshot()
	if err != nil {
		return nil, err
	}
	return snapshot.FindDescriptorByName(name)
}

func (r *SnapshotRemote) Close() error {
	return nil
}
