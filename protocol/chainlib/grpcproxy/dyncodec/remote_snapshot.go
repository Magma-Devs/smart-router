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
	// ErrNotInSnapshot is a lookup of the method on the upstream that found the upstream does not
	// describe it.
	ErrNotInSnapshot = errors.New("method not in the gRPC reflection snapshot")
	// ErrUpstreamLookupFailed is a lookup of the method that failed (LookupFoundNothing false), or
	// no snapshot held because an upstream's last attempt to take one failed.
	ErrUpstreamLookupFailed = errors.New("gRPC reflection lookup on the upstream failed")
)

// Values UnreadBlockReason returns: the reason label of the per-chain counter.
const (
	UnreadBlockNoSnapshot           = "no_snapshot"
	UnreadBlockNotInSnapshot        = "not_in_snapshot"
	UnreadBlockUpstreamLookupFailed = "upstream_lookup_failed"
)

// UnreadBlockReason names, from a SnapshotRemote's error alone, why a request's block could not be
// read for want of a method definition, and returns "" for any other failure. A NotFound is
// not_in_snapshot: the snapshot does not hold the name and did not look it up, or answered from
// its memory of a recent lookup. SnapshotRemote.UnreadBlockReason also asks the snapshot whether
// that lookup failed.
func UnreadBlockReason(err error) string {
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
// name (protoregistry.NotFound, or grpcreflect's not-found answer), rather than that the lookup
// failed. A GRPCReflectionSnapshot records a miss the same way, so a name it answers from memory
// keeps its reason. A protoset's not-found answer (grpcurl's, unexported, and the hybrid source's
// error around it) is not recognised: on a file or hybrid url a name the definitions lack reads as a
// failed lookup.
func LookupFoundNothing(err error) bool {
	return errors.Is(err, protoregistry.NotFound) || grpcreflect.IsElementNotFoundError(err)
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
// the comment above ErrNoSnapshot); any other error is marked with its reason for UnreadBlockReason.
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
// the source says an upstream's last attempt to take one failed, else no_snapshot.
func (r *SnapshotRemote) noSnapshotError(err error) error {
	if err == protoregistry.NotFound { // identity, as protodesc compares it
		return err
	}
	if source, ok := r.source.(grpcproxy.ReflectionSnapshotFailure); ok && source.ReflectionSnapshotFailing() {
		return fmt.Errorf("%w: no snapshot held, the upstream's last snapshot read failed: %w", ErrUpstreamLookupFailed, err)
	}
	return fmt.Errorf("%w: %w", ErrNoSnapshot, err)
}

// lookupError marks the error of a snapshot's lookup with its reason, and returns a bare
// protoregistry.NotFound as it is.
func lookupError(err error) error {
	switch {
	case err == protoregistry.NotFound: // identity, as protodesc compares it
		return err
	case LookupFoundNothing(err):
		return fmt.Errorf("%w: %w", ErrNotInSnapshot, err)
	default:
		return fmt.Errorf("%w: %w", ErrUpstreamLookupFailed, err)
	}
}

// UnreadBlockReason names why resolving name through the remote failed with err for want of a
// method definition, or returns "" for any other failure. A NotFound the snapshot answered from its
// memory of a lookup that failed is upstream_lookup_failed, as that lookup was: the error stays a
// bare NotFound for protodesc, so the snapshot the remote last read is asked
// (grpcproxy.LookupFailureMemory).
func (r *SnapshotRemote) UnreadBlockReason(name protoreflect.FullName, err error) string {
	reason := UnreadBlockReason(err)
	if reason != UnreadBlockNotInSnapshot || !errors.Is(err, protoregistry.NotFound) {
		return reason
	}
	r.mu.Lock()
	pinned := r.pinned
	r.mu.Unlock()
	if memory, ok := pinned.(grpcproxy.LookupFailureMemory); ok && memory.LookupFailedLately(name) {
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
