package dyncodec

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

// lookupAnswerSnapshot answers every lookup with err, and says whether that lookup failed lately
// as a GRPCReflectionSnapshot does of a name it answers from memory.
type lookupAnswerSnapshot struct {
	globalSnapshot
	err          error
	failedLately bool
}

func (s *lookupAnswerSnapshot) LookupDescriptor(context.Context, protoreflect.FullName) (protoreflect.Descriptor, error) {
	return nil, s.err
}

func (s *lookupAnswerSnapshot) LookupFailedLately(protoreflect.FullName) bool { return s.failedLately }

var _ grpcproxy.LookupFailureMemory = (*lookupAnswerSnapshot)(nil)

// failingSource gives no snapshot, with err, and says whether an upstream's last attempt to take
// one failed.
type failingSource struct {
	err     error
	failing bool
}

func (s failingSource) ReflectionSnapshot(context.Context) (grpcproxy.ReflectionSnapshot, error) {
	return nil, s.err
}

func (s failingSource) ReflectionSnapshotFailing() bool { return s.failing }

var _ grpcproxy.ReflectionSnapshotFailure = failingSource{}

// heldMethodSnapshot holds pkg/svc.proto, whose service pkg.Svc declares Get, and says every name's
// last lookup failed lately, so a check of its memory alone would read upstream_lookup_failed.
type heldMethodSnapshot struct{ files *protoregistry.Files }

func newHeldMethodSnapshot(t *testing.T) *heldMethodSnapshot {
	t.Helper()
	file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name:        proto.String("pkg/svc.proto"),
		Package:     proto.String("pkg"),
		Syntax:      proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{{Name: proto.String("Req")}},
		Service: []*descriptorpb.ServiceDescriptorProto{{
			Name:   proto.String("Svc"),
			Method: []*descriptorpb.MethodDescriptorProto{{Name: proto.String("Get"), InputType: proto.String(".pkg.Req"), OutputType: proto.String(".pkg.Req")}},
		}},
	}, new(protoregistry.Files))
	require.NoError(t, err)
	files := new(protoregistry.Files)
	require.NoError(t, files.RegisterFile(file))
	return &heldMethodSnapshot{files: files}
}

func (*heldMethodSnapshot) ServiceNames() []string { return []string{"pkg.Svc"} }

func (s *heldMethodSnapshot) FindFileByPath(path string) (protoreflect.FileDescriptor, error) {
	return s.files.FindFileByPath(path)
}

func (s *heldMethodSnapshot) FindDescriptorByName(name protoreflect.FullName) (protoreflect.Descriptor, error) {
	return s.files.FindDescriptorByName(name)
}

func (s *heldMethodSnapshot) LookupDescriptor(_ context.Context, name protoreflect.FullName) (protoreflect.Descriptor, error) {
	return s.files.FindDescriptorByName(name)
}

func (*heldMethodSnapshot) LookupFailedLately(protoreflect.FullName) bool { return true }

// switchedSource answers with whatever its fields hold when asked.
type switchedSource struct {
	snapshot grpcproxy.ReflectionSnapshot
	err      error
	failing  bool
}

func (s *switchedSource) ReflectionSnapshot(context.Context) (grpcproxy.ReflectionSnapshot, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.snapshot, nil
}

func (s *switchedSource) ReflectionSnapshotFailing() bool { return s.failing }

// The reason a SnapshotRemote gives a block that went unread (MAG-4563): none held and none failed
// is no_snapshot; none held because an upstream's snapshot read failed, and a lookup that failed,
// fresh or remembered, are upstream_lookup_failed; a name the upstream does not describe is
// not_in_snapshot. A NotFound the snapshot answers comes back as NotFound itself whatever its
// reason, and the reason of a remembered one is the snapshot's to say.
func TestSnapshotRemote_UnreadBlockReason(t *testing.T) {
	const method = protoreflect.FullName("pkg.Svc.Get")
	reasonOf := func(remote *SnapshotRemote) (string, error) {
		_, err := remote.ProtoFileContainingSymbol(method)
		require.Error(t, err)
		return NewRegistry(remote).UnreadBlockReason(method, err), err
	}

	t.Run("no snapshot taken yet", func(t *testing.T) {
		reason, err := reasonOf(NewSnapshotRemote(failingSource{err: context.Canceled}))
		require.Equal(t, UnreadBlockNoSnapshot, reason, "%v", err)
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("no snapshot, the upstream's last snapshot read failed", func(t *testing.T) {
		readFailed := errors.New("reflection unavailable")
		reason, err := reasonOf(NewSnapshotRemote(failingSource{err: readFailed, failing: true}))
		require.Equal(t, UnreadBlockUpstreamLookupFailed, reason, "%v", err)
		require.ErrorIs(t, err, readFailed)
		reason, _ = reasonOf(NewSnapshotRemote(failingSource{err: context.Canceled, failing: true}))
		require.Equal(t, UnreadBlockUpstreamLookupFailed, reason, "a retry being taken answers with the wait's error, and still failed")
	})

	t.Run("a fresh lookup that failed", func(t *testing.T) {
		unavailable := status.Error(codes.Unavailable, "reflection is down")
		reason, err := reasonOf(NewSnapshotRemote(snapshotSource{snapshot: &lookupAnswerSnapshot{err: unavailable}}))
		require.Equal(t, UnreadBlockUpstreamLookupFailed, reason, "%v", err)
		require.ErrorIs(t, err, unavailable)
	})

	t.Run("a name the snapshot answers NotFound", func(t *testing.T) {
		reason, err := reasonOf(NewSnapshotRemote(snapshotSource{snapshot: &lookupAnswerSnapshot{err: protoregistry.NotFound}}))
		require.Equal(t, UnreadBlockNotInSnapshot, reason)
		require.Same(t, protoregistry.NotFound, err)
	})

	// A source's memory of the upstream's own answer that it does not describe the name reads as that
	// answer did, and a lookup the source chose not to send is no failure of the upstream's: both are
	// not_in_snapshot. A lookup that failed on the upstream stays upstream_lookup_failed.
	t.Run("a remembered not-described answer and a lookup not sent are not_in_snapshot", func(t *testing.T) {
		remembered := fmt.Errorf("%w: %w", ErrUpstreamSaidNotDescribed, status.Error(codes.NotFound, "remembered"))
		require.True(t, LookupFoundNothing(remembered))
		reason, err := reasonOf(NewSnapshotRemote(snapshotSource{snapshot: &lookupAnswerSnapshot{err: remembered}}))
		require.Equal(t, UnreadBlockNotInSnapshot, reason, "%v", err)

		notSent := fmt.Errorf("another lookup had the upstream: %w", ErrLookupNotSent)
		require.False(t, LookupFoundNothing(notSent), "the upstream said nothing")
		reason, err = reasonOf(NewSnapshotRemote(snapshotSource{snapshot: &lookupAnswerSnapshot{err: notSent}}))
		require.Equal(t, UnreadBlockNotInSnapshot, reason, "%v", err)

		reason, err = reasonOf(NewSnapshotRemote(snapshotSource{snapshot: &lookupAnswerSnapshot{err: status.Error(codes.NotFound, "a bare status")}}))
		require.Equal(t, UnreadBlockUpstreamLookupFailed, reason, "a status alone is not read as the upstream's answer: %v", err)
	})

	t.Run("a name the snapshot answers NotFound from its memory of a failed lookup", func(t *testing.T) {
		reason, err := reasonOf(NewSnapshotRemote(snapshotSource{snapshot: &lookupAnswerSnapshot{err: protoregistry.NotFound, failedLately: true}}))
		require.Equal(t, UnreadBlockUpstreamLookupFailed, reason)
		require.Same(t, protoregistry.NotFound, err, "the error protodesc sees is NotFound itself")
	})

	// The registry raises a bare NotFound of its own after the snapshot answered the lookup: it keeps
	// the first build of each file, so a method a newer build of the file adds is not in it. The
	// snapshot holds the method, so its definition is not missing (MAG-4563 review). The check comes
	// before the snapshot's memory, which here says the name's lookup failed.
	t.Run("a NotFound for a name the snapshot holds has no reason", func(t *testing.T) {
		remote := NewSnapshotRemote(snapshotSource{snapshot: newHeldMethodSnapshot(t)})
		_, err := remote.ProtoFileContainingSymbol(method)
		require.NoError(t, err, "premise: the snapshot answers the lookup")
		require.Empty(t, NewRegistry(remote).UnreadBlockReason(method, protoregistry.NotFound))
		require.Empty(t, NewRegistry(remote).UnreadBlockReason(method, fmt.Errorf("%w: %w", ErrUpstreamLookupFailed, errors.New("down"))),
			"whatever the error")
		require.Equal(t, UnreadBlockUpstreamLookupFailed, NewRegistry(remote).UnreadBlockReason("pkg.Svc.New", protoregistry.NotFound),
			"premise: a name the snapshot does not hold is read from its memory")
	})

	// With no snapshot held, the snapshot the remote still pins is an older one the request did not
	// read: the error is read alone.
	t.Run("no snapshot held is read alone, though an older pinned snapshot holds the name", func(t *testing.T) {
		source := &switchedSource{snapshot: newHeldMethodSnapshot(t)}
		remote := NewSnapshotRemote(source)
		_, err := remote.ProtoFileContainingSymbol(method)
		require.NoError(t, err, "premise: the held snapshot is pinned")
		source.err = context.Canceled
		reason, err := reasonOf(remote)
		require.Equal(t, UnreadBlockNoSnapshot, reason, "%v", err)
		source.failing = true
		reason, err = reasonOf(remote)
		require.Equal(t, UnreadBlockUpstreamLookupFailed, reason, "%v", err)
	})

	// With no snapshot nothing builds, so a source's own NotFound is marked as any other no-snapshot
	// error: no_snapshot, and not not_in_snapshot, which says a snapshot was read.
	t.Run("a source that answers NotFound itself holds no snapshot", func(t *testing.T) {
		reason, err := reasonOf(NewSnapshotRemote(failingSource{err: protoregistry.NotFound}))
		require.Equal(t, UnreadBlockNoSnapshot, reason, "%v", err)
		require.ErrorIs(t, err, protoregistry.NotFound)
	})

	t.Run("any other failure has no reason", func(t *testing.T) {
		remote := NewSnapshotRemote(snapshotSource{snapshot: &globalSnapshot{}})
		require.Empty(t, NewRegistry(remote).UnreadBlockReason(method, errors.New("the body does not decode")))
	})

	t.Run("a registry over another remote names none", func(t *testing.T) {
		files, err := NewFileDescriptorSetRegistry(&descriptorpb.FileDescriptorSet{})
		require.NoError(t, err)
		require.Empty(t, NewRegistry(files).UnreadBlockReason(method, protoregistry.NotFound))
		require.Empty(t, (*Registry)(nil).UnreadBlockReason(method, protoregistry.NotFound))
	})
}
