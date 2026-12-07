package dyncodec

import (
	"context"
	"errors"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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

	t.Run("a name the snapshot answers NotFound from its memory of a failed lookup", func(t *testing.T) {
		reason, err := reasonOf(NewSnapshotRemote(snapshotSource{snapshot: &lookupAnswerSnapshot{err: protoregistry.NotFound, failedLately: true}}))
		require.Equal(t, UnreadBlockUpstreamLookupFailed, reason)
		require.Same(t, protoregistry.NotFound, err, "the error protodesc sees is NotFound itself")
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
