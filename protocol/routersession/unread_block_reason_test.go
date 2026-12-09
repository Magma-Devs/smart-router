package routersession

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy"
	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy/dyncodec"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

// connectionSnapshots is one connection as the listener's reflection source.
type connectionSnapshots struct{ g *GRPCDirectRPCConnection }

var _ grpcproxy.ReflectionSnapshotFailure = connectionSnapshots{}

func (s connectionSnapshots) ReflectionSnapshot(ctx context.Context) (grpcproxy.ReflectionSnapshot, error) {
	snapshot, err := s.g.AwaitReflectionSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	return snapshot, nil
}

func (s connectionSnapshots) ReflectionSnapshotFailing() bool { return s.g.ReflectionSnapshotFailing() }

// unreadReason resolves name through remote, as the parser does, and returns why it failed.
func unreadReason(t *testing.T, remote *dyncodec.SnapshotRemote, name protoreflect.FullName) (string, error) {
	t.Helper()
	_, err := remote.ProtoFileContainingSymbol(name)
	require.Error(t, err)
	return remote.UnreadBlockReason(name, err), err
}

// awaitSnapshot waits until remote reads a snapshot.
func awaitSnapshot(t *testing.T, remote *dyncodec.SnapshotRemote) {
	t.Helper()
	require.Eventually(t, func() bool {
		_, err := remote.ProtoFileContainingSymbol("grpc.health.v1.Health")
		return err == nil
	}, 5*time.Second, 20*time.Millisecond, "the snapshot is taken")
}

// The reason a client request's block goes unread (dyncodec.SnapshotRemote.UnreadBlockReason, the
// reason label of smartrouter_grpc_request_block_unread_total, MAG-4563) is read from the answers a
// real connection's snapshot gives: none held yet, then a name its node does not describe, asked
// and then answered from the snapshot's memory with NotFound itself.
func TestUnreadBlockReason_ReadsAConnectionsSnapshotAnswers(t *testing.T) {
	g := directConnOver(t, startHealthNode(t, true))
	remote := dyncodec.NewSnapshotRemote(connectionSnapshots{g: g})

	reason, err := unreadReason(t, remote, "grpc.health.v1.Health")
	require.Equal(t, dyncodec.UnreadBlockNoSnapshot, reason, "the first read starts the snapshot and returns at once: %v", err)

	awaitSnapshot(t, remote)

	reason, err = unreadReason(t, remote, "routertest.absent.v1.Query")
	require.Equal(t, dyncodec.UnreadBlockNotInSnapshot, reason, "the node does not describe it: %v", err)

	reason, err = unreadReason(t, remote, "routertest.absent.v1.Query")
	require.Equal(t, dyncodec.UnreadBlockNotInSnapshot, reason, "asked lately, answered from the snapshot's memory: %v", err)
	require.Same(t, protoregistry.NotFound, err, "the memory's answer is NotFound itself")
}

// symbolUnavailable is a v1 reflection stream whose node fails every lookup of a symbol under prefix
// with UNAVAILABLE, counting those lookups. It answers everything else.
type symbolUnavailable struct {
	grpc.ServerStream
	prefix  string
	refused *atomic.Int32
}

func (s symbolUnavailable) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	if request, ok := m.(*reflectionv1.ServerReflectionRequest); ok && strings.HasPrefix(request.GetFileContainingSymbol(), s.prefix) {
		s.refused.Add(1)
		return status.Error(codes.Unavailable, "reflection is down")
	}
	return nil
}

// A lookup of a method that failed on the node is upstream_lookup_failed, and so is every request
// for the method the snapshot answers from its memory of that lookup for reflectionSnapshotRetry,
// though that answer is NotFound itself (protodesc compares it by identity, MAG-4563). Once the
// memory lapses the node is asked again.
func TestUnreadBlockReason_ALookupThatFailedIsUpstreamLookupFailedFromMemoryToo(t *testing.T) {
	previous := reflectionSnapshotRetry
	reflectionSnapshotRetry = time.Second
	t.Cleanup(func() { reflectionSnapshotRetry = previous })

	const prefix = "routertest.down.v1."
	const method = protoreflect.FullName(prefix + "Tx.Broadcast")
	refused := &atomic.Int32{}
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if strings.Contains(info.FullMethod, "ServerReflectionInfo") {
			return handler(srv, symbolUnavailable{ServerStream: ss, prefix: prefix, refused: refused})
		}
		return handler(srv, ss)
	}))
	healthpb.RegisterHealthServer(srv, health.NewServer())
	// v1 alone: grpcreflect's client asks v1alpha after a first v1 request that was UNAVAILABLE.
	reflectionv1.RegisterServerReflectionServer(srv, reflection.NewServerV1(reflection.ServerOptions{Services: srv}))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	g := directConnOver(t, lis)
	// grpcreflect's client asks v1alpha after the v1 request the node failed, and the node answers that
	// it serves no v1alpha, which the resolver remembers for one reflection-timeout as a node that
	// serves no reflection. With the defaults that memory (5 s) lapses well before the snapshot's
	// (30 s). The snapshot's is cut to 1 s here, so the url's reflection-timeout is cut below it, to
	// keep that order.
	g.nodeUrl.GrpcConfig.ReflectionTimeout = 500 * time.Millisecond
	remote := dyncodec.NewSnapshotRemote(connectionSnapshots{g: g})
	awaitSnapshot(t, remote)
	snapshot := g.PeekReflectionSnapshot()
	require.NotNil(t, snapshot)

	reason, err := unreadReason(t, remote, method)
	require.Equal(t, int32(1), refused.Load(), "premise: the node failed the lookup")
	require.Equal(t, dyncodec.UnreadBlockUpstreamLookupFailed, reason, "%v", err)

	for range 3 {
		reason, err = unreadReason(t, remote, method)
		require.Same(t, protoregistry.NotFound, err, "answered from memory with NotFound itself")
		require.Equal(t, dyncodec.UnreadBlockUpstreamLookupFailed, reason, "the lookup it remembers failed")
	}
	require.Equal(t, int32(1), refused.Load(), "premise: the node was not asked again")

	require.Eventually(t, func() bool { return !snapshot.LookupFailedLately(method) }, 5*time.Second, 50*time.Millisecond,
		"the memory lapses with reflectionSnapshotRetry")
	reason, err = unreadReason(t, remote, method)
	require.Equal(t, dyncodec.UnreadBlockUpstreamLookupFailed, reason, "%v", err)
	require.Equal(t, int32(2), refused.Load(), "the node is asked again")
}

// With no snapshot held, the reason says whether the connection's last attempt to take one failed:
// no_snapshot while the first is being taken, upstream_lookup_failed once it failed, while the
// failure spacing holds the next attempt off and while that retry is being taken, and neither once
// one is held (MAG-4563).
func TestUnreadBlockReason_ASnapshotReadThatFailedIsUpstreamLookupFailed(t *testing.T) {
	previous := reflectionSnapshotRetry
	reflectionSnapshotRetry = 300 * time.Millisecond
	t.Cleanup(func() { reflectionSnapshotRetry = previous })

	type answer struct {
		snapshot *GRPCReflectionSnapshot
		err      error
	}
	answers := make(chan answer)
	var reads atomic.Int32
	g := scriptedConn(func() (*GRPCReflectionSnapshot, error) {
		reads.Add(1)
		a := <-answers
		return a.snapshot, a.err
	})
	remote := dyncodec.NewSnapshotRemote(connectionSnapshots{g: g})
	const method = protoreflect.FullName("x.S.Get")

	reason, err := unreadReason(t, remote, method)
	require.Equal(t, dyncodec.UnreadBlockNoSnapshot, reason, "the first snapshot is being taken: %v", err)
	require.Eventually(t, func() bool { return reads.Load() == 1 }, 5*time.Second, 5*time.Millisecond, "premise: the read was started")

	answers <- answer{err: errors.New("reflection unavailable")}
	require.Eventually(t, settled(g), 5*time.Second, 5*time.Millisecond)
	reason, err = unreadReason(t, remote, method)
	require.Equal(t, dyncodec.UnreadBlockUpstreamLookupFailed, reason, "the read failed: %v", err)
	require.Equal(t, int32(1), reads.Load(), "premise: the failure spacing holds the next read off")

	time.Sleep(reflectionSnapshotRetry + 50*time.Millisecond)
	reason, err = unreadReason(t, remote, method)
	require.Equal(t, dyncodec.UnreadBlockUpstreamLookupFailed, reason, "a retry is being taken after a failure: %v", err)
	require.ErrorIs(t, err, context.Canceled, "premise: the retry answers the ended wait with its own error")
	require.Eventually(t, func() bool { return reads.Load() == 2 }, 5*time.Second, 5*time.Millisecond, "premise: the retry was started")

	answers <- answer{snapshot: heldSnapshot(true, 0)}
	require.Eventually(t, settled(g), 5*time.Second, 5*time.Millisecond)
	require.False(t, g.ReflectionSnapshotFailing(), "a snapshot is held")
	reason, err = unreadReason(t, remote, method)
	require.Equal(t, dyncodec.UnreadBlockNotInSnapshot, reason, "the snapshot is read, and does not hold the name: %v", err)
}

// A lookup the node answers with a second build of a file the snapshot already holds cannot be
// registered (one path, one build): the session's requests returned no error, so it counts
// success, and the request reads upstream_lookup_failed, as do the requests the snapshot answers from
// its memory of that lookup, which ask the node nothing (MAG-4563, the internal operations row of
// docs/METRICS.md). The snapshot here holds an older build of grpc/health/v1/health.proto, one
// without Watch, as after a node upgrade within the snapshot's TTL.
func TestUnreadBlockReason_ALookupWhoseAnswerCannotBeRegisteredCountsTheSessionSuccess(t *testing.T) {
	g, outcomes := observedConnOver(t, startHealthNode(t, true))
	remote := dyncodec.NewSnapshotRemote(connectionSnapshots{g: g})
	awaitSnapshot(t, remote)
	snapshot := g.PeekReflectionSnapshot()
	require.NotNil(t, snapshot)

	held, err := snapshot.FindFileByPath("grpc/health/v1/health.proto")
	require.NoError(t, err)
	fdp := protodesc.ToFileDescriptorProto(held)
	service := fdp.Service[0]
	service.Method = slices.DeleteFunc(service.Method, func(m *descriptorpb.MethodDescriptorProto) bool { return m.GetName() == "Watch" })
	older, err := protodesc.NewFile(fdp, new(protoregistry.Files))
	require.NoError(t, err)
	files := new(protoregistry.Files)
	require.NoError(t, files.RegisterFile(older))
	snapshot.mu.Lock()
	snapshot.files = files
	snapshot.mu.Unlock()

	const method = protoreflect.FullName("grpc.health.v1.Health.Watch")
	succeededBefore, failedBefore := outcomes.counts()
	reason, err := unreadReason(t, remote, method)
	require.ErrorContains(t, err, "a second build of")
	require.Equal(t, dyncodec.UnreadBlockUpstreamLookupFailed, reason, "%v", err)
	succeeded, failed := outcomes.counts()
	require.Equal(t, 1, succeeded-succeededBefore, "the lookup's session counts success")
	require.Equal(t, 0, failed-failedBefore)

	reason, err = unreadReason(t, remote, method)
	require.Same(t, protoregistry.NotFound, err, "answered from memory")
	require.Equal(t, dyncodec.UnreadBlockUpstreamLookupFailed, reason)
	succeededAfter, failedAfter := outcomes.counts()
	require.Equal(t, [2]int{succeeded, failed}, [2]int{succeededAfter, failedAfter}, "the memory's answer asks the node nothing")
}
