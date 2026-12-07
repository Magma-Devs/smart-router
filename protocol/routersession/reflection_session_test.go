package routersession

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/reflection"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/magma-Devs/smart-router/protocol/common"
)

// How each reflection session a connection tries counts on
// rpc_endpoint_internal_operations_total{operation="reflection"} (MAG-4563), read session by session
// against real nodes: the warm-up sweep, a snapshot read, and a resolver lookup.

// rateLimitedNotFound is the refusal of a node that limits reflection and says so with NotFound,
// naming its wait in the trailer.
func rateLimitedNotFound(ss grpc.ServerStream) error {
	ss.SetTrailer(metadata.Pairs("grpc-retry-pushback-ms", "1000"))
	return status.Error(codes.NotFound, "rate limit exceeded")
}

// symbolLookupRateLimited is a reflection stream whose node answers its service list and refuses
// every symbol lookup with rateLimitedNotFound.
type symbolLookupRateLimited struct{ grpc.ServerStream }

func (s symbolLookupRateLimited) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	if request, ok := m.(*reflectionv1.ServerReflectionRequest); ok && request.GetFileContainingSymbol() != "" {
		return rateLimitedNotFound(s.ServerStream)
	}
	return nil
}

// startRateLimitingReflectionNode serves the gRPC health service and reflection, and refuses its
// reflection for rate with NotFound: every stream at once (everyStream), or every symbol lookup
// once the service list is answered.
func startRateLimitingReflectionNode(t *testing.T, everyStream bool) *bufconn.Listener {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if !strings.Contains(info.FullMethod, "ServerReflectionInfo") {
			return handler(srv, ss)
		}
		if everyStream {
			return rateLimitedNotFound(ss)
		}
		return handler(srv, symbolLookupRateLimited{ServerStream: ss})
	}))
	healthpb.RegisterHealthServer(srv, health.NewServer())
	reflection.Register(srv)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis
}

// observedConnOver is a connection to the node behind lis, with the outcomes its reflection
// observer is told.
func observedConnOver(t *testing.T, lis *bufconn.Listener) (*GRPCDirectRPCConnection, *reflectionOutcomes) {
	t.Helper()
	g := directConnOver(t, lis)
	outcomes := &reflectionOutcomes{}
	g.SetReflectionObserver(outcomes.observe)
	return g, outcomes
}

// reflectionSessions runs one session of each kind on its own connection to the node startNode
// starts, and returns what each one's observer was told.
func reflectionSessions(t *testing.T, startNode func() *bufconn.Listener) map[string]*reflectionOutcomes {
	t.Helper()
	told := map[string]*reflectionOutcomes{}

	g, outcomes := observedConnOver(t, startNode())
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, g.Prewarm(ctx))
	told["warm-up"] = outcomes

	g, outcomes = observedConnOver(t, startNode())
	_, _ = g.readReflectionSnapshot()
	told["snapshot read"] = outcomes

	g, outcomes = observedConnOver(t, startNode())
	_, _ = resolve(t, g)
	told["resolver lookup"] = outcomes
	return told
}

// A node that refuses reflection for rate is a node that left the request unanswered, whatever code
// it refuses with. These nodes say NotFound, and name their wait in the trailer: refusing the whole
// stream, the service list included, or each symbol lookup after answering the list (grpcreflect
// then replaces the NotFound with a not-found error of its own, and the trailer is what says it was
// a refusal). Each session is one failed operation, with nothing cached and no snapshot taken.
func TestReflectionSession_AThrottleIsFailedWhateverItsCode(t *testing.T) {
	for name, everyStream := range map[string]bool{"every stream": true, "every symbol lookup": false} {
		t.Run(name, func(t *testing.T) {
			for session, outcomes := range reflectionSessions(t, func() *bufconn.Listener { return startRateLimitingReflectionNode(t, everyStream) }) {
				succeeded, failed := outcomes.counts()
				assert.Zero(t, succeeded, "%s: the node answered nothing", session)
				assert.Equal(t, 1, failed, "%s is one operation", session)
			}
		})
	}
}

// listServicesNotFound is a reflection stream whose node answers its service list NotFound, with no
// wait, and every other request as reflection does.
type listServicesNotFound struct{ grpc.ServerStream }

func (s listServicesNotFound) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	if request, ok := m.(*reflectionv1.ServerReflectionRequest); ok && request.GetListServices() != "" {
		return status.Error(codes.NotFound, "not found")
	}
	return nil
}

// The service list names nothing, so a NotFound for it says nothing the node does not describe: the
// warm-up sweep and a snapshot read, which read the list, fail.
func TestReflectionSession_ANotFoundForTheServiceListIsFailed(t *testing.T) {
	startNode := func() *bufconn.Listener {
		lis := bufconn.Listen(1 << 20)
		srv := grpc.NewServer(grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			if strings.Contains(info.FullMethod, "ServerReflectionInfo") {
				return handler(srv, listServicesNotFound{ServerStream: ss})
			}
			return handler(srv, ss)
		}))
		healthpb.RegisterHealthServer(srv, health.NewServer())
		reflection.Register(srv)
		go func() { _ = srv.Serve(lis) }()
		t.Cleanup(srv.Stop)
		return lis
	}
	told := reflectionSessions(t, startNode)
	for _, session := range []string{"warm-up", "snapshot read"} {
		succeeded, failed := told[session].counts()
		assert.Zero(t, succeeded, session)
		assert.Equal(t, 1, failed, session)
		assert.Equal(t, codes.NotFound, status.Code(told[session].first()), "%s: %v", session, told[session].first())
	}
}

// A hybrid url reads its protoset first and its node's reflection after. Its node serving no
// reflection is a supported configuration: a snapshot read the protoset answered is a success, though
// the source asks the node for its service list too and the node refuses it. A lookup the protoset
// answered sends the node nothing and is not counted. One the protoset cannot answer needs the node,
// and the node's refusal fails it. The warm-up sweep reads the node's list alone, which is
// reflection's half of the url, and its refusal fails the sweep.
func TestReflectionSession_AHybridURLsNodeWithoutReflection(t *testing.T) {
	hybrid := func(t *testing.T) (*GRPCDirectRPCConnection, *reflectionOutcomes) {
		g, outcomes := observedConnOver(t, startHealthNode(t, false))
		g.nodeUrl.GrpcConfig.DescriptorSource = common.GrpcDescriptorSourceHybrid
		g.nodeUrl.GrpcConfig.DescriptorSetPath = writeHealthProtoset(t)
		return g, outcomes
	}

	t.Run("a snapshot read the protoset answered", func(t *testing.T) {
		g, outcomes := hybrid(t)
		snapshot, err := g.readReflectionSnapshot()
		require.NoError(t, err)
		require.Contains(t, snapshot.Services, "grpc.health.v1.Health")
		succeeded, failed := outcomes.counts()
		require.Equal(t, 1, succeeded, "the source asked the node for its list, and the protoset answered")
		require.Zero(t, failed)
	})

	t.Run("a lookup the protoset answered", func(t *testing.T) {
		g, outcomes := hybrid(t)
		_, err := resolve(t, g)
		require.NoError(t, err)
		succeeded, failed := outcomes.counts()
		require.Zero(t, succeeded+failed, "nothing was sent to the node")
	})

	t.Run("a lookup the protoset left to the node", func(t *testing.T) {
		g, outcomes := hybrid(t)
		_, err := g.resolver.MethodDescriptor(context.Background(), "routertest.absent.v1.Query", "Get")
		require.Error(t, err)
		succeeded, failed := outcomes.counts()
		require.Zero(t, succeeded)
		require.Equal(t, 1, failed, "the source needed the node, which serves no reflection")
	})

	t.Run("the warm-up sweep", func(t *testing.T) {
		g, outcomes := hybrid(t)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, g.Prewarm(ctx))
		succeeded, failed := outcomes.counts()
		require.Zero(t, succeeded)
		require.Equal(t, 1, failed, "the sweep reads the node's list alone")
	})
}

// A url whose node is its whole descriptor source and serves no reflection fails each session: the
// source needs the node.
func TestReflectionSession_ANodeWithoutReflectionFailsAReflectionURL(t *testing.T) {
	for session, outcomes := range reflectionSessions(t, func() *bufconn.Listener { return startHealthNode(t, false) }) {
		succeeded, failed := outcomes.counts()
		assert.Zero(t, succeeded, session)
		assert.Equal(t, 1, failed, session)
	}
}
