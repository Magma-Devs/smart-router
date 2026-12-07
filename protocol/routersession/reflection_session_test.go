package routersession

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jhump/protoreflect/desc"
	"github.com/jhump/protoreflect/grpcreflect"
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
// against real nodes: the warm-up sweep, a snapshot read, a lookup of a name the snapshot lacks, and
// a resolver lookup. One rule, as for the tracker's requests: a session is failed when a request it
// sent the node returned an error, whatever the error, the node's NotFound for a name included. The
// one exception is a hybrid url's node that serves no reflection, a supported configuration.

// observedConnOver is a connection to the node behind lis, with the outcomes its reflection
// observer is told.
func observedConnOver(t *testing.T, lis *bufconn.Listener) (*GRPCDirectRPCConnection, *reflectionOutcomes) {
	t.Helper()
	g := directConnOver(t, lis)
	outcomes := &reflectionOutcomes{}
	g.SetReflectionObserver(outcomes.observe)
	return g, outcomes
}

// A session keeps the first error a request of it returned, whatever the error, and a request that
// returned none is no failure.
func TestReflectionTrailers_KeepsTheFirstErrorARequestReturned(t *testing.T) {
	session := &reflectionTrailers{}
	session.note(nil)
	require.NoError(t, session.failed(), "no request returned an error")

	first := status.Error(codes.NotFound, "symbol not found")
	session.note(first)
	session.note(status.Error(codes.Unavailable, "connection refused"))
	session.note(nil)
	require.Same(t, first, session.failed())
}

// Behind a protoset (hybrid), the node's refusal to serve reflection is left to the configured
// source; any other error the node returns is noted there too. Where the node is the whole source,
// its refusal is noted like any other error.
func TestNotingNodeSource_LeavesANodeWithoutReflectionToTheProtosetOnly(t *testing.T) {
	refusal := status.Error(codes.Unimplemented, "unknown service grpc.reflection.v1.ServerReflection")
	for _, c := range []struct {
		name           string
		behindProtoset bool
		err            error
		noted          bool
	}{
		{"behind a protoset, the node serves no reflection", true, refusal, false},
		{"behind a protoset, the node's NotFound", true, status.Error(codes.NotFound, "symbol not found"), true},
		{"behind a protoset, the node unavailable", true, status.Error(codes.Unavailable, "connection refused"), true},
		{"the whole source, the node serves no reflection", false, refusal, true},
	} {
		session := &reflectionTrailers{}
		source := notingNodeSource{DescriptorSource: failingSource{err: c.err}, session: session, behindProtoset: c.behindProtoset}
		_, err := source.FindSymbol("routertest.v1.Query")
		require.Same(t, c.err, err, "%s: the error reaches the caller as it is", c.name)
		if c.noted {
			require.Same(t, c.err, session.failed(), c.name)
		} else {
			require.NoError(t, session.failed(), c.name)
		}
	}
}

// symbolLookupRateLimited is a reflection stream whose node answers its service list, counting the
// lists it answered, and refuses every symbol lookup for rate with refusal, counting those.
type symbolLookupRateLimited struct {
	grpc.ServerStream
	refusal         func(grpc.ServerStream) error
	listed, refused *atomic.Int32
}

func (s symbolLookupRateLimited) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	request, ok := m.(*reflectionv1.ServerReflectionRequest)
	switch {
	case ok && request.GetFileContainingSymbol() != "":
		s.refused.Add(1)
		return s.refusal(s.ServerStream)
	case ok && request.GetListServices() != "":
		s.listed.Add(1)
	}
	return nil
}

// rateLimitingNode is a node that serves the gRPC health service and reflection, answers its
// service list, and refuses every symbol lookup for rate.
type rateLimitingNode struct {
	lis             *bufconn.Listener
	listed, refused atomic.Int32
}

func startRateLimitingNode(t *testing.T, refusal func(grpc.ServerStream) error) *rateLimitingNode {
	t.Helper()
	node := &rateLimitingNode{lis: bufconn.Listen(1 << 20)}
	srv := grpc.NewServer(grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if !strings.Contains(info.FullMethod, "ServerReflectionInfo") {
			return handler(srv, ss)
		}
		return handler(srv, symbolLookupRateLimited{ServerStream: ss, refusal: refusal, listed: &node.listed, refused: &node.refused})
	}))
	healthpb.RegisterHealthServer(srv, health.NewServer())
	reflection.Register(srv)
	go func() { _ = srv.Serve(node.lis) }()
	t.Cleanup(srv.Stop)
	return node
}

// A node that refuses reflection for rate returned an error, so the session is failed, whatever code
// the refusal has: RESOURCE_EXHAUSTED, or NotFound with the wait in the trailer (grpcreflect replaces
// a symbol lookup's NotFound status with a not-found error of its own, and the session counts it
// failed as it counts any not-found). Each node answers the service list and refuses the symbol
// lookups, so what fails each session is a lookup, not the list.
func TestReflectionSession_AThrottleIsFailed(t *testing.T) {
	for name, refusal := range map[string]func(grpc.ServerStream) error{
		"RESOURCE_EXHAUSTED": func(grpc.ServerStream) error {
			return status.Error(codes.ResourceExhausted, "reflection quota exceeded")
		},
		"NotFound with a wait": func(ss grpc.ServerStream) error {
			ss.SetTrailer(metadata.Pairs("grpc-retry-pushback-ms", "1000"))
			return status.Error(codes.NotFound, "rate limit exceeded")
		},
	} {
		t.Run(name, func(t *testing.T) {
			sessions := map[string]func(*GRPCDirectRPCConnection){
				"warm-up": func(g *GRPCDirectRPCConnection) {
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					require.NoError(t, g.Prewarm(ctx))
				},
				"snapshot read": func(g *GRPCDirectRPCConnection) {
					_, err := g.readReflectionSnapshot()
					require.Error(t, err, "no service resolved")
				},
				"resolver lookup": func(g *GRPCDirectRPCConnection) {
					_, err := resolve(t, g)
					require.Error(t, err)
				},
			}
			for session, run := range sessions {
				node := startRateLimitingNode(t, refusal)
				g, outcomes := observedConnOver(t, node.lis)
				run(g)
				require.Positive(t, node.listed.Load(), "%s: premise: the node answered the service list", session)
				require.Positive(t, node.refused.Load(), "%s: premise: the node refused a symbol lookup", session)
				succeeded, failed := outcomes.counts()
				assert.Zero(t, succeeded, session)
				assert.Equal(t, 1, failed, "%s is one operation", session)
			}
		})
	}
}

// A node whose reflection answers that it does not describe a name returned an error, so the
// session that asked for the name is failed: a client asking for a method no node serves raises
// failed reflection operations (smartrouter_grpc_request_block_unread_total{reason="not_in_snapshot"}
// is the series that tells those apart). Both sessions here ask the node for the name: the
// snapshot's lookup of a name it lacks, and a resolver lookup, which reads the node's service list
// first (answered) and asks for the one service the list leaves out.
func TestReflectionSession_TheNodesNotFoundForANameIsFailed(t *testing.T) {
	t.Run("a lookup of a name the snapshot lacks", func(t *testing.T) {
		g, outcomes := observedConnOver(t, startHealthNode(t, true))
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := g.lookupReflectionSymbol(ctx, "routertest.absent.v1.Query")
		require.Error(t, err)

		succeeded, failed := outcomes.counts()
		require.Zero(t, succeeded)
		require.Equal(t, 1, failed)
		require.True(t, grpcreflect.IsElementNotFoundError(outcomes.first()), "the node's not-found for the name: %T %v", outcomes.first(), outcomes.first())
	})

	t.Run("a resolver lookup", func(t *testing.T) {
		g, outcomes := observedConnOver(t, startHealthNode(t, true))
		requireNotDescribed(t, g, "routertest.absent.v1.Query", "Get")
		g.resolver.memoryMu.Lock()
		listKnown := g.resolver.listKnown
		g.resolver.memoryMu.Unlock()
		require.True(t, listKnown, "premise: the node answered the service list")

		succeeded, failed := outcomes.counts()
		require.Zero(t, succeeded)
		require.Equal(t, 1, failed)
		require.True(t, grpcreflect.IsElementNotFoundError(outcomes.first()), "the node's not-found for the service, not the list: %T %v", outcomes.first(), outcomes.first())
	})
}

// A hybrid url reads its protoset first and its node's reflection after. Its node serving no
// reflection is a supported configuration, so its refusal is no failure where the protoset is
// enough: a snapshot read the protoset answered, and the warm-up sweep, whose service list the
// node refuses, are each a success. A lookup the protoset answered sends the node nothing and is
// not counted. One the protoset cannot answer needs the node, and the node's refusal fails it.
func TestReflectionSession_AHybridURLsNodeWithoutReflection(t *testing.T) {
	hybrid := func(t *testing.T) (*GRPCDirectRPCConnection, *reflectionOutcomes, *atomic.Int32) {
		lis, streams := startCountingHealthNode(t, false)
		g, outcomes := observedConnOver(t, lis)
		g.nodeUrl.GrpcConfig.DescriptorSource = common.GrpcDescriptorSourceHybrid
		g.nodeUrl.GrpcConfig.DescriptorSetPath = writeHealthProtoset(t)
		return g, outcomes, streams
	}

	t.Run("a snapshot read the protoset answered", func(t *testing.T) {
		g, outcomes, streams := hybrid(t)
		snapshot, err := g.readReflectionSnapshot()
		require.NoError(t, err)
		require.Contains(t, snapshot.Services, "grpc.health.v1.Health")
		require.Positive(t, streams.Load(), "premise: the source asked the node for its list")
		succeeded, failed := outcomes.counts()
		require.Equal(t, 1, succeeded, "the node refused its list, and the protoset answered")
		require.Zero(t, failed)
	})

	t.Run("a lookup the protoset answered", func(t *testing.T) {
		g, outcomes, streams := hybrid(t)
		_, err := resolve(t, g)
		require.NoError(t, err)
		require.Zero(t, streams.Load(), "premise: nothing was sent to the node")
		succeeded, failed := outcomes.counts()
		require.Zero(t, succeeded+failed)
	})

	t.Run("a lookup the protoset left to the node", func(t *testing.T) {
		g, outcomes, _ := hybrid(t)
		_, err := g.resolver.MethodDescriptor(context.Background(), "routertest.absent.v1.Query", "Get")
		require.Error(t, err)
		succeeded, failed := outcomes.counts()
		require.Zero(t, succeeded)
		require.Equal(t, 1, failed, "the source needed the node, which serves no reflection")
		require.True(t, servesNoReflection(outcomes.first()), "%v", outcomes.first())
	})

	t.Run("the warm-up sweep", func(t *testing.T) {
		g, outcomes, streams := hybrid(t)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, g.Prewarm(ctx))
		require.Positive(t, streams.Load(), "premise: the sweep asked the node for its list")
		succeeded, failed := outcomes.counts()
		require.Equal(t, 1, succeeded, "the node serves no reflection, which a hybrid url allows for")
		require.Zero(t, failed)
	})
}

// The hybrid exception is for a node that serves no reflection, and for nothing else: a hybrid
// url's node that fails its reflection otherwise (UNAVAILABLE) returned an error, and fails the
// session even where the protoset answered.
func TestReflectionSession_AHybridURLsNodeThatFailsIsFailed(t *testing.T) {
	hybrid := func(t *testing.T) (*GRPCDirectRPCConnection, *reflectionOutcomes) {
		lis, streams := startFailingReflectionNode(t, 0)
		g, outcomes := observedConnOver(t, lis)
		g.nodeUrl.GrpcConfig.DescriptorSource = common.GrpcDescriptorSourceHybrid
		g.nodeUrl.GrpcConfig.DescriptorSetPath = writeHealthProtoset(t)
		t.Cleanup(func() { require.Positive(t, streams.Load(), "premise: the node was asked") })
		return g, outcomes
	}

	t.Run("a snapshot read the protoset answered", func(t *testing.T) {
		g, outcomes := hybrid(t)
		snapshot, err := g.readReflectionSnapshot()
		require.NoError(t, err)
		require.Contains(t, snapshot.Services, "grpc.health.v1.Health")
		succeeded, failed := outcomes.counts()
		require.Zero(t, succeeded)
		require.Equal(t, 1, failed)
		require.Equal(t, codes.Unavailable, status.Code(outcomes.first()), "%v", outcomes.first())
	})

	t.Run("the warm-up sweep", func(t *testing.T) {
		g, outcomes := hybrid(t)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, g.Prewarm(ctx))
		succeeded, failed := outcomes.counts()
		require.Zero(t, succeeded)
		require.Equal(t, 1, failed)
		require.Equal(t, codes.Unavailable, status.Code(outcomes.first()), "%v", outcomes.first())
	})
}

// A url whose node is its whole descriptor source and serves no reflection fails each session: the
// source needs the node, and the node returned an error.
func TestReflectionSession_ANodeWithoutReflectionFailsAReflectionURL(t *testing.T) {
	sessions := map[string]func(*GRPCDirectRPCConnection){
		"warm-up": func(g *GRPCDirectRPCConnection) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			require.NoError(t, g.Prewarm(ctx))
		},
		"snapshot read":   func(g *GRPCDirectRPCConnection) { _, _ = g.readReflectionSnapshot() },
		"resolver lookup": func(g *GRPCDirectRPCConnection) { _, _ = resolve(t, g) },
	}
	for session, run := range sessions {
		g, outcomes := observedConnOver(t, startHealthNode(t, false))
		run(g)
		succeeded, failed := outcomes.counts()
		assert.Zero(t, succeeded, session)
		assert.Equal(t, 1, failed, session)
		assert.True(t, servesNoReflection(outcomes.first()), "%s: %v", session, outcomes.first())
	}
}

// failingSource is a descriptor source whose every request returns err.
type failingSource struct{ err error }

func (s failingSource) ListServices() ([]string, error) { return nil, s.err }

func (s failingSource) FindSymbol(string) (desc.Descriptor, error) { return nil, s.err }

func (s failingSource) AllExtensionsForType(string) ([]*desc.FieldDescriptor, error) {
	return nil, s.err
}
