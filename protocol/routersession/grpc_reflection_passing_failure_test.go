package routersession

import (
	"context"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// A node that serves only v1 reflection and is briefly unavailable answers grpcreflect's next
// request, on v1alpha, with Unimplemented. That answer is about the v1alpha service, not about the
// reflection the node serves, so the resolver does not remember the node as serving none, and the next
// lookup asks the node again within the reflection-timeout. A node that serves no reflection at all is
// still remembered (TestDescriptorResolver_ANodeThatServesNoReflectionIsNotAskedForOneReflectionTimeout,
// TestDescriptorWarmup_ANodeThatServesNoReflectionIsNotAskedForNamesAfterIt).

// v1OnlyNode serves the health service and v1 reflection alone. Its first unavailable v1 reflection
// streams fail Unavailable before they are served; v1alpha streams are counted and answered
// Unimplemented, as a node without that service answers them.
type v1OnlyNode struct {
	unavailable atomic.Int32 // v1 streams still to fail Unavailable
	v1, v1alpha atomic.Int32
}

func startV1OnlyNode(t *testing.T, unavailable int32) (*grpc.ClientConn, *v1OnlyNode) {
	t.Helper()
	node := &v1OnlyNode{}
	node.unavailable.Store(unavailable)
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(
		grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			if info.FullMethod != reflectionv1.ServerReflection_ServerReflectionInfo_FullMethodName {
				return handler(srv, ss)
			}
			node.v1.Add(1)
			if node.unavailable.Add(-1) >= 0 {
				return status.Error(codes.Unavailable, "reflection is down")
			}
			return handler(srv, ss)
		}),
		grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
			if method, _ := grpc.MethodFromServerStream(stream); strings.Contains(method, "v1alpha.ServerReflection") {
				node.v1alpha.Add(1)
			}
			return status.Error(codes.Unimplemented, "unknown service")
		}),
	)
	healthpb.RegisterHealthServer(srv, health.NewServer())
	reflectionv1.RegisterServerReflectionServer(srv, reflection.NewServerV1(reflection.ServerOptions{Services: srv}))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn, node
}

// lookUpReflectionInfo asks the resolver for a method the node serves and its descriptor set lacks.
func lookUpReflectionInfo(g *GRPCDirectRPCConnection) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := g.resolver.MethodDescriptor(ctx, "grpc.reflection.v1.ServerReflection", "ServerReflectionInfo")
	return err
}

func TestDescriptorResolver_AnUnimplementedAfterTheNodeWasUnavailableIsNotRememberedAsNoReflection(t *testing.T) {
	for mode, configure := range noReflectionModes(t) {
		t.Run(mode, func(t *testing.T) {
			conn, node := startV1OnlyNode(t, 1)
			g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
			configure(g)
			g.nodeUrl.GrpcConfig.ReflectionTimeout = 20 * time.Second

			first := lookUpReflectionInfo(g)
			require.Positive(t, node.v1alpha.Load(), "premise: grpcreflect asked v1alpha after the v1 stream failed")
			require.False(t, g.resolver.reflectionHeldOff(), "an Unimplemented after a passing failure is not remembered: %v", first)
			if mode == "hybrid" {
				// The list read meets the outage on a session of its own. The lookup then asks the node
				// again on another, within the reflection-timeout, and finds the service.
				require.NoError(t, first, "the lookup after the list read's outage asks the node")
				require.GreaterOrEqual(t, node.v1.Load(), int32(2), "the node was asked again after the outage")
				return
			}
			// The list read and the lookup share one session: the lookup fails as the passing failure
			// did, not as the node serving no reflection or not describing the service.
			require.ErrorIs(t, first, errReflectionFailedFirst)
			require.False(t, definitelyNotDescribed(first), "%v", first)

			asked := node.v1.Load()
			require.NoError(t, lookUpReflectionInfo(g), "the next lookup, within the reflection-timeout, asks the node again")
			require.Greater(t, node.v1.Load(), asked, "the node was asked again")
		})
	}
}

// The warm-up sweep's list read follows the same rule: a list read that met the node unavailable
// before v1alpha's Unimplemented leaves the node to be asked.
func TestDescriptorWarmup_AnUnimplementedAfterTheNodeWasUnavailableIsNotRememberedAsNoReflection(t *testing.T) {
	conn, node := startV1OnlyNode(t, 1)
	g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
	g.nodeUrl.GrpcConfig.ReflectionTimeout = 20 * time.Second

	<-g.startDescriptorWarmup()
	require.Positive(t, node.v1alpha.Load(), "premise: grpcreflect asked v1alpha after the v1 stream failed")
	require.False(t, g.resolver.reflectionHeldOff(), "the sweep's list read met the node unavailable first")

	asked := node.v1.Load()
	require.NoError(t, lookUpReflectionInfo(g))
	require.Greater(t, node.v1.Load(), asked, "the node was asked after the sweep")
}

// A session that met no passing failure still reads a node's Unimplemented as serving no reflection;
// one that met a passing failure first does not.
func TestReflectionSession_SaysNoReflectionOnlyWithoutAPassingFailureFirst(t *testing.T) {
	unimplemented := status.Error(codes.Unimplemented, "unknown service")

	clean := &reflectionTrailers{}
	clean.noteStreamFailure(status.Error(codes.NotFound, "no such symbol"))
	clean.noteStreamFailure(unimplemented)
	require.True(t, clean.saysNoReflection(unimplemented), "Unimplemented and NotFound are answers about reflection")

	for _, passing := range []error{
		status.Error(codes.Unavailable, "reflection is down"),
		status.Error(codes.DeadlineExceeded, "deadline"),
		status.Error(codes.Internal, "stream cut"),
		context.Canceled,
	} {
		session := &reflectionTrailers{}
		session.noteStreamFailure(passing)
		require.False(t, session.saysNoReflection(unimplemented), "after %v", passing)
	}
}

// endingSecondRequest is a v1 reflection stream that ends with code on the stream's second request,
// once for the whole node (ends): it answers the first request, the sweep's list read, and ends the
// stream on the next, a lookup of one of the listed services.
type endingSecondRequest struct {
	grpc.ServerStream
	requests int
	code     codes.Code
	ends     *atomic.Int32
}

func (s *endingSecondRequest) RecvMsg(m any) error {
	s.requests++
	if s.requests == 2 && s.ends.Add(-1) >= 0 {
		return status.Error(s.code, "the reflection stream ended")
	}
	return s.ServerStream.RecvMsg(m)
}

// startV1OnlyNodeEndingAStream is startV1OnlyNode whose first v1 reflection stream ends with code on
// its second request, after it answered the first.
func startV1OnlyNodeEndingAStream(t *testing.T, code codes.Code) (*grpc.ClientConn, *v1OnlyNode) {
	t.Helper()
	node := &v1OnlyNode{}
	var ends atomic.Int32
	ends.Store(1)
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(
		grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			if info.FullMethod != reflectionv1.ServerReflection_ServerReflectionInfo_FullMethodName {
				return handler(srv, ss)
			}
			node.v1.Add(1)
			return handler(srv, &endingSecondRequest{ServerStream: ss, code: code, ends: &ends})
		}),
		grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
			if method, _ := grpc.MethodFromServerStream(stream); strings.Contains(method, "v1alpha.ServerReflection") {
				node.v1alpha.Add(1)
			}
			return status.Error(codes.Unimplemented, "unknown service")
		}),
	)
	healthpb.RegisterHealthServer(srv, health.NewServer())
	reflectionv1.RegisterServerReflectionServer(srv, reflection.NewServerV1(reflection.ServerOptions{Services: srv}))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn, node
}

// The warm-up sweep reads the node's answer to its own service lookups by the same rule. Its list
// read succeeds, then the node's v1 stream ends before the sweep's lookup of a listed service, and
// grpcreflect asks v1alpha, which the node answers Unimplemented. After a passing failure (the stream
// cut), neither the node nor the service is remembered, so the next lookup asks the node again. With
// no passing failure first, the node is remembered as serving no reflection, as a lookup's answer is:
// the service is remembered for that reason, not as one the node said it does not describe, which a
// relay reads as the node's own answer about the method (NodeSaysNotDescribed).
func TestDescriptorWarmup_AServiceLookupEndingUnimplementedIsReadAsALookupIs(t *testing.T) {
	t.Run("after a passing failure", func(t *testing.T) {
		conn, node := startV1OnlyNodeEndingAStream(t, codes.Unavailable)
		g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
		g.nodeUrl.GrpcConfig.ReflectionTimeout = 20 * time.Second

		<-g.startDescriptorWarmup()
		require.Positive(t, node.v1alpha.Load(), "premise: grpcreflect asked v1alpha after the v1 stream ended")
		require.False(t, g.resolver.reflectionHeldOff(), "the sweep met a passing failure first")
		remembered := g.resolver.rememberedNotDescribed("grpc.health.v1.Health", "Check")
		require.NoError(t, remembered, "the sweep's lookup is not remembered as the service not described")

		asked := node.v1.Load()
		require.NoError(t, lookUpHealthCheckOf(g), "the next lookup asks the node again")
		require.Greater(t, node.v1.Load(), asked, "the node was asked again")
	})
	t.Run("with no passing failure first", func(t *testing.T) {
		conn, node := startV1OnlyNodeEndingAStream(t, codes.Unimplemented)
		g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
		g.nodeUrl.GrpcConfig.ReflectionTimeout = 20 * time.Second

		<-g.startDescriptorWarmup()
		require.Positive(t, node.v1alpha.Load(), "premise: grpcreflect asked v1alpha after the v1 stream ended")
		require.True(t, g.resolver.reflectionHeldOff(), "the node answered the sweep's lookup that it serves no reflection")
		remembered := g.resolver.rememberedNotDescribed("grpc.health.v1.Health", "Check")
		require.Error(t, remembered, "the sweep's lookup is remembered")
		require.False(t, NodeSaysNotDescribed(remembered), "as the node serving no reflection, not as its answer about the service: %v", remembered)
	})
}

// lookUpHealthCheckOf asks the resolver for the health service's Check method.
func lookUpHealthCheckOf(g *GRPCDirectRPCConnection) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := g.resolver.MethodDescriptor(ctx, "grpc.health.v1.Health", "Check")
	return err
}
