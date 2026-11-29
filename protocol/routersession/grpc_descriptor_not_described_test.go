package routersession

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fullstorydev/grpcurl"
	"github.com/jhump/protoreflect/desc"
	"github.com/jhump/protoreflect/grpcreflect"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils"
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

// What a node's descriptor source says it does not describe is remembered for one
// reflection-timeout, the way a running lookup's answer is already shared with everyone who asks
// while it runs. The node's own service list answers for every service it does not list. So
// repeated JSON requests for a method the node does not describe cost it one reflection lookup,
// not one per request; a lookup that failed for any other reason is not remembered.

// undescribedService is a service the fixture's node does not serve.
const undescribedService = "routertest.undescribed.v1.Query"

// requireNotDescribed asks for a method and requires the answer that the node's descriptor source
// does not describe it, the kind of answer the resolver remembers: a timeout, an unreachable node or
// the caller's own cancellation is not that answer.
func requireNotDescribed(t *testing.T, g *GRPCDirectRPCConnection, service, method string) {
	t.Helper()
	_, err := g.resolver.MethodDescriptor(context.Background(), service, method)
	require.Error(t, err)
	require.True(t, definitelyNotDescribed(err), "%s/%s: not described by the node, got: %v", service, method, err)
}

// requireLookupFailed asks for a method and requires a failure that says nothing about what the
// node describes, such as a timed-out lookup.
func requireLookupFailed(t *testing.T, g *GRPCDirectRPCConnection, service, method string) {
	t.Helper()
	_, err := g.resolver.MethodDescriptor(context.Background(), service, method)
	require.Error(t, err)
	require.False(t, definitelyNotDescribed(err), "%s/%s: the lookup failed without an answer, got: %v", service, method, err)
}

func TestDescriptorResolver_AServiceTheNodeDoesNotDescribeCostsOneLookup(t *testing.T) {
	s := startSlowReflectionServer(t, 0)
	g := newGRPCConnOverServer(t, s)

	for range 10 {
		requireNotDescribed(t, g, undescribedService, "Get")
	}
	require.Equal(t, int32(1), s.reflectionStream.Load(), "reflection streams the node saw")
}

func TestDescriptorResolver_ServicesTheNodeDoesNotListCostOneLookupBetweenThem(t *testing.T) {
	s := startSlowReflectionServer(t, 0)
	g := newGRPCConnOverServer(t, s)

	for i := range 20 {
		requireNotDescribed(t, g, fmt.Sprintf("routertest.undescribed%d.v1.Query", i), "Get")
	}
	require.Equal(t, int32(1), s.reflectionStream.Load(), "reflection streams the node saw")
}

func TestDescriptorResolver_AMethodADescribedServiceLacksCostsOneLookup(t *testing.T) {
	s := startSlowReflectionServer(t, 0)
	g := newGRPCConnOverServer(t, s)

	for range 10 {
		requireNotDescribed(t, g, "grpc.health.v1.Health", "Nope")
	}
	require.Equal(t, int32(1), s.reflectionStream.Load(), "reflection streams the node saw")

	// The service's own methods are still served, from the lookup that found it.
	md, err := g.resolver.MethodDescriptor(context.Background(), "grpc.health.v1.Health", "Check")
	require.NoError(t, err)
	require.NotNil(t, md)
	require.Equal(t, int32(1), s.reflectionStream.Load())
}

// A lookup that timed out says nothing about what the node describes: the next request asks again.
func TestDescriptorResolver_ALookupThatTimedOutIsNotRemembered(t *testing.T) {
	s := startSlowReflectionServer(t, 300*time.Millisecond)
	g := newGRPCConnOverServer(t, s)
	g.nodeUrl.GrpcConfig.ReflectionTimeout = 100 * time.Millisecond

	requireLookupFailed(t, g, undescribedService, "Get")
	requireLookupFailed(t, g, undescribedService, "Get")
	require.Equal(t, int32(2), s.reflectionStream.Load(), "each request after a timed-out lookup asks again")
}

// Nothing is remembered for longer than one reflection-timeout: a service the node starts serving
// later is found then.
func TestDescriptorResolver_WhatTheNodeDidNotDescribeIsAskedAgainAfterOneReflectionTimeout(t *testing.T) {
	s := startSlowReflectionServer(t, 0)
	g := newGRPCConnOverServer(t, s)
	g.nodeUrl.GrpcConfig.ReflectionTimeout = 100 * time.Millisecond

	requireNotDescribed(t, g, undescribedService, "Get")
	require.Equal(t, int32(1), s.reflectionStream.Load())
	time.Sleep(150 * time.Millisecond)
	requireNotDescribed(t, g, undescribedService, "Get")
	require.Equal(t, int32(2), s.reflectionStream.Load(), "asked again once the memory lapsed")
}

// The memory of undescribed services drops what has lapsed, at most once per reflection-timeout, so
// it holds the names asked for within about two reflection-timeouts and no more: names asked for
// once are not kept for good.
func TestDescriptorResolver_TheMemoryDropsWhatHasLapsed(t *testing.T) {
	const memory = 100 * time.Millisecond
	resolver := NewGRPCDescriptorResolver(context.Background(), &common.GrpcConfig{ReflectionTimeout: memory}, "grpc://node.example.com:9090",
		&common.SafeSyncMap[string, *desc.MethodDescriptor]{},
		func(context.Context) (*grpc.ClientConn, func(), error) { return nil, nil, errors.New("not used") })
	held := func() int {
		resolver.memoryMu.Lock()
		defer resolver.memoryMu.Unlock()
		return len(resolver.undescribed)
	}

	for i := range 20 {
		resolver.rememberNotDescribed(fmt.Sprintf("routertest.lapsed%d.v1.Query", i))
	}
	require.Equal(t, 20, held())

	time.Sleep(memory + 50*time.Millisecond)
	resolver.rememberNotDescribed("routertest.fresh.v1.Query")
	require.Equal(t, 1, held(), "the 20 names that lapsed are dropped; the one just asked for is kept")
	require.Error(t, resolver.rememberedNotDescribed("routertest.fresh.v1.Query", "Get"), "the name just asked for is still answered")
	require.NoError(t, resolver.rememberedNotDescribed("routertest.lapsed0.v1.Query", "Get"), "a lapsed name is asked of the node again")
}

// The warm-up sweep reads the node's service list, so right after it a service the node does not
// list costs no reflection stream at all.
func TestDescriptorResolver_TheWarmUpSweepAnswersForServicesTheNodeDoesNotList(t *testing.T) {
	s := startSlowReflectionServer(t, 0)
	g := newGRPCConnOverServer(t, s)
	<-g.startDescriptorWarmup()
	swept := s.reflectionStream.Load()
	require.Positive(t, swept)

	requireNotDescribed(t, g, undescribedService, "Get")
	require.Equal(t, swept, s.reflectionStream.Load(), "no reflection stream after the sweep")
}

// A node that serves no reflection says so, and that is remembered as well: it describes nothing.
func TestDescriptorResolver_ANodeThatServesNoReflectionIsAskedOncePerMemory(t *testing.T) {
	var reflectionStreams atomic.Int32
	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		if method, _ := grpc.MethodFromServerStream(stream); strings.Contains(method, "ServerReflectionInfo") {
			reflectionStreams.Add(1)
		}
		return status.Error(codes.Unimplemented, "unknown service")
	}))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})

	requireNotDescribed(t, g, undescribedService, "Get")
	first := reflectionStreams.Load()
	require.Positive(t, first)
	for range 10 {
		requireNotDescribed(t, g, undescribedService, "Get")
	}
	require.Equal(t, first, reflectionStreams.Load(), "no reflection stream after the node said it serves none")
}

// Which errors are the node saying it does not describe a symbol, and which say nothing about that.
func TestDefinitelyNotDescribed(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"not described", fmt.Errorf("%w: service x", errNotDescribed), true},
		{"not described, behind a log line", utils.FormatError("method not found in service", errNotDescribed), true},
		{"reflection's NotFound", status.Error(codes.NotFound, "symbol not found"), true},
		{"no reflection served", grpcurl.ErrReflectionNotSupported, true},
		{"no reflection served, as the router's own source says it", utils.FormatError("server does not support the reflection API", status.Error(codes.Unimplemented, "unknown service")), true},
		{"the hybrid source's miss", utils.FormatError("symbol not found in protoset or via reflection", status.Error(codes.NotFound, "x")), true},
		{"one of several causes", errors.Join(errors.New("protoset miss"), status.Error(codes.NotFound, "x")), true},
		{"a timeout", status.Error(codes.DeadlineExceeded, "context deadline exceeded"), false},
		{"an unreachable node", status.Error(codes.Unavailable, "connection refused"), false},
		{"the lookup's own context", context.DeadlineExceeded, false},
		{"a closed connection", ErrGRPCConnectionClosed, false},
		{"a borrow that failed", utils.FormatError("gRPC get connection failed for descriptor lookup", errors.New("out of clients")), false},
		{"nothing", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, definitelyNotDescribed(tc.err))
		})
	}
}

// A lookup that could not borrow a connection logs the node it is for, and returns an error without
// it: a relay's error can reach its caller. It is not remembered either.
func TestDescriptorResolver_ABorrowThatFailedNamesNoNodeAndIsNotRemembered(t *testing.T) {
	var borrows atomic.Int32
	resolver := NewGRPCDescriptorResolver(context.Background(), &common.GrpcConfig{}, "grpc://node.example.com:9090/node-key",
		&common.SafeSyncMap[string, *desc.MethodDescriptor]{},
		func(context.Context) (*grpc.ClientConn, func(), error) {
			borrows.Add(1)
			return nil, nil, errors.New("waiting for a free grpc client: context deadline exceeded")
		})

	for range 2 {
		_, err := resolver.MethodDescriptor(context.Background(), undescribedService, "Get")
		require.Error(t, err)
		require.NotContains(t, err.Error(), "node.example.com")
		require.NotContains(t, err.Error(), "9090")
		require.False(t, definitelyNotDescribed(err))
	}
	require.Equal(t, int32(2), borrows.Load(), "each request after a failed borrow asks again")
}

// A relay whose own context has ended gets that context's error, not a remembered answer: the
// router ends relays itself (a race it lost, a client that went away, a deadline that passed), and
// the cancellation is what keeps such a relay off its endpoint's record. The node is not asked.
func TestDescriptorResolver_ARelayThatHasEndedGetsItsOwnContextNotARememberedAnswer(t *testing.T) {
	s := startSlowReflectionServer(t, 0)
	g := newGRPCConnOverServer(t, s)
	remembered := []struct{ service, method string }{
		{undescribedService, "Get"},       // a service the node does not describe
		{"grpc.health.v1.Health", "Nope"}, // a method a described service lacks
	}
	for _, m := range remembered {
		requireNotDescribed(t, g, m.service, m.method)
	}
	streams := s.reflectionStream.Load()

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelExpired()
	for _, m := range remembered {
		_, err := g.resolver.MethodDescriptor(cancelled, m.service, m.method)
		require.ErrorIs(t, err, context.Canceled, "%s/%s", m.service, m.method)
		_, err = g.resolver.MethodDescriptor(expired, m.service, m.method)
		require.ErrorIs(t, err, context.DeadlineExceeded, "%s/%s", m.service, m.method)
	}
	require.Equal(t, streams, s.reflectionStream.Load(), "the node is not asked again")

	// A live relay still gets the remembered answer.
	requireNotDescribed(t, g, undescribedService, "Get")
	require.Equal(t, streams, s.reflectionStream.Load())
}

// A lookup can end between a request's cache check and its memory check: it stores the service's
// methods, then marks the service read. The memory then says the service was read, and the request
// must find the method in the cache rather than be told the service lacks it. This is the state such
// a request finds once the lookup has ended.
func TestDescriptorResolver_AMethodALookupCachedAfterTheCacheCheckIsNotRefused(t *testing.T) {
	s := startSlowReflectionServer(t, 0)
	g := newGRPCConnOverServer(t, s)
	check, err := g.resolver.MethodDescriptor(context.Background(), "grpc.health.v1.Health", "Check")
	require.NoError(t, err)

	methodDesc, answered, err := g.resolver.answerFromMemory("grpc.health.v1.Health", "Check")
	require.True(t, answered, "the memory says the service was read")
	require.NoError(t, err, "a method of the service read is served from the cache")
	require.Same(t, check, methodDesc)

	_, answered, err = g.resolver.answerFromMemory("grpc.health.v1.Health", "Nope")
	require.True(t, answered)
	require.ErrorIs(t, err, errNotDescribed, "a method the service lacks is still not described")
}

// listOmittingNode serves health and reflection, and its reflection describes both, but the service
// list its reflection answers leaves health out while omit is set: a node that answers reflection's
// list for a subset of what it serves. It counts its list reads and the symbol lookups for health.
type listOmittingNode struct {
	conn          *grpc.ClientConn
	omit          atomic.Bool
	listReads     atomic.Int32
	healthLookups atomic.Int32
}

// listLeavingOut is the node's service list: every service it serves, less health while omit is set.
type listLeavingOut struct {
	srv  *grpc.Server
	node *listOmittingNode
}

func (l listLeavingOut) GetServiceInfo() map[string]grpc.ServiceInfo {
	services := l.srv.GetServiceInfo()
	if l.node.omit.Load() {
		delete(services, "grpc.health.v1.Health")
	}
	return services
}

// reflectionRequestsCounted counts what the node's reflection is asked for.
type reflectionRequestsCounted struct {
	grpc.ServerStream
	node *listOmittingNode
}

func (s reflectionRequestsCounted) RecvMsg(m any) error {
	err := s.ServerStream.RecvMsg(m)
	if request, ok := m.(*reflectionv1.ServerReflectionRequest); ok && err == nil {
		switch {
		case request.GetListServices() != "":
			s.node.listReads.Add(1)
		case request.GetFileContainingSymbol() == "grpc.health.v1.Health":
			s.node.healthLookups.Add(1)
		}
	}
	return err
}

func startListOmittingNode(t *testing.T) *listOmittingNode {
	t.Helper()
	node := &listOmittingNode{}
	node.omit.Store(true)

	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer(grpc.StreamInterceptor(func(sr any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if strings.Contains(info.FullMethod, "ServerReflectionInfo") {
			ss = reflectionRequestsCounted{ServerStream: ss, node: node}
		}
		return handler(sr, ss)
	}))
	healthpb.RegisterHealthServer(srv, health.NewServer())
	reflectionv1.RegisterServerReflectionServer(srv, reflection.NewServerV1(reflection.ServerOptions{Services: listLeavingOut{srv: srv, node: node}}))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	node.conn = conn
	return node
}

// In "reflection" mode the node's service list decides which services the router looks up. A
// service the node serves and describes, but leaves out of its list, gets no definition from that
// node for as long as the list leaves it out: the node is not asked for it, and a JSON request for
// it is one this node gave no definition for, which the router tries on another provider. Once the
// node lists it, it is found. grpc-go's and tonic's reflection list every service they register;
// for a node whose list does not, "hybrid" and "file" modes do not read the list.
func TestDescriptorResolver_AServiceTheNodeLeavesOutOfItsListGetsNoDefinitionUntilItIsListed(t *testing.T) {
	node := startListOmittingNode(t)

	// The node serves health, and its reflection describes it.
	reply, err := healthpb.NewHealthClient(node.conn).Check(context.Background(), &healthpb.HealthCheckRequest{})
	require.NoError(t, err)
	require.Equal(t, healthpb.HealthCheckResponse_SERVING, reply.GetStatus())
	cl := grpcreflect.NewClientAuto(context.Background(), node.conn)
	_, err = cl.ResolveService("grpc.health.v1.Health")
	cl.Reset()
	require.NoError(t, err, "the node describes the service its list leaves out")
	lookups := node.healthLookups.Load()
	require.Positive(t, lookups)

	g := newGRPCConnOverServer(t, &slowReflectionServer{conn: node.conn})
	g.nodeUrl.GrpcConfig.ReflectionTimeout = 100 * time.Millisecond

	// Refused while the list is read three times: once, then twice more after the one held lapsed,
	// each time still leaving the service out.
	listReads := node.listReads.Load()
	deadline := time.Now().Add(10 * time.Second)
	for node.listReads.Load() < listReads+3 {
		require.True(t, time.Now().Before(deadline), "the list is read again once the one held lapses")
		_, err := g.SendRequest(context.Background(), []byte("{}"), healthCheckHeaders())
		require.ErrorIs(t, err, ErrNoMethodDescriptor, "no definition from this node while its list leaves the service out")
		time.Sleep(10 * time.Millisecond)
	}
	require.Equal(t, lookups, node.healthLookups.Load(), "the node is not asked for a service its list leaves out")

	// Once the node lists the service, a lookup after the list lapses finds it.
	node.omit.Store(false)
	require.Eventually(t, func() bool {
		_, err := g.SendRequest(context.Background(), []byte("{}"), healthCheckHeaders())
		return err == nil
	}, 10*time.Second, 10*time.Millisecond, "served once the node lists the service")
	require.Greater(t, node.healthLookups.Load(), lookups, "found by asking the node for it")
}
