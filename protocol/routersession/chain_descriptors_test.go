package routersession

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/jhump/protoreflect/desc"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

const healthCheckPath = "grpc.health.v1.Health/Check"

// startHealthNode serves the gRPC health service, with server reflection or without it: the second
// is a node that answers its methods but gives the router no definition of them.
func startHealthNode(t *testing.T, withReflection bool) *bufconn.Listener {
	t.Helper()
	lis, _ := startCountingHealthNode(t, withReflection)
	return lis
}

// startCountingHealthNode is startHealthNode, counting the reflection streams the node is asked to
// open. A lookup of the router's resolver opens at least one (grpcreflect's client tries v1, then
// v1alpha, against a node that serves neither), as the warm-up sweep does.
func startCountingHealthNode(t *testing.T, withReflection bool) (*bufconn.Listener, *atomic.Int32) {
	t.Helper()
	streams := &atomic.Int32{}
	isReflection := func(method string) bool { return strings.Contains(method, "ServerReflectionInfo") }
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(
		grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			if isReflection(info.FullMethod) {
				streams.Add(1)
			}
			return handler(srv, ss)
		}),
		// Without reflection registered, its streams reach the unknown-service handler.
		grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
			if method, _ := grpc.MethodFromServerStream(stream); isReflection(method) {
				streams.Add(1)
			}
			return status.Error(codes.Unimplemented, "unknown service")
		}),
	)
	healthpb.RegisterHealthServer(srv, health.NewServer())
	if withReflection {
		reflection.Register(srv)
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis, streams
}

// settledStreams waits until streams has not moved for a moment, so the reflection a connection's
// first use starts in the background (the warm-up sweep) is not counted as a request's lookup.
func settledStreams(t *testing.T, streams *atomic.Int32) int32 {
	t.Helper()
	last, since := streams.Load(), time.Now()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
		if now := streams.Load(); now != last {
			last, since = now, time.Now()
		} else if time.Since(since) >= 200*time.Millisecond {
			return last
		}
	}
	t.Fatal("the node's reflection streams did not settle")
	return 0
}

// resolve is a customer's request for the health method's definition.
func resolve(t *testing.T, g *GRPCDirectRPCConnection) (*desc.MethodDescriptor, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return g.ResolveMethodDescriptor(ctx, healthCheckPath)
}

// resolveInBackground is resolve for the router's own lookup, a tracker poll's (WithBackgroundLookup).
func resolveInBackground(t *testing.T, g *GRPCDirectRPCConnection) (*desc.MethodDescriptor, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(WithBackgroundLookup(context.Background()), 5*time.Second)
	defer cancel()
	return g.ResolveMethodDescriptor(ctx, healthCheckPath)
}

// startFailingReflectionNode serves the gRPC health service and answers every reflection stream
// UNAVAILABLE after delay: a lookup that fails without saying anything about what the node
// describes. It counts the reflection streams it is asked to open.
func startFailingReflectionNode(t *testing.T, delay time.Duration) (*bufconn.Listener, *atomic.Int32) {
	t.Helper()
	streams := &atomic.Int32{}
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if !strings.Contains(info.FullMethod, "ServerReflectionInfo") {
			return handler(srv, ss)
		}
		streams.Add(1)
		select {
		case <-time.After(delay):
		case <-ss.Context().Done():
			return ss.Context().Err()
		}
		return status.Error(codes.Unavailable, "reflection is restarting")
	}))
	healthpb.RegisterHealthServer(srv, health.NewServer())
	reflection.Register(srv)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis, streams
}

// A provider whose node offers no lookup is read with the definition another provider of the chain
// gave (MAG-5134): resolved, cached for the tracker, and used to convert a JSON request it then
// serves.
func TestChainDescriptors_ProviderWithoutLookupUsesAnotherProvidersDefinition(t *testing.T) {
	chain := NewChainDescriptors()
	withLookup := directConnOver(t, startHealthNode(t, true))
	withoutLookup := directConnOver(t, startHealthNode(t, false))
	withLookup.SetChainDescriptors(chain, true)
	withoutLookup.SetChainDescriptors(chain, true)

	_, err := resolve(t, withoutLookup)
	require.ErrorIs(t, err, ErrNoMethodDescriptor, "no provider has given a definition yet")
	require.Nil(t, withoutLookup.GetCachedMethodDescriptor(healthCheckPath))

	shared, err := resolve(t, withLookup)
	require.NoError(t, err)

	got, err := resolve(t, withoutLookup)
	require.NoError(t, err, "the other provider's definition is used")
	require.Same(t, shared, got)
	require.Same(t, shared, withoutLookup.GetCachedMethodDescriptor(healthCheckPath), "the tracker reads it too")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := withoutLookup.SendRequest(ctx, []byte(`{"service":""}`), map[string]string{GRPCMethodHeader: healthCheckPath})
	require.NoError(t, err, "a JSON request is converted with the shared definition and served by the node")
	require.NotNil(t, resp)
}

// A provider's own definition comes first: with the chain holding one already, the provider still
// looks the method up on its own node and uses what it got. Providers on different builds can
// differ, and the shared definition is only the fallback.
func TestChainDescriptors_OwnDefinitionComesFirst(t *testing.T) {
	chain := NewChainDescriptors()
	first := directConnOver(t, startHealthNode(t, true))
	first.SetChainDescriptors(chain, true)
	shared, err := resolve(t, first)
	require.NoError(t, err)

	secondNode, streams := startCountingHealthNode(t, true)
	second := directConnOver(t, secondNode)
	second.SetChainDescriptors(chain, true)

	own, err := resolve(t, second)
	require.NoError(t, err)
	require.Positive(t, streams.Load(), "the provider looked the method up on its own node")
	require.NotSame(t, shared, own, "and used its own node's definition")
}

// A connection that does not share (a url verification holds out of rotation, a stream pool) reads
// the chain's definitions and adds none of its own node's (MAG-5134): verification has not settled on
// that node, which may be another chain's, and its definitions would be read for every provider of
// this one. An admitted url's connection adds its node's.
func TestChainDescriptors_OnlyAConnectionThatSharesAddsItsNodesDefinitions(t *testing.T) {
	chain := NewChainDescriptors()
	held := directConnOver(t, startHealthNode(t, true))
	held.SetChainDescriptors(chain, false)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, held.Prewarm(ctx), "the warm-up sweep reads every service the node lists")
	_, err := resolve(t, held)
	require.NoError(t, err, "its own node's definition serves it")
	_, added := chain.Method("grpc.health.v1.Health", "Check")
	require.False(t, added, "and is not added to the chain's store")

	admitted := directConnOver(t, startHealthNode(t, true))
	admitted.SetChainDescriptors(chain, true)
	shared, err := resolve(t, admitted)
	require.NoError(t, err)
	got, added := chain.Method("grpc.health.v1.Health", "Check")
	require.True(t, added, "an admitted url's connection adds its node's definitions")
	require.Same(t, shared, got)

	withoutLookup := directConnOver(t, startHealthNode(t, false))
	withoutLookup.SetChainDescriptors(chain, false)
	read, err := resolve(t, withoutLookup)
	require.NoError(t, err, "a connection that does not share still reads the chain's definitions")
	require.Same(t, shared, read)
}

// What an admitted url's connection added to the chain's store goes when the connection closes: a
// url refused, held or demoted later is closed and rebuilt or removed, and the chain stops reading
// what its node gave (MAG-5134). Another provider's definition of the same method stays.
func TestChainDescriptors_AClosedConnectionsDefinitionsAreForgotten(t *testing.T) {
	chain := NewChainDescriptors()
	first := directConnOver(t, startHealthNode(t, true))
	second := directConnOver(t, startHealthNode(t, true))
	first.SetChainDescriptors(chain, true)
	second.SetChainDescriptors(chain, true)
	firstDefinition, err := resolve(t, first)
	require.NoError(t, err)
	secondDefinition, err := resolve(t, second)
	require.NoError(t, err)
	got, ok := chain.Method("grpc.health.v1.Health", "Check")
	require.True(t, ok)
	require.Same(t, secondDefinition, got, "the latest definition is read")

	require.NoError(t, second.Close())
	require.Eventually(t, func() bool {
		got, ok := chain.Method("grpc.health.v1.Health", "Check")
		return ok && got == firstDefinition
	}, 5*time.Second, 10*time.Millisecond, "the closed connection's definition goes; the other provider's stays")

	require.NoError(t, first.Close())
	require.Eventually(t, func() bool {
		_, ok := chain.Method("grpc.health.v1.Health", "Check")
		return !ok
	}, 5*time.Second, 10*time.Millisecond, "with no connection left that gave it, the chain has no definition")
}

// A failed lookup holds the service off for the router's own lookups, a tracker poll's
// (WithBackgroundLookup), for reflectionSnapshotRetry (MAG-5134): a node that is slow or fails its
// lookups is asked once per window by the router's own work, not on every poll. After the window it
// is asked again.
func TestResolver_FailedLookupIsHeldOffThenRetried(t *testing.T) {
	node, streams := startFailingReflectionNode(t, 0)
	g := directConnOver(t, node)
	now := time.Now()
	g.resolver.now = func() time.Time { return now }

	_, err := resolveInBackground(t, g)
	require.ErrorIs(t, err, ErrNoMethodDescriptor)
	looked := settledStreams(t, streams)
	require.Positive(t, looked)

	for i := 0; i < 3; i++ {
		_, err = resolveInBackground(t, g)
		require.ErrorIs(t, err, ErrNoMethodDescriptor)
	}
	require.Equal(t, looked, settledStreams(t, streams), "held off: no lookup within the window")

	now = now.Add(reflectionSnapshotRetry)
	_, err = resolveInBackground(t, g)
	require.ErrorIs(t, err, ErrNoMethodDescriptor)
	require.Greater(t, settledStreams(t, streams), looked, "looked up again once the window passed")
}

// A background lookup the router has ended keeps its own cancellation while the service is held off,
// as a remembered answer does (MAG-5134): a poll that was cancelled reads cancelled, not as a request
// never sent for want of a definition, which the send path would record as such.
func TestResolver_ACancelledBackgroundLookupOfAHeldServiceReadsCancelled(t *testing.T) {
	node, streams := startFailingReflectionNode(t, 0)
	g := directConnOver(t, node)
	now := time.Now()
	g.resolver.now = func() time.Time { return now }

	_, err := resolveInBackground(t, g)
	require.ErrorIs(t, err, ErrNoMethodDescriptor)
	settledStreams(t, streams)

	ctx, cancel := context.WithCancel(WithBackgroundLookup(context.Background()))
	cancel()
	_, err = g.ResolveMethodDescriptor(ctx, healthCheckPath)
	require.ErrorIs(t, err, context.Canceled)
	require.NotErrorIs(t, err, ErrNoMethodDescriptor)
}

// A customer's request is not held off (MAG-5134): after a failed lookup, with no other provider's
// definition in the chain's store, the next request asks the node again, as it always has, while
// the router's own lookup in the same window is answered without asking it. Requests that ask at
// once share one lookup. With a definition in the store the request is served from it instead
// (TestResolver_ACustomersRequestReadsTheChainsDefinitionWhileTheLookupIsHeld).
func TestResolver_ACustomersRequestAsksAgainAfterAFailedLookup(t *testing.T) {
	node, streams := startFailingReflectionNode(t, 150*time.Millisecond)
	g := directConnOver(t, node)
	now := time.Now()
	g.resolver.now = func() time.Time { return now }

	_, err := resolve(t, g)
	require.ErrorIs(t, err, ErrNoMethodDescriptor)
	looked := settledStreams(t, streams)
	require.Positive(t, looked)

	_, err = resolveInBackground(t, g)
	require.ErrorIs(t, err, ErrNoMethodDescriptor)
	require.Equal(t, looked, settledStreams(t, streams), "the router's own lookup waits out the hold")

	_, err = resolve(t, g)
	require.ErrorIs(t, err, ErrNoMethodDescriptor)
	again := settledStreams(t, streams)
	perLookup := again - looked
	require.Positive(t, perLookup, "a customer's request asks the node again")

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = resolve(t, g)
		}()
	}
	wg.Wait()
	require.Equal(t, perLookup, settledStreams(t, streams)-again, "eight requests at once share one lookup")
}

// MAG-5134 test 7: a customer's request through a url whose lookup failed and is held is served at
// once with the definition another provider of the chain gave, without asking the node again and
// waiting out another lookup of it. Once the hold lapses the node's own definition comes first
// again, so the request asks the node.
func TestResolver_ACustomersRequestReadsTheChainsDefinitionWhileTheLookupIsHeld(t *testing.T) {
	const lookupTakes = 300 * time.Millisecond // per reflection stream; a failed lookup opens several
	chain := NewChainDescriptors()
	node, streams := startFailingReflectionNode(t, lookupTakes)
	slow := directConnOver(t, node)
	slow.SetChainDescriptors(chain, true)
	now := time.Now()
	slow.resolver.now = func() time.Time { return now }

	_, err := resolve(t, slow)
	require.ErrorIs(t, err, ErrNoMethodDescriptor, "the lookup failed and no provider has given a definition")
	looked := settledStreams(t, streams)
	require.Positive(t, looked)

	sibling := directConnOver(t, startHealthNode(t, true))
	sibling.SetChainDescriptors(chain, true)
	shared, err := resolve(t, sibling)
	require.NoError(t, err)

	for i := 0; i < 3; i++ {
		start := time.Now()
		got, err := resolve(t, slow)
		require.NoError(t, err, "served with the other provider's definition")
		require.Same(t, shared, got)
		require.Less(t, time.Since(start), lookupTakes, "without waiting out a lookup of the node")
	}
	require.Equal(t, looked, settledStreams(t, streams), "the node is not asked while the lookup is held")

	now = now.Add(reflectionSnapshotRetry)
	got, err := resolve(t, slow)
	require.NoError(t, err)
	require.Same(t, shared, got, "the node's lookup fails again, and the other provider's definition serves")
	require.Greater(t, settledStreams(t, streams), looked, "once the hold lapses the node is asked again")
}

// A node that limits reflection and names its wait is asked again by the router's own lookups only
// after that wait, when it is longer than reflectionSnapshotRetry (MAG-5134). The wait is read from
// the reflection stream's trailer, as a relay's is.
func TestResolver_RateLimitedLookupIsHeldOffForTheWaitItNamed(t *testing.T) {
	const named = 2 * time.Minute
	lis := bufconn.Listen(1 << 20)
	streams := &atomic.Int32{}
	srv := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		streams.Add(1)
		stream.SetTrailer(metadata.Pairs("grpc-retry-pushback-ms", strconv.FormatInt(named.Milliseconds(), 10)))
		return status.Error(codes.ResourceExhausted, "reflection quota exhausted")
	}))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	g := directConnOver(t, lis)
	now := time.Now()
	g.resolver.now = func() time.Time { return now }

	_, err := resolveInBackground(t, g)
	require.ErrorIs(t, err, ErrNoMethodDescriptor)
	require.True(t, errors.Is(err, common.StatusCodeError429), "the refusal is typed as a rate limit")
	looked := settledStreams(t, streams)

	now = now.Add(reflectionSnapshotRetry)
	_, _ = resolveInBackground(t, g)
	require.Equal(t, looked, settledStreams(t, streams), "still within the wait the node named")

	now = now.Add(named)
	_, _ = resolveInBackground(t, g)
	require.Greater(t, settledStreams(t, streams), looked, "asked again after the wait")
}

// The failure record starts over once full: a client can name any service, and each failed lookup
// of a name it made up would otherwise stay held forever.
func TestResolver_FailureRecordIsBounded(t *testing.T) {
	r := NewGRPCDescriptorResolver(context.Background(), &common.GrpcConfig{}, "grpc://node", &common.SafeSyncMap[string, *desc.MethodDescriptor]{}, nil)
	failed := errors.New("not found")
	for i := 0; i <= reflectionLookupMisses; i++ {
		r.noteLookupOutcome("svc"+strconv.Itoa(i), failed)
	}
	require.Len(t, r.failed, 1, "the record started over at reflectionLookupMisses")

	r.noteLookupOutcome("svc"+strconv.Itoa(reflectionLookupMisses), nil)
	require.Empty(t, r.failed, "a success clears the service")
}

// The record of failed lookups holds the names requests carry, as the memory of what the node does
// not describe does, and is bounded the same way: a key of at most undescribedNameLimit bytes, a
// copy that does not keep the request's method path alive, and an error that does not carry the
// name whole. A long name is still held off.
func TestResolver_TheFailureRecordHoldsNoLongNameWhole(t *testing.T) {
	node, streams := startCountingHealthNode(t, false)
	g := directConnOver(t, node)
	settledStreams(t, streams)

	ask := func(path string) {
		t.Helper()
		service, method := rpcInterfaceMessages.ParseSymbol(path)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := g.resolver.MethodDescriptor(ctx, service, method)
		require.ErrorIs(t, err, ErrNoMethodDescriptor)
	}
	paths := []string{
		// A short service cut from a long method path.
		"routertest.cut.v1.Query/" + strings.Repeat("m", 1<<20),
	}
	for i := range 8 {
		paths = append(paths, fmt.Sprintf("routertest.long%d.%s.v1.Query/Get", i, strings.Repeat("x", 64<<10)))
	}
	for _, path := range paths {
		ask(path)
	}

	g.resolver.resolveMu.Lock()
	require.Len(t, g.resolver.failed, len(paths), "every name is held off")
	for key, failure := range g.resolver.failed {
		require.LessOrEqual(t, len(key), undescribedNameLimit, "no key is longer than the limit")
		require.LessOrEqual(t, len(failure.err.Error()), 4*undescribedNameLimit, "the held error does not carry the name whole")
		for _, path := range paths {
			require.NotSame(t, unsafe.StringData(path), unsafe.StringData(key), "a key does not keep the request's method path alive")
		}
	}
	g.resolver.resolveMu.Unlock()

	looked := settledStreams(t, streams)
	ask(paths[len(paths)-1])
	require.Equal(t, looked, settledStreams(t, streams), "a long name is held off: no lookup within the window")
}

// A full failure record drops what has lapsed before it starts over, and noting a service it holds
// again does not start it over: a service still held off, such as the one a tracker polls, stays
// held off while a client's made-up names fill the record.
func TestResolver_AFullFailureRecordDropsWhatHasLapsedFirst(t *testing.T) {
	r := NewGRPCDescriptorResolver(context.Background(), &common.GrpcConfig{}, "grpc://node", &common.SafeSyncMap[string, *desc.MethodDescriptor]{}, nil)
	now := time.Now()
	r.now = func() time.Time { return now }
	failed := errors.New("unavailable")
	const polled = "routertest.polled.v1.Query"

	for i := 0; i < reflectionLookupMisses-1; i++ {
		r.noteLookupOutcome("made.up"+strconv.Itoa(i), failed)
	}
	now = now.Add(reflectionSnapshotRetry)
	r.noteLookupOutcome(polled, failed)
	require.Len(t, r.failed, reflectionLookupMisses)

	r.noteLookupOutcome("made.up.again", failed)
	require.Error(t, r.recentFailure(polled), "a service still held off stays held off")
	require.Len(t, r.failed, 2, "what had lapsed was dropped")

	for i := 0; len(r.failed) < reflectionLookupMisses; i++ {
		r.noteLookupOutcome("made.up.live"+strconv.Itoa(i), failed)
	}
	r.noteLookupOutcome(polled, failed)
	require.Len(t, r.failed, reflectionLookupMisses, "noting a service the record holds does not start it over")
}

// A lookup the connection's closing ended is not the node's doing and is not held against it.
func TestResolver_ClosingIsNotHeldAgainstTheService(t *testing.T) {
	r := NewGRPCDescriptorResolver(context.Background(), &common.GrpcConfig{}, "grpc://node", &common.SafeSyncMap[string, *desc.MethodDescriptor]{}, nil)
	r.noteLookupOutcome("svc", ErrGRPCConnectionClosed)
	require.Empty(t, r.failed)
}

// The chain's store is safe under the concurrent publishing and reading its providers do.
func TestChainDescriptors_ConcurrentUse(t *testing.T) {
	chain := NewChainDescriptors()
	g := directConnOver(t, startHealthNode(t, true))
	g.SetChainDescriptors(chain, true)
	methodDescriptor, err := resolve(t, g)
	require.NoError(t, err)
	service := g.GetCachedMethodDescriptor(healthCheckPath).GetService()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() { defer wg.Done(); chain.AddService(g.resolver, service) }()
		go func() {
			defer wg.Done()
			got, ok := chain.Method("grpc.health.v1.Health", "Check")
			if assert.True(t, ok) {
				assert.Equal(t, methodDescriptor.GetFullyQualifiedName(), got.GetFullyQualifiedName())
			}
		}()
	}
	wg.Wait()

	var none *ChainDescriptors
	_, ok := none.Method("grpc.health.v1.Health", "Check")
	require.False(t, ok, "a nil store shares nothing")
	none.AddService(g.resolver, service)
	none.Forget(g.resolver)
}

// A chain's urls share definitions only with the urls that resolve them as they do (MAG-5134): one
// store per descriptor config as it behaves, so a definition a reflecting node gave is never read for
// a url that reads a protoset, nor the other way round. Configs that behave the same share a store:
// reflection spelled out or by default, a path reflection leaves behind, hybrid with no path, and one
// protoset written two ways. A store that gains a method signals the chain once; one that is given a
// method it already defines does not.
func TestChainDescriptorGroups_OneStorePerWayOfResolvingDefinitions(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	groups := NewChainDescriptorGroups()
	reflectionStore := groups.For(common.GrpcConfig{})
	for name, config := range map[string]common.GrpcConfig{
		"reflection spelled out":       {DescriptorSource: common.GrpcDescriptorSourceReflection},
		"a path reflection leaves":     {DescriptorSource: common.GrpcDescriptorSourceReflection, DescriptorSetPath: "/etc/old.protoset"},
		"hybrid with no path":          {DescriptorSource: common.GrpcDescriptorSourceHybrid},
		"a default reflection-timeout": {ReflectionTimeout: 2 * time.Second},
	} {
		require.Same(t, reflectionStore, groups.For(config), name)
	}
	fileStore := groups.For(common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceFile, DescriptorSetPath: filepath.Join(dir, "x.protoset")})
	require.NotSame(t, reflectionStore, fileStore)
	require.Same(t, fileStore, groups.For(common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceFile, DescriptorSetPath: "./x.protoset"}), "one protoset, written two ways")
	require.NotSame(t, fileStore, groups.For(common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceHybrid, DescriptorSetPath: "./x.protoset"}), "hybrid reads the node too")

	healthFile, err := desc.WrapFile(healthpb.File_grpc_health_v1_health_proto)
	require.NoError(t, err)
	service := healthFile.FindService("grpc.health.v1.Health")
	require.NotNil(t, service)
	reflectionStore.AddService("a reflecting node", service)
	_, inReflection := reflectionStore.Method("grpc.health.v1.Health", "Check")
	_, inFile := fileStore.Method("grpc.health.v1.Health", "Check")
	require.True(t, inReflection)
	require.False(t, inFile, "a protoset url never reads what a reflecting node gave")

	select {
	case <-groups.Gained():
	default:
		t.Fatal("a store that gained a method signals the chain")
	}
	reflectionStore.AddService("another reflecting node", service)
	select {
	case <-groups.Gained():
		t.Fatal("a method the store already defines is no gain")
	default:
	}
	fileStore.AddService("a protoset node", service)
	select {
	case <-groups.Gained():
	default:
		t.Fatal("each store's gain signals")
	}

	var none *ChainDescriptorGroups
	require.Nil(t, none.For(common.GrpcConfig{}), "no groups share nothing")
	require.Nil(t, none.Gained())
}

// A node that serves no reflection says nothing about a method, which it may still serve: its
// remembered answer reads so too, as its first answer did, and a JSON request through it is a lookup
// that failed without an answer (MAG-5134). A node whose reflection answered that it lacks the
// service is remembered as having said so.
func TestResolver_ARememberedNoReflectionStillSaysNothingAboutTheMethod(t *testing.T) {
	noReflection := directConnOver(t, startHealthNode(t, false))
	for i := range 2 {
		_, err := resolve(t, noReflection)
		require.True(t, definitelyNotDescribed(err), "lookup %d: %v", i, err)
		require.False(t, NodeSaysNotDescribed(err), "lookup %d says nothing about the method: %v", i, err)
	}

	reflecting := directConnOver(t, startHealthNode(t, true))
	for i := range 2 {
		_, err := reflecting.resolver.MethodDescriptor(context.Background(), "routertest.absent.v1.Query", "Get")
		require.True(t, NodeSaysNotDescribed(err), "lookup %d: the node said it lacks the service: %v", i, err)
	}
}

// MAG-5134 test 7, with Avi's option (c): while a failed lookup is held, a customer's request is
// served from the chain's store at once. The lookup that starts a hold is not: the first request
// through a url whose reflection hangs, and the first after each hold, wait up to one
// reflection-timeout though another provider's definition is in the store, and a request that joins
// that lookup waits out its remainder. That is the documented residual, pinned here.
func TestResolver_Test7_OnlyTheLookupThatStartsAHoldWaits(t *testing.T) {
	const reflectionTimeout = time.Second
	chain := NewChainDescriptors()
	sibling := directConnOver(t, startHealthNode(t, true))
	sibling.SetChainDescriptors(chain, true)
	shared, err := resolve(t, sibling)
	require.NoError(t, err)

	node, _ := startFailingReflectionNode(t, 10*time.Second)
	slow := directConnOver(t, node)
	slow.nodeUrl.GrpcConfig.ReflectionTimeout = reflectionTimeout
	slow.SetChainDescriptors(chain, true)
	now := time.Now()
	slow.resolver.now = func() time.Time { return now }
	type served struct {
		took time.Duration
		got  *desc.MethodDescriptor
		err  error
	}
	request := func() served {
		start := time.Now()
		got, err := resolve(t, slow)
		return served{time.Since(start), got, err}
	}
	took := func(r served) time.Duration {
		t.Helper()
		require.NoError(t, r.err)
		require.Same(t, shared, r.got, "served with the other provider's definition")
		return r.took
	}

	require.GreaterOrEqual(t, took(request()), reflectionTimeout*9/10, "residual: the lookup that starts the hold waits")
	require.Less(t, took(request()), reflectionTimeout/2, "while the lookup is held, at once")

	now = now.Add(reflectionSnapshotRetry)
	first := make(chan served, 1)
	go func() { first <- request() }()
	time.Sleep(reflectionTimeout * 3 / 10)
	joined := took(request())
	require.GreaterOrEqual(t, took(<-first), reflectionTimeout*9/10, "residual: and the first after each hold")
	require.GreaterOrEqual(t, joined, reflectionTimeout/2, "residual: a request that joins it waits out its remainder")
}
