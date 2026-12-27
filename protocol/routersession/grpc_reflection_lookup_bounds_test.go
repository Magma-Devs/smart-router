package routersession

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
)

// What the resolver asks a node's reflection is bounded. A node that answered that it serves no
// reflection is not asked again for one reflection-timeout. A name the node's service list does not
// hold is asked one at a time, each waiting at most one reflection-timeout for its turn. A service the
// node lists, and a name the descriptor set holds, are not held to that.

// reflectionStreams counts the reflection streams a node is asked to open, and the most open at once.
// A stream the router has closed is not open, though the node may still be returning from it: the
// node's transport ends a stream's context as it reads the router's close, before it reads the next
// stream, while the handler that served it returns in its own time.
type reflectionStreams struct {
	total   atomic.Int32
	maxOpen atomic.Int32

	mu   sync.Mutex
	live map[context.Context]struct{}
}

func (s *reflectionStreams) begin(ctx context.Context) (end func()) {
	s.total.Add(1)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.live == nil {
		s.live = map[context.Context]struct{}{}
	}
	s.live[ctx] = struct{}{}
	var open int32
	for stream := range s.live {
		if stream.Err() == nil {
			open++
		}
	}
	if open > s.maxOpen.Load() {
		s.maxOpen.Store(open)
	}
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.live, ctx)
	}
}

// startStreamCountingNode serves the gRPC health service. With reflection, each reflection stream is
// held for delay before it is served; without it, each is answered Unimplemented.
func startStreamCountingNode(t *testing.T, withReflection bool, delay time.Duration) (*grpc.ClientConn, *reflectionStreams) {
	t.Helper()
	streams := &reflectionStreams{}
	isReflection := func(method string) bool { return strings.Contains(method, "ServerReflectionInfo") }
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(
		grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			if !isReflection(info.FullMethod) {
				return handler(srv, ss)
			}
			defer streams.begin(ss.Context())()
			select {
			case <-time.After(delay):
			case <-ss.Context().Done():
				return ss.Context().Err()
			}
			return handler(srv, ss)
		}),
		grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
			if method, _ := grpc.MethodFromServerStream(stream); isReflection(method) {
				defer streams.begin(stream.Context())()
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
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn, streams
}

// healthDescriptorSet writes a descriptor set holding the health service and returns its path.
func healthDescriptorSet(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "health.pb")
	raw, err := proto.Marshal(&descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{
		protodesc.ToFileDescriptorProto(healthpb.File_grpc_health_v1_health_proto),
	}})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, raw, 0o600))
	return path
}

// serviceNames returns n distinct service names under prefix.
func serviceNames(prefix string, n int) []string {
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("routertest.%s%d.v1.Query", prefix, i)
	}
	return names
}

// askEach asks for a method of each service at once and returns each answer's error.
func askEach(g *GRPCDirectRPCConnection, services []string) []error {
	errs := make([]error, len(services))
	var wg sync.WaitGroup
	for i, service := range services {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, errs[i] = g.resolver.MethodDescriptor(ctx, service, "Get")
		}()
	}
	wg.Wait()
	return errs
}

// requireServesNoReflection requires the answer that the node serves no reflection: not described,
// and not the node's answer about the name itself.
func requireServesNoReflection(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	require.True(t, definitelyNotDescribed(err), "%v", err)
	require.False(t, NodeSaysNotDescribed(err), "the node serves no reflection: %v", err)
	require.ErrorIs(t, err, ErrNoMethodDescriptor)
}

func noReflectionModes(t *testing.T) map[string]func(*GRPCDirectRPCConnection) {
	return map[string]func(*GRPCDirectRPCConnection){
		"reflection": func(*GRPCDirectRPCConnection) {},
		"hybrid": func(g *GRPCDirectRPCConnection) {
			g.nodeUrl.GrpcConfig.DescriptorSource = common.GrpcDescriptorSourceHybrid
			g.nodeUrl.GrpcConfig.DescriptorSetPath = healthDescriptorSet(t)
		},
	}
}

// Once the node's reflection answers that it serves none, no name is asked of it for one
// reflection-timeout, whichever name and however many. After that it is asked again.
func TestDescriptorResolver_ANodeThatServesNoReflectionIsNotAskedForOneReflectionTimeout(t *testing.T) {
	for mode, configure := range noReflectionModes(t) {
		t.Run(mode, func(t *testing.T) {
			const memory = 300 * time.Millisecond
			conn, streams := startStreamCountingNode(t, false, 0)
			g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
			configure(g)
			g.nodeUrl.GrpcConfig.ReflectionTimeout = memory

			started := time.Now()
			requireServesNoReflection(t, askEach(g, []string{"routertest.first.v1.Query"})[0])
			first := streams.total.Load()
			require.Positive(t, first)

			for _, err := range askEach(g, serviceNames("together", 10)) {
				requireServesNoReflection(t, err)
			}
			for _, service := range serviceNames("after", 10) {
				requireServesNoReflection(t, askEach(g, []string{service})[0])
			}
			require.Less(t, time.Since(started), memory, "the names above were asked within the memory")
			require.Equal(t, first, streams.total.Load(), "no name is asked of the node within the memory")

			// A descriptor set still answers what it holds ("hybrid").
			if mode == "hybrid" {
				_, err := g.resolver.MethodDescriptor(context.Background(), "grpc.health.v1.Health", "Check")
				require.NoError(t, err)
			}

			time.Sleep(memory + 100*time.Millisecond)
			requireServesNoReflection(t, askEach(g, []string{"routertest.later.v1.Query"})[0])
			require.Greater(t, streams.total.Load(), first, "asked again once the memory lapsed")
		})
	}
}

// A service the node's list named before its reflection answered that it serves none is not asked of
// it either, for one reflection-timeout: the list does not lift that.
func TestDescriptorResolver_AServiceTheNodeListedIsNotAskedWhileItServesNoReflection(t *testing.T) {
	for mode, configure := range noReflectionModes(t) {
		t.Run(mode, func(t *testing.T) {
			conn, streams := startStreamCountingNode(t, false, 0)
			g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
			configure(g)
			g.nodeUrl.GrpcConfig.ReflectionTimeout = 20 * time.Second

			listed := serviceNames("listed", 10)
			g.resolver.noteServiceList(listed)
			requireServesNoReflection(t, askEach(g, []string{"routertest.unlisted.v1.Query"})[0])
			first := streams.total.Load()
			require.Positive(t, first)
			require.True(t, g.resolver.reflectionHeldOff())

			for _, err := range askEach(g, listed) {
				requireServesNoReflection(t, err)
			}
			require.Equal(t, first, streams.total.Load(), "no listed service is asked of the node within the memory")
		})
	}
}

// Names asked at once, before the node has answered: the first lookup asks the node, and the others,
// waiting their turn, learn its answer and do not ask it.
func TestDescriptorResolver_NamesAskedWhileTheNodeAnswersThatItServesNoReflectionAreNotAskedOfIt(t *testing.T) {
	for mode, configure := range noReflectionModes(t) {
		t.Run(mode, func(t *testing.T) {
			// What one lookup costs a node that serves no reflection, on a node of its own.
			conn, one := startStreamCountingNode(t, false, 0)
			g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
			configure(g)
			requireServesNoReflection(t, askEach(g, []string{"routertest.alone.v1.Query"})[0])
			oneLookup := one.total.Load()
			require.Positive(t, oneLookup)

			conn, streams := startStreamCountingNode(t, false, 0)
			g = newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
			configure(g)
			for _, err := range askEach(g, serviceNames("atonce", 20)) {
				requireServesNoReflection(t, err)
			}
			require.Equal(t, oneLookup, streams.total.Load(), "20 names asked at once cost the node what one lookup does")
		})
	}
}

// A lookup that timed out says nothing about whether the node serves reflection: the next name is
// asked of the node.
func TestDescriptorResolver_ATimedOutLookupDoesNotStopTheNextNameBeingAsked(t *testing.T) {
	conn, streams := startStreamCountingNode(t, true, 2*time.Second)
	g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
	g.nodeUrl.GrpcConfig.ReflectionTimeout = 200 * time.Millisecond

	err := askEach(g, []string{"routertest.slow.v1.Query"})[0]
	require.Error(t, err)
	require.False(t, definitelyNotDescribed(err), "a timeout, not an answer: %v", err)
	asked := streams.total.Load()
	require.Positive(t, asked)

	err = askEach(g, []string{"routertest.next.v1.Query"})[0]
	require.Error(t, err)
	require.False(t, definitelyNotDescribed(err), "%v", err)
	require.Greater(t, streams.total.Load(), asked, "the next name is asked of the node")
}

// A node whose reflection does not answer within the reflection-timeout: names its list does not hold
// are asked one at a time, so it carries one such stream however many arrive. A name that does not
// get its turn within one reflection-timeout is not looked up: the request gets no definition from
// this node, and nothing is held against the name.
func TestDescriptorResolver_NamesTheNodeDoesNotListAreAskedOneAtATime(t *testing.T) {
	for mode, configure := range map[string]func(*GRPCDirectRPCConnection){
		"reflection": func(*GRPCDirectRPCConnection) {},
		"hybrid": func(g *GRPCDirectRPCConnection) {
			g.nodeUrl.GrpcConfig.DescriptorSource = common.GrpcDescriptorSourceHybrid
			g.nodeUrl.GrpcConfig.DescriptorSetPath = healthDescriptorSet(t)
		},
	} {
		t.Run(mode, func(t *testing.T) {
			conn, streams := startStreamCountingNode(t, true, 5*time.Second)
			g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
			configure(g)
			g.nodeUrl.GrpcConfig.ReflectionTimeout = 300 * time.Millisecond

			// A first lookup times out, and with it a read of the node's list: on the lookup's session
			// in "reflection" mode, and on a session of its own in "hybrid" mode, where the list only
			// names the services that need not wait.
			require.Error(t, askEach(g, []string{"routertest.opening.v1.Query"})[0])

			// Then three waves of distinct names, 100ms apart.
			var (
				wg   sync.WaitGroup
				mu   sync.Mutex
				errs = map[string]error{}
			)
			for wave := range 3 {
				names := serviceNames(fmt.Sprintf("wave%d_", wave), 10)
				wg.Add(1)
				go func() {
					defer wg.Done()
					answers := askEach(g, names)
					mu.Lock()
					defer mu.Unlock()
					for i, name := range names {
						errs[name] = answers[i]
					}
				}()
				time.Sleep(100 * time.Millisecond)
			}
			wg.Wait()
			require.Equal(t, int32(1), streams.maxOpen.Load(), "one reflection stream open at a time")
			require.Zero(t, g.resolver.queued.Load(), "every lookup has left the queue")

			notMade := 0
			for name, err := range errs {
				require.Error(t, err, name)
				require.False(t, definitelyNotDescribed(err), "%s: no answer about the name: %v", name, err)
				require.ErrorIs(t, err, ErrNoMethodDescriptor, name)
				if errors.Is(err, errLookupNotMade) {
					notMade++
					require.NoError(t, g.resolver.recentFailure(name), "%s: a lookup not made is not held against the name", name)
				}
			}
			require.Positive(t, notMade, "names that did not get their turn were not looked up")
		})
	}
}

// A service the node's list holds is looked up at once, even while another lookup has the node's
// reflection; a name the list does not hold waits its turn, and is not looked up when it does not come
// within one reflection-timeout.
func TestDescriptorResolver_AServiceTheNodeListsIsNotHeldBehindAnotherLookup(t *testing.T) {
	const memory = 300 * time.Millisecond
	s := startSlowReflectionServer(t, 0)
	g := newGRPCConnOverServer(t, s)
	g.nodeUrl.GrpcConfig.ReflectionTimeout = memory
	// The node's list, as the warm-up sweep's read records it.
	g.resolver.noteServiceList([]string{"grpc.health.v1.Health"})

	// Another lookup has the node's reflection.
	g.resolver.place <- struct{}{}
	defer func() { <-g.resolver.place }()

	started := time.Now()
	md, err := g.resolver.MethodDescriptor(context.Background(), "grpc.health.v1.Health", "Check")
	require.NoError(t, err)
	require.NotNil(t, md)
	require.Less(t, time.Since(started), memory, "not held behind the other lookup")

	started = time.Now()
	_, err = g.resolver.MethodDescriptor(context.Background(), "routertest.unlisted.v1.Query", "Get")
	require.ErrorIs(t, err, errLookupNotMade)
	require.ErrorIs(t, err, ErrNoMethodDescriptor)
	require.False(t, definitelyNotDescribed(err), "no answer about the name: %v", err)
	require.GreaterOrEqual(t, time.Since(started), memory, "it waited one reflection-timeout for its turn")
}

// A name a hybrid url's descriptor set holds is answered from the set, with no node asked, even while
// another lookup has the node's reflection.
func TestDescriptorResolver_ADescriptorSetAnswersWithoutWaitingForTheNode(t *testing.T) {
	conn, streams := startStreamCountingNode(t, true, 0)
	g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
	g.nodeUrl.GrpcConfig.DescriptorSource = common.GrpcDescriptorSourceHybrid
	g.nodeUrl.GrpcConfig.DescriptorSetPath = healthDescriptorSet(t)
	g.nodeUrl.GrpcConfig.ReflectionTimeout = 300 * time.Millisecond

	g.resolver.place <- struct{}{}
	defer func() { <-g.resolver.place }()

	started := time.Now()
	md, err := g.resolver.MethodDescriptor(context.Background(), "grpc.health.v1.Health", "Check")
	require.NoError(t, err)
	require.NotNil(t, md)
	require.Less(t, time.Since(started), 300*time.Millisecond)
	require.Zero(t, streams.total.Load(), "the node was not asked")
}

// The node's reflection answering again ends what the resolver remembers of it serving none: its
// service list read, or its answer that it does not describe a name.
func TestDescriptorResolver_TheNodesReflectionAnsweringEndsTheMemoryThatItServesNone(t *testing.T) {
	g := newGRPCConnOverServer(t, startSlowReflectionServer(t, 0))
	g.nodeUrl.GrpcConfig.ReflectionTimeout = 20 * time.Second

	g.resolver.noteNodeServesNoReflection()
	require.True(t, g.resolver.reflectionHeldOff())
	g.resolver.noteServiceList([]string{"grpc.health.v1.Health"})
	require.False(t, g.resolver.reflectionHeldOff(), "the list read ends it")

	g.resolver.noteNodeServesNoReflection()
	require.True(t, g.resolver.reflectionHeldOff())
	g.resolver.noteReflectionServed(true)
	require.False(t, g.resolver.reflectionHeldOff(), "the node's answer about a name ends it")
}

// A lookup that was asking the node when the memory that it serves no reflection began, and that the
// node answers that it does not describe the name, ends that memory.
func TestDescriptorResolver_ALookupTheNodeAnswersEndsTheMemoryThatItServesNone(t *testing.T) {
	conn, streams := startStreamCountingNode(t, true, time.Second)
	g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
	g.nodeUrl.GrpcConfig.ReflectionTimeout = 5 * time.Second
	g.resolver.noteServiceList([]string{"grpc.health.v1.Health"})

	answered := make(chan error, 1)
	go func() { answered <- askEach(g, []string{"routertest.absent.v1.Query"})[0] }()
	require.Eventually(t, func() bool { return streams.total.Load() > 0 }, 5*time.Second, time.Millisecond, "the lookup asks the node")
	g.resolver.noteNodeServesNoReflection()
	require.True(t, g.resolver.reflectionHeldOff())

	err := <-answered
	require.True(t, NodeSaysNotDescribed(err), "the node's answer about the name: %v", err)
	require.False(t, g.resolver.reflectionHeldOff(), "the node's answer about a name ends it")
}

// The warm-up sweep's read of the node's list is the first thing a connection asks its node. A node
// that answers it serves no reflection is then not asked for any name for one reflection-timeout.
func TestDescriptorWarmup_ANodeThatServesNoReflectionIsNotAskedForNamesAfterIt(t *testing.T) {
	conn, streams := startStreamCountingNode(t, false, 0)
	g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
	g.nodeUrl.GrpcConfig.ReflectionTimeout = 20 * time.Second

	<-g.startDescriptorWarmup()
	swept := streams.total.Load()
	require.Positive(t, swept)
	require.True(t, g.resolver.reflectionHeldOff())

	for _, err := range askEach(g, serviceNames("aftersweep", 10)) {
		requireServesNoReflection(t, err)
	}
	require.Equal(t, swept, streams.total.Load(), "no name is asked of the node after the sweep's answer")
}

// takeSnapshot returns the reflection snapshot of g's node once it is taken.
func takeSnapshot(t *testing.T, g *GRPCDirectRPCConnection) *GRPCReflectionSnapshot {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	snapshot, err := g.AwaitReflectionSnapshot(ctx)
	require.NoError(t, err)
	return snapshot
}

// lookUpEach looks each name up through the snapshot at once and returns each answer's error.
func lookUpEach(snapshot *GRPCReflectionSnapshot, names []string) []error {
	errs := make([]error, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, errs[i] = snapshot.LookupDescriptor(ctx, protoreflect.FullName(name))
		}()
	}
	wg.Wait()
	return errs
}

// The router's own reflection answers: requests for one name the snapshot lacks, made while its lookup
// runs, share that lookup.
func TestReflectionSnapshot_LookupsOfOneNameShareOneLookup(t *testing.T) {
	conn, streams := startStreamCountingNode(t, true, 100*time.Millisecond)
	g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
	snapshot := takeSnapshot(t, g)
	time.Sleep(150 * time.Millisecond)
	before := streams.total.Load()

	names := make([]string, 20)
	for i := range names {
		names[i] = "routertest.shared.v1.Message"
	}
	for _, err := range lookUpEach(snapshot, names) {
		require.Error(t, err)
	}
	require.Equal(t, int32(1), streams.total.Load()-before, "20 requests for one name, one lookup")
}

// The router's own reflection answers: distinct names the snapshot lacks are asked of the node one at
// a time.
func TestReflectionSnapshot_DistinctNamesAreAskedOneAtATime(t *testing.T) {
	conn, streams := startStreamCountingNode(t, true, 20*time.Millisecond)
	g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
	snapshot := takeSnapshot(t, g)
	time.Sleep(100 * time.Millisecond)
	streams.maxOpen.Store(0)

	names := make([]string, 20)
	for i := range names {
		names[i] = fmt.Sprintf("routertest.distinct%d.v1.Message", i)
	}
	for _, err := range lookUpEach(snapshot, names) {
		require.Error(t, err)
	}
	require.Equal(t, int32(1), streams.maxOpen.Load(), "one reflection stream open at a time")
}

// A lookup the resolver did not make says nothing about the name, so the snapshot does not record it as
// missed: the name is asked of the node once its turn comes.
func TestReflectionSnapshot_ALookupNotMadeIsNotRecordedAsMissed(t *testing.T) {
	conn, streams := startStreamCountingNode(t, true, 0)
	g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
	snapshot := takeSnapshot(t, g)
	g.nodeUrl.GrpcConfig.ReflectionTimeout = 200 * time.Millisecond
	time.Sleep(100 * time.Millisecond)

	g.resolver.place <- struct{}{}
	err := lookUpEach(snapshot, []string{"routertest.waiting.v1.Message"})[0]
	<-g.resolver.place
	require.ErrorIs(t, err, errLookupNotMade)
	before := streams.total.Load()

	require.Error(t, lookUpEach(snapshot, []string{"routertest.waiting.v1.Message"})[0])
	require.Equal(t, before+1, streams.total.Load(), "asked of the node once its turn came")
}

// The snapshot's record of names a lookup did not add is keyed as the resolver's record of undescribed
// services is, and a name past the key limit is still answered from the record.
func TestReflectionSnapshot_TheRecordOfMissedNamesUsesTheResolversKeys(t *testing.T) {
	conn, streams := startStreamCountingNode(t, true, 0)
	g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
	snapshot := takeSnapshot(t, g)
	time.Sleep(100 * time.Millisecond)

	name := "routertest.v1." + strings.Repeat("a", undescribedNameLimit)
	require.Error(t, lookUpEach(snapshot, []string{name})[0])
	asked := streams.total.Load()
	require.Error(t, lookUpEach(snapshot, []string{name})[0])
	require.Equal(t, asked, streams.total.Load(), "answered from the record")

	snapshot.mu.RLock()
	defer snapshot.mu.RUnlock()
	require.NotEmpty(t, snapshot.missed)
	for key := range snapshot.missed {
		require.LessOrEqual(t, len(key), undescribedNameLimit, "no key is longer than the limit")
	}
}
