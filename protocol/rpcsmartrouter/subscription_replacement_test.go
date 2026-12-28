package rpcsmartrouter

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// The tests below hold a replacement opened in the background (replaceInBackground, MAG-5405) to
// the error rulebook's test for it: no client gets less than main gives it. A replacement is the
// router's own request, so it gives no score sample (R-Q, "The router's own requests"), and a url
// that failed one is sent the next only on the probe backoff (830-18). It takes no place of a global
// limit that refuses clients (830-16). A client that waited on one that failed does not try its
// urls again (830-15).

// movableClock is a clock a test moves.
type movableClock struct {
	mu  sync.Mutex
	now time.Time
}

func newMovableClock() *movableClock { return &movableClock{now: time.Unix(1_800_000_000, 0)} }

func (c *movableClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *movableClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// withReplacementClock makes the registry that holds a url off for replacements (replacementHoldoff)
// read a clock the test moves, with no jitter, so a url is held off 30 s after its first failure, 60
// s after its second, and so on. Called before the manager's first subscribe.
func withReplacementClock(se *subscriptionEndpoints) *movableClock {
	clock := newMovableClock()
	se.replacementHoldoff = holdoff.NewRegistryWithClock(clock.Now)
	return clock
}

// pastHoldoff is just past the replacement hold-off of a url that failed strikes times in a row.
func pastHoldoff(strikes int) time.Duration {
	return holdoff.InitialHoldoff<<(strikes-1) + time.Second
}

// awaitWSReplacementOn waits until the subscription a client arriving now joins is open on url.
func awaitWSReplacementOn(t *testing.T, manager *DirectWSSubscriptionManager, url string) {
	t.Helper()
	require.Eventually(t, func() bool {
		manager.lock.RLock()
		defer manager.lock.RUnlock()
		for _, sub := range manager.joinableSubscriptions {
			if upstreamURLOf(sub) == url {
				return true
			}
		}
		return false
	}, 5*time.Second, 10*time.Millisecond, "no replacement was opened on the node in rotation")
}

// --- 830-16: reject mode ------------------------------------------------------

// TestWSJoin_InRejectModeNoReplacementOpens: with the global subscription limit set to reject, a
// replacement and the displaced subscription would hold two places of it for one feed, and a client
// that would only join is refused where main serves it. So no replacement opens in reject mode. The
// arriving client is served at once by the displaced subscription, the feed holds one place, and a
// further client is served too, as on main. Nothing sets reject mode outside tests today.
func TestWSJoin_InRejectModeNoReplacementOpens(t *testing.T) {
	h := newDisplacementHarness(t)
	h.manager.config.MaxTotalSubscriptions = 2
	h.manager.config.TotalLimitEnforcement = string(EnforcementModeReject)

	first := h.subscribe("ws-first")
	t.Cleanup(first.disconnect)
	h.takeOutOfRotation(h.first)

	second := h.subscribe("ws-second")
	t.Cleanup(second.disconnect)
	require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(second.clientKey), "served at once by the displaced subscription")
	require.Never(t, func() bool { return h.second.acceptedDials.Load() > 0 }, 300*time.Millisecond, 10*time.Millisecond,
		"a replacement was opened in reject mode")
	require.Equal(t, int64(1), h.manager.totalSubscriptions.Load(), "the feed holds one place of the global limit")

	third := h.subscribe("ws-third")
	t.Cleanup(third.disconnect)
	require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(third.clientKey), "a further client is served, as on main")
}

// TestGRPCJoin_InRejectModeNoReplacementOpens is the gRPC half. There the limit already let a
// client join, but a replacement still held a place of it, so a new request's stream, which main
// opens, was refused once the replacement was up.
func TestGRPCJoin_InRejectModeNoReplacementOpens(t *testing.T) {
	firstNode, secondNode := startFakeStreamingUpstream(t), startFakeStreamingUpstream(t)
	cfg := DefaultGRPCStreamingConfig()
	cfg.MaxTotalSubscriptions = 2
	cfg.TotalLimitEnforcement = string(EnforcementModeReject)
	endpoints := []*common.NodeUrl{
		{Url: "grpc://" + firstNode.addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
		{Url: "grpc://" + secondNode.addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
	}
	manager := NewDirectGRPCSubscriptionManager(nil, "SUI", spectypes.APIInterfaceGrpc, endpoints, nil, nil, cfg)
	defer manager.Stop()
	for _, endpoint := range endpoints {
		pool, err := manager.getOrCreatePool(endpoint)
		require.NoError(t, err)
		pool.descriptors.cache.Store("grpc.reflection.v1.ServerReflection.ServerReflectionInfo", streamingMethodDescriptor(t))
	}
	ctx := context.Background()
	message := newGrpcSubscriptionMessage(t)

	_, _, err := manager.StartSubscription(ctx, message, "dapp", "1.1.1.1", "stream-first", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, firstNode)
	ranks := map[string]int{endpoints[0].Url: 2}
	manager.SetURLLendRank(func(url string) int { return ranks[url] })

	_, _, err = manager.StartSubscription(ctx, message, "dapp", "2.2.2.2", "stream-joiner", nil)
	require.NoError(t, err)
	require.Equal(t, endpoints[0].Url, grpcEndpointOfClient(manager, manager.ClientKey("dapp", "2.2.2.2", "stream-joiner")),
		"served at once by the displaced stream")
	select {
	case <-secondNode.streamsOpen:
		t.Fatal("a replacement was opened in reject mode")
	case <-time.After(300 * time.Millisecond):
	}
	require.Equal(t, int64(1), manager.totalSubscriptions.Load(), "the request holds one place of the global limit")

	// Another request, with no live stream: its stream opens on the url in rotation, as on main.
	other := newGrpcSubscriptionMessageWithRequest(t, []byte(`{"unreadField":1}`))
	_, _, err = manager.StartSubscription(ctx, other, "dapp", "3.3.3.3", "stream-other", nil)
	require.NoError(t, err, "a new request's stream was refused for a place the router took itself")
	requireUpstreamStreamOpened(t, secondNode)
}

// --- 830-18: the probe backoff, and no score sample ------------------------------

// TestWSJoin_AFailedReplacementHoldsItsUrlOffForReplacements: the url in rotation refuses every
// connection, and clients keep arriving for a feed whose live subscription is displaced. Each is
// served at once by it, as on main. The first replacement fails, and no replacement goes to that url
// again until the probe backoff ends: 30 s, doubling while it keeps failing. Before, each client
// arriving after an attempt ended started another, an attempt per client where main sent none. Once
// the url answers a replacement, its strikes are cleared.
func TestWSJoin_AFailedReplacementHoldsItsUrlOffForReplacements(t *testing.T) {
	h := newDisplacementHarness(t)
	clock := withReplacementClock(&h.manager.subscriptionEndpoints)

	first := h.subscribe("ws-first")
	t.Cleanup(first.disconnect)
	h.takeOutOfRotation(h.first)
	h.second.setRefusing(true)

	joinInTurn := func(n int, name string) {
		t.Helper()
		for i := range n {
			joiner := h.subscribe(fmt.Sprintf("%s-%d", name, i))
			t.Cleanup(joiner.disconnect)
			require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(joiner.clientKey), "%s %d is served at once by the displaced subscription", name, i)
			require.Eventually(t, func() bool { return wsNoOpenInFlight(h.manager) }, 5*time.Second, 5*time.Millisecond)
		}
	}

	joinInTurn(8, "ws-held")
	require.Equal(t, int32(1), h.second.refusedDials.Load(), "one attempt, then the url is held off for replacements")

	clock.advance(pastHoldoff(1))
	joinInTurn(1, "ws-after-30s")
	require.Equal(t, int32(2), h.second.refusedDials.Load(), "once the hold-off ended, the next client's replacement tried again")

	clock.advance(pastHoldoff(1))
	joinInTurn(3, "ws-within-60s")
	require.Equal(t, int32(2), h.second.refusedDials.Load(), "the second failure held the url off for 60 s")

	clock.advance(pastHoldoff(1))
	joinInTurn(1, "ws-after-60s")
	require.Equal(t, int32(3), h.second.refusedDials.Load())

	// The node recovers. Past the hold-off, the next client's replacement opens there, and the
	// node's answer clears the url's strikes: a later failure is held off 30 s again, not 240 s.
	h.second.setRefusing(false)
	clock.advance(pastHoldoff(3))
	recovered := h.subscribe("ws-recovered")
	t.Cleanup(recovered.disconnect)
	h.awaitReplacementOn(h.second)
	require.Equal(t, holdoff.InitialHoldoff, h.manager.replacementHoldoffs().RecordRateLimit(h.second.URL(), h.second.URL(), 0),
		"the replacement's answer left the url's strikes standing")
}

// TestGRPCJoin_AFailedReplacementHoldsItsUrlOffForReplacements is the gRPC half: the url in rotation
// never speaks HTTP/2, and it is dialed once for the clients arriving in turn until the hold-off
// ends.
func TestGRPCJoin_AFailedReplacementHoldsItsUrlOffForReplacements(t *testing.T) {
	nodeA := startFakeStreamingUpstream(t)
	hang, dials := hangingListener(t)
	cfg := DefaultGRPCStreamingConfig()
	cfg.ConnectionTimeout = 200 * time.Millisecond
	endpoints := []*common.NodeUrl{
		{Url: "grpc://" + nodeA.addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
		{Url: "grpc://" + hang, GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
	}
	manager := NewDirectGRPCSubscriptionManager(nil, "SUI", spectypes.APIInterfaceGrpc, endpoints, nil, nil, cfg)
	defer manager.Stop()
	clock := withReplacementClock(&manager.subscriptionEndpoints)
	pool, err := manager.getOrCreatePool(endpoints[0])
	require.NoError(t, err)
	pool.descriptors.cache.Store("grpc.reflection.v1.ServerReflection.ServerReflectionInfo", streamingMethodDescriptor(t))

	message := newGrpcSubscriptionMessage(t)
	_, _, err = manager.StartSubscription(context.Background(), message, "dapp", "1.1.1.1", "stream-first", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, nodeA)
	ranks := map[string]int{endpoints[0].Url: 2}
	manager.SetURLLendRank(func(url string) int { return ranks[url] })

	joinInTurn := func(n int, name string) {
		t.Helper()
		for i := range n {
			uid := fmt.Sprintf("%s-%d", name, i)
			_, _, err := manager.StartSubscription(context.Background(), message, "dapp", "2.2.2.2", uid, nil)
			require.NoError(t, err, "%s %d", name, i)
			require.Equal(t, endpoints[0].Url, grpcEndpointOfClient(manager, manager.ClientKey("dapp", "2.2.2.2", uid)),
				"%s %d is served at once by the displaced stream", name, i)
			require.Eventually(t, func() bool { return grpcNoOpenInFlight(manager) }, 5*time.Second, 5*time.Millisecond)
		}
	}

	joinInTurn(5, "stream-held")
	require.Equal(t, int32(1), dials.Load(), "one attempt, then the url is held off for replacements")

	clock.advance(pastHoldoff(1))
	joinInTurn(1, "stream-after-30s")
	require.Equal(t, int32(2), dials.Load(), "once the hold-off ended, the next client's replacement tried again")
}

// sampleCountingOptimizer chooses nothing, so selection falls back to first-available, and counts
// the score samples each url is given.
type sampleCountingOptimizer struct {
	lock      sync.Mutex
	successes map[string]int
	failures  map[string]int
}

func newSampleCountingOptimizer() *sampleCountingOptimizer {
	return &sampleCountingOptimizer{successes: map[string]int{}, failures: map[string]int{}}
}

func (o *sampleCountingOptimizer) ChooseUpstream(context.Context, []string, map[string]struct{}, uint64, int64) []string {
	return nil
}

func (o *sampleCountingOptimizer) AppendRelayData(url string, _ time.Duration, _, _ uint64) {
	o.lock.Lock()
	defer o.lock.Unlock()
	o.successes[url]++
}

func (o *sampleCountingOptimizer) AppendRelayFailure(url string) {
	o.lock.Lock()
	defer o.lock.Unlock()
	o.failures[url]++
}

func (o *sampleCountingOptimizer) samples(url string) (successes, failures int) {
	o.lock.Lock()
	defer o.lock.Unlock()
	return o.successes[url], o.failures[url]
}

// TestWSJoin_AReplacementGivesNoScoreSample: a replacement is a request no client sent, and the
// error rulebook's own requests give no score sample (R-Q). Its failed attempt and its success leave
// the url's score alone. A client's own attempt is scored as before.
func TestWSJoin_AReplacementGivesNoScoreSample(t *testing.T) {
	nodeA := newMockSubscriptionServer()
	nodeA.messageInterval = 20 * time.Millisecond
	t.Cleanup(nodeA.Close)
	nodeB := newMockSubscriptionServer()
	nodeB.messageInterval = 20 * time.Millisecond
	nodeB.subscriptionID = "0x" + strings.Repeat("b", 32)
	t.Cleanup(nodeB.Close)
	nodeB.setRefusing(true)
	optimizer := newSampleCountingOptimizer()
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "ETH", "jsonrpc",
		[]*common.NodeUrl{{Url: nodeA.URL()}, {Url: nodeB.URL()}}, nil, optimizer, nil)
	t.Cleanup(manager.Close)
	clock := withReplacementClock(&manager.subscriptionEndpoints)
	ranks := &atomic.Pointer[map[string]int]{}
	ranks.Store(&map[string]int{})
	manager.SetURLLendRank(func(url string) int { return (*ranks.Load())[url] })

	first := lastChanceSubscribe(context.Background(), manager, "first")
	require.NoError(t, first.err)
	require.Equal(t, nodeA.URL(), first.servedFrom)
	ranks.Store(&map[string]int{nodeA.URL(): 2})

	joiner := lastChanceSubscribe(context.Background(), manager, "joiner")
	require.NoError(t, joiner.err)
	require.Equal(t, nodeA.URL(), joiner.servedFrom)
	require.Eventually(t, func() bool { return nodeB.refusedDials.Load() == 1 && wsNoOpenInFlight(manager) },
		5*time.Second, 5*time.Millisecond, "the replacement was never tried on the url in rotation")
	_, failures := optimizer.samples(nodeB.URL())
	require.Zero(t, failures, "the replacement's failed attempt was scored against the url")

	// A client's own attempt is scored, as before: a feed with no live subscription walks past the
	// refusing url, which is charged, to the node out of rotation.
	own := lastChanceSubscribeTo(context.Background(), manager, "own", []any{"logs"})
	require.NoError(t, own.err)
	require.Equal(t, nodeA.URL(), own.servedFrom)
	_, failures = optimizer.samples(nodeB.URL())
	require.Equal(t, 1, failures, "a client's own failed attempt is scored")

	// The url recovers, and past the hold-off the next replacement opens there: its answer is no
	// sample either.
	nodeB.setRefusing(false)
	clock.advance(pastHoldoff(1))
	again := lastChanceSubscribe(context.Background(), manager, "again")
	require.NoError(t, again.err)
	awaitWSReplacementOn(t, manager, nodeB.URL())
	successes, _ := optimizer.samples(nodeB.URL())
	require.Zero(t, successes, "the replacement's answer was scored for the url")
}

// --- 830-15: a client that waited on a replacement that failed ---------------------

// TestWSJoin_AClientThatWaitedOnAFailedReplacementGoesOnPastItsUrl: the displaced subscription's
// clients leave while its replacement is still trying the url in rotation, which hangs its dial, and
// a new client arrives. With no live subscription to join, it waits on the replacement as on another
// client's open. The replacement fails, and its failed attempt counts as the client's own: the
// client's walk goes on past that url, here to the node out of rotation, rather than dial it again.
// Before, the client waited a second budget there: two, where main, with no replacement, made it
// wait one.
func TestWSJoin_AClientThatWaitedOnAFailedReplacementGoesOnPastItsUrl(t *testing.T) {
	nodeA := newMockSubscriptionServer()
	nodeA.messageInterval = 20 * time.Millisecond
	t.Cleanup(nodeA.Close)
	hangAddr, dials := hangingListener(t)
	hang := "ws://" + hangAddr
	manager, ranks := lastChanceWSManager(t, nodeA.URL(), hang)
	const budget = 800 * time.Millisecond
	manager.GetOrCreatePool(&common.NodeUrl{Url: hang}).dialTimeout = budget

	first := lastChanceSubscribe(context.Background(), manager, "first")
	require.NoError(t, first.err)
	require.Equal(t, nodeA.URL(), first.servedFrom)
	ranks.Store(&map[string]int{nodeA.URL(): 2})
	joiner := lastChanceSubscribe(context.Background(), manager, "joiner")
	require.NoError(t, joiner.err)
	require.Equal(t, nodeA.URL(), joiner.servedFrom)
	require.Eventually(t, func() bool { return dials.Load() == 1 }, 5*time.Second, 5*time.Millisecond,
		"the replacement never dialed the url in rotation")

	for _, uid := range []string{"first", "joiner"} {
		require.NoError(t, manager.UnsubscribeAll(context.Background(), "dapp", "10.0.0.1", uid, nil))
	}
	require.Eventually(t, func() bool {
		manager.lock.RLock()
		defer manager.lock.RUnlock()
		return len(manager.activeSubscriptions) == 0
	}, 5*time.Second, 5*time.Millisecond, "the displaced subscription was never released by its clients")
	require.False(t, wsNoOpenInFlight(manager), "premise: the replacement is still trying the url in rotation")

	late := lastChanceSubscribe(context.Background(), manager, "late")
	require.NoError(t, late.err)
	require.Equal(t, nodeA.URL(), late.servedFrom, "the client's walk went on past the url the replacement failed on")
	require.Equal(t, int32(1), dials.Load(), "the url in rotation was dialed again, by the client")
	require.Less(t, late.latency, budget+budget/2, "the client waited a second budget at the url the replacement failed on")
}

// TestGRPCJoin_AClientThatWaitedOnAFailedReplacementGoesOnPastItsUrl is the gRPC half: the url in
// rotation never speaks HTTP/2, the displaced stream's clients leave while the replacement dials it,
// and a new client, waiting on the replacement, goes on past that url when it fails.
func TestGRPCJoin_AClientThatWaitedOnAFailedReplacementGoesOnPastItsUrl(t *testing.T) {
	nodeA := startFakeStreamingUpstream(t)
	hang, dials := hangingListener(t)
	cfg := DefaultGRPCStreamingConfig()
	const budget = 800 * time.Millisecond
	cfg.ConnectionTimeout = budget
	endpoints := []*common.NodeUrl{
		{Url: "grpc://" + nodeA.addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
		{Url: "grpc://" + hang, GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
	}
	manager := NewDirectGRPCSubscriptionManager(nil, "SUI", spectypes.APIInterfaceGrpc, endpoints, nil, nil, cfg)
	defer manager.Stop()
	pool, err := manager.getOrCreatePool(endpoints[0])
	require.NoError(t, err)
	pool.descriptors.cache.Store("grpc.reflection.v1.ServerReflection.ServerReflectionInfo", streamingMethodDescriptor(t))
	ctx := context.Background()
	message := newGrpcSubscriptionMessage(t)

	_, _, err = manager.StartSubscription(ctx, message, "dapp", "1.1.1.1", "stream-first", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, nodeA)
	ranks := map[string]int{endpoints[0].Url: 2}
	manager.SetURLLendRank(func(url string) int { return ranks[url] })
	_, _, err = manager.StartSubscription(ctx, message, "dapp", "2.2.2.2", "stream-joiner", nil)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return dials.Load() == 1 }, 5*time.Second, 5*time.Millisecond,
		"the replacement never dialed the url in rotation")

	require.NoError(t, manager.UnsubscribeAll(ctx, manager.ClientKey("dapp", "1.1.1.1", "stream-first")))
	require.NoError(t, manager.UnsubscribeAll(ctx, manager.ClientKey("dapp", "2.2.2.2", "stream-joiner")))
	require.Eventually(t, func() bool {
		manager.lock.RLock()
		defer manager.lock.RUnlock()
		return len(manager.activeSubscriptions) == 0
	}, 5*time.Second, 5*time.Millisecond, "the displaced stream was never released by its clients")
	require.False(t, grpcNoOpenInFlight(manager), "premise: the replacement is still dialing the url in rotation")

	start := time.Now()
	_, _, err = manager.StartSubscription(ctx, message, "dapp", "3.3.3.3", "stream-late", nil)
	latency := time.Since(start)
	require.NoError(t, err)
	require.Equal(t, endpoints[0].Url, grpcEndpointOfClient(manager, manager.ClientKey("dapp", "3.3.3.3", "stream-late")),
		"the client's walk went on past the url the replacement failed on")
	require.Equal(t, int32(1), dials.Load(), "the url in rotation was dialed again, by the client")
	require.Less(t, latency, budget+budget/2, "the client waited a second budget at the url the replacement failed on")
}

// TestSelectPastWalk_TheClientKeepsTheAttemptMainGivesIt (830-20): a client that waited on a
// replacement whose walk opened nothing goes on from where that walk ended, and once the retries
// are spent it still makes the one attempt main would have given it, on its own first choice, when
// the replacement never tried that url. The replacement's walk has no affinity, so a client sticky
// to another url in rotation would otherwise get the replacement's error where main opens its
// subscription there. With no affinity, its first choice is the url the replacement failed on, and
// the replacement's attempt was that attempt.
func TestSelectPastWalk_TheClientKeepsTheAttemptMainGivesIt(t *testing.T) {
	refused := errors.New("connection refused")
	everyNodeRefuses := fmt.Errorf("the request: %w", chainlib.ErrSubscriptionRequestNotValidJSON)
	scenarios := []struct {
		name       string
		retryLimit int
		sticky     string
		lastErr    error
		want       string // "" when the client gets the replacement's error
		wantUsed   int
	}{
		{name: "limit 0, sticky to a url the replacement never tried", retryLimit: 0, sticky: "ws://primary-2", want: "ws://primary-2"},
		{name: "limit 0, no affinity: its first choice is the url the replacement failed on", retryLimit: 0},
		{name: "limit 0, a failure every endpoint would repeat", retryLimit: 0, sticky: "ws://primary-2", lastErr: everyNodeRefuses},
		{name: "limit 3, sticky elsewhere: the walk goes on, the replacement's attempt spent", retryLimit: 3, sticky: "ws://primary-2", want: "ws://primary-2", wantUsed: 1},
		{name: "limit 3, no affinity: the walk goes on past the failed url", retryLimit: 3, want: "ws://primary-2", wantUsed: 1},
	}
	for _, scenario := range scenarios {
		t.Run(scenario.name, func(t *testing.T) {
			withFreshRelayHoldoff(t)
			se := newSubscriptionEndpoints("DirectWS", "exhausted", "ETH",
				[]*common.NodeUrl{{Url: "ws://primary-1"}, {Url: "ws://primary-2"}}, nil, nil)
			se.SetURLLendRank(func(string) int { return inRotationRank })
			se.relayRetryLimit = func() int { return scenario.retryLimit }
			if scenario.sticky != "" {
				se.stickyStore.Set("client", &routersession.StickySession{Provider: scenario.sticky})
			}
			lastErr := scenario.lastErr
			if lastErr == nil {
				lastErr = refused
			}
			missed := &missedWalk{}
			missed.failed("ws://primary-1", lastErr)

			next, walk, err := se.selectPastWalk(context.Background(), "client", "", missed)
			if scenario.want == "" {
				require.ErrorIs(t, err, lastErr, "the client gets the replacement's error")
				require.Nil(t, next)
				return
			}
			require.NoError(t, err)
			require.Equal(t, scenario.want, next.Url)
			require.Contains(t, walk.tried, "ws://primary-1", "the url the replacement failed on stays out of the client's walk")
			require.Equal(t, scenario.wantUsed, walk.used)
		})
	}
}

// --- MAG-6553: the relay record of a client that took a replacement's walk over ---------

// TestWSJoin_AClientThatTookAFailedReplacementsWalkOverRecordsItsAttempt: a client that waited on a
// replacement whose walk opened nothing goes on from where that walk ended, its failed attempts
// counted as the client's own. Its relay record holds them as its own walk's: the last one that was
// sent, until an attempt of its own replaces it, and the count of tries. Before, the record held
// nothing of them: a client whose walk ended on the replacement's error, which it was given, was
// written as refused before dispatch, with no attempt, and a client that went on counted one try.
func TestWSJoin_AClientThatTookAFailedReplacementsWalkOverRecordsItsAttempt(t *testing.T) {
	for _, tc := range []struct {
		name string
		// retryLimit overrides the flag; nil reads it.
		retryLimit func() int
		// served: the client's walk goes on to the node out of rotation, where its own attempt
		// replaces the replacement's; else it ends with the replacement's error.
		served bool
	}{
		{"the walk ends with the replacement's error", func() int { return 0 }, false},
		{"the walk goes on past the replacement's url", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nodeA := newMockSubscriptionServer()
			nodeA.messageInterval = 20 * time.Millisecond
			t.Cleanup(nodeA.Close)
			hangAddr, dials := hangingListener(t)
			hang := "ws://" + hangAddr
			manager, ranks := lastChanceWSManager(t, nodeA.URL(), hang)
			manager.GetOrCreatePool(&common.NodeUrl{Url: hang}).dialTimeout = 400 * time.Millisecond

			first := lastChanceSubscribe(context.Background(), manager, "first")
			require.NoError(t, first.err)
			ranks.Store(&map[string]int{nodeA.URL(): 2})
			joiner := lastChanceSubscribe(context.Background(), manager, "joiner")
			require.NoError(t, joiner.err)
			require.Eventually(t, func() bool { return dials.Load() == 1 }, 5*time.Second, 5*time.Millisecond,
				"the replacement never dialed the url in rotation")
			for _, uid := range []string{"first", "joiner"} {
				require.NoError(t, manager.UnsubscribeAll(context.Background(), "dapp", "10.0.0.1", uid, nil))
			}
			require.Eventually(t, func() bool {
				manager.lock.RLock()
				defer manager.lock.RUnlock()
				return len(manager.activeSubscriptions) == 0
			}, 5*time.Second, 5*time.Millisecond, "the displaced subscription was never released by its clients")
			require.False(t, wsNoOpenInFlight(manager), "premise: the replacement is still trying the url in rotation")
			// Set once the replacement walked: it is the client's walk this limit ends.
			manager.relayRetryLimit = tc.retryLimit

			late := lastChanceSubscribe(context.Background(), manager, "late")
			require.Equal(t, int32(1), dials.Load(), "premise: the client did not dial the url the replacement failed on")
			if !tc.served {
				require.Error(t, late.err, "premise: the client's walk ended with the replacement's error")
				require.True(t, late.record.Sent, "the attempt whose error the client got is not in its record")
				require.Equal(t, manager.endpointNames.name(hang), late.record.SentTo)
				require.Error(t, late.record.Err)
				require.Equal(t, 1, late.record.Tries)
				return
			}
			require.NoError(t, late.err)
			require.Equal(t, nodeA.URL(), late.servedFrom)
			require.Equal(t, manager.endpointNames.name(nodeA.URL()), late.record.SentTo, "the client's own attempt is the record's last")
			require.NoError(t, late.record.Err)
			require.Equal(t, 2, late.record.Tries, "the replacement's attempt and the client's own")
		})
	}
}

// TestGRPCJoin_AClientThatTookAFailedReplacementsWalkOverRecordsItsAttempt is the gRPC half: the
// url in rotation never speaks HTTP/2, and the client's walk ends with the replacement's error. It
// reads the relay_end written from the record too.
func TestGRPCJoin_AClientThatTookAFailedReplacementsWalkOverRecordsItsAttempt(t *testing.T) {
	nodeA := startFakeStreamingUpstream(t)
	hang, dials := hangingListener(t)
	cfg := DefaultGRPCStreamingConfig()
	cfg.ConnectionTimeout = 400 * time.Millisecond
	endpoints := []*common.NodeUrl{
		{Url: "grpc://" + nodeA.addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
		{Url: "grpc://" + hang, GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
	}
	manager := NewDirectGRPCSubscriptionManager(nil, "SUI", spectypes.APIInterfaceGrpc, endpoints, nil, nil, cfg)
	defer manager.Stop()
	pool, err := manager.getOrCreatePool(endpoints[0])
	require.NoError(t, err)
	pool.descriptors.cache.Store("grpc.reflection.v1.ServerReflection.ServerReflectionInfo", streamingMethodDescriptor(t))
	ctx := context.Background()
	message := newGrpcSubscriptionMessage(t)

	_, _, err = manager.StartSubscription(ctx, message, "dapp", "1.1.1.1", "stream-first", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, nodeA)
	ranks := map[string]int{endpoints[0].Url: 2}
	manager.SetURLLendRank(func(url string) int { return ranks[url] })
	_, _, err = manager.StartSubscription(ctx, message, "dapp", "2.2.2.2", "stream-joiner", nil)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return dials.Load() == 1 }, 5*time.Second, 5*time.Millisecond,
		"the replacement never dialed the url in rotation")
	require.NoError(t, manager.UnsubscribeAll(ctx, manager.ClientKey("dapp", "1.1.1.1", "stream-first")))
	require.NoError(t, manager.UnsubscribeAll(ctx, manager.ClientKey("dapp", "2.2.2.2", "stream-joiner")))
	require.Eventually(t, func() bool {
		manager.lock.RLock()
		defer manager.lock.RUnlock()
		return len(manager.activeSubscriptions) == 0
	}, 5*time.Second, 5*time.Millisecond, "the displaced stream was never released by its clients")
	require.False(t, grpcNoOpenInFlight(manager), "premise: the replacement is still dialing the url in rotation")
	manager.relayRetryLimit = func() int { return 0 }

	lateCtx := chainlib.WithSubscriptionUpstream(ctx)
	start := time.Now()
	_, _, err = manager.StartSubscription(lateCtx, message, "dapp", "3.3.3.3", "stream-late", nil)
	require.Error(t, err, "premise: the client's walk ended with the replacement's error")
	require.Equal(t, int32(1), dials.Load(), "premise: the client did not dial the url the replacement failed on")
	record := chainlib.SubscriptionUpstreamFrom(lateCtx).Record()
	require.True(t, record.Sent, "the attempt whose error the client got is not in its record")
	require.Equal(t, manager.endpointNames.name(endpoints[1].Url), record.SentTo)
	require.Error(t, record.Err)
	require.Equal(t, 1, record.Tries)

	// The event names the attempt as one that was asked, and places it in time: the replacement sent it
	// before this client's request began, and it ended while the client waited, so its sent_ms is
	// negative and sent_ms plus latency_ms is where it ended, no later than the event. Clamped at 0, the
	// attempt outlasted the request it is an attempt of.
	server := &RPCSmartRouterServer{listenEndpoint: &routersession.RPCEndpoint{ChainID: "SUI", ApiInterface: spectypes.APIInterfaceGrpc}}
	end := server.buildSubscriptionRelayEnd(lateCtx, chainlib.NewProtocolMessage(message, nil, &pairingtypes.RelayPrivateData{}, "dapp", "3.3.3.3"), start, err)
	require.Equal(t, relayOutcomeNoAnswer, end.outcome)
	require.Len(t, end.attempts, 1)
	attempt := end.attempts[0]
	require.Equal(t, manager.endpointNames.name(endpoints[1].Url), attempt.upstream)
	require.True(t, attempt.sent)
	require.Equal(t, record.Latency, attempt.latency, "how long the attempt took, not how long this client waited for it")
	require.Negative(t, attempt.sentAfter, "the replacement sent it before the client's request began")
	require.LessOrEqual(t, attempt.sentAfter+attempt.latency, end.latency, "the attempt ended after the request it is an attempt of")
}
