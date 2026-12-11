package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// The tests below are MAG-5405 under load: a live subscription for the params is on a node out of
// rotation, the node in rotation cannot take a new one, and clients arrive. Each is served at once
// by the live subscription, as on main, and the router tries the node in rotation in the background
// (replaceInBackground): one attempt at a time per feed, one dial per url, one budget per attempt.

// lastChanceResult is what one client's subscribe came to.
type lastChanceResult struct {
	latency    time.Duration
	err        error
	servedFrom string
	record     chainlib.SubscriptionUpstreamRecord
}

func lastChanceWSManager(t *testing.T, nodeA, nodeB string) (*DirectWSSubscriptionManager, *atomic.Pointer[map[string]int]) {
	t.Helper()
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "ETH", "jsonrpc",
		[]*common.NodeUrl{{Url: nodeA}, {Url: nodeB}}, nil, nil, nil)
	t.Cleanup(manager.Close)
	ranks := &atomic.Pointer[map[string]int]{}
	ranks.Store(&map[string]int{})
	manager.SetURLLendRank(func(url string) int { return (*ranks.Load())[url] })
	return manager, ranks
}

func lastChanceSubscribe(ctx context.Context, manager *DirectWSSubscriptionManager, uid string) lastChanceResult {
	return lastChanceSubscribeTo(ctx, manager, uid, []any{"newHeads"})
}

// lastChanceSubscribeTo is lastChanceSubscribe for the feed params names.
func lastChanceSubscribeTo(ctx context.Context, manager *DirectWSSubscriptionManager, uid string, params []any) lastChanceResult {
	body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": "eth_subscribe", "params": params, "id": 1})
	msg := &mockWSProtocolMessageWithRawData{
		mockWSProtocolMessage: mockWSProtocolMessage{method: "eth_subscribe", params: params},
		rawData:               body,
	}
	ctx = chainlib.WithSubscriptionUpstream(ctx)
	start := time.Now()
	_, replies, err := manager.StartSubscription(ctx, msg, "dapp", "10.0.0.1", uid, nil)
	if replies != nil {
		go func() {
			for range replies {
				// Drained, so no client is dropped as a slow consumer.
			}
		}()
	}
	result := lastChanceResult{latency: time.Since(start), err: err, record: chainlib.SubscriptionUpstreamFrom(ctx).Record()}
	clientKey := manager.CreateWebSocketConnectionUniqueKey("dapp", "10.0.0.1", uid)
	manager.lock.RLock()
	defer manager.lock.RUnlock()
	for _, sub := range manager.activeSubscriptions {
		if _, on := sub.connectedClients[clientKey]; on {
			result.servedFrom = upstreamURLOf(sub)
		}
	}
	return result
}

// concurrentLastChance runs subscribe for n clients at once and returns their results.
func concurrentLastChance(n int, subscribe func(i int) lastChanceResult) []lastChanceResult {
	results := make([]lastChanceResult, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i] = subscribe(i)
		}(i)
	}
	wg.Wait()
	return results
}

// hangingListener accepts TCP connections and never answers on them, so a dial to it runs out
// whatever bound the dial has. accepted counts the connections it took.
func hangingListener(t *testing.T) (addr string, accepted *atomic.Int32) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	accepted = &atomic.Int32{}
	var mu sync.Mutex
	var conns []net.Conn
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			mu.Lock()
			conns = append(conns, conn)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, conn := range conns {
			_ = conn.Close()
		}
	})
	return ln.Addr().String(), accepted
}

// silentWSNode upgrades the WebSocket and reads every frame, so control frames are answered, but
// never answers a JSON-RPC request: a wedged node behind a live gateway. requests counts them.
func silentWSNode(t *testing.T) (url string, requests *atomic.Int32) {
	t.Helper()
	requests = &atomic.Int32{}
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
			requests.Add(1)
		}
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http"), requests
}

// requireServedAtOnce fails unless every client was served from the node out of rotation, and
// without waiting for the attempt at the node in rotation: that runs in the background.
func requireServedAtOnce(t *testing.T, results []lastChanceResult, outOfRotation string, attempt time.Duration) {
	t.Helper()
	for i, result := range results {
		require.NoError(t, result.err, "client %d", i)
		require.Equal(t, outOfRotation, result.servedFrom, "client %d is on the live subscription out of rotation", i)
		require.Less(t, result.latency, attempt, "client %d waited for the attempt at the node in rotation", i)
	}
}

// wsNoOpenInFlight reports whether no subscription is being opened for any params: no client's open
// and no replacement's.
func wsNoOpenInFlight(manager *DirectWSSubscriptionManager) bool {
	manager.lock.RLock()
	defer manager.lock.RUnlock()
	return len(manager.pendingSubscriptions) == 0
}

// The node in rotation takes the TCP connection and never answers the WebSocket upgrade, so a dial
// to it runs out the pool's dial timeout (30s in production). Five clients arrive at once, and each
// is served at once by the live subscription out of rotation. The replacement is tried once, in the
// background: the node is dialed once. Before, the first client dialed it and the others waited on
// that dial, a dial timeout each wave.
func TestWSJoin_ClientsAreServedAtOnceWhileTheUrlInRotationHangs(t *testing.T) {
	nodeA := newMockSubscriptionServer()
	nodeA.messageInterval = 20 * time.Millisecond
	t.Cleanup(nodeA.Close)
	hangAddr, dials := hangingListener(t)
	hang := "ws://" + hangAddr
	manager, ranks := lastChanceWSManager(t, nodeA.URL(), hang)

	first := lastChanceSubscribe(context.Background(), manager, "first")
	require.NoError(t, first.err)
	require.Equal(t, nodeA.URL(), first.servedFrom)

	ranks.Store(&map[string]int{nodeA.URL(): 2})
	const dialTimeout = 300 * time.Millisecond
	manager.GetOrCreatePool(&common.NodeUrl{Url: hang}).dialTimeout = dialTimeout

	const clients = 5
	results := concurrentLastChance(clients, func(i int) lastChanceResult {
		return lastChanceSubscribe(context.Background(), manager, "joiner-"+string(rune('a'+i)))
	})
	requireServedAtOnce(t, results, nodeA.URL(), dialTimeout)
	require.Equal(t, 1, subscribeCalls(nodeA), "every client shares the one subscription out of rotation")
	require.Eventually(t, func() bool { return wsNoOpenInFlight(manager) }, 5*time.Second, 10*time.Millisecond,
		"the replacement's attempt never ended")
	require.Equal(t, int32(1), dials.Load(), "the replacement dialed the node in rotation once")
}

// The node in rotation upgrades the WebSocket and never answers the subscribe. The clients are
// served at once, and the replacement's attempt is bounded by the pool's dial timeout, the only
// budget the pool gives a node to answer: the dial and the subscribe share it. Before, a client's
// subscribe waited on its context alone, which the ingress gives no deadline: no client got an
// answer until its socket died.
func TestWSJoin_ClientsAreServedAtOnceWhileTheUrlInRotationNeverAnswersTheSubscribe(t *testing.T) {
	nodeA := newMockSubscriptionServer()
	nodeA.messageInterval = 20 * time.Millisecond
	t.Cleanup(nodeA.Close)
	silent, requests := silentWSNode(t)
	manager, ranks := lastChanceWSManager(t, nodeA.URL(), silent)

	first := lastChanceSubscribe(context.Background(), manager, "first")
	require.NoError(t, first.err)
	require.Equal(t, nodeA.URL(), first.servedFrom)

	ranks.Store(&map[string]int{nodeA.URL(): 2})
	const budget = 300 * time.Millisecond
	manager.GetOrCreatePool(&common.NodeUrl{Url: silent}).dialTimeout = budget

	const clients = 3
	start := time.Now()
	results := concurrentLastChance(clients, func(i int) lastChanceResult {
		// The contexts carry no deadline, as the ingress's frame context carries none.
		return lastChanceSubscribe(context.Background(), manager, "joiner-"+string(rune('a'+i)))
	})
	requireServedAtOnce(t, results, nodeA.URL(), budget)
	require.Eventually(t, func() bool { return wsNoOpenInFlight(manager) }, 20*budget, 10*time.Millisecond,
		"the replacement's attempt was still waiting on the node in rotation's subscribe")
	require.Less(t, time.Since(start), budget+500*time.Millisecond, "the replacement's attempt ran past its budget")
	require.Equal(t, int32(1), requests.Load(), "one subscribe went to the node in rotation")
}

// The gRPC half: the node in rotation takes the TCP connection and never speaks HTTP/2, so its dial
// runs out ConnectionTimeout. Three clients with the same params arrive at once, and each is served
// at once by the live stream out of rotation; the replacement tried in the background fails.
func TestGRPCJoin_ClientsAreServedAtOnceWhileTheUrlInRotationHangs(t *testing.T) {
	nodeA := startFakeStreamingUpstream(t)
	hang, dials := hangingListener(t)
	cfg := DefaultGRPCStreamingConfig()
	cfg.ConnectionTimeout = 300 * time.Millisecond
	endpoints := []*common.NodeUrl{
		{Url: "grpc://" + nodeA.addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
		{Url: "grpc://" + hang, GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
	}
	manager := NewDirectGRPCSubscriptionManager(nil, "SUI", spectypes.APIInterfaceGrpc, endpoints, nil, nil, cfg)
	defer manager.Stop()
	pool, err := manager.getOrCreatePool(endpoints[0])
	require.NoError(t, err)
	conn, err := pool.take(context.Background(), false)
	require.NoError(t, err)
	conn.descriptors.cache.Store("grpc.reflection.v1.ServerReflection.ServerReflectionInfo", streamingMethodDescriptor(t))

	message := newGrpcSubscriptionMessage(t)
	_, _, err = manager.StartSubscription(context.Background(), message, "dapp", "1.1.1.1", "stream-1", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, nodeA)

	ranks := map[string]int{endpoints[0].Url: 2}
	manager.SetURLLendRank(func(url string) int { return ranks[url] })

	const clients = 3
	results := concurrentLastChance(clients, func(i int) lastChanceResult {
		start := time.Now()
		_, _, err := manager.StartSubscription(context.Background(), message, "dapp", "2.2.2.2", "stream-joiner-"+string(rune('a'+i)), nil)
		return lastChanceResult{latency: time.Since(start), err: err}
	})
	for i, result := range results {
		require.NoError(t, result.err, "client %d", i)
		require.Less(t, result.latency, cfg.ConnectionTimeout, "client %d waited for the dial at the node in rotation", i)
	}
	require.Eventually(t, func() bool { return grpcNoOpenInFlight(manager) }, 5*time.Second, 10*time.Millisecond,
		"the replacement's attempt never ended")
	require.Equal(t, int32(1), dials.Load(), "the replacement dialed the node in rotation once")
	manager.lock.RLock()
	active := len(manager.activeSubscriptions)
	manager.lock.RUnlock()
	require.Equal(t, 1, active, "every client shares the one stream out of rotation")
}

// The method's definition shares the attempt's one budget with the dial: the node in rotation takes
// the connection at once and its reflection never answers, so the replacement's lookup gets what
// the dial left of ConnectionTimeout, not the reflection timeout (5 s by default). The client is
// served at once, and the attempt ends within about one budget.
func TestGRPCJoin_AMethodLookupThatNeverAnswersSpendsTheAttemptsBudget(t *testing.T) {
	nodeA := startFakeStreamingUpstream(t)
	stalled := startStalledReflectionNode(t)
	cfg := DefaultGRPCStreamingConfig()
	cfg.ConnectionTimeout = 300 * time.Millisecond
	endpoints := []*common.NodeUrl{
		{Url: "grpc://" + nodeA.addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
		{Url: "grpc://" + stalled, GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
	}
	require.Greater(t, endpoints[1].GrpcConfig.GetReflectionTimeout(), 10*cfg.ConnectionTimeout,
		"premise: the reflection timeout alone would hold the attempt far past its budget")
	manager := NewDirectGRPCSubscriptionManager(nil, "SUI", spectypes.APIInterfaceGrpc, endpoints, nil, nil, cfg)
	defer manager.Stop()
	pool, err := manager.getOrCreatePool(endpoints[0])
	require.NoError(t, err)
	conn, err := pool.take(context.Background(), false)
	require.NoError(t, err)
	conn.descriptors.cache.Store("grpc.reflection.v1.ServerReflection.ServerReflectionInfo", streamingMethodDescriptor(t))

	message := newGrpcSubscriptionMessage(t)
	_, _, err = manager.StartSubscription(context.Background(), message, "dapp", "1.1.1.1", "stream-1", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, nodeA)

	ranks := map[string]int{endpoints[0].Url: 2}
	manager.SetURLLendRank(func(url string) int { return ranks[url] })

	start := time.Now()
	_, _, err = manager.StartSubscription(context.Background(), message, "dapp", "2.2.2.2", "stream-2", nil)
	require.NoError(t, err, "the client joins the live stream")
	require.Less(t, time.Since(start), cfg.ConnectionTimeout, "the client waited for the attempt")
	require.Eventually(t, func() bool { return grpcNoOpenInFlight(manager) }, 10*cfg.ConnectionTimeout, 5*time.Millisecond)
	require.Less(t, time.Since(start), 2*cfg.ConnectionTimeout, "the lookup ran past the attempt's budget")
	manager.lock.RLock()
	active := len(manager.activeSubscriptions)
	manager.lock.RUnlock()
	require.Equal(t, 1, active, "the client joined the live stream out of rotation")
}

// A stream limit stops a stream being opened, not a client joining a live one, which opens none.
// At the limit, the client joins the live stream out of rotation and no replacement is opened: a
// replacement is a stream like any other. Before, the client got the limit's error while a live
// stream for the params was open on the node out of rotation.
func TestGRPCJoin_AStreamLimitRefusalTakesTheLastChance(t *testing.T) {
	nodeA, nodeB := startFakeStreamingUpstream(t), startFakeStreamingUpstream(t)
	cfg := DefaultGRPCStreamingConfig()
	cfg.TotalLimitEnforcement = "reject"
	cfg.MaxTotalSubscriptions = 1
	var endpoints []*common.NodeUrl
	for _, addr := range []string{nodeA.addr, nodeB.addr} {
		endpoints = append(endpoints, &common.NodeUrl{Url: "grpc://" + addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true}})
	}
	manager := NewDirectGRPCSubscriptionManager(nil, "SUI", spectypes.APIInterfaceGrpc, endpoints, nil, nil, cfg)
	defer manager.Stop()
	for _, endpoint := range endpoints {
		pool, err := manager.getOrCreatePool(endpoint)
		require.NoError(t, err)
		conn, err := pool.take(context.Background(), false)
		require.NoError(t, err)
		conn.descriptors.cache.Store("grpc.reflection.v1.ServerReflection.ServerReflectionInfo", streamingMethodDescriptor(t))
	}
	message := newGrpcSubscriptionMessage(t)
	_, _, err := manager.StartSubscription(context.Background(), message, "dapp", "1.1.1.1", "stream-1", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, nodeA)

	ranks := map[string]int{endpoints[0].Url: 2}
	manager.SetURLLendRank(func(url string) int { return ranks[url] })

	_, replies, err := manager.StartSubscription(context.Background(), message, "dapp", "2.2.2.2", "stream-2", nil)
	require.NoError(t, err, "the client joins the live stream rather than getting the limit's refusal")
	require.NotNil(t, replies)
	require.Equal(t, int64(1), manager.totalSubscriptions.Load(), "no second stream was opened")
}

// relay_end records what the client got: it joined the live subscription, which node-a served, and
// it sent nothing. The replacement tried in the background is no request of the client's, so its
// failure is booked against the node it went to and not on the client's record.
func TestWSJoin_AClientServedAtOnceRecordsTheJoinAlone(t *testing.T) {
	nodeA := newMockSubscriptionServer()
	nodeA.messageInterval = 20 * time.Millisecond
	t.Cleanup(nodeA.Close)
	nodeB := newMockSubscriptionServer()
	t.Cleanup(nodeB.Close)
	manager, ranks := lastChanceWSManager(t, nodeA.URL(), nodeB.URL())
	manager.SetEndpointNames(map[string]string{nodeA.URL(): "node-a", nodeB.URL(): "node-b"})

	first := lastChanceSubscribe(context.Background(), manager, "first")
	require.NoError(t, first.err)
	ranks.Store(&map[string]int{nodeA.URL(): 2})
	nodeB.setRefusing(true)

	joiner := lastChanceSubscribe(context.Background(), manager, "joiner")
	require.NoError(t, joiner.err)
	require.True(t, joiner.record.Joined)
	require.Equal(t, "node-a", joiner.record.Upstream, "the node whose subscription it joined served it")
	require.False(t, joiner.record.Sent, "the client sent nothing upstream")
	require.Eventually(t, func() bool { return nodeB.refusedDials.Load() > 0 }, 5*time.Second, 10*time.Millisecond,
		"the replacement was tried on the node in rotation")
}

// With nothing usable in rotation, a client joins a live subscription for its params rather than
// open one on a url out of rotation: a join costs nothing and sends nothing upstream, as on main.
// It is the one whose url selection's walk reaches first, whether it was displaced or not, so the
// answer does not depend on which subscription happened to be the joinable one. A feed with no
// live subscription opens where selection puts it: the head-stalled url, which the walk reaches
// before the switched-off one.
func TestWSJoin_WithNothingUsableInRotationAClientJoinsALiveSubscription(t *testing.T) {
	nodeA := newMockSubscriptionServer()
	nodeA.messageInterval = 20 * time.Millisecond
	t.Cleanup(nodeA.Close)
	nodeB := newMockSubscriptionServer()
	nodeB.messageInterval = 20 * time.Millisecond
	t.Cleanup(nodeB.Close)
	manager, ranks := lastChanceWSManager(t, nodeA.URL(), nodeB.URL())

	first := lastChanceSubscribe(context.Background(), manager, "first")
	require.NoError(t, first.err)
	ranks.Store(&map[string]int{nodeA.URL(): 2})
	nodeB.setRefusing(true)
	second := lastChanceSubscribe(context.Background(), manager, "second")
	require.NoError(t, second.err)
	require.Equal(t, nodeA.URL(), second.servedFrom, "the url in rotation refused, so the second client took the last chance")

	nodeB.setRefusing(false)
	ranks.Store(&map[string]int{nodeA.URL(): 2, nodeB.URL(): 1})
	third := lastChanceSubscribe(context.Background(), manager, "third")
	require.NoError(t, third.err)
	require.Equal(t, nodeA.URL(), third.servedFrom, "the live subscription takes the client, displaced or not")
	require.Equal(t, 1, subscribeCalls(nodeA))
	require.Zero(t, subscribeCalls(nodeB), "no subscription was opened on a url out of rotation for a feed that has one")

	newFeed := lastChanceSubscribeTo(context.Background(), manager, "new-feed", []any{"newPendingTransactions"})
	require.NoError(t, newFeed.err)
	require.Equal(t, nodeB.URL(), newFeed.servedFrom, "selection reaches the head-stalled url before the switched-off one")
}

// lastChanceFeeds are five different subscriptions, each its own params key.
var lastChanceFeeds = [][]any{
	{"newHeads"},
	{"logs", map[string]any{"address": "0x0000000000000000000000000000000000000001"}},
	{"logs", map[string]any{"address": "0x0000000000000000000000000000000000000002"}},
	{"logs", map[string]any{"address": "0x0000000000000000000000000000000000000003"}},
	{"newPendingTransactions"},
}

// Five different feeds are live on the node out of rotation, and the node in rotation takes the
// TCP connection and never answers the upgrade. A client arrives for each feed at once: each is
// served at once, and the five feeds' replacements share one dial at the hanging url. Before, the
// pool dialed under its lock, so the feeds' attempts ran one after another, and each feed dialed
// the node.
func TestWSJoin_SubscriptionsToDifferentFeedsShareOneAttemptAtAUrlThatHangs(t *testing.T) {
	nodeA := newMockSubscriptionServer()
	nodeA.messageInterval = 20 * time.Millisecond
	t.Cleanup(nodeA.Close)
	hangAddr, dials := hangingListener(t)
	hang := "ws://" + hangAddr
	manager, ranks := lastChanceWSManager(t, nodeA.URL(), hang)

	for i, feed := range lastChanceFeeds {
		first := lastChanceSubscribeTo(context.Background(), manager, "first-"+string(rune('a'+i)), feed)
		require.NoError(t, first.err)
		require.Equal(t, nodeA.URL(), first.servedFrom)
	}

	ranks.Store(&map[string]int{nodeA.URL(): 2})
	const dialTimeout = 300 * time.Millisecond
	manager.GetOrCreatePool(&common.NodeUrl{Url: hang}).dialTimeout = dialTimeout

	results := concurrentLastChance(len(lastChanceFeeds), func(i int) lastChanceResult {
		return lastChanceSubscribeTo(context.Background(), manager, "joiner-"+string(rune('a'+i)), lastChanceFeeds[i])
	})
	requireServedAtOnce(t, results, nodeA.URL(), dialTimeout)
	require.Eventually(t, func() bool { return wsNoOpenInFlight(manager) }, 5*time.Second, 10*time.Millisecond,
		"the replacements' attempts never ended")
	require.Equal(t, int32(1), dials.Load(), "the feeds' replacements shared one dial at the hanging url")
}

// The gRPC half: three streams with different requests are live on the node out of rotation, and
// the node in rotation takes the TCP connection and never speaks HTTP/2. One new client per request
// arrives at once; each is served at once, and the three replacements share one dial.
func TestGRPCJoin_StreamsForDifferentRequestsShareOneAttemptAtAUrlThatHangs(t *testing.T) {
	nodeA := startFakeStreamingUpstream(t)
	hang, dials := hangingListener(t)
	cfg := DefaultGRPCStreamingConfig()
	cfg.ConnectionTimeout = 300 * time.Millisecond
	endpoints := []*common.NodeUrl{
		{Url: "grpc://" + nodeA.addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
		{Url: "grpc://" + hang, GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
	}
	manager := NewDirectGRPCSubscriptionManager(nil, "SUI", spectypes.APIInterfaceGrpc, endpoints, nil, nil, cfg)
	defer manager.Stop()
	pool, err := manager.getOrCreatePool(endpoints[0])
	require.NoError(t, err)
	conn, err := pool.take(context.Background(), false)
	require.NoError(t, err)
	conn.descriptors.cache.Store("grpc.reflection.v1.ServerReflection.ServerReflectionInfo", streamingMethodDescriptor(t))

	requests := []string{`{"host":"a"}`, `{"host":"b"}`, `{"host":"c"}`}
	for i, request := range requests {
		_, _, err := manager.StartSubscription(context.Background(), newGrpcSubscriptionMessageWithRequest(t, []byte(request)),
			"dapp", "1.1.1.1", "stream-first-"+string(rune('a'+i)), nil)
		require.NoError(t, err)
		requireUpstreamStreamOpened(t, nodeA)
	}
	ranks := map[string]int{endpoints[0].Url: 2}
	manager.SetURLLendRank(func(url string) int { return ranks[url] })

	results := concurrentLastChance(len(requests), func(i int) lastChanceResult {
		message := newGrpcSubscriptionMessageWithRequest(t, []byte(requests[i]))
		start := time.Now()
		_, _, err := manager.StartSubscription(context.Background(), message, "dapp", "2.2.2.2", "stream-joiner-"+string(rune('a'+i)), nil)
		return lastChanceResult{latency: time.Since(start), err: err}
	})
	for i, result := range results {
		require.NoError(t, result.err, "client %d", i)
		require.Less(t, result.latency, cfg.ConnectionTimeout, "client %d waited for the dial at the node in rotation", i)
	}
	require.Eventually(t, func() bool { return grpcNoOpenInFlight(manager) }, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, int32(1), dials.Load(), "the streams' replacements shared one dial at the hanging url")
}

// slowSilentWSNode accepts the WebSocket upgrade after upgradeDelay and never answers a request on
// it. requests counts the frames it read.
func slowSilentWSNode(t *testing.T, upgradeDelay time.Duration) (url string, requests *atomic.Int32) {
	t.Helper()
	requests = &atomic.Int32{}
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(upgradeDelay)
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
			requests.Add(1)
		}
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http"), requests
}

// The replacement's attempt at the url in rotation has one budget, the pool's dial timeout, for the
// dial and the node's answer to the subscribe together. The node here takes most of it to accept
// the upgrade and never answers the subscribe. Before, the subscribe got a budget of its own once
// the dial was done, so the attempt took the dial's time and a whole budget more. The client is
// served at once whatever the attempt takes.
func TestWSJoin_OneAttemptSpendsOneBudget(t *testing.T) {
	nodeA := newMockSubscriptionServer()
	nodeA.messageInterval = 20 * time.Millisecond
	t.Cleanup(nodeA.Close)
	const budget, upgradeDelay = 600 * time.Millisecond, 400 * time.Millisecond
	slow, requests := slowSilentWSNode(t, upgradeDelay)
	manager, ranks := lastChanceWSManager(t, nodeA.URL(), slow)

	first := lastChanceSubscribe(context.Background(), manager, "first")
	require.NoError(t, first.err)
	ranks.Store(&map[string]int{nodeA.URL(): 2})
	manager.GetOrCreatePool(&common.NodeUrl{Url: slow}).dialTimeout = budget

	start := time.Now()
	client := lastChanceSubscribe(context.Background(), manager, "client")
	require.NoError(t, client.err)
	require.Equal(t, nodeA.URL(), client.servedFrom)
	require.Less(t, client.latency, upgradeDelay, "the client waited for the attempt")
	require.Eventually(t, func() bool { return wsNoOpenInFlight(manager) }, 5*time.Second, 5*time.Millisecond)
	// One budget, and some room for the machine. Two would be the upgrade's 400ms and 600ms more.
	require.Less(t, time.Since(start), budget+250*time.Millisecond, "the attempt spent more than one budget")
	require.Equal(t, int32(1), requests.Load(), "the subscribe reached the node in rotation")
}

// slowHandshakeWSNode is node, reached through an upgrade that takes delay.
func slowHandshakeWSNode(t *testing.T, node *mockSubscriptionServer, delay time.Duration) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(delay)
		node.handleWS(w, r)
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

// waitersParked waits until n clients wait on the one pending subscription.
func waitersParked(t *testing.T, waiting func() int, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return waiting() == n }, 5*time.Second, 5*time.Millisecond,
		"the clients never parked on the attempt in flight")
}

// A feed with no live subscription: clients that arrive while another client opens it wait on that
// open, as on main, having nothing to join. The node in rotation is healthy but slow to accept the
// upgrade, and the client opening it leaves while its dial is out. Its waiters try the node in
// rotation themselves: one opens a subscription there and the others join it. The client that left
// says nothing about the url, and no client is put on the node out of rotation.
func TestWSJoin_WaitersOfAClientThatLeftTryTheUrlInRotationThemselves(t *testing.T) {
	nodeA := newMockSubscriptionServer()
	nodeA.messageInterval = 20 * time.Millisecond
	t.Cleanup(nodeA.Close)
	nodeB := newMockSubscriptionServer()
	nodeB.messageInterval = 20 * time.Millisecond
	nodeB.subscriptionID = "0x" + strings.Repeat("b", 32)
	t.Cleanup(nodeB.Close)
	slowB := slowHandshakeWSNode(t, nodeB, 400*time.Millisecond)
	manager, ranks := lastChanceWSManager(t, nodeA.URL(), slowB)
	ranks.Store(&map[string]int{nodeA.URL(): 2})

	leaverCtx, leave := context.WithCancel(context.Background())
	leaverDone := make(chan lastChanceResult, 1)
	go func() { leaverDone <- lastChanceSubscribe(leaverCtx, manager, "leaver") }()
	pending := func() int {
		manager.lock.RLock()
		defer manager.lock.RUnlock()
		for _, entry := range manager.pendingSubscriptions {
			return len(entry.broadcastChannelList)
		}
		return -1
	}
	waitersParked(t, pending, 0) // the leaver holds the pending entry and is dialing

	const waiters = 3
	done := make(chan []lastChanceResult, 1)
	go func() {
		done <- concurrentLastChance(waiters, func(i int) lastChanceResult {
			return lastChanceSubscribe(context.Background(), manager, "waiter-"+string(rune('a'+i)))
		})
	}()
	waitersParked(t, pending, waiters)
	leave()
	require.ErrorIs(t, (<-leaverDone).err, context.Canceled)

	for i, result := range <-done {
		require.NoError(t, result.err, "waiter %d", i)
		require.Equal(t, slowB, result.servedFrom, "waiter %d is on the node in rotation", i)
	}
	require.Equal(t, 1, subscribeCalls(nodeB), "one waiter opened the subscription and the others joined it")
	require.Zero(t, subscribeCalls(nodeA))
}

// slowAcceptProxy forwards every TCP connection to target once delay has passed since it was
// accepted, so a dial through it completes, late.
func slowAcceptProxy(t *testing.T, target string, delay time.Duration) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var mu sync.Mutex
	var conns []net.Conn
	track := func(conn net.Conn) {
		mu.Lock()
		defer mu.Unlock()
		conns = append(conns, conn)
	}
	go func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			track(client)
			go func() {
				time.Sleep(delay)
				upstream, err := net.Dial("tcp", target)
				if err != nil {
					_ = client.Close()
					return
				}
				track(upstream)
				go func() { _, _ = io.Copy(upstream, client) }()
				_, _ = io.Copy(client, upstream)
			}()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, conn := range conns {
			_ = conn.Close()
		}
	})
	return ln.Addr().String()
}

// The gRPC half: a request with no live stream, so clients arriving while another opens it wait
// on that open. The node in rotation is reached through a connection that takes a while to come
// up, and the client opening it leaves while its dial is out; the clients waiting on it open their
// stream on the node in rotation, one stream for all of them.
func TestGRPCJoin_WaitersOfAClientThatLeftTryTheUrlInRotationThemselves(t *testing.T) {
	nodeA, nodeB := startFakeStreamingUpstream(t), startFakeStreamingUpstream(t)
	slowB := slowAcceptProxy(t, nodeB.addr, 400*time.Millisecond)
	endpoints := []*common.NodeUrl{
		{Url: "grpc://" + nodeA.addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
		{Url: "grpc://" + slowB, GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
	}
	manager := NewDirectGRPCSubscriptionManager(nil, "SUI", spectypes.APIInterfaceGrpc, endpoints, nil, nil, nil)
	defer manager.Stop()
	for _, endpoint := range endpoints {
		pool, err := manager.getOrCreatePool(endpoint)
		require.NoError(t, err)
		pool.descriptors.cache.Store("grpc.reflection.v1.ServerReflection.ServerReflectionInfo", streamingMethodDescriptor(t))
	}

	message := newGrpcSubscriptionMessage(t)
	ranks := map[string]int{endpoints[0].Url: 2}
	manager.SetURLLendRank(func(url string) int { return ranks[url] })

	leaverCtx, leave := context.WithCancel(context.Background())
	leaverDone := make(chan error, 1)
	go func() {
		_, _, err := manager.StartSubscription(leaverCtx, message, "dapp", "2.2.2.2", "stream-leaver", nil)
		leaverDone <- err
	}()
	pending := func() int {
		manager.lock.RLock()
		defer manager.lock.RUnlock()
		for _, entry := range manager.pendingSubscriptions {
			return len(entry.broadcastChannelList)
		}
		return -1
	}
	waitersParked(t, pending, 0)

	const waiters = 3
	done := make(chan []lastChanceResult, 1)
	go func() {
		done <- concurrentLastChance(waiters, func(i int) lastChanceResult {
			uid := "stream-waiter-" + string(rune('a'+i))
			_, _, err := manager.StartSubscription(context.Background(), message, "dapp", "3.3.3.3", uid, nil)
			return lastChanceResult{err: err, servedFrom: grpcEndpointOfClient(manager, manager.ClientKey("dapp", "3.3.3.3", uid))}
		})
	}()
	waitersParked(t, pending, waiters)
	leave()
	require.ErrorIs(t, <-leaverDone, context.Canceled)

	for i, result := range <-done {
		require.NoError(t, result.err, "waiter %d", i)
		require.Equal(t, endpoints[1].Url, result.servedFrom, "waiter %d is on the node in rotation", i)
	}
	requireUpstreamStreamOpened(t, nodeB)
	select {
	case <-nodeB.streamsOpen:
		t.Fatal("more than one stream opened on the node in rotation")
	case <-nodeA.streamsOpen:
		t.Fatal("a stream opened on the node out of rotation")
	case <-time.After(300 * time.Millisecond):
	}
}

// The only url in rotation answers every upgrade with 429 and a Retry-After of a minute, and a
// feed is live on the node out of rotation. Every client is served at once by the live
// subscription. The replacement tried in the background is refused, which holds the url off, and
// no replacement dials it again during the hold-off: it asked to be spared. Before, every new
// client dialed it first.
func TestWSJoin_AUrlHeldOffAfterA429IsNotDialedWhileALiveSubscriptionIsLeft(t *testing.T) {
	withFreshRelayHoldoff(t)
	nodeA := newMockSubscriptionServer()
	nodeA.messageInterval = 20 * time.Millisecond
	t.Cleanup(nodeA.Close)
	var upgrades atomic.Int32
	limited := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrades.Add(1)
		w.Header().Set("Retry-After", "60")
		http.Error(w, "rate limited", http.StatusTooManyRequests)
	}))
	t.Cleanup(limited.Close)
	nodeB := "ws" + strings.TrimPrefix(limited.URL, "http")
	manager, ranks := lastChanceWSManager(t, nodeA.URL(), nodeB)

	first := lastChanceSubscribe(context.Background(), manager, "first")
	require.NoError(t, first.err)
	ranks.Store(&map[string]int{nodeA.URL(): 2})

	for i := 0; i < 5; i++ {
		client := lastChanceSubscribe(context.Background(), manager, "client-"+string(rune('a'+i)))
		require.NoError(t, client.err, "client %d", i)
		require.Equal(t, nodeA.URL(), client.servedFrom, "client %d", i)
		require.Eventually(t, func() bool { return wsNoOpenInFlight(manager) }, 5*time.Second, 5*time.Millisecond)
	}
	require.True(t, manager.holdoffs().HeldOff(nodeB, nodeB))
	require.Equal(t, int32(1), upgrades.Load(), "only the first replacement dialed the url")
}

// lateWSNode upgrades at once and answers each eth_subscribe after delay, then pushes on the
// subscription until it is unsubscribed or its socket closes: a node drops every subscription a
// socket holds when the socket closes. live counts the subscriptions it holds, unsubscribes the
// eth_unsubscribe calls it got.
type lateWSNode struct {
	url          string
	live         atomic.Int32
	unsubscribes atomic.Int32
}

func startLateWSNode(t *testing.T, delay time.Duration) *lateWSNode {
	t.Helper()
	node := &lateWSNode{}
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	var seq atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		socketDone := make(chan struct{})
		var writeMu, subsMu sync.Mutex
		subs := map[string]chan struct{}{}
		write := func(v any) error {
			b, _ := json.Marshal(v)
			writeMu.Lock()
			defer writeMu.Unlock()
			return conn.WriteMessage(websocket.TextMessage, b)
		}
		defer func() {
			close(socketDone)
			subsMu.Lock()
			for id, stop := range subs {
				close(stop)
				delete(subs, id)
				node.live.Add(-1)
			}
			subsMu.Unlock()
			_ = conn.Close()
		}()
		for {
			_, frame, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var request struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
				Params []any           `json:"params"`
			}
			if json.Unmarshal(frame, &request) != nil {
				continue
			}
			switch request.Method {
			case "eth_unsubscribe":
				node.unsubscribes.Add(1)
				if len(request.Params) > 0 {
					id, _ := request.Params[0].(string)
					subsMu.Lock()
					if stop, held := subs[id]; held {
						close(stop)
						delete(subs, id)
						node.live.Add(-1)
					}
					subsMu.Unlock()
				}
				_ = write(map[string]any{"jsonrpc": "2.0", "id": request.ID, "result": true})
			case "eth_subscribe":
				go func(requestID json.RawMessage) {
					select {
					case <-time.After(delay):
					case <-socketDone:
						return
					}
					id := fmt.Sprintf("0x%032x", seq.Add(1))
					stop := make(chan struct{})
					subsMu.Lock()
					select {
					case <-socketDone:
						subsMu.Unlock()
						return
					default:
					}
					subs[id] = stop
					node.live.Add(1)
					subsMu.Unlock()
					if write(map[string]any{"jsonrpc": "2.0", "id": requestID, "result": id}) != nil {
						return
					}
					ticker := time.NewTicker(20 * time.Millisecond)
					defer ticker.Stop()
					for {
						select {
						case <-stop:
							return
						case <-ticker.C:
							push := map[string]any{"subscription": id, "result": map[string]any{"number": "0x1"}}
							_ = write(map[string]any{"jsonrpc": "2.0", "method": "eth_subscription", "params": push})
						}
					}
				}(request.ID)
			}
		}
	}))
	t.Cleanup(srv.Close)
	node.url = "ws" + strings.TrimPrefix(srv.URL, "http")
	return node
}

// The node in rotation answers a subscribe only after the attempt's budget has run out. The clients
// are served at once, the replacement's attempt gives up when its budget does, and the subscription
// the node opens afterwards does not stay on it: rpcclient tells the node to end a subscription
// whose reply came after its caller gave up (MAG-6043). Before, rpcclient dropped the late answer,
// and the node went on publishing a subscription per attempt to the router, every frame dropped.
func TestWSJoin_ASubscribeAnsweredPastTheBudgetLeavesNothingOnTheNode(t *testing.T) {
	nodeA := newMockSubscriptionServer()
	nodeA.messageInterval = 20 * time.Millisecond
	t.Cleanup(nodeA.Close)
	late := startLateWSNode(t, 500*time.Millisecond)
	manager, ranks := lastChanceWSManager(t, nodeA.URL(), late.url)

	first := lastChanceSubscribe(context.Background(), manager, "first")
	require.NoError(t, first.err)
	ranks.Store(&map[string]int{nodeA.URL(): 2})
	pool := manager.GetOrCreatePool(&common.NodeUrl{Url: late.url})
	pool.dialTimeout = 300 * time.Millisecond

	for i := 0; i < 2; i++ {
		client := lastChanceSubscribe(context.Background(), manager, "client-"+string(rune('a'+i)))
		require.NoError(t, client.err, "client %d", i)
		require.Equal(t, nodeA.URL(), client.servedFrom, "client %d", i)
	}
	require.Eventually(t, func() bool { return late.unsubscribes.Load() >= 1 && late.live.Load() == 0 },
		5*time.Second, 10*time.Millisecond, "the node keeps a subscription the router does not track")
	require.Never(t, func() bool { return late.live.Load() > 0 }, 500*time.Millisecond, 10*time.Millisecond,
		"the node holds a subscription the router does not track")
}

// The client leaves before the node answers its subscribe, on a connection that carries another
// subscription. The connection stays, and the subscription the answer names is ended as soon as
// the answer comes: the node is told to drop it. Before, the subscribe was abandoned with the
// client, rpcclient dropped the answer, and the node kept the subscription for as long as the
// connection lived.
func TestWSJoin_ASubscribeAnsweredAfterTheClientLeftIsEnded(t *testing.T) {
	late := startLateWSNode(t, 300*time.Millisecond)
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "ETH", "jsonrpc",
		[]*common.NodeUrl{{Url: late.url}}, nil, nil, nil)
	t.Cleanup(manager.Close)

	staying := lastChanceSubscribe(context.Background(), manager, "staying")
	require.NoError(t, staying.err)
	require.Equal(t, int32(1), late.live.Load())

	ctx, leave := context.WithCancel(context.Background())
	left := make(chan lastChanceResult, 1)
	go func() {
		left <- lastChanceSubscribeTo(ctx, manager, "leaver", []any{"newPendingTransactions"})
	}()
	time.Sleep(100 * time.Millisecond) // the subscribe is at the node
	leave()
	require.ErrorIs(t, (<-left).err, context.Canceled)

	require.Eventually(t, func() bool { return late.unsubscribes.Load() == 1 }, 5*time.Second, 10*time.Millisecond,
		"the node was never told to drop the subscription it opened for the client that left")
	require.Equal(t, int32(1), late.live.Load(), "the staying client's subscription is all the node holds")
	require.Equal(t, 1, manager.GetOrCreatePool(&common.NodeUrl{Url: late.url}).ConnectionCount(), "the connection stays")
}

// Clients that arrive one after another, not at once, are each served at once by the live
// subscription out of rotation, as on main, while the url in rotation hangs its dial. The
// replacement is tried in the background, one attempt at a time for the feed, so the url is dialed
// once for the three of them. Before, each client waited one budget (the pool's dial timeout, 30 s
// by default) for an attempt of its own.
func TestWSJoin_ClientsArrivingInTurnAreEachServedAtOnce(t *testing.T) {
	nodeA := newMockSubscriptionServer()
	nodeA.messageInterval = 20 * time.Millisecond
	t.Cleanup(nodeA.Close)
	hangAddr, dials := hangingListener(t)
	hang := "ws://" + hangAddr
	manager, ranks := lastChanceWSManager(t, nodeA.URL(), hang)

	first := lastChanceSubscribe(context.Background(), manager, "first")
	require.NoError(t, first.err)
	ranks.Store(&map[string]int{nodeA.URL(): 2})
	const dialTimeout = 300 * time.Millisecond
	manager.GetOrCreatePool(&common.NodeUrl{Url: hang}).dialTimeout = dialTimeout

	const clients = 3
	for i := 0; i < clients; i++ {
		client := lastChanceSubscribe(context.Background(), manager, "in-turn-"+string(rune('a'+i)))
		require.NoError(t, client.err, "client %d", i)
		require.Equal(t, nodeA.URL(), client.servedFrom, "client %d is on the live subscription out of rotation", i)
		require.Less(t, client.latency, dialTimeout/2, "client %d waited for the attempt at the node in rotation", i)
	}
	require.Eventually(t, func() bool { return wsNoOpenInFlight(manager) }, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, int32(1), dials.Load(), "one replacement attempt for the feed")
}

// The manager closes while a replacement is tried at the url in rotation, which hangs its dial. The
// replacement's walk ends there. It does not go on after Close to the next url in rotation, where
// it would open a pool Close no longer holds, with a connection nothing closes and a subscription
// the node goes on publishing.
func TestWSJoin_AReplacementInFlightWhenTheManagerClosesOpensNothing(t *testing.T) {
	nodeA := newMockSubscriptionServer()
	nodeA.messageInterval = 20 * time.Millisecond
	t.Cleanup(nodeA.Close)
	hangAddr, dials := hangingListener(t)
	hang := "ws://" + hangAddr
	nodeC := newMockSubscriptionServer()
	nodeC.subscriptionID = "0x" + strings.Repeat("c", 32)
	t.Cleanup(nodeC.Close)
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "ETH", "jsonrpc",
		[]*common.NodeUrl{{Url: nodeA.URL()}, {Url: hang}, {Url: nodeC.URL()}}, nil, nil, nil)
	t.Cleanup(manager.Close)
	ranks := &atomic.Pointer[map[string]int]{}
	ranks.Store(&map[string]int{})
	manager.SetURLLendRank(func(url string) int { return (*ranks.Load())[url] })
	const dialTimeout = 300 * time.Millisecond
	manager.GetOrCreatePool(&common.NodeUrl{Url: hang}).dialTimeout = dialTimeout

	first := lastChanceSubscribe(context.Background(), manager, "first")
	require.NoError(t, first.err)
	require.Equal(t, nodeA.URL(), first.servedFrom)
	ranks.Store(&map[string]int{nodeA.URL(): 2})
	joiner := lastChanceSubscribe(context.Background(), manager, "joiner")
	require.NoError(t, joiner.err)
	require.Equal(t, nodeA.URL(), joiner.servedFrom)
	require.Eventually(t, func() bool { return dials.Load() == 1 }, 5*time.Second, 5*time.Millisecond,
		"the replacement was never tried at the url in rotation")

	manager.Close()
	require.Eventually(t, func() bool { return wsNoOpenInFlight(manager) }, 5*time.Second, 5*time.Millisecond,
		"the replacement's walk never ended")
	// Past the hanging url's dial timeout, when a walk that went on would have reached the next url.
	time.Sleep(2 * dialTimeout)
	require.Zero(t, nodeC.acceptedDials.Load(), "the replacement dialed the next url after Close")
	require.Zero(t, subscribeCalls(nodeC), "the replacement subscribed on the next url after Close")
	manager.lock.RLock()
	defer manager.lock.RUnlock()
	require.Empty(t, manager.upstreamPools, "a pool was opened after Close")
}

// The gRPC half: clients that arrive one after another are each served at once by the live stream
// out of rotation while the url in rotation never speaks HTTP/2, and the replacement dials it once.
func TestGRPCJoin_ClientsArrivingInTurnAreEachServedAtOnce(t *testing.T) {
	nodeA := startFakeStreamingUpstream(t)
	hang, dials := hangingListener(t)
	cfg := DefaultGRPCStreamingConfig()
	cfg.ConnectionTimeout = 300 * time.Millisecond
	endpoints := []*common.NodeUrl{
		{Url: "grpc://" + nodeA.addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
		{Url: "grpc://" + hang, GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
	}
	manager := NewDirectGRPCSubscriptionManager(nil, "SUI", spectypes.APIInterfaceGrpc, endpoints, nil, nil, cfg)
	defer manager.Stop()
	pool, err := manager.getOrCreatePool(endpoints[0])
	require.NoError(t, err)
	pool.descriptors.cache.Store("grpc.reflection.v1.ServerReflection.ServerReflectionInfo", streamingMethodDescriptor(t))

	message := newGrpcSubscriptionMessage(t)
	_, _, err = manager.StartSubscription(context.Background(), message, "dapp", "1.1.1.1", "stream-first", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, nodeA)
	ranks := map[string]int{endpoints[0].Url: 2}
	manager.SetURLLendRank(func(url string) int { return ranks[url] })

	const clients = 3
	for i := 0; i < clients; i++ {
		uid := "stream-in-turn-" + string(rune('a'+i))
		start := time.Now()
		_, _, err := manager.StartSubscription(context.Background(), message, "dapp", "2.2.2.2", uid, nil)
		latency := time.Since(start)
		require.NoError(t, err, "client %d", i)
		require.Equal(t, endpoints[0].Url, grpcEndpointOfClient(manager, manager.ClientKey("dapp", "2.2.2.2", uid)), "client %d", i)
		require.Less(t, latency, cfg.ConnectionTimeout/2, "client %d waited for the attempt at the node in rotation", i)
	}
	require.Eventually(t, func() bool { return grpcNoOpenInFlight(manager) }, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, int32(1), dials.Load(), "one replacement attempt for the request")
}

// halfSilentWSNode answers the first eth_subscribe on each socket and pushes on it, and never
// answers a later request on that socket: a node that keeps the feeds it serves flowing but takes no
// new subscription on the connection. ignored counts the requests it left unanswered.
func halfSilentWSNode(t *testing.T) (url string, ignored *atomic.Int32) {
	t.Helper()
	ignored = &atomic.Int32{}
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		var writeMu sync.Mutex
		write := func(v any) error {
			b, _ := json.Marshal(v)
			writeMu.Lock()
			defer writeMu.Unlock()
			return conn.WriteMessage(websocket.TextMessage, b)
		}
		socketDone := make(chan struct{})
		defer close(socketDone)
		answered := false
		for {
			_, frame, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var request struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
			}
			if json.Unmarshal(frame, &request) != nil {
				continue
			}
			if request.Method != "eth_subscribe" || answered {
				ignored.Add(1)
				continue
			}
			answered = true
			id := "0x" + strings.Repeat("c", 32)
			_ = write(map[string]any{"jsonrpc": "2.0", "id": request.ID, "result": id})
			go func() {
				ticker := time.NewTicker(20 * time.Millisecond)
				defer ticker.Stop()
				for {
					select {
					case <-socketDone:
						return
					case <-ticker.C:
						push := map[string]any{"subscription": id, "result": map[string]any{"number": "0x1"}}
						_ = write(map[string]any{"jsonrpc": "2.0", "method": "eth_subscription", "params": push})
					}
				}
			}()
		}
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http"), ignored
}

// goroutinesRunning counts the goroutines whose stack holds fn.
func goroutinesRunning(fn string) int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	count := 0
	for _, goroutine := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(goroutine, fn) {
			count++
		}
	}
	return count
}

// A subscribe abandoned on a connection that carries another subscription holds no goroutine past
// its budget: rpcclient ends a subscription whose reply comes after its caller gave up (MAG-6043),
// so nothing waits for the answer. The node in rotation serves a feed on its connection and never
// answers a new subscribe there, so the replacement for another feed abandons one on it. The
// clients of that feed are served at once. Before, every abandoned subscribe parked two goroutines
// for as long as the connection lived, waiting for an answer that never came.
func TestWSJoin_AnAbandonedSubscribeOnABusyConnectionHoldsNoGoroutinePastItsBudget(t *testing.T) {
	nodeA := newMockSubscriptionServer()
	nodeA.messageInterval = 20 * time.Millisecond
	t.Cleanup(nodeA.Close)
	nodeB, ignored := halfSilentWSNode(t)
	manager, ranks := lastChanceWSManager(t, nodeA.URL(), nodeB)

	ranks.Store(&map[string]int{nodeA.URL(): 2})
	held := lastChanceSubscribe(context.Background(), manager, "busy-feed") // its subscription is node B's one
	require.NoError(t, held.err)
	require.Equal(t, nodeB, held.servedFrom)
	ranks.Store(&map[string]int{})
	logs := []any{"logs", map[string]any{"address": "0x0000000000000000000000000000000000000009"}}
	first := lastChanceSubscribeTo(context.Background(), manager, "logs-first", logs)
	require.NoError(t, first.err)
	require.Equal(t, nodeA.URL(), first.servedFrom)

	ranks.Store(&map[string]int{nodeA.URL(): 2})
	const budget = 150 * time.Millisecond
	pool := manager.GetOrCreatePool(&common.NodeUrl{Url: nodeB})
	pool.dialTimeout = budget

	const clients = 6
	for i := 0; i < clients; i++ {
		client := lastChanceSubscribeTo(context.Background(), manager, "logs-"+string(rune('a'+i)), logs)
		require.NoError(t, client.err, "client %d", i)
		require.Equal(t, nodeA.URL(), client.servedFrom, "client %d", i)
	}
	require.Eventually(t, func() bool { return ignored.Load() >= 1 }, 5*time.Second, 10*time.Millisecond,
		"the replacement's subscribe never reached node B")
	require.Equal(t, 1, pool.ConnectionCount(), "the connection carrying the other feed stays")

	require.Eventually(t, func() bool { return goroutinesRunning("(*DirectWSSubscriptionManager).subscribeWithin") == 0 },
		2*budget+time.Second, 10*time.Millisecond, "abandoned subscribes still hold goroutines past their budget")

	heldKey := manager.CreateWebSocketConnectionUniqueKey("dapp", "10.0.0.1", "busy-feed")
	manager.lock.RLock()
	defer manager.lock.RUnlock()
	onB := false
	for _, sub := range manager.activeSubscriptions {
		if _, on := sub.connectedClients[heldKey]; on {
			onB = upstreamURLOf(sub) == nodeB
		}
	}
	require.True(t, onB, "the feed node B serves keeps its client")
}

// The gRPC join at once moves past a stream that is going away. Two streams for the params are left
// out of rotation: the one on the url selection's walk reaches first has lost its last client and
// waits for its listener to release it, and the other is live. The client joins the live stream.
// Before, the last chance tried the first stream alone, and the client got the dial's error while a
// live stream was there.
func TestGRPCJoin_TheLastChanceMovesPastAStreamThatIsGoingAway(t *testing.T) {
	nodeA, nodeC := startFakeStreamingUpstream(t), startFakeStreamingUpstream(t)
	hang, _ := hangingListener(t)
	cfg := DefaultGRPCStreamingConfig()
	cfg.ConnectionTimeout = 300 * time.Millisecond
	endpoints := []*common.NodeUrl{
		{Url: "grpc://" + nodeA.addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
		{Url: "grpc://" + nodeC.addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
		{Url: "grpc://" + hang, GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
	}
	manager := NewDirectGRPCSubscriptionManager(nil, "SUI", spectypes.APIInterfaceGrpc, endpoints, nil, nil, cfg)
	defer manager.Stop()
	pool, err := manager.getOrCreatePool(endpoints[1])
	require.NoError(t, err)
	pool.descriptors.cache.Store("grpc.reflection.v1.ServerReflection.ServerReflectionInfo", streamingMethodDescriptor(t))

	ranks := atomic.Pointer[map[string]int]{}
	ranks.Store(&map[string]int{endpoints[0].Url: 2, endpoints[2].Url: 2})
	manager.SetURLLendRank(func(url string) int { return (*ranks.Load())[url] })
	message := newGrpcSubscriptionMessage(t)
	_, _, err = manager.StartSubscription(context.Background(), message, "dapp", "1.1.1.1", "stream-on-c", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, nodeC)
	paramsKey := onlyRegisteredSubscriptionKey(t, manager)

	// A stream on node A for the same params, released by its last client and not yet by its
	// listener: still listed, and it turns a join away.
	goingCtx, goingCancel := context.WithCancel(context.Background())
	goingCancel()
	going, _ := newTestGRPCSub(goingCtx, goingCancel, "dapp:9.9.9.9:departed")
	going.endpointURL = endpoints[0].Url
	going.cleanedUp.Store(true)
	going.connectedClients = nil
	manager.lock.Lock()
	manager.registerSubscriptionLocked(paramsKey, going)
	manager.lock.Unlock()

	// Node A head-stalled, node C switched off: the walk reaches A first. The url in rotation hangs.
	ranks.Store(&map[string]int{endpoints[0].Url: 1, endpoints[1].Url: 2})
	_, replies, err := manager.StartSubscription(context.Background(), message, "dapp", "2.2.2.2", "stream-joiner", nil)
	require.NoError(t, err, "a live stream for the params is left, so the client is not given the dial's error")
	require.Equal(t, endpoints[1].Url, grpcEndpointOfClient(manager, manager.ClientKey("dapp", "2.2.2.2", "stream-joiner")))
	nodeC.messages <- marshalStreamPayload(t, "from-c")
	require.Equal(t, "from-c", awaitStreamPayload(t, replies))
}
