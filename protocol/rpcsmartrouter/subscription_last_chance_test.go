package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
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

// The tests below are MAG-5405's last chance under load: a live subscription for the params is on
// a node out of rotation, the node in rotation cannot take a new one, and several clients arrive
// at once. Only the first tries the node in rotation; the clients waiting on it take the last
// chance when it fails, rather than each repeating the attempt.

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
	body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": "eth_subscribe", "params": []any{"newHeads"}, "id": 1})
	msg := &mockWSProtocolMessageWithRawData{
		mockWSProtocolMessage: mockWSProtocolMessage{method: "eth_subscribe", params: []any{"newHeads"}},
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

// requireServedByTheLastChance fails unless every client was served from the node out of rotation,
// and fast: a client waiting on the attempt at the node in rotation waits for that one attempt and
// no more. Serialized, the last of n clients would wait n attempts.
func requireServedByTheLastChance(t *testing.T, results []lastChanceResult, outOfRotation string, attempt time.Duration) {
	t.Helper()
	for i, result := range results {
		require.NoError(t, result.err, "client %d", i)
		require.Equal(t, outOfRotation, result.servedFrom, "client %d is on the live subscription out of rotation", i)
		require.Less(t, result.latency, 2*attempt, "client %d waited for more than the one attempt at the node in rotation", i)
	}
}

// The node in rotation takes the TCP connection and never answers the WebSocket upgrade, so its
// dial runs out the pool's dial timeout (30s in production). Five clients arrive at once: one
// dials it, and the other four take the last chance as soon as that dial fails. Before, each
// waiter became the next creator and dialed it again, so the clients were served one dial timeout
// apart.
func TestWSJoin_WaitersTakeTheLastChanceWhenTheUrlInRotationHangs(t *testing.T) {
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
	requireServedByTheLastChance(t, results, nodeA.URL(), dialTimeout)
	require.Equal(t, int32(1), dials.Load(), "only the first client dialed the node in rotation")
	require.Equal(t, 1, subscribeCalls(nodeA), "every client shares the one subscription out of rotation")
}

// The node in rotation upgrades the WebSocket and never answers the subscribe. The subscribe is
// bounded by the pool's dial timeout, the only budget the pool gives a node to answer, so the
// client attempting it takes the last chance when it runs out, and the clients waiting on it with
// it. Before, the subscribe waited on the client's context alone, which the ingress gives no
// deadline: no client got an answer until its socket died.
func TestWSJoin_WaitersTakeTheLastChanceWhenTheUrlInRotationNeverAnswersTheSubscribe(t *testing.T) {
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
	done := make(chan []lastChanceResult, 1)
	go func() {
		done <- concurrentLastChance(clients, func(i int) lastChanceResult {
			// The contexts carry no deadline, as the ingress's frame context carries none.
			return lastChanceSubscribe(context.Background(), manager, "joiner-"+string(rune('a'+i)))
		})
	}()
	var results []lastChanceResult
	select {
	case results = <-done:
	case <-time.After(20 * budget): // the test's own watchdog, far past the bound
		t.Fatal("the clients were still waiting on the node in rotation's subscribe")
	}
	requireServedByTheLastChance(t, results, nodeA.URL(), 2*budget) // a dial, then the subscribe
	require.Equal(t, int32(1), requests.Load(), "only the first client's subscribe went to the node in rotation")
}

// The gRPC half: the node in rotation takes the TCP connection and never speaks HTTP/2, so its
// dial runs out ConnectionTimeout. Three clients with the same params arrive at once; only one
// dials it. The creator that joined the live stream out of rotation used to tell its waiters it
// had opened one (it settled err == nil), so each looked for a stream to join, found none it
// could, and dialed again.
func TestGRPCJoin_WaitersTakeTheLastChanceWhenTheUrlInRotationHangs(t *testing.T) {
	nodeA := startFakeStreamingUpstream(t)
	hang, _ := hangingListener(t)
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
		require.Less(t, result.latency, 2*cfg.ConnectionTimeout, "client %d waited for more than the one dial at the node in rotation", i)
	}
	manager.lock.RLock()
	active := len(manager.activeSubscriptions)
	manager.lock.RUnlock()
	require.Equal(t, 1, active, "every client shares the one stream out of rotation")
}

// A stream limit stops a client opening a stream, not joining a live one, which opens none: the
// joins above the limit checks were already exempt. A refusal at the limit takes the last chance,
// as a failed open does. Before, it returned the limit's error while a live stream for the params
// was open on the node out of rotation.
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

// relay_end keeps the attempt that failed before the last chance: the record holds the request
// sent to the node in rotation, with its failure, beside the join, and names the joined
// subscription's node as the one that served the client. Before, the join overwrote the attempt,
// so relay_end listed none.
func TestWSJoin_TheFailedAttemptBeforeTheLastChanceIsRecorded(t *testing.T) {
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
	require.Positive(t, nodeB.refusedDials.Load(), "the node in rotation was tried")
	require.True(t, joiner.record.Joined)
	require.Equal(t, "node-a", joiner.record.Upstream, "the node whose subscription it joined served it")
	require.True(t, joiner.record.Sent, "the failed attempt is kept")
	require.Equal(t, "node-b", joiner.record.SentTo)
	require.Error(t, joiner.record.Err)
}

// With nothing in rotation left, a client goes where selection would put a new subscription: the
// best-ranked url out of rotation. It joins the live subscription on that url when there is one,
// displaced or not, and opens one there when there is none. The first node is switched off and
// holds a displaced subscription; the second is head-stalled, which selection reaches first, so a
// new client opens a subscription there rather than join the one on the switched-off node.
func TestWSJoin_WithNothingInRotationANewClientGoesWhereSelectionPutsASubscription(t *testing.T) {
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
	require.Equal(t, nodeB.URL(), third.servedFrom, "selection reaches the head-stalled url before the switched-off one")
	require.Equal(t, 1, subscribeCalls(nodeB))
}
