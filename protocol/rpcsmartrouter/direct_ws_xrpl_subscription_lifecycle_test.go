package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
)

// streamingRippled answers as rippled's WebSocket API does, for the subscriptions an XRP Ledger
// client follows over time: the "ledger" and "transactions" streams, accounts, and order books.
// Every tick its ledger advances, and each socket pushes one frame for each thing it follows, which
// names the socket. A subscribe for "ledger" alone is answered with the current ledger, and one for
// a book with "snapshot": true with the book as it stands, at the current ledger. Its answer to an
// unsubscribe is set per node: "ok" drops the subscription, "refuse" answers tooBusy, as rippled
// does when its job queue is full, and goes on pushing, and "silent" never answers and goes on
// pushing.
type streamingRippled struct {
	server   *httptest.Server
	upgrader websocket.Upgrader
	unsub    string

	mu           sync.Mutex
	ledger       int
	sockets      []*streamingSocket
	subscribes   int
	unsubscribes int
	paused       bool
	done         chan struct{}
}

type streamingSocket struct {
	index   int
	conn    *websocket.Conn
	writeMu sync.Mutex
	mu      sync.Mutex
	follows map[string]bool
	closed  bool
}

func newStreamingRippled(t *testing.T, unsub string) *streamingRippled {
	t.Helper()
	node := &streamingRippled{unsub: unsub, ledger: 1000, done: make(chan struct{})}
	node.server = httptest.NewServer(http.HandlerFunc(node.serve))
	go node.tick()
	t.Cleanup(func() { close(node.done); node.server.Close() })
	return node
}

func (n *streamingRippled) URL() string { return "ws" + strings.TrimPrefix(n.server.URL, "http") }

func (n *streamingRippled) currentLedger() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.ledger
}

func (n *streamingRippled) socketCount() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.sockets)
}

func (n *streamingRippled) subscribeCount() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.subscribes
}

func (n *streamingRippled) unsubscribeCount() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.unsubscribes
}

// socketFollowing returns the socket that follows what, the latest one when several did.
func (n *streamingRippled) socketFollowing(what string) *streamingSocket {
	n.mu.Lock()
	sockets := append([]*streamingSocket(nil), n.sockets...)
	n.mu.Unlock()
	for i := len(sockets) - 1; i >= 0; i-- {
		sock := sockets[i]
		sock.mu.Lock()
		follows := sock.follows[what] && !sock.closed
		sock.mu.Unlock()
		if follows {
			return sock
		}
	}
	return nil
}

func (n *streamingRippled) serve(w http.ResponseWriter, r *http.Request) {
	conn, err := n.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	n.mu.Lock()
	sock := &streamingSocket{index: len(n.sockets), conn: conn, follows: map[string]bool{}}
	n.sockets = append(n.sockets, sock)
	n.mu.Unlock()
	defer func() {
		sock.mu.Lock()
		sock.closed = true
		sock.mu.Unlock()
		conn.Close()
	}()
	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			return
		}
		var req map[string]json.RawMessage
		if json.Unmarshal(data, &req) != nil {
			return
		}
		n.answer(sock, req)
	}
}

// bookKey is what a socket follows for one book of a subscribe.
func bookKey(book map[string]interface{}) string {
	pays, _ := json.Marshal(book["taker_pays"])
	gets, _ := json.Marshal(book["taker_gets"])
	return "book:" + string(pays) + "/" + string(gets)
}

func (n *streamingRippled) answer(sock *streamingSocket, req map[string]json.RawMessage) {
	var method string
	_ = json.Unmarshal(req["command"], &method)
	id := string(req["id"])
	var streams, accounts []string
	var books []map[string]interface{}
	_ = json.Unmarshal(req["streams"], &streams)
	_ = json.Unmarshal(req["accounts"], &accounts)
	_ = json.Unmarshal(req["books"], &books)
	follows := make([]string, 0, len(streams)+len(accounts)+len(books))
	for _, stream := range streams {
		if stream != "ledger" && stream != "transactions" {
			_ = sock.write(`{"error":"malformedStream","error_code":71,"error_message":"Stream malformed.","id":` + id + `,"status":"error","type":"response"}`)
			return
		}
		follows = append(follows, stream)
	}
	for _, account := range accounts {
		follows = append(follows, "account:"+account)
	}
	snapshot := false
	for _, book := range books {
		follows = append(follows, bookKey(book))
		if asked, _ := book["snapshot"].(bool); asked {
			snapshot = true
		}
	}
	switch method {
	case "subscribe":
		n.mu.Lock()
		n.subscribes++
		n.mu.Unlock()
		sock.mu.Lock()
		for _, what := range follows {
			sock.follows[what] = true
		}
		sock.mu.Unlock()
		switch {
		case snapshot:
			_ = sock.write(fmt.Sprintf(`{"id":%s,"result":{"ledger_index":%d,"offers":[{"quality":"%d"}]},"status":"success","type":"response"}`, id, n.currentLedger(), n.currentLedger()))
		case len(streams) == 1 && streams[0] == "ledger" && len(accounts) == 0 && len(books) == 0:
			_ = sock.write(fmt.Sprintf(`{"id":%s,"result":{"ledger_index":%d},"status":"success","type":"response"}`, id, n.currentLedger()))
		default:
			_ = sock.write(`{"id":` + id + `,"result":{},"status":"success","type":"response"}`)
		}
	case "unsubscribe":
		n.mu.Lock()
		n.unsubscribes++
		n.mu.Unlock()
		switch n.unsub {
		case "refuse":
			_ = sock.write(`{"error":"tooBusy","error_code":9,"error_message":"The server is too busy to help you now.","id":` + id + `,"status":"error","type":"response"}`)
		case "silent":
		default:
			sock.mu.Lock()
			for _, what := range follows {
				delete(sock.follows, what)
			}
			sock.mu.Unlock()
			_ = sock.write(`{"id":` + id + `,"result":{},"status":"success","type":"response"}`)
		}
	default:
		_ = sock.write(`{"error":"unknownCmd","error_code":32,"error_message":"Unknown method.","id":` + id + `,"status":"error","type":"response"}`)
	}
}

// pause stops the node's ticks, its ledger and its pushes, until resume is called.
func (n *streamingRippled) pause() (resume func()) {
	n.mu.Lock()
	n.paused = true
	n.mu.Unlock()
	return func() {
		n.mu.Lock()
		n.paused = false
		n.mu.Unlock()
	}
}

func (n *streamingRippled) tick() {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-n.done:
			return
		case <-ticker.C:
		}
		n.mu.Lock()
		if n.paused {
			n.mu.Unlock()
			continue
		}
		n.ledger++
		ledger := n.ledger
		sockets := append([]*streamingSocket(nil), n.sockets...)
		n.mu.Unlock()
		for _, sock := range sockets {
			sock.mu.Lock()
			if sock.closed {
				sock.mu.Unlock()
				continue
			}
			follows := make([]string, 0, len(sock.follows))
			for what := range sock.follows {
				follows = append(follows, what)
			}
			sock.mu.Unlock()
			sort.Strings(follows)
			for _, what := range follows {
				_ = sock.write(streamingFrame(what, ledger, sock.index))
			}
		}
	}
}

// streamingFrame is the push a socket that follows what sends at ledger.
func streamingFrame(what string, ledger, socket int) string {
	switch {
	case what == "ledger":
		return fmt.Sprintf(`{"type":"ledgerClosed","ledger_index":%d,"socket":%d}`, ledger, socket)
	case what == "transactions":
		return fmt.Sprintf(`{"type":"transaction","ledger_index":%d,"socket":%d}`, ledger, socket)
	case strings.HasPrefix(what, "account:"):
		return fmt.Sprintf(`{"type":"transaction","account":%q,"ledger_index":%d,"socket":%d}`, strings.TrimPrefix(what, "account:"), ledger, socket)
	default:
		return fmt.Sprintf(`{"type":"transaction","book":true,"ledger_index":%d,"socket":%d}`, ledger, socket)
	}
}

func (s *streamingSocket) write(frame string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return s.conn.WriteMessage(websocket.TextMessage, []byte(frame))
}

func streamingManager(t *testing.T, config *WebsocketConfig, urls ...string) *DirectWSSubscriptionManager {
	t.Helper()
	endpoints := make([]*common.NodeUrl, 0, len(urls))
	for _, url := range urls {
		endpoints = append(endpoints, &common.NodeUrl{Url: url})
	}
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "XRP", "jsonrpc", endpoints, nil, &tallyOptimizer{}, config)
	t.Cleanup(manager.Close)
	return manager
}

func accountParams(account string) interface{} {
	return []interface{}{map[string]interface{}{"accounts": []interface{}{account}}}
}

func bookSnapshotParams() interface{} {
	return []interface{}{map[string]interface{}{"books": []interface{}{map[string]interface{}{
		"taker_pays": map[string]interface{}{"currency": "XRP"},
		"taker_gets": map[string]interface{}{"currency": "USD", "issuer": "rIssuer"},
		"snapshot":   true,
	}}}}
}

// pushLog is what drainPushes saw on one client's stream: the pushes from each socket, and whether
// the stream was closed.
type pushLog struct {
	mu      sync.Mutex
	sockets map[int]int
	closed  bool
}

// drainPushes reads a client's stream in the background, so the client is never dropped as a slow
// consumer while a test waits on something else.
func drainPushes(pushes <-chan *pairingtypes.RelayReply) *pushLog {
	log := &pushLog{sockets: map[int]int{}}
	go func() {
		for push := range pushes {
			var frame struct {
				Socket *int `json:"socket"`
			}
			if json.Unmarshal(push.Data, &frame) == nil && frame.Socket != nil {
				log.mu.Lock()
				log.sockets[*frame.Socket]++
				log.mu.Unlock()
			}
		}
		log.mu.Lock()
		log.closed = true
		log.mu.Unlock()
	}()
	return log
}

func (l *pushLog) from(socket int) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.sockets[socket]
}

func (l *pushLog) wasClosed() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.closed
}

// framesFrom collects count pushes and tallies them by type.
func framesFrom(t *testing.T, pushes <-chan *pairingtypes.RelayReply, count int) map[string]int {
	t.Helper()
	types := map[string]int{}
	for range count {
		types[frameType(t, nextPushTo(t, pushes))]++
	}
	return types
}

// The last client's unsubscribe ends an XRP Ledger subscription's connection, whatever the node
// answers. A push on it names no subscription, so a connection handed to the next subscription
// delivered what the node still sent for the last one: after a refused unsubscribe (rippled answers
// tooBusy when its job queue is full) or one it never answered, the next client received another
// subscription's stream. The connection is closed instead, and the next subscription dials one.
func TestXRPLSubscription_TheNextSubscriptionNeverGetsTheLastOnesStream(t *testing.T) {
	for _, tc := range []struct {
		name  string
		unsub string
		leave func(t *testing.T, manager *DirectWSSubscriptionManager)
	}{
		{"the node refused the unsubscribe", "refuse", func(t *testing.T, manager *DirectWSSubscriptionManager) {
			_, err := manager.Unsubscribe(context.Background(), xrplRequest(t, "unsubscribe", `2`, streamsParams("transactions")), "dapp", "10.0.0.1", "ws-a", nil)
			require.NoError(t, err, "the node's refusal is forwarded as its reply")
		}},
		{"the node never answered the unsubscribe", "silent", func(t *testing.T, manager *DirectWSSubscriptionManager) {
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()
			_, err := manager.Unsubscribe(ctx, xrplRequest(t, "unsubscribe", `2`, streamsParams("transactions")), "dapp", "10.0.0.1", "ws-a", nil)
			require.Error(t, err)
		}},
		{"the client's socket closed and the node refused the teardown", "refuse", func(t *testing.T, manager *DirectWSSubscriptionManager) {
			require.NoError(t, manager.UnsubscribeAll(context.Background(), "dapp", "10.0.0.1", "ws-a", nil))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withFreshRelayHoldoff(t)
			node := newStreamingRippled(t, tc.unsub)
			manager := streamingManager(t, nil, node.URL())

			_, aPushes, err := subscribeXRPL(t, manager, "ws-a", `1`, streamsParams("transactions"))
			require.NoError(t, err)
			require.Equal(t, "transaction", frameType(t, nextPushTo(t, aPushes)))
			first := node.socketFollowing("transactions")
			require.NotNil(t, first)

			// The next client subscribes as soon as the last one has left, while the pool may still
			// be releasing the last subscription's connection: whenever it comes, it never gets that
			// connection (TestConnPool_ATakeDuringAnExclusiveReleaseNeverGetsTheConnectionLeaving).
			tc.leave(t, manager)

			_, bPushes, err := subscribeXRPL(t, manager, "ws-b", `1`, streamsParams("ledger"))
			require.NoError(t, err)
			require.Equal(t, 2, node.socketCount(), "the next subscription dialed a connection of its own")
			types := framesFrom(t, bPushes, 20)
			require.Zero(t, types["transaction"], "client B, who follows the ledger, got another subscription's stream: %v", types)
			require.Eventually(t, func() bool {
				first.mu.Lock()
				defer first.mu.Unlock()
				return first.closed
			}, 5*time.Second, 10*time.Millisecond, "the last subscription's connection is closed, which ends its stream on the node")
		})
	}
}

// poolSlotsOf is the slots the manager's pool for url holds, or -1 with no pool.
func poolSlotsOf(manager *DirectWSSubscriptionManager, url string) int32 {
	manager.lock.RLock()
	pool := manager.upstreamPools[url]
	manager.lock.RUnlock()
	if pool == nil {
		return -1
	}
	return pool.TotalSubscriptions()
}

// A url whose every connection carries a subscription takes no part in selection while it stays
// full, so a subscription goes to another url with room, a client's whose affinity names the full
// url included. A url's pool was not something selection knew of, so it kept choosing the full url
// while another stood idle. Nothing is held against the full url, and it is chosen again once a
// subscription on it ends.
func TestXRPLSubscription_AFullURLSendsTheSubscriptionToAnotherURL(t *testing.T) {
	registry := withFreshRelayHoldoff(t)
	nodeA := newStreamingRippled(t, "ok")
	nodeB := newStreamingRippled(t, "ok")
	manager := streamingManager(t, nil, nodeA.URL(), nodeB.URL())

	// Two clients fill the first url: nine account subscriptions, five and four, five being as many
	// as one client may hold, and a subscription to streams on the last connection, which account
	// subscriptions leave free. Each client's affinity keeps its subscriptions on the url it got
	// first.
	for i := range 9 {
		client := fmt.Sprintf("10.0.0.%d", 1+i/5)
		_, pushes, err := subscribeXRPLFrom(t, manager, client, "ws-"+client, `1`, accountParams(fmt.Sprintf("rAccount%02d", i)))
		require.NoError(t, err, "subscribe %d", i)
		drainPushes(pushes)
	}
	_, pushes, err := subscribeXRPLFrom(t, manager, "10.0.0.2", "ws-10.0.0.2", `1`, streamsParams("transactions"))
	require.NoError(t, err)
	drainPushes(pushes)
	require.Equal(t, 10, nodeA.socketCount())
	require.Zero(t, nodeB.socketCount())

	// The first of them leaves one subscription, and a third client subscribes.
	_, err = manager.Unsubscribe(context.Background(), xrplRequest(t, "unsubscribe", `2`, accountParams("rAccount00")), "dapp", "10.0.0.1", "ws-10.0.0.1", nil)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return poolSlotsOf(manager, nodeA.URL()) == 9 }, 5*time.Second, 10*time.Millisecond)
	_, pushes, err = subscribeXRPLFrom(t, manager, "10.0.0.3", "ws-10.0.0.3", `1`, streamsParams("ledger"))
	require.NoError(t, err)
	require.Equal(t, "ledgerClosed", frameType(t, nextPushTo(t, pushes)))
	require.Equal(t, 11, nodeA.socketCount(), "a url with room is chosen again: the first url had a place free")

	// The first url is full again. The third client (its affinity names the full url) and a fourth
	// subscribe to one account, one after the other.
	for _, client := range []string{"10.0.0.3", "10.0.0.4"} {
		_, pushes, err := subscribeXRPLFrom(t, manager, client, "ws-"+client, `1`, accountParams("rAccount20"))
		require.NoError(t, err, "%s: a url with room is left", client)
		drainPushes(pushes)
	}
	require.Equal(t, 11, nodeA.socketCount())
	require.Equal(t, 1, nodeB.socketCount(), "both landed on the url with room, the second by joining the first")
	require.False(t, registry.HeldOff(nodeA.URL(), nodeA.URL()), "nothing is held against the full url")
}

// A subscribe the router refused itself sent nothing, so its relay record names no upstream: relay_end
// writes it as rejected before dispatch, with no attempt. It said a request had gone to the node.
func TestXRPLSubscription_ARefusalWithEveryConnectionTakenRecordsNothingSent(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newStreamingRippled(t, "ok")
	config := DefaultWebsocketConfig()
	config.UpstreamPoolMaxConnections = 1
	manager := streamingManager(t, config, node.URL())

	_, _, err := subscribeXRPL(t, manager, "ws-a", `1`, streamsParams("ledger"))
	require.NoError(t, err)

	ctx := chainlib.WithSubscriptionUpstream(context.Background())
	_, _, err = manager.StartSubscription(ctx, xrplRequest(t, "subscribe", `1`, streamsParams("transactions")), "dapp", "10.0.0.2", "ws-b", nil)
	require.ErrorIs(t, err, ErrNoFreeUpstreamConnection)
	record := chainlib.SubscriptionUpstreamFrom(ctx).Record()
	require.False(t, record.Sent, "nothing was sent")
	require.Empty(t, record.Upstream, "and no node is named")
}

// With every connection of the url taken, a subscription whose stream rpcclient gave up on (its
// queue overflowed, on a connection that stays up) is restored on a connection of its own. Its old
// connection held its slot, so the pool refused the restore one and the subscription was given up,
// its client's stream closed.
func TestXRPLSubscription_ARestoreWithEveryConnectionTakenKeepsTheSubscription(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newStreamingRippled(t, "ok")
	manager := streamingManager(t, nil, node.URL())

	// Nine account subscriptions, and a subscription to streams on the last connection, which
	// account subscriptions leave free.
	var victim *pushLog
	for i := range 9 {
		_, pushes, err := subscribeXRPLFrom(t, manager, fmt.Sprintf("10.0.0.%d", 1+i), fmt.Sprintf("ws-%d", i), `1`, accountParams(fmt.Sprintf("rAccount%02d", i)))
		require.NoError(t, err)
		log := drainPushes(pushes)
		if i == 0 {
			victim = log
		}
	}
	_, pushes, err := subscribeXRPLFrom(t, manager, "10.0.0.10", "ws-9", `1`, streamsParams("ledger"))
	require.NoError(t, err)
	drainPushes(pushes)
	require.Equal(t, 10, node.socketCount(), "every connection the pool may open is taken")
	activeSub, hashedParams := subscriptionFollowing(t, manager, "rAccount00")
	old := node.socketFollowing("account:rAccount00")
	require.NotNil(t, old)

	// The flood holds the manager's lock, and the node's pushes to the other nine subscriptions
	// would queue behind it. On a slow machine the flood takes seconds, and when the lock is
	// released those pushes reach their clients at once, past the slow-consumer limit.
	resume := node.pause()
	overflowXRPLSubscription(t, manager, activeSub, old)
	resume()

	require.Eventually(t, func() bool { return node.subscribeCount() == 11 }, 10*time.Second, 10*time.Millisecond, "the subscription was opened again")
	manager.lock.RLock()
	_, stillActive := manager.activeSubscriptions[hashedParams]
	manager.lock.RUnlock()
	require.True(t, stillActive, "the subscription is restored, not given up")
	restored := node.socketFollowing("account:rAccount00")
	require.NotNil(t, restored)
	require.NotSame(t, old, restored, "on a connection of its own")
	require.Eventually(t, func() bool {
		old.mu.Lock()
		defer old.mu.Unlock()
		return old.closed
	}, 5*time.Second, 10*time.Millisecond, "the old connection is closed, which ends its stream on the node")

	// The client's stream goes on, from the new connection.
	require.Eventually(t, func() bool { return victim.from(restored.index) > 0 }, 10*time.Second, 10*time.Millisecond,
		"no push from the restored subscription reached the client")
	require.False(t, victim.wasClosed(), "the client's stream was closed")
	require.Zero(t, node.unsubscribeCount(), "closing the old connection ended its subscription; the node was not told")
}

// subscriptionFollowing returns the subscription whose params name what, and its key.
func subscriptionFollowing(t *testing.T, manager *DirectWSSubscriptionManager, what string) (*directActiveSubscription, string) {
	t.Helper()
	manager.lock.RLock()
	defer manager.lock.RUnlock()
	for hashedParams, sub := range manager.activeSubscriptions {
		if strings.Contains(string(sub.subscriptionParams), what) {
			return sub, hashedParams
		}
	}
	t.Fatalf("no subscription follows %s", what)
	return nil, ""
}

// overflowXRPLSubscription makes rpcclient give up on activeSub's stream with
// ErrSubscriptionQueueOverflow on a connection that stays up: while the manager's lock holds the
// listener in routeMessageToClients, the node sends more on the subscription's socket than
// rpcclient queues for one subscription. The listener sees the overflow once the lock is released,
// and hands the subscription to the restore.
func overflowXRPLSubscription(t *testing.T, manager *DirectWSSubscriptionManager, activeSub *directActiveSubscription, sock *streamingSocket) {
	t.Helper()
	manager.lock.RLock()
	upstreamSub := activeSub.upstreamSubscription
	manager.lock.RUnlock()
	require.Eventually(t, func() bool { return forwarderAlive(upstreamSub) }, 5*time.Second, time.Millisecond)

	manager.lock.Lock()
	unlock := sync.OnceFunc(manager.lock.Unlock)
	defer unlock()
	for i := range 20500 {
		require.NoError(t, sock.write(fmt.Sprintf(`{"type":"transaction","account":"rAccount00","flood":%d,"socket":%d}`, i, sock.index)))
	}
	require.Eventually(t, func() bool { return !forwarderAlive(upstreamSub) }, 10*time.Second, 5*time.Millisecond, "rpcclient never gave up on the subscription's queue")
	unlock()
}

// A subscribe that asks for an order book's snapshot is answered with the book as it stood when that
// subscribe reached the node, so a client who asks for it later gets an upstream subscription and an
// answer of its own, not the first client's. A subscribe that asks for no snapshot is shared, and a
// client who joins is answered with the result of the subscribe that opened it.
func TestXRPLSubscription_ASnapshotIsNeverHandedToAClientWhoAsksLater(t *testing.T) {
	ledgerOf := func(t *testing.T, reply *pairingtypes.RelayReply) int {
		t.Helper()
		var answer struct {
			Result struct {
				LedgerIndex int `json:"ledger_index"`
			} `json:"result"`
		}
		require.NoError(t, json.Unmarshal(reply.Data, &answer))
		return answer.Result.LedgerIndex
	}

	t.Run("a book's snapshot", func(t *testing.T) {
		withFreshRelayHoldoff(t)
		node := newStreamingRippled(t, "ok")
		manager := streamingManager(t, nil, node.URL())

		first, firstPushes, err := subscribeXRPL(t, manager, "ws-1", `1`, bookSnapshotParams())
		require.NoError(t, err)
		require.Eventually(t, func() bool { return node.currentLedger() >= ledgerOf(t, first)+5 }, 5*time.Second, 5*time.Millisecond)

		later, laterPushes, err := subscribeXRPL(t, manager, "ws-2", `1`, bookSnapshotParams())
		require.NoError(t, err)
		require.GreaterOrEqual(t, ledgerOf(t, later), ledgerOf(t, first)+5, "the later client got the book as it stands now")
		require.Equal(t, 2, node.subscribeCount(), "each asked the node")
		require.Equal(t, 2, node.socketCount())

		// Each is its own client's: one leaving does not end the other's.
		_, err = manager.Unsubscribe(context.Background(), xrplRequest(t, "unsubscribe", `2`, bookSnapshotParams()), "dapp", "10.0.0.1", "ws-1", nil)
		require.NoError(t, err)
		drainPushes(firstPushes)
		require.Equal(t, "transaction", frameType(t, nextPushTo(t, laterPushes)))
	})

	t.Run("control: a stream without a snapshot is shared", func(t *testing.T) {
		withFreshRelayHoldoff(t)
		node := newStreamingRippled(t, "ok")
		manager := streamingManager(t, nil, node.URL())

		first, _, err := subscribeXRPL(t, manager, "ws-1", `1`, streamsParams("ledger"))
		require.NoError(t, err)
		require.Eventually(t, func() bool { return node.currentLedger() >= ledgerOf(t, first)+5 }, 5*time.Second, 5*time.Millisecond)

		joined, _, err := subscribeXRPL(t, manager, "ws-2", `1`, streamsParams("ledger"))
		require.NoError(t, err)
		require.Equal(t, ledgerOf(t, first), ledgerOf(t, joined), "a client who joins is answered with the first subscribe's result")
		require.Equal(t, 1, node.subscribeCount())
	})
}
