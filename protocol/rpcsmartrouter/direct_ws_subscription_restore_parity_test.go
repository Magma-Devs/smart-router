package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/require"
)

// TestRestoreBudget_GivesUpOnceTheBudgetIsSpent is MAG-4278 item 11's restore bound.
//
// Each WS restore spawns a fresh listener, and that listener's own failure spawns the next
// restore, so a node that accepts a subscribe and ends it immediately was re-subscribed for
// the life of the process: one round trip per cycle, forever, on every subscription it does
// this to. Nothing counted the cycles. The gRPC manager has bounded this since MAG-4177.
//
// The count is set to the budget and the subscription's connection is then dropped, which is
// the transport failure that restores. The router must give the subscription up instead: the
// client's channel closes, the node is asked for no second subscribe, and nothing is left in
// the maps, the counters or the pool.
func TestRestoreBudget_GivesUpOnceTheBudgetIsSpent(t *testing.T) {
	h := newReleaseHarness(t)
	sub := h.subscribe("ws-1")
	t.Cleanup(sub.disconnect)
	countReplies(sub)
	activeSub := h.subscriptionOf(sub.clientKey)
	require.NotNil(t, activeSub)
	require.Zero(t, activeSub.restoresWithoutProgress.Load())

	// Five restores have already failed to hold, and none of them stayed up for
	// restoreStableAfter, so nothing refills the budget.
	activeSub.restoresWithoutProgress.Store(maxRestoresWithoutProgress)
	require.Zero(t, activeSub.lastRestoredAt.Load())

	h.srv.dropConnections()

	require.True(t, channelClosed(sub.replies, 20*time.Second),
		"a subscription out of restores must be given up, not restored again")
	// The client is told why, so the ingress closes its socket and it resubscribes, instead of
	// keeping a socket nothing will push on again (MAG-5022). The reason is read once.
	require.ErrorIs(t, h.manager.SubscriptionEndError("dapp", "10.0.0.1", sub.uid), chainlib.ErrSubscriptionUpstreamLost)
	require.NoError(t, h.manager.SubscriptionEndError("dapp", "10.0.0.1", sub.uid), "a reason is read once")
	require.Eventually(t, func() bool { return h.activeSubscriptionCount() == 0 }, 10*time.Second, 10*time.Millisecond)
	require.Equal(t, 1, h.upstreamCalls("eth_subscribe"), "the node was asked to re-subscribe past the budget")
	require.False(t, h.attached(sub.clientKey))
	require.Equal(t, int64(0), h.manager.totalSubscriptions.Load())
	require.Eventually(t, func() bool { return goroutinesIn("handleUpstreamDisconnect") == 0 },
		10*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool { return goroutinesIn("listenForUpstreamMessages") == 0 },
		10*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool { return h.pooledSubscriptionCount() == 0 }, 10*time.Second, 10*time.Millisecond)
}

// TestRestoreBudget_RefillsAfterASubscriptionStaysUp: a subscription that is restored and then
// stays up has made progress, so the next failure starts from a full budget. Without the
// refill a long-lived subscription on a node that drops a connection now and then — a load
// balancer's age limit — would spend its five restores over days and then be given up on an
// ordinary reconnect.
func TestRestoreBudget_RefillsAfterASubscriptionStaysUp(t *testing.T) {
	h := newReleaseHarness(t)
	sub := h.subscribe("ws-1")
	t.Cleanup(sub.disconnect)
	countReplies(sub)
	activeSub := h.subscriptionOf(sub.clientKey)
	require.NotNil(t, activeSub)

	// Spend the budget down to its last restore, then present a subscription that committed
	// longer ago than restoreStableAfter: it was up all that time, which is progress.
	activeSub.restoresWithoutProgress.Store(maxRestoresWithoutProgress)
	activeSub.lastRestoredAt.Store(time.Now().Add(-2 * restoreStableAfter).UnixNano())
	_, oldUpstreamID := h.upstreamOf(activeSub)

	h.srv.dropConnections()
	// Wait for the restore to commit, not only for the node to see the re-subscribe: a test
	// that returned with the re-subscribe still in flight would cancel it from its cleanup.
	require.Eventually(t, func() bool {
		_, upstreamID := h.upstreamOf(activeSub)
		return upstreamID != oldUpstreamID && h.upstreamCalls("eth_subscribe") == 2
	}, 10*time.Second, 10*time.Millisecond, "the restore must run on a refilled budget")
	require.Equal(t, 1, h.activeSubscriptionCount())
	require.True(t, h.attached(sub.clientKey))
	require.Equal(t, int32(1), activeSub.restoresWithoutProgress.Load(),
		"progress resets the count, and this restore is the first against it")
	require.NoError(t, h.manager.SubscriptionEndError("dapp", "10.0.0.1", sub.uid), "a restored subscription ended nothing")
}

// TestRestoreGivesUpWhenTheNodeRefusesTheResubscribe: the socket drops, the reconnect lands, and
// the node answers the restore's subscribe with an error. The subscription is given up, and its
// client is told so, as on every other exit of a failed restore (MAG-5022).
func TestRestoreGivesUpWhenTheNodeRefusesTheResubscribe(t *testing.T) {
	h := newReleaseHarness(t)
	sub := h.subscribe("ws-1")
	t.Cleanup(sub.disconnect)
	countReplies(sub)

	h.srv.rejectSubscribes.Store(true)
	h.srv.dropConnections()

	require.True(t, channelClosed(sub.replies, 20*time.Second), "a restore the node refused must give the subscription up")
	require.Equal(t, 2, h.upstreamCalls("eth_subscribe"), "the restore asked the node once")
	require.ErrorIs(t, h.manager.SubscriptionEndError("dapp", "10.0.0.1", sub.uid), chainlib.ErrSubscriptionUpstreamLost)
	require.Eventually(t, func() bool { return h.activeSubscriptionCount() == 0 }, 10*time.Second, 10*time.Millisecond)
}

// TestRestoreGivesUpWhenTheReconnectFails: the socket drops and the node stays down past the
// pool's reconnect ladder. The subscription is given up, and its client is told so, as on every
// other exit of a failed restore (MAG-5022).
func TestRestoreGivesUpWhenTheReconnectFails(t *testing.T) {
	h := newReleaseHarness(t)
	sub := h.subscribe("ws-1")
	t.Cleanup(sub.disconnect)
	countReplies(sub)

	// A ladder of one short rung, so the reconnect runs out in milliseconds, not minutes.
	h.manager.lock.RLock()
	pool := h.manager.upstreamPools[h.srv.URL()]
	h.manager.lock.RUnlock()
	require.NotNil(t, pool)
	pool.lock.Lock()
	pool.backoff = &ExponentialBackoff{InitialInterval: time.Millisecond, MaxInterval: time.Millisecond, Multiplier: 1, MaxRetries: 1}
	pool.lock.Unlock()

	h.srv.setRefusing(true)
	h.srv.dropConnections()

	require.True(t, channelClosed(sub.replies, 20*time.Second), "a restore whose reconnect failed must give the subscription up")
	require.GreaterOrEqual(t, h.srv.refusedDials.Load(), int32(1), "the restore tried to reconnect")
	require.Equal(t, 1, h.upstreamCalls("eth_subscribe"), "no re-subscribe without a connection")
	require.ErrorIs(t, h.manager.SubscriptionEndError("dapp", "10.0.0.1", sub.uid), chainlib.ErrSubscriptionUpstreamLost)
	require.Eventually(t, func() bool { return h.activeSubscriptionCount() == 0 }, 10*time.Second, 10*time.Millisecond)
}

// TestRestoreGivesUpWhenAnExclusivePoolCannotDial: an exclusive pool (an XRP Ledger chain) skips
// the pool-wide reconnect, and each restore dials a connection of its own when it reserves one.
// With the node down past the pool's ladder that dial fails, and the subscription is given up
// there, its client told so, as on every other exit of a failed restore (MAG-5022).
func TestRestoreGivesUpWhenAnExclusivePoolCannotDial(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newRippledNode(t)
	var down atomic.Bool
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if down.Load() {
			http.Error(w, "restarting", http.StatusServiceUnavailable)
			return
		}
		node.serve(w, r)
	}))
	t.Cleanup(front.Close)
	nodeURL := "ws" + strings.TrimPrefix(front.URL, "http")
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "XRP", "jsonrpc",
		[]*common.NodeUrl{{Url: nodeURL}}, nil, &tallyOptimizer{}, nil)
	t.Cleanup(manager.Close)

	_, pushes, err := subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-1", `1`, accountParams("rLost"))
	require.NoError(t, err)
	stream := drainPushes(pushes)

	// A ladder of one short rung, so the restore's dial runs out in milliseconds, not minutes.
	manager.lock.RLock()
	pool := manager.upstreamPools[nodeURL]
	manager.lock.RUnlock()
	require.NotNil(t, pool)
	require.True(t, pool.exclusive, "an XRP Ledger chain's pool is exclusive")
	pool.lock.Lock()
	pool.backoff = &ExponentialBackoff{InitialInterval: time.Millisecond, MaxInterval: time.Millisecond, Multiplier: 1, MaxRetries: 1}
	pool.lock.Unlock()

	down.Store(true)
	node.dropAll()

	require.Eventually(t, stream.wasClosed, 20*time.Second, 10*time.Millisecond,
		"a restore that could not dial must give the subscription up")
	require.Len(t, node.requestsFor("subscribe"), 1, "no re-subscribe without a connection")
	require.ErrorIs(t, manager.SubscriptionEndError("dapp", "10.0.0.1", "ws-1"), chainlib.ErrSubscriptionUpstreamLost)
	require.Eventually(t, func() bool { return activeXRPLSubscriptions(manager) == 0 }, 10*time.Second, 10*time.Millisecond)
}

// TestSubscribeReservesItsPoolSlot is MAG-4278 item 11's reserve-on-pick.
//
// The manager used to pick a connection from the pool and count its subscription on it only
// after the node had answered the subscribe. In that window the connection carries no counted
// subscription, and maybeScaleDown closes a connection past minConnections that carries none —
// so the subscription being created on it died on a socket the pool had closed. The pool now
// counts the slot under the same lock as the pick.
func TestSubscribeReservesItsPoolSlot(t *testing.T) {
	srv := newMockSubscriptionServer()
	srv.messageInterval = time.Hour
	t.Cleanup(srv.Close)
	pool := NewUpstreamWSPool(&common.NodeUrl{Url: srv.URL()})
	t.Cleanup(func() { _ = pool.Close() })

	reserved, err := pool.ReserveConnectionForSubscription(context.Background())
	require.NoError(t, err)
	require.Equal(t, int32(1), reserved.SubscriptionCount(),
		"the slot is counted when the connection is handed out, not after the node answers")

	// A second subscription takes its own connection, and the first one's slot keeps the
	// sweep off it.
	pool.minConnections = 0
	pool.perConn = 1
	second, err := pool.ReserveConnectionForSubscription(context.Background())
	require.NoError(t, err)
	require.NotSame(t, reserved, second)
	pool.NotifySubscriptionRemoved(second) // the second subscription's subscribe fails
	require.Eventually(t, func() bool { return pool.ConnectionCount() == 1 }, 5*time.Second, 10*time.Millisecond,
		"the released connection is swept")
	require.True(t, reserved.IsHealthy(), "the reserved connection was swept out from under its subscription")
	require.Equal(t, int32(1), reserved.SubscriptionCount())

	pool.NotifySubscriptionRemoved(reserved)
	require.Equal(t, int32(0), reserved.SubscriptionCount())
}

// TestSubscribeReleasesItsPoolSlotWhenTheSubscribeFails: the reservation is made before the
// node is asked, so every failure after it has to give the slot back or the connection carries
// a subscription that does not exist and the pool can never scale it down.
func TestSubscribeReleasesItsPoolSlotWhenTheSubscribeFails(t *testing.T) {
	srv := newMockSubscriptionServer()
	srv.messageInterval = time.Hour
	t.Cleanup(srv.Close)
	manager := NewDirectWSSubscriptionManager(
		getTestMetricsManager(), "jsonrpc", "ETH", "jsonrpc",
		[]*common.NodeUrl{{Url: srv.URL()}}, nil, nil, nil,
	)
	t.Cleanup(manager.Close)
	h := &releaseHarness{t: t, srv: srv, manager: manager}

	// The node answers the subscribe with a JSON-RPC error, which createUpstreamSubscription
	// reports as a failed subscribe (MAG-2685).
	srv.rejectSubscribes.Store(true)

	body, err := json.Marshal(map[string]interface{}{
		"jsonrpc": "2.0", "method": "eth_subscribe", "params": []interface{}{"newHeads"}, "id": 1,
	})
	require.NoError(t, err)
	msg := &mockWSProtocolMessageWithRawData{
		mockWSProtocolMessage: mockWSProtocolMessage{method: "eth_subscribe", params: []interface{}{"newHeads"}},
		rawData:               body,
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	_, _, err = manager.StartSubscription(ctx, msg, "dapp", "10.0.0.1", "ws-1", nil)
	require.Error(t, err)

	require.Equal(t, int32(0), h.pooledSubscriptionCount(),
		"a failed subscribe left its reserved slot counted on the connection")
	require.Equal(t, 0, h.activeSubscriptionCount())
	require.Equal(t, int64(0), manager.totalSubscriptions.Load())
}

// TestSubscriptionCountsItsPoolSlotWhileTheNodeAnswers pins reserve-on-pick where the manager
// makes it, which TestSubscribeReservesItsPoolSlot cannot: that one drives the pool method alone,
// so a manager that went back to GetConnection and counted the slot after the node's answer would
// leave it green. Here the node holds its answer to the subscribe — first a client's, then the
// restore's after the socket drops — and the connection must already count the subscription,
// because maybeScaleDown closes a connection past minConnections that counts none.
func TestSubscriptionCountsItsPoolSlotWhileTheNodeAnswers(t *testing.T) {
	h := newReleaseHarness(t)

	// The node reads the subscribe but cannot answer yet.
	h.srv.writeMu.Lock()
	unlockNode := sync.OnceFunc(h.srv.writeMu.Unlock)
	t.Cleanup(unlockNode)

	body, err := json.Marshal(map[string]interface{}{
		"jsonrpc": "2.0", "method": "eth_subscribe", "params": []interface{}{"newHeads"}, "id": 1,
	})
	require.NoError(t, err)
	msg := &mockWSProtocolMessageWithRawData{
		mockWSProtocolMessage: mockWSProtocolMessage{method: "eth_subscribe", params: []interface{}{"newHeads"}},
		rawData:               body,
	}
	ctx, disconnect := context.WithCancel(context.Background())
	t.Cleanup(disconnect)
	subscribed := make(chan error, 1)
	go func() {
		_, replies, err := h.manager.StartSubscription(ctx, msg, "dapp", "10.0.0.1", "ws-1", nil)
		if err == nil {
			go func() {
				for range replies {
				}
			}()
		}
		subscribed <- err
	}()
	require.Eventually(t, func() bool { return h.upstreamCalls("eth_subscribe") == 1 }, 5*time.Second, 5*time.Millisecond)
	require.Equal(t, int32(1), h.pooledSubscriptionCount(),
		"the connection must count the subscription while the node answers the subscribe")
	unlockNode()
	select {
	case err := <-subscribed:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the subscribe never returned")
	}
	require.Equal(t, int32(1), h.pooledSubscriptionCount())
	activeSub := h.subscriptionOf(h.manager.CreateWebSocketConnectionUniqueKey("dapp", "10.0.0.1", "ws-1"))
	require.NotNil(t, activeSub)
	oldConn, oldID := h.upstreamOf(activeSub)

	// The socket drops, and the node holds its answer to the restore's re-subscribe.
	h.srv.writeMu.Lock()
	unlockNode = sync.OnceFunc(h.srv.writeMu.Unlock)
	t.Cleanup(unlockNode)
	h.srv.dropConnections()
	require.Eventually(t, func() bool { return h.upstreamCalls("eth_subscribe") == 2 }, 10*time.Second, 5*time.Millisecond,
		"the restore re-subscribes on a new connection")
	require.Equal(t, int32(1), h.pooledSubscriptionCount(),
		"the restore's new connection must count the subscription while the node answers the re-subscribe")
	unlockNode()
	// Wait for the restore to commit: a test that ended with the re-subscribe still in flight
	// would cancel it from its cleanup.
	require.Eventually(t, func() bool {
		conn, id := h.upstreamOf(activeSub)
		return conn != oldConn && id != oldID
	}, 10*time.Second, 10*time.Millisecond, "the restore commits")
	require.Equal(t, 1, h.activeSubscriptionCount())
	require.Eventually(t, func() bool { return h.pooledSubscriptionCount() == 1 }, 5*time.Second, 10*time.Millisecond)
}
