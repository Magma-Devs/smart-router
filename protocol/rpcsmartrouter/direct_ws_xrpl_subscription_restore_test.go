package rpcsmartrouter

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
)

// activeXRPLSubscriptions is how many subscriptions manager holds.
func activeXRPLSubscriptions(manager *DirectWSSubscriptionManager) int {
	manager.lock.RLock()
	defer manager.lock.RUnlock()
	return len(manager.activeSubscriptions)
}

// A node restart drops every connection of a url at once, and every subscription on it restores at
// once. Each takes its new connection in its old one's place, so all of them restore on a full
// pool. With one place more than the pool's for every restore together, a pool of 3 restored one
// subscription and gave two up, and a pool of 10 gave up four or five, their clients' streams
// closed.
func TestXRPLSubscription_ANodeRestartRestoresEverySubscriptionOfAFullPool(t *testing.T) {
	for _, size := range []int{3, 10} {
		t.Run(fmt.Sprintf("a pool of %d", size), func(t *testing.T) {
			withFreshRelayHoldoff(t)
			node := newRippledNode(t)
			config := DefaultWebsocketConfig()
			config.UpstreamPoolMaxConnections = size
			manager := newXRPLManager(t, node, &tallyOptimizer{}, config)

			// Account subscriptions on every connection but the last, which they leave free, and a
			// subscription to streams on that one.
			logs := make([]*pushLog, 0, size)
			for i := range size {
				client := fmt.Sprintf("10.0.0.%d", i+1)
				params := accountParams(fmt.Sprintf("rA%d", i))
				if i == size-1 {
					params = streamsParams("ledger")
				}
				_, pushes, err := subscribeXRPLFrom(t, manager, client, "ws-"+client, `1`, params)
				require.NoError(t, err, "subscribe %d", i)
				logs = append(logs, drainPushes(pushes))
			}
			require.Len(t, node.requestsFor("subscribe"), size, "the pool is full")

			node.dropAll()

			require.Eventually(t, func() bool { return len(node.requestsFor("subscribe")) == 2*size }, 10*time.Second, 10*time.Millisecond,
				"every subscription subscribed again")
			require.Equal(t, size, activeXRPLSubscriptions(manager))
			for i, log := range logs {
				require.False(t, log.wasClosed(), "client %d's stream was closed", i)
			}
		})
	}
}

// A node that is down for a moment as it restarts refuses the restores' first dials. Each restore
// dials again on the pool's ladder, and every subscription is back once the node is.
func TestXRPLSubscription_ANodeBackAfterAMomentKeepsItsSubscriptions(t *testing.T) {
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
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "XRP", "jsonrpc",
		[]*common.NodeUrl{{Url: "ws" + strings.TrimPrefix(front.URL, "http")}}, nil, &tallyOptimizer{}, nil)
	t.Cleanup(manager.Close)

	for i := range 3 {
		client := fmt.Sprintf("10.0.0.%d", i+1)
		_, pushes, err := subscribeXRPLFrom(t, manager, client, "ws-"+client, `1`, accountParams(fmt.Sprintf("rA%d", i)))
		require.NoError(t, err)
		drainPushes(pushes)
	}
	down.Store(true)
	node.dropAll()
	time.Sleep(500 * time.Millisecond)
	down.Store(false)

	require.Eventually(t, func() bool { return len(node.requestsFor("subscribe")) == 6 }, 10*time.Second, 10*time.Millisecond,
		"every subscription subscribed again once the node was back")
	require.Equal(t, 3, activeXRPLSubscriptions(manager))
}

// A url that refuses one dial, as a node does for a moment, does not cost a subscription its
// restore: the restore dials again on the pool's ladder. Its pool still held another
// subscription's healthy connection, so the pool-wide reconnect returned at once, and the one dial
// the restore made decided it.
func TestXRPLSubscription_ARestoreDialsAgainAfterTheURLRefusesADial(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newStreamingRippled(t, "ok")
	var refuse atomic.Int32
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if refuse.Load() > 0 {
			refuse.Add(-1)
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return
		}
		node.serve(w, r)
	}))
	t.Cleanup(front.Close)
	manager := streamingManager(t, nil, "ws"+strings.TrimPrefix(front.URL, "http"))

	_, kept, err := subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-a", `1`, accountParams("rKept"))
	require.NoError(t, err)
	keptLog := drainPushes(kept)
	_, restored, err := subscribeXRPLFrom(t, manager, "10.0.0.2", "ws-b", `1`, accountParams("rRestored"))
	require.NoError(t, err)
	restoredLog := drainPushes(restored)

	refuse.Store(1)
	sock := node.socketFollowing("account:rRestored")
	require.NotNil(t, sock)
	_ = sock.conn.Close()

	require.Eventually(t, func() bool { return node.subscribeCount() == 3 }, 10*time.Second, 10*time.Millisecond, "subscribed again")
	require.Eventually(t, func() bool {
		next := node.socketFollowing("account:rRestored")
		return next != nil && restoredLog.from(next.index) > 0
	}, 10*time.Second, 10*time.Millisecond, "the restored subscription's stream reaches its client")
	require.False(t, restoredLog.wasClosed())
	require.False(t, keptLog.wasClosed())
	require.Equal(t, 2, activeXRPLSubscriptions(manager))
}
