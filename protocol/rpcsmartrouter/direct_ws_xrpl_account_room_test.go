package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
)

// An XRP Ledger account subscription, one that follows an account, a book or an account's history,
// takes an upstream connection of its own, and never a url's last free one: that one is left to a
// subscription to streams, which every client may share (connectionsLeftFree).

// Several clients ask for more account subscriptions than a url's pool holds. They take every
// connection but the last, and a new subscription to streams opens there. A connection an account
// subscription gives back is left to streams too.
func TestXRPLSubscription_AccountSubscriptionsFromManyClientsLeaveRoomForStreams(t *testing.T) {
	registry := withFreshRelayHoldoff(t)
	node := newStreamingRippled(t, "ok")
	manager := streamingManager(t, nil, node.URL()) // ten connections a url, five a client
	pool := DefaultWebsocketConfig().UpstreamPoolMaxConnections
	perClient := manager.subscriptionsPerHolder()
	const clients = 4
	require.Greater(t, clients*perClient, pool, "premise: more account subscriptions than the pool holds")

	served, refused := 0, 0
	for c := range clients {
		client := fmt.Sprintf("10.0.%d.1", c)
		for i := range perClient {
			_, pushes, err := subscribeXRPLFrom(t, manager, client, fmt.Sprintf("ws-%d-%d", c, i), `1`, accountParams(fmt.Sprintf("rA%d_%d", c, i)))
			if err != nil {
				require.ErrorIs(t, err, ErrNoFreeUpstreamConnection, "client %d, subscribe %d", c, i)
				refused++
				continue
			}
			drainPushes(pushes)
			served++
		}
	}
	require.Equal(t, pool-1, served, "account subscriptions take every connection but the last")
	require.Equal(t, clients*perClient-(pool-1), refused)
	require.Equal(t, pool-1, node.socketCount())

	_, pushes, err := subscribeXRPLFrom(t, manager, "10.0.9.1", "ws-ledger", `1`, streamsParams("ledger"))
	require.NoError(t, err, "the url still has room for a subscription to streams")
	require.Equal(t, "ledgerClosed", frameType(t, nextPushTo(t, pushes)))
	require.Equal(t, pool, node.socketCount())

	// An account subscription ends. The account subscription asking next is refused its connection,
	// the url's last free one, and a new subscription to streams takes it.
	_, err = manager.Unsubscribe(context.Background(), xrplRequest(t, "unsubscribe", `2`, accountParams("rA0_0")), "dapp", "10.0.0.1", "ws-0-0", nil)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return poolSlotsOf(manager, node.URL()) == int32(pool-1) }, 5*time.Second, 10*time.Millisecond)
	_, _, err = subscribeXRPLFrom(t, manager, "10.0.8.1", "ws-account", `1`, accountParams("rLate"))
	require.ErrorIs(t, err, ErrNoFreeUpstreamConnection, "the last free connection is left to streams")
	_, pushes, err = subscribeXRPLFrom(t, manager, "10.0.9.2", "ws-transactions", `1`, streamsParams("transactions"))
	require.NoError(t, err)
	drainPushes(pushes)
	require.Equal(t, pool+1, node.socketCount())

	require.False(t, registry.HeldOff(node.URL(), node.URL()), "nothing is held against the url")
	require.False(t, manager.subscriptionHoldoffs().HeldOff(node.URL(), node.URL()))
}

// An account subscription passes a url that has only its last connection free, a client's whose
// affinity names that url included, and goes to a url with room for it; a subscription to streams
// takes that last connection. Selection read only whether a url's pool was full, so the account
// subscription took the last connection of the url it was sticky to.
func TestXRPLSubscription_AnAccountSubscriptionPassesAURLWithOnlyItsLastConnectionFree(t *testing.T) {
	registry := withFreshRelayHoldoff(t)
	nodeA := newStreamingRippled(t, "ok")
	nodeB := newStreamingRippled(t, "ok")
	config := DefaultWebsocketConfig()
	config.UpstreamPoolMaxConnections = 4 // three account subscriptions a url, two a client
	manager := streamingManager(t, config, nodeA.URL(), nodeB.URL())

	for i, client := range []string{"10.0.0.1", "10.0.0.1", "10.0.0.2"} {
		_, pushes, err := subscribeXRPLFrom(t, manager, client, "ws-"+client, `1`, accountParams(fmt.Sprintf("rA%d", i)))
		require.NoError(t, err, "subscribe %d", i)
		drainPushes(pushes)
	}
	require.Equal(t, 3, nodeA.socketCount(), "premise: the first url has only its last connection free")
	require.Zero(t, nodeB.socketCount())

	_, pushes, err := subscribeXRPLFrom(t, manager, "10.0.0.2", "ws-10.0.0.2", `1`, accountParams("rA3"))
	require.NoError(t, err)
	drainPushes(pushes)
	require.Equal(t, 3, nodeA.socketCount())
	require.Equal(t, 1, nodeB.socketCount(), "the account subscription went to the url with room for it")

	_, pushes, err = subscribeXRPLFrom(t, manager, "10.0.0.3", "ws-10.0.0.3", `1`, streamsParams("ledger"))
	require.NoError(t, err)
	require.Equal(t, "ledgerClosed", frameType(t, nextPushTo(t, pushes)))
	require.Equal(t, 4, nodeA.socketCount(), "the subscription to streams took the first url's last connection")
	require.Equal(t, 1, nodeB.socketCount())
	require.False(t, registry.HeldOff(nodeA.URL(), nodeA.URL()), "nothing is held against the first url")
}

// Account subscriptions that are still opening leave the last connection free too: sent at once,
// from clients of their own, before any has its connection, all but one fewer than the pool holds
// are refused.
func TestXRPLSubscription_AccountSubscriptionsInFlightLeaveTheLastConnection(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newStreamingRippled(t, "ok")
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond) // every subscribe is in flight at once
		node.serve(w, r)
	}))
	t.Cleanup(slow.Close)
	config := DefaultWebsocketConfig()
	config.UpstreamPoolMaxConnections = 4
	manager := streamingManager(t, config, "ws"+strings.TrimPrefix(slow.URL, "http"))

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	const asked = 6
	var served, refused atomic.Int32
	var wg sync.WaitGroup
	for i := range asked {
		request := xrplRequest(t, "subscribe", `1`, accountParams(fmt.Sprintf("rA%d", i)))
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, pushes, err := manager.StartSubscription(ctx, request, "dapp", fmt.Sprintf("10.0.0.%d", i+1), fmt.Sprintf("ws-%d", i), nil)
			switch {
			case err == nil:
				served.Add(1)
				drainPushes(pushes)
			case errors.Is(err, ErrNoFreeUpstreamConnection):
				refused.Add(1)
			}
		}()
	}
	wg.Wait()
	require.EqualValues(t, 3, served.Load())
	require.EqualValues(t, asked-3, refused.Load())
	require.Equal(t, 3, node.socketCount())

	_, pushes, err := subscribeXRPLFrom(t, manager, "10.0.1.1", "ws-ledger", `1`, streamsParams("ledger"))
	require.NoError(t, err, "the last connection was left to streams")
	drainPushes(pushes)
	require.Equal(t, 4, node.socketCount())
}

// A url out of rotation keeps an account subscription while no url in rotation has room for it, and
// its subscription to streams is ended, for its clients to subscribe again on the url in rotation,
// which has room for that. The two were read as one subscribe method: both were ended, and the
// account subscription's clients came back to a url in rotation that refused them its last
// connection.
func TestXRPLSubscription_AnAccountSubscriptionStaysOutOfRotationWhileNoOtherURLHasAPlaceForIt(t *testing.T) {
	withFreshRelayHoldoff(t)
	nodeA := newStreamingRippled(t, "ok")
	nodeB := newStreamingRippled(t, "ok")
	config := DefaultWebsocketConfig()
	config.UpstreamPoolMaxConnections = 2 // one account subscription a url, the last connection left to streams
	manager := streamingManager(t, config, nodeA.URL(), nodeB.URL())
	var outOfRotation atomic.Bool
	manager.SetURLLendRank(func(url string) int {
		if url == nodeA.URL() && outOfRotation.Load() {
			return inRotationRank + 2
		}
		return inRotationRank
	})

	_, pushes, err := subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-a", `1`, accountParams("rA"))
	require.NoError(t, err)
	account := drainPushes(pushes)
	_, pushes, err = subscribeXRPLFrom(t, manager, "10.0.0.2", "ws-b", `1`, streamsParams("ledger"))
	require.NoError(t, err)
	streams := drainPushes(pushes)
	_, pushes, err = subscribeXRPLFrom(t, manager, "10.0.0.3", "ws-c", `1`, accountParams("rB"))
	require.NoError(t, err)
	drainPushes(pushes)
	require.Equal(t, 2, nodeA.socketCount(), "premise: an account subscription and a subscription to streams on the first url")
	require.Equal(t, 1, nodeB.socketCount(), "premise: the second url has only its last connection free")

	outOfRotation.Store(true)
	t0 := time.Unix(1_800_000_000, 0)
	require.Zero(t, manager.EndSubscriptionsOutOfRotation(t0, leftRotationTestGrace), "the url's wait starts")
	require.Equal(t, 1, manager.EndSubscriptionsOutOfRotation(t0.Add(leftRotationTestGrace), leftRotationTestGrace),
		"only the subscription to streams is ended")
	subscriptionFollowing(t, manager, "rA")
	require.Eventually(t, streams.wasClosed, 5*time.Second, 10*time.Millisecond, "the stream client is sent to subscribe again")
	require.False(t, account.wasClosed(), "the account subscription's client stays")
}

// connectionsLeftFree is one for an XRP Ledger account subscription, on a pool that may open more
// than one connection, and none for a subscription to streams, a pool of one, or another chain.
func TestConnectionsLeftFree(t *testing.T) {
	params := func(value interface{}) []byte {
		encoded, err := json.Marshal(value)
		require.NoError(t, err)
		return encoded
	}
	for pool, want := range map[int]int{1: 0, 2: 1, 10: 1} {
		config := DefaultWebsocketConfig()
		config.UpstreamPoolMaxConnections = pool
		manager := streamingManager(t, config, "ws://127.0.0.1:1")
		account := manager.withSubscriptionKind(context.Background(), params(accountParams("rA")))
		require.Equal(t, want, manager.connectionsLeftFree(account), "an account subscription, a pool of %d", pool)
		book := manager.withSubscriptionKind(context.Background(), params(bookSnapshotParams()))
		require.Equal(t, want, manager.connectionsLeftFree(book), "a book subscription, a pool of %d", pool)
		streams := manager.withSubscriptionKind(context.Background(), params(streamsParams("ledger")))
		require.Zero(t, manager.connectionsLeftFree(streams), "a subscription to streams, a pool of %d", pool)
	}

	other := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "ETH1", "jsonrpc",
		[]*common.NodeUrl{{Url: "ws://127.0.0.1:1"}}, nil, &tallyOptimizer{}, nil)
	t.Cleanup(other.Close)
	require.Zero(t, other.connectionsLeftFree(other.withSubscriptionKind(context.Background(), params(accountParams("rA")))), "another chain")
}
