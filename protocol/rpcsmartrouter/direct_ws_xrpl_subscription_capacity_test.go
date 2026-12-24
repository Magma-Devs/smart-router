package rpcsmartrouter

import (
	"context"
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

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chaintracker"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// Each XRP Ledger subscription takes an upstream connection of its own, so a url's pool bounds how
// many it serves at once. These tests cover what that capacity does to everything around it: the
// url's chain tracker, the other urls and tiers, one client's share of it, and the dials.

// headPollCounter is a chain tracker's fetcher that counts the head polls it answers.
//
// It is kept beside chaintracker's fakeFetcher on purpose: that one is a _test.go type, so this
// package cannot reach it, and these tests need only a head that moves on every poll and the count
// of polls, not fakeFetcher's failures, delays, forks and pruning window.
type headPollCounter struct {
	polls atomic.Int32
	block atomic.Int64
}

// The fake fails to build here, not inside a test, when ChainFetcher changes.
var _ chaintracker.ChainFetcher = (*headPollCounter)(nil)

func (f *headPollCounter) FetchLatestBlockNum(context.Context) (int64, error) {
	f.polls.Add(1)
	return f.block.Add(1), nil
}

func (f *headPollCounter) FetchBlockHashByNum(_ context.Context, n int64) (string, error) {
	return fmt.Sprintf("h%d", n), nil
}

func (f *headPollCounter) FetchEndpoint() routersession.RPCProviderEndpoint {
	return routersession.RPCProviderEndpoint{}
}

func (f *headPollCounter) CustomMessage(context.Context, string, []byte, string, string) ([]byte, error) {
	return nil, errors.New("not supported")
}

// A url whose pool is full refuses the next XRPL subscribe, and that refusal is the router's own:
// it holds nothing against the url. It was recorded as the url's rate limit, in the registry the
// url's chain tracker waits out, so the tracker stopped polling the url, for 30 seconds and longer
// on each refusal after, with the pool long empty again; on a url no relay answers on, its tip
// froze.
func TestXRPLSubscription_AFullPoolLeavesTheURLsHeadPollRunning(t *testing.T) {
	rand.InitRandomSeed()
	reg := holdoff.NewRegistryWithClock(time.Now)
	swapRelayHoldoff(t, reg)
	node := newStreamingRippled(t, "ok")
	config := DefaultWebsocketConfig()
	config.UpstreamPoolMaxConnections = 1
	manager := streamingManager(t, config, node.URL())

	trackerKey := holdoff.ProviderKey("XRP", "jsonrpc", "provider-1")
	fetcher := &headPollCounter{}
	fetcher.block.Store(1000)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	tracker, err := chaintracker.NewChainTracker(ctx, fetcher, chaintracker.ChainTrackerConfig{
		BlocksToSave:          1,
		AverageBlockTime:      20 * time.Millisecond,
		ServerBlockMemory:     100,
		ChainId:               "XRP",
		ParseDirectiveEnabled: true,
		HeadOnlyTracking:      true,
		FlatPollInterval:      10 * time.Millisecond,
		RateLimitHoldoff:      reg,
		RateLimitProvider:     trackerKey,
		RateLimitURL:          node.URL(), // keyed as the endpoint monitor keys a wss url's tracker
	})
	require.NoError(t, err)
	require.NoError(t, tracker.StartAndServe(ctx))
	require.Eventually(t, func() bool { return fetcher.polls.Load() >= 5 }, 3*time.Second, time.Millisecond, "the tracker polls at its cadence")

	_, holderPushes, err := subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-holder", `1`, streamsParams("ledger"))
	require.NoError(t, err)
	drainPushes(holderPushes)
	_, _, err = subscribeXRPLFrom(t, manager, "10.0.0.2", "ws-other", `1`, streamsParams("transactions"))
	require.ErrorIs(t, err, ErrNoFreeUpstreamConnection)

	require.True(t, reg.URLReadyAt(trackerKey, node.URL()).IsZero(), "nothing holds the url off for its tracker")
	polled := fetcher.polls.Load()
	require.Eventually(t, func() bool { return fetcher.polls.Load() >= polled+10 }, 3*time.Second, time.Millisecond,
		"the url's head poll goes on while its pool is full")
}

// A pool that stays full refuses subscribe after subscribe, and none of them holds the url off,
// however long it stays full. Each refusal that came after the last hold-off ran out was a new
// strike, taking the url's hold-off, and its chain tracker's pause with it, from 30 seconds to 30
// minutes.
func TestXRPLSubscription_RefusalsOnAFullPoolNeverBuildAHoldOff(t *testing.T) {
	var mu sync.Mutex
	now := time.Unix(1_800_000_000, 0)
	clock := func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	reg := holdoff.NewRegistryWithClock(clock)
	swapRelayHoldoff(t, reg)
	node := newStreamingRippled(t, "ok")
	config := DefaultWebsocketConfig()
	config.UpstreamPoolMaxConnections = 1
	manager := streamingManager(t, config, node.URL())
	manager.subscriptionHoldoff = holdoff.NewRegistryWithClock(clock)

	_, holderPushes, err := subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-holder", `1`, streamsParams("ledger"))
	require.NoError(t, err)
	drainPushes(holderPushes)

	trackerKey := holdoff.ProviderKey("XRP", "jsonrpc", "provider-1")
	for i := range 8 {
		_, _, err := subscribeXRPLFrom(t, manager, fmt.Sprintf("10.0.1.%d", i), fmt.Sprintf("ws-%d", i), `1`, accountParams(fmt.Sprintf("rAccount%d", i)))
		require.ErrorIs(t, err, ErrNoFreeUpstreamConnection, "refusal %d", i)
		require.True(t, reg.URLReadyAt(trackerKey, node.URL()).IsZero(), "refusal %d held the url off for its tracker", i)
		require.False(t, manager.subscriptionHoldoffs().HeldOff(node.URL(), node.URL()), "refusal %d held the url off for subscriptions", i)
		mu.Lock()
		now = now.Add(31 * time.Minute)
		mu.Unlock()
	}
}

// One client holds at most half of what one url's pool may open, on every connection it opens, a
// subscribe that asks for a book's snapshot, a subscription of its own each time, included. The
// subscribe past the cap is refused before anything is dialed, and other clients are served.
func TestXRPLSubscription_OneClientHoldsAtMostHalfOfAURL(t *testing.T) {
	registry := withFreshRelayHoldoff(t)
	node := newStreamingRippled(t, "ok")
	manager := streamingManager(t, nil, node.URL()) // ten connections a url
	limit := manager.subscriptionsPerHolder()
	require.Equal(t, DefaultWebsocketConfig().UpstreamPoolMaxConnections/2, limit)

	// The same client, from a new socket on a new port each time.
	for i := range limit {
		_, pushes, err := subscribeXRPLFrom(t, manager, fmt.Sprintf("10.0.0.1:%d", 40000+i), fmt.Sprintf("ws-%d", i), `1`, bookSnapshotParams())
		require.NoError(t, err, "subscribe %d", i)
		drainPushes(pushes)
	}
	require.Equal(t, limit, node.socketCount())
	_, _, err := subscribeXRPLFrom(t, manager, "10.0.0.1:40099", "ws-99", `1`, bookSnapshotParams())
	require.ErrorIs(t, err, errTooManyXRPLSubscriptions)
	require.ErrorAs(t, err, new(*chainlib.SubscriptionRefusedByRouter), "the client is told why")
	require.Equal(t, limit, node.socketCount(), "the refused subscribe dialed nothing")
	require.Equal(t, limit, node.subscribeCount())

	// Another client is served, and nothing is held against the url.
	_, pushes, err := subscribeXRPLFrom(t, manager, "10.0.0.2:40000", "ws-other", `1`, streamsParams("ledger"))
	require.NoError(t, err)
	require.Equal(t, "ledgerClosed", frameType(t, nextPushTo(t, pushes)))
	require.False(t, registry.HeldOff(node.URL(), node.URL()))
	require.False(t, manager.subscriptionHoldoffs().HeldOff(node.URL(), node.URL()))
}

// subscribeXRPLVia subscribes a client the ingress named by address, from consumerIp, the address
// its connection came from: a gateway's, behind one.
func subscribeXRPLVia(t *testing.T, manager *DirectWSSubscriptionManager, address, consumerIp, wsUID string, params interface{}) (<-chan *pairingtypes.RelayReply, error) {
	t.Helper()
	request := xrplRequest(t, "subscribe", `1`, params)
	ctx, cancel := context.WithCancel(chainlib.WithSubscriptionClientAddress(context.Background(), address))
	t.Cleanup(cancel)
	_, pushes, err := manager.StartSubscription(ctx, request, "dapp", consumerIp, wsUID, nil)
	if err == nil {
		drainPushes(pushes)
	}
	return pushes, err
}

// The cap's client is the dApp and the address the ingress named it by. Behind a gateway every
// connection comes from the gateway's address, and the client is the address the gateway forwarded:
// counted by the gateway's, one client's subscriptions would refuse every other client's behind it.
func TestXRPLSubscription_TheCapCountsTheClientAGatewayNamed(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newStreamingRippled(t, "ok")
	manager := streamingManager(t, nil, node.URL())
	limit := manager.subscriptionsPerHolder()

	for i := range limit {
		_, err := subscribeXRPLVia(t, manager, "203.0.113.7", fmt.Sprintf("10.1.0.%d:443", i), fmt.Sprintf("ws-a%d", i), accountParams(fmt.Sprintf("rA%d", i)))
		require.NoError(t, err, "subscribe %d", i)
	}
	_, err := subscribeXRPLVia(t, manager, "203.0.113.7", "10.1.0.99:443", "ws-a99", accountParams("rA99"))
	require.ErrorIs(t, err, errTooManyXRPLSubscriptions, "the same client, through another of the gateway's connections")

	_, err = subscribeXRPLVia(t, manager, "203.0.113.8", "10.1.0.1:443", "ws-b", accountParams("rB"))
	require.NoError(t, err, "another client behind the same gateway address")
}

// The cap counts the subscriptions a client holds, the ones it joined included. A client at its cap
// may still subscribe, on another of its connections, to a subscription it holds already, which
// takes no connection more. A subscription it leaves gives its place back.
func TestXRPLSubscription_TheCapCountsWhatTheClientHolds(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newStreamingRippled(t, "ok")
	manager := streamingManager(t, nil, node.URL())
	limit := manager.subscriptionsPerHolder()

	for i := range limit + 1 {
		client := fmt.Sprintf("10.0.1.%d", i)
		_, pushes, err := subscribeXRPLFrom(t, manager, client, "ws-"+client, `1`, accountParams(fmt.Sprintf("rA%d", i)))
		require.NoError(t, err, "another client's subscribe %d", i)
		drainPushes(pushes)
	}
	for i := range limit {
		_, pushes, err := subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-a", `1`, accountParams(fmt.Sprintf("rA%d", i)))
		require.NoError(t, err, "join %d", i)
		drainPushes(pushes)
	}
	_, _, err := subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-a", `1`, accountParams(fmt.Sprintf("rA%d", limit)))
	require.ErrorIs(t, err, errTooManyXRPLSubscriptions, "a join past the cap")

	_, pushes, err := subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-b", `1`, accountParams("rA0"))
	require.NoError(t, err, "a subscription the client holds, from another of its connections")
	drainPushes(pushes)

	_, err = manager.Unsubscribe(context.Background(), xrplRequest(t, "unsubscribe", `2`, accountParams("rA1")), "dapp", "10.0.0.1", "ws-a", nil)
	require.NoError(t, err)
	_, pushes, err = subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-a", `1`, accountParams(fmt.Sprintf("rA%d", limit)))
	require.NoError(t, err, "the subscription it left gave its place back")
	drainPushes(pushes)
	require.Equal(t, limit+1, node.socketCount(), "the client's joins opened no connection")
}

// The cap holds for subscribes that are still opening: a client's subscribes sent at once, before
// any has its connection, count against it as they start.
func TestXRPLSubscription_TheCapHoldsForSubscribesInFlight(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newStreamingRippled(t, "ok")
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond) // every subscribe is in flight at once
		node.serve(w, r)
	}))
	t.Cleanup(slow.Close)
	manager := streamingManager(t, nil, "ws"+strings.TrimPrefix(slow.URL, "http"))
	limit := manager.subscriptionsPerHolder()

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	var served, refused atomic.Int32
	var wg sync.WaitGroup
	for i := range limit + 3 {
		request := xrplRequest(t, "subscribe", `1`, accountParams(fmt.Sprintf("rA%d", i)))
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, pushes, err := manager.StartSubscription(ctx, request, "dapp", "10.0.0.1", fmt.Sprintf("ws-%d", i), nil)
			switch {
			case err == nil:
				served.Add(1)
				drainPushes(pushes)
			case errors.Is(err, errTooManyXRPLSubscriptions):
				refused.Add(1)
			}
		}()
	}
	wg.Wait()
	require.EqualValues(t, limit, served.Load())
	require.EqualValues(t, 3, refused.Load())
	require.Equal(t, limit, node.socketCount())
}

// A subscribe is sent with the fields that say what it follows, and api_version, and nothing else:
// subscribes that differ only in other top-level fields are one subscription, on one connection. An
// unsubscribe names the subscription with or without those fields.
func TestXRPLSubscription_SubscribesThatDifferOnlyInUnreadFieldsShareOne(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newRippledNode(t)
	manager := newXRPLManager(t, node, &tallyOptimizer{}, nil)
	ledgerWith := func(extra map[string]interface{}) interface{} {
		fields := map[string]interface{}{"streams": []interface{}{"ledger"}}
		for name, value := range extra {
			fields[name] = value
		}
		return []interface{}{fields}
	}

	_, _, err := subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-a", `1`, ledgerWith(map[string]interface{}{"n": 1}))
	require.NoError(t, err)
	_, _, err = subscribeXRPLFrom(t, manager, "10.0.0.2", "ws-b", `1`, ledgerWith(map[string]interface{}{"tag": "x", "nested": map[string]interface{}{"n": 2}}))
	require.NoError(t, err)
	require.Equal(t, 1, node.socketCount(), "one subscription, on one connection")
	subscribes := node.requestsFor("subscribe")
	require.Len(t, subscribes, 1)
	require.JSONEq(t, `["ledger"]`, string(subscribes[0]["streams"]))
	for _, dropped := range []string{"n", "tag", "nested"} {
		require.NotContains(t, subscribes[0], dropped, "a field the node does not read for a subscription is not sent")
	}

	// api_version sets the shape of what the node sends, so it is sent, and another version is a
	// subscription of its own.
	_, _, err = subscribeXRPLFrom(t, manager, "10.0.0.3", "ws-c", `1`, ledgerWith(map[string]interface{}{"api_version": 2}))
	require.NoError(t, err)
	require.Equal(t, 2, node.socketCount())
	require.JSONEq(t, `2`, string(node.requestsFor("subscribe")[1]["api_version"]))

	unsubscribe := func(consumerIp, wsUID string, params interface{}) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := manager.Unsubscribe(ctx, xrplRequest(t, "unsubscribe", `2`, params), "dapp", consumerIp, wsUID, nil)
		require.NoError(t, err)
	}
	unsubscribe("10.0.0.1", "ws-a", ledgerWith(map[string]interface{}{"n": 1}))
	require.Empty(t, node.requestsFor("unsubscribe"), "another client still shares it")
	unsubscribe("10.0.0.2", "ws-b", streamsParams("ledger"))
	require.Eventually(t, func() bool { return len(node.requestsFor("unsubscribe")) == 1 }, 5*time.Second, 10*time.Millisecond)
	require.JSONEq(t, `["ledger"]`, string(node.requestsFor("unsubscribe")[0]["streams"]))
}

// A subscription a full primary tier cannot take goes to a backup url with room. The backup tier is
// consulted when the primary tier has no url to give, and a full url has none: it is left out of
// selection while it stays full. Selection only re-ran over the primaries, and the subscription was
// refused while the backup stood idle. A primary with room again comes before the backup.
func TestXRPLSubscription_FullPrimariesSpillToABackupWithRoom(t *testing.T) {
	registry := withFreshRelayHoldoff(t)
	primaryA := newStreamingRippled(t, "ok")
	primaryB := newStreamingRippled(t, "ok")
	backup := newStreamingRippled(t, "ok")
	config := DefaultWebsocketConfig()
	config.UpstreamPoolMaxConnections = 1
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "XRP", "jsonrpc",
		[]*common.NodeUrl{{Url: primaryA.URL()}, {Url: primaryB.URL()}}, []*common.NodeUrl{{Url: backup.URL()}}, &tallyOptimizer{}, config)
	t.Cleanup(manager.Close)

	for i := range 3 {
		client := fmt.Sprintf("10.0.0.%d", i+1)
		_, pushes, err := subscribeXRPLFrom(t, manager, client, "ws-"+client, `1`, accountParams(fmt.Sprintf("rA%d", i)))
		require.NoError(t, err, "subscribe %d", i)
		drainPushes(pushes)
	}
	require.Equal(t, 1, primaryA.socketCount())
	require.Equal(t, 1, primaryB.socketCount())
	require.Equal(t, 1, backup.socketCount(), "the third went to the backup, the primaries being full")
	require.False(t, registry.HeldOff(primaryA.URL(), primaryA.URL()))

	_, err := manager.Unsubscribe(context.Background(), xrplRequest(t, "unsubscribe", `2`, accountParams("rA0")), "dapp", "10.0.0.1", "ws-10.0.0.1", nil)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return poolSlotsOf(manager, primaryA.URL()) == 0 }, 5*time.Second, 10*time.Millisecond)
	_, pushes, err := subscribeXRPLFrom(t, manager, "10.0.0.4", "ws-10.0.0.4", `1`, accountParams("rA3"))
	require.NoError(t, err)
	drainPushes(pushes)
	require.Equal(t, 2, primaryA.socketCount(), "a primary with room again comes before the backup")
	require.Equal(t, 1, backup.socketCount())
}

// A subscribe the router refuses opens no connection: one that names a stream no XRP Ledger node
// publishes, and one past the client's cap. The first was sent, on a connection dialed for it and
// closed again on the node's refusal.
func TestXRPLSubscription_ASubscribeTheRouterRefusesOpensNoConnection(t *testing.T) {
	registry := withFreshRelayHoldoff(t)
	node := newRippledNode(t)
	opt := &tallyOptimizer{}
	manager := newXRPLManager(t, node, opt, nil)

	for i := range 10 {
		_, _, err := subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-one-client", fmt.Sprintf("%d", i+1), streamsParams("bogus"))
		require.ErrorIs(t, err, errSubscribeNotSent)
	}
	require.Zero(t, node.socketCount())

	limit := manager.subscriptionsPerHolder()
	for i := range limit {
		_, _, err := subscribeXRPLFrom(t, manager, "10.0.0.2", fmt.Sprintf("ws-%d", i), `1`, accountParams(fmt.Sprintf("rA%d", i)))
		require.NoError(t, err)
	}
	for i := range 3 {
		_, _, err := subscribeXRPLFrom(t, manager, "10.0.0.2", fmt.Sprintf("ws-more-%d", i), `1`, accountParams(fmt.Sprintf("rB%d", i)))
		require.ErrorIs(t, err, errTooManyXRPLSubscriptions)
	}
	require.Equal(t, limit, node.socketCount())

	_, failed := opt.tally()
	require.Empty(t, failed)
	require.False(t, registry.HeldOff(node.URL(), node.URL()))
}

// Subscribes to one url dial their connections side by side. The pool dialed under its lock, so
// they dialed one after another, and a node slow to answer the upgrade held every subscribe queued
// behind it, and every connection's close, for as long as its dial took. The node here holds each
// handshake until every client's has arrived, or three seconds.
func TestXRPLSubscription_SubscribesToOneURLDialSideBySide(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newStreamingRippled(t, "ok")
	const clients = 5
	var arrived, peak, inHandshake atomic.Int32
	everyone := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		current := inHandshake.Add(1)
		for seen := peak.Load(); current > seen && !peak.CompareAndSwap(seen, current); seen = peak.Load() {
		}
		if arrived.Add(1) == clients {
			close(everyone)
		}
		select {
		case <-everyone:
		case <-time.After(3 * time.Second):
		}
		inHandshake.Add(-1)
		node.serve(w, r)
	}))
	t.Cleanup(slow.Close)
	manager := streamingManager(t, nil, "ws"+strings.TrimPrefix(slow.URL, "http"))

	var wg sync.WaitGroup
	errs := make([]error, clients)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	for i := range clients {
		request := xrplRequest(t, "subscribe", `1`, accountParams(fmt.Sprintf("rA%d", i)))
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, pushes, err := manager.StartSubscription(ctx, request, "dapp", fmt.Sprintf("10.0.0.%d", i+1), fmt.Sprintf("ws-%d", i), nil)
			errs[i] = err
			if err == nil {
				drainPushes(pushes)
			}
		}()
	}
	wg.Wait()
	for i, err := range errs {
		require.NoError(t, err, "client %d", i)
	}
	require.EqualValues(t, clients, peak.Load(), "every client's dial was in its handshake at once")
}

// A restore keeps its subscription's place in the pool: it reserves the new connection while the
// old one still holds its slot, and gives the old one up after. Released first, the place went to
// any subscribe that came in between, and with every connection taken the restore was refused one
// and the subscription given up, its clients' streams closed.
func TestXRPLSubscription_ARestoreKeepsItsPlaceInAFullPool(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newRippledNode(t)
	config := DefaultWebsocketConfig()
	config.UpstreamPoolMaxConnections = 1
	manager := newXRPLManager(t, node, &tallyOptimizer{}, config)
	// Set before the subscription starts the listener whose restore runs it.
	newcomer := xrplRequest(t, "subscribe", `1`, streamsParams("transactions"))
	newcomerErr := make(chan error, 1)
	var once sync.Once
	manager.beforeRestoreReserve = func() {
		once.Do(func() {
			_, _, err := manager.StartSubscription(context.Background(), newcomer, "dapp", "10.0.0.2", "ws-b", nil)
			newcomerErr <- err
		})
	}

	_, pushes, err := subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-a", `1`, streamsParams("ledger"))
	require.NoError(t, err)
	require.Equal(t, "ledgerClosed", frameType(t, nextPushTo(t, pushes)))

	node.dropAll()

	select {
	case err := <-newcomerErr:
		require.ErrorIs(t, err, ErrNoFreeUpstreamConnection, "the restoring subscription's place is its own")
	case <-time.After(10 * time.Second):
		t.Fatal("the subscription was never restored")
	}
	require.Eventually(t, func() bool { return len(node.requestsFor("subscribe")) == 2 }, 10*time.Second, 10*time.Millisecond, "the subscription was opened again")
	deadline := time.Now().Add(10 * time.Second)
	for {
		require.True(t, time.Now().Before(deadline), "no push from the restored subscription reached the client")
		push := nextPushTo(t, pushes)
		if strings.Contains(string(push), `"S1L`) {
			return
		}
	}
}

// A url can fill between selection choosing it and its pool taking the slot, when another
// subscribe takes the last place in between. Nothing was sent, and the subscription is placed by
// selection again, which now leaves the full url out. Here selection's first look at the urls is
// the one from before the url filled. Moving past the full url spends no retry, so the subscription
// goes on at every retry limit, 0 included (MAG-4730, 677-rr-3).
func TestXRPLSubscription_AURLThatFilledAfterSelectionSendsTheSubscriptionOn(t *testing.T) {
	for _, tc := range []struct {
		name string
		// retryLimit overrides the flag; nil reads it.
		retryLimit func() int
	}{
		{"a retry limit of 0", func() int { return 0 }},
		{"a retry limit of 1", func() int { return 1 }},
		{"the flag's value", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withFreshRelayHoldoff(t)
			nodeA := newStreamingRippled(t, "ok")
			nodeB := newStreamingRippled(t, "ok")
			config := DefaultWebsocketConfig()
			config.UpstreamPoolMaxConnections = 1
			manager := streamingManager(t, config, nodeA.URL(), nodeB.URL())
			manager.relayRetryLimit = tc.retryLimit

			_, pushes, err := subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-a", `1`, accountParams("rA"))
			require.NoError(t, err)
			drainPushes(pushes)
			require.Equal(t, 1, nodeA.socketCount())

			manager.refusing = filledAfterSelection(manager.refusing, 2) // both urls, as they stood before the first filled
			_, pushes, err = subscribeXRPLFrom(t, manager, "10.0.0.2", "ws-b", `1`, accountParams("rB"))
			require.NoError(t, err, "placed on the url with room")
			drainPushes(pushes)
			require.Equal(t, 1, nodeA.socketCount())
			require.Equal(t, 1, nodeB.socketCount())
		})
	}
}

// filledAfterSelection is refusing as selection saw it before a url filled: open for the first
// looks, then as refusing reads it now.
func filledAfterSelection(refusing func(context.Context, string) bool, looks int32) func(context.Context, string) bool {
	var seen atomic.Int32
	return func(ctx context.Context, url string) bool {
		if seen.Add(1) <= looks {
			return false
		}
		return refusing(ctx, url)
	}
}

// Moving past a url whose pool had no room spends none of the subscribe's retries (MAG-4730,
// 677-rr-3): with a retry limit of 1, the subscription passes the full url, spends its retry on a
// url that refuses the connection, and is placed on the third. Counted as a retry, the full url
// left none for the third, and the client got the second url's error.
func TestXRPLSubscription_AURLWithoutRoomSpendsNoRetry(t *testing.T) {
	withFreshRelayHoldoff(t)
	full := newStreamingRippled(t, "ok")
	serving := newStreamingRippled(t, "ok")
	refusingURL := "ws://127.0.0.1:" + closedPort(t)
	config := DefaultWebsocketConfig()
	config.UpstreamPoolMaxConnections = 1
	manager := streamingManager(t, config, full.URL(), refusingURL, serving.URL())
	manager.relayRetryLimit = func() int { return 1 }

	_, pushes, err := subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-a", `1`, accountParams("rA"))
	require.NoError(t, err)
	drainPushes(pushes)
	require.Equal(t, 1, full.socketCount(), "premise: the first url is full")

	manager.refusing = filledAfterSelection(manager.refusing, 3) // every url, as they stood before the first filled
	_, pushes, err = subscribeXRPLFrom(t, manager, "10.0.0.2", "ws-b", `1`, accountParams("rB"))
	require.NoError(t, err, "the full url spent no retry, so the third url was reached")
	drainPushes(pushes)
	require.Equal(t, 1, full.socketCount())
	require.Equal(t, 1, serving.socketCount())
}

// A url in rotation that would refuse the subscription still comes before any url out of rotation,
// as a url held off does (the rule relay selection and subscription selection share). Its pool
// refuses the subscription; a url switched off after node errors is not given it.
func TestXRPLSubscription_AFullURLInRotationComesBeforeOneOutOfRotation(t *testing.T) {
	for _, tc := range []struct {
		name string
		// retryLimit overrides the flag; nil reads it.
		retryLimit func() int
	}{
		{"the flag's value", nil},
		// Passing the full url spends no retry, and still does not hand the subscription to a url
		// out of rotation.
		{"a retry limit of 0", func() int { return 0 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withFreshRelayHoldoff(t)
			inRotation := newStreamingRippled(t, "ok")
			switchedOff := newStreamingRippled(t, "ok")
			config := DefaultWebsocketConfig()
			config.UpstreamPoolMaxConnections = 1
			manager := streamingManager(t, config, inRotation.URL(), switchedOff.URL())
			manager.relayRetryLimit = tc.retryLimit
			manager.SetURLLendRank(func(url string) int {
				if url == switchedOff.URL() {
					return inRotationRank + 2
				}
				return inRotationRank
			})

			_, pushes, err := subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-a", `1`, accountParams("rA"))
			require.NoError(t, err)
			drainPushes(pushes)
			_, _, err = subscribeXRPLFrom(t, manager, "10.0.0.2", "ws-b", `1`, accountParams("rB"))
			require.ErrorIs(t, err, ErrNoFreeUpstreamConnection)
			require.Zero(t, switchedOff.socketCount(), "the switched-off url was not given the subscription")
		})
	}
}

// A full primary tier spills to the backup tier's urls in rotation first: a backup url out of rotation
// comes after them, as it would with the primary tier's room.
func TestXRPLSubscription_ASpillToTheBackupTierTakesItsURLsInRotationFirst(t *testing.T) {
	withFreshRelayHoldoff(t)
	primary := newStreamingRippled(t, "ok")
	backupOut := newStreamingRippled(t, "ok")
	backupIn := newStreamingRippled(t, "ok")
	config := DefaultWebsocketConfig()
	config.UpstreamPoolMaxConnections = 1
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "XRP", "jsonrpc",
		[]*common.NodeUrl{{Url: primary.URL()}}, []*common.NodeUrl{{Url: backupOut.URL()}, {Url: backupIn.URL()}}, &tallyOptimizer{}, config)
	t.Cleanup(manager.Close)
	manager.SetURLLendRank(func(url string) int {
		if url == backupOut.URL() {
			return inRotationRank + 1
		}
		return inRotationRank
	})

	for i := range 2 {
		client := fmt.Sprintf("10.0.0.%d", i+1)
		_, pushes, err := subscribeXRPLFrom(t, manager, client, "ws-"+client, `1`, accountParams(fmt.Sprintf("rA%d", i)))
		require.NoError(t, err, "subscribe %d", i)
		drainPushes(pushes)
	}
	require.Equal(t, 1, primary.socketCount())
	require.Equal(t, 1, backupIn.socketCount(), "the spill went to the backup url in rotation")
	require.Zero(t, backupOut.socketCount())
}

// The cap counts a client by its address alone: what else the client sends with its connection,
// its dApp id included, does not make it another client.
func TestXRPLSubscription_TheCapCountsAClientByItsAddress(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newStreamingRippled(t, "ok")
	manager := streamingManager(t, nil, node.URL())
	limit := manager.subscriptionsPerHolder()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	served := 0
	for i := range 2 * limit {
		request := xrplRequest(t, "subscribe", `1`, accountParams(fmt.Sprintf("rA%d", i)))
		_, pushes, err := manager.StartSubscription(ctx, request, fmt.Sprintf("dapp-%d", i%2), "198.51.100.7:4000", fmt.Sprintf("ws-%d", i), nil)
		if err == nil {
			served++
			drainPushes(pushes)
			continue
		}
		require.ErrorIs(t, err, errTooManyXRPLSubscriptions, "subscribe %d", i)
	}
	require.Equal(t, limit, served)

	request := xrplRequest(t, "subscribe", `1`, accountParams("rOther"))
	_, pushes, err := manager.StartSubscription(ctx, request, "dapp-0", "203.0.113.9:5000", "ws-other", nil)
	require.NoError(t, err, "another address is another client")
	drainPushes(pushes)
}

// rippled's unsubscribe names a book by its taker_pays, its taker_gets and both. A client that
// subscribed to a book with a snapshot, or as a taker, unsubscribes from it that way; it was told
// the subscription did not exist, and its stream went on.
func TestXRPLSubscription_ABookIsUnsubscribedByItsSides(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newStreamingRippled(t, "ok")
	manager := streamingManager(t, nil, node.URL())
	book := func(extra map[string]interface{}) interface{} {
		entry := map[string]interface{}{
			"taker_pays": map[string]interface{}{"currency": "XRP"},
			"taker_gets": map[string]interface{}{"currency": "USD", "issuer": "rIssuer"},
		}
		for name, value := range extra {
			entry[name] = value
		}
		return []interface{}{map[string]interface{}{"books": []interface{}{entry}}}
	}

	_, pushes, err := subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-a", `1`, book(map[string]interface{}{"snapshot": true, "taker": "rTaker"}))
	require.NoError(t, err)
	log := drainPushes(pushes)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = manager.Unsubscribe(ctx, xrplRequest(t, "unsubscribe", `2`, book(map[string]interface{}{"both": false})), "dapp", "10.0.0.1", "ws-a", nil)
	require.NoError(t, err)
	require.Eventually(t, log.wasClosed, 5*time.Second, 10*time.Millisecond, "the client's stream ended")
	require.Equal(t, 1, node.unsubscribeCount(), "the node was told")

	// Another book's sides name none of the client's subscriptions.
	_, pushes, err = subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-a", `1`, book(nil))
	require.NoError(t, err)
	drainPushes(pushes)
	other := []interface{}{map[string]interface{}{"books": []interface{}{map[string]interface{}{
		"taker_pays": map[string]interface{}{"currency": "XRP"},
		"taker_gets": map[string]interface{}{"currency": "EUR", "issuer": "rIssuer"},
	}}}}
	_, err = manager.Unsubscribe(ctx, xrplRequest(t, "unsubscribe", `3`, other), "dapp", "10.0.0.1", "ws-a", nil)
	require.ErrorIs(t, err, common.SubscriptionNotFoundError)
}

// rippled reads a book's "state_now" as "snapshot", its old name: a subscribe that asks for the
// book's state either way gets an upstream subscription and an answer of its own.
func TestXRPLSubscription_ABookAskedForItsStateNowIsNeverShared(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newStreamingRippled(t, "ok")
	manager := streamingManager(t, nil, node.URL())
	stateNow := []interface{}{map[string]interface{}{"books": []interface{}{map[string]interface{}{
		"taker_pays": map[string]interface{}{"currency": "XRP"},
		"taker_gets": map[string]interface{}{"currency": "USD", "issuer": "rIssuer"},
		"state_now":  true,
	}}}}
	for i := range 2 {
		client := fmt.Sprintf("10.0.0.%d", i+1)
		_, pushes, err := subscribeXRPLFrom(t, manager, client, "ws-"+client, `1`, stateNow)
		require.NoError(t, err)
		drainPushes(pushes)
	}
	require.Equal(t, 2, node.subscribeCount(), "each asked the node")
	require.Equal(t, 2, node.socketCount())
}

// rippled's unsubscribe names a book by its taker_pays, its taker_gets, its domain, and both or
// both_sides, its old name: a book of one domain is not another domain's, and both_sides is both.
func TestXRPLSubscription_ABookIsNamedByItsDomainAndBothSides(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newStreamingRippled(t, "ok")
	manager := streamingManager(t, nil, node.URL())
	const domain = "5F6C94B11B3FCB3B9E2F1E5C7D4B1A0E6F9C8D7B6A5F4E3D2C1B0A9F8E7D6C5B"
	book := func(fields map[string]interface{}) interface{} {
		entry := map[string]interface{}{
			"taker_pays": map[string]interface{}{"currency": "XRP"},
			"taker_gets": map[string]interface{}{"currency": "USD", "issuer": "rIssuer"},
		}
		for name, value := range fields {
			entry[name] = value
		}
		return []interface{}{map[string]interface{}{"books": []interface{}{entry}}}
	}
	_, pushes, err := subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-a", `1`, book(map[string]interface{}{"domain": domain, "both_sides": true}))
	require.NoError(t, err)
	log := drainPushes(pushes)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	unsubscribe := func(fields map[string]interface{}) error {
		_, err := manager.Unsubscribe(ctx, xrplRequest(t, "unsubscribe", `2`, book(fields)), "dapp", "10.0.0.1", "ws-a", nil)
		return err
	}
	require.ErrorIs(t, unsubscribe(map[string]interface{}{"both": true}), common.SubscriptionNotFoundError, "a book without the domain is another book")
	require.ErrorIs(t, unsubscribe(map[string]interface{}{"domain": domain}), common.SubscriptionNotFoundError, "one side is not both")
	require.NoError(t, unsubscribe(map[string]interface{}{"domain": domain, "both": true}))
	require.Eventually(t, log.wasClosed, 5*time.Second, 10*time.Millisecond)
}

// account_history_tx_stream follows one account's transactions from its first. It is a subscription
// in its own right, alone or beside other fields, and an unsubscribe names it by its account.
func TestXRPLSubscription_AnAccountHistoryStreamIsServed(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newRippledNode(t)
	manager := newXRPLManager(t, node, &tallyOptimizer{}, nil)
	history := map[string]interface{}{"account": "rHistory"}

	_, _, err := subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-a", `1`, []interface{}{map[string]interface{}{"account_history_tx_stream": history}})
	require.NoError(t, err, "alone")
	_, _, err = subscribeXRPLFrom(t, manager, "10.0.0.2", "ws-b", `1`, []interface{}{map[string]interface{}{"account_history_tx_stream": history, "streams": []interface{}{"ledger"}}})
	require.NoError(t, err, "beside a stream")
	subscribes := node.requestsFor("subscribe")
	require.Len(t, subscribes, 2)
	for i, subscribe := range subscribes {
		require.JSONEq(t, `{"account":"rHistory"}`, string(subscribe["account_history_tx_stream"]), "subscribe %d", i)
	}

	_, _, err = subscribeXRPLFrom(t, manager, "10.0.0.3", "ws-c", `1`, []interface{}{map[string]interface{}{"account_history_tx_stream": map[string]interface{}{}}})
	require.ErrorIs(t, err, errSubscribeNotSent, "a stream that names no account")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = manager.Unsubscribe(ctx, xrplRequest(t, "unsubscribe", `2`,
		[]interface{}{map[string]interface{}{"account_history_tx_stream": map[string]interface{}{"account": "rHistory", "stop_history_tx_only": false}}}),
		"dapp", "10.0.0.1", "ws-a", nil)
	require.NoError(t, err)
}

// An IPv6 client is its /64, the block one subscriber is given: the addresses of one /64 are one
// client for the cap, and another /64 is another client.
func TestXRPLSubscription_TheCapCountsAnIPv6ClientByItsSlash64(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newStreamingRippled(t, "ok")
	manager := streamingManager(t, nil, node.URL())
	limit := manager.subscriptionsPerHolder()

	for i := range limit {
		_, err := subscribeXRPLVia(t, manager, fmt.Sprintf("2001:db8:1:2::%x", i+1), "10.1.0.1:443", fmt.Sprintf("ws-%d", i), accountParams(fmt.Sprintf("rA%d", i)))
		require.NoError(t, err, "subscribe %d", i)
	}
	_, err := subscribeXRPLVia(t, manager, "2001:db8:1:2:ffff::1", "10.1.0.1:443", "ws-more", accountParams("rMore"))
	require.ErrorIs(t, err, errTooManyXRPLSubscriptions, "another address of the same /64")
	_, err = subscribeXRPLVia(t, manager, "2001:db8:1:3::1", "10.1.0.1:443", "ws-other", accountParams("rOther"))
	require.NoError(t, err, "another /64 is another client")
}

// --websocket-upstream-connections-per-url sets how many connections the manager opens to a url,
// and so how many XRP Ledger subscriptions a url serves and a client holds. It was fixed at 10.
func TestWebsocketUpstreamConnectionsPerURLSetsThePool(t *testing.T) {
	previous := websocketUpstreamConnectionsPerURL.Load()
	t.Cleanup(func() { websocketUpstreamConnectionsPerURL.Store(previous) })

	require.Error(t, setWebsocketUpstreamConnectionsPerURL(0))
	require.NoError(t, setWebsocketUpstreamConnectionsPerURL(4))
	config := directWSConfig()
	require.Equal(t, 4, config.UpstreamPoolMaxConnections)

	withFreshRelayHoldoff(t)
	node := newStreamingRippled(t, "ok")
	manager := streamingManager(t, config, node.URL())
	require.Equal(t, 2, manager.subscriptionsPerHolder())
	// Account subscriptions on three connections, and a subscription to streams on the last, which
	// account subscriptions leave free.
	for i := range 4 {
		client := fmt.Sprintf("10.0.0.%d", i+1)
		params := accountParams(fmt.Sprintf("rA%d", i))
		if i == 3 {
			params = streamsParams("ledger")
		}
		_, pushes, err := subscribeXRPLFrom(t, manager, client, "ws-"+client, `1`, params)
		require.NoError(t, err, "subscribe %d", i)
		drainPushes(pushes)
	}
	_, _, err := subscribeXRPLFrom(t, manager, "10.0.0.9", "ws-9", `1`, accountParams("rFull"))
	require.ErrorIs(t, err, ErrNoFreeUpstreamConnection, "the url's 4 connections are taken")
}
