package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestUsableURLBefore is the question a join asks before it attaches a client to a live
// subscription (MAG-5405), over both managers, since both read the same helper: whether
// selection's walk reaches a usable url, in rotation and not held off, before the subscription's.
//
// The rows that keep a working router working: with nothing usable in rotation left, joining
// stays allowed, the last chance a live subscription is; a hold-off alone never sends a client to
// dial the url it holds off; and with no ranking wired at all (every unit test that does not set
// one, and any build where the session manager has not handed one over yet) nothing is ever
// displaced.
func TestUsableURLBefore(t *testing.T) {
	const inRotation, headStalled, switchedOff = inRotationRank, 1, 2

	scenarios := []struct {
		name string
		// ranks is the router's ranking of each endpoint, by name. Absent means no ranking is
		// wired at all.
		ranks map[string]int
		// heldOff names the endpoints held off after a 429.
		heldOff []string
		// url is the endpoint the live subscription is on.
		url  string
		want bool
	}{
		{name: "no ranking wired: nothing is out of rotation", url: "primary-1"},
		{name: "no ranking wired: a backup is not displaced either", url: "backup-1"},
		{name: "in rotation", ranks: map[string]int{"primary-1": inRotation, "primary-2": inRotation}, url: "primary-1"},
		{
			name:  "head-stalled while a primary is in rotation",
			ranks: map[string]int{"primary-1": headStalled, "primary-2": inRotation},
			url:   "primary-1", want: true,
		},
		{
			name:  "switched off while a primary is in rotation",
			ranks: map[string]int{"primary-1": switchedOff, "primary-2": inRotation},
			url:   "primary-1", want: true,
		},
		{
			name:  "out of rotation while only a backup is in rotation",
			ranks: map[string]int{"primary-1": switchedOff, "primary-2": switchedOff, "backup-1": inRotation},
			url:   "primary-1", want: true,
		},
		{
			name:  "out of rotation and nothing in rotation is left",
			ranks: map[string]int{"primary-1": switchedOff, "primary-2": headStalled, "backup-1": switchedOff},
			url:   "primary-1",
		},
		{
			name:  "head-stalled while only a switched-off url is left",
			ranks: map[string]int{"primary-1": headStalled, "primary-2": switchedOff, "backup-1": switchedOff},
			url:   "primary-1",
		},
		{
			// Selection uses the backup tier only when no primary is in rotation.
			name:  "a backup in rotation while a primary is in rotation",
			ranks: map[string]int{"primary-1": inRotation, "primary-2": switchedOff, "backup-1": inRotation},
			url:   "backup-1", want: true,
		},
		{
			name:  "a backup in rotation while no primary is",
			ranks: map[string]int{"primary-1": headStalled, "primary-2": switchedOff, "backup-1": inRotation},
			url:   "backup-1",
		},
		{
			name:  "a backup out of rotation while nothing in rotation is left",
			ranks: map[string]int{"primary-1": headStalled, "primary-2": switchedOff, "backup-1": switchedOff},
			url:   "backup-1",
		},
		{
			// The url in rotation asked to be spared: a client joins the live subscription rather
			// than dial it during the hold-off.
			name:    "out of rotation while the only url in rotation is held off",
			ranks:   map[string]int{"primary-1": switchedOff, "primary-2": inRotation, "backup-1": switchedOff},
			heldOff: []string{"primary-2"},
			url:     "primary-1",
		},
		{
			name:    "out of rotation while one url in rotation is held off and another is not",
			ranks:   map[string]int{"primary-1": switchedOff, "primary-2": inRotation, "backup-1": inRotation},
			heldOff: []string{"primary-2"},
			url:     "primary-1", want: true,
		},
		{
			name:    "a backup in rotation while the only primary in rotation is held off",
			ranks:   map[string]int{"primary-1": inRotation, "primary-2": switchedOff, "backup-1": inRotation},
			heldOff: []string{"primary-1"},
			url:     "backup-1",
		},
		{
			// A join sends nothing upstream, so a hold-off on the subscription's own url is no
			// reason to keep a client off it.
			name:    "held off itself while another primary is in rotation",
			ranks:   map[string]int{"primary-1": inRotation, "primary-2": inRotation},
			heldOff: []string{"primary-1"},
			url:     "primary-1",
		},
		{
			name:  "a url that is not in the tiers, ranked switched off, is out of rotation",
			ranks: map[string]int{"departed": switchedOff, "primary-1": inRotation},
			url:   "departed", want: true,
		},
		{
			// The session manager ranks a url it holds no endpoint for in rotation
			// (URLLendRank), and that is what a url whose provider left the pairing reads.
			name:  "a url that left the tiers is out of rotation, whatever it ranks",
			ranks: map[string]int{"primary-1": inRotation},
			url:   "departed", want: true,
		},
		{
			name:  "a url that left the tiers while nothing in rotation is left",
			ranks: map[string]int{"primary-1": switchedOff, "primary-2": switchedOff, "backup-1": switchedOff},
			url:   "departed",
		},
	}

	for _, manager := range subscriptionManagerCases() {
		for _, scenario := range scenarios {
			t.Run(manager.name+"/"+scenario.name, func(t *testing.T) {
				registry := withFreshRelayHoldoff(t)
				primary := []*common.NodeUrl{{Url: manager.url("primary-1")}, {Url: manager.url("primary-2")}}
				backup := []*common.NodeUrl{{Url: manager.url("backup-1")}}
				cascade := manager.build(primary, backup, nil)
				if scenario.ranks != nil {
					ranks := map[string]int{}
					for name, rank := range scenario.ranks {
						ranks[manager.url(name)] = rank
					}
					cascade.setURLLendRank(func(url string) int { return ranks[url] })
				}
				for _, name := range scenario.heldOff {
					registry.RecordRateLimit(manager.url(name), manager.url(name), time.Minute)
				}

				assert.Equal(t, scenario.want, cascade.usableURLBefore(manager.url(scenario.url), ""))
			})
		}
	}
}

// TestTakesAReplacement is where a subscription opened in the background for a displaced feed may
// go (replaceInBackground): only a url in rotation that a client arriving now would be placed on.
// Never a url out of rotation, even when nothing usable is left in rotation by the time the walk
// reaches it: a live subscription serves there already as the last chance.
func TestTakesAReplacement(t *testing.T) {
	const inRotation, headStalled, switchedOff = inRotationRank, 1, 2
	scenarios := []struct {
		name    string
		ranks   map[string]int
		heldOff []string
		// failedReplacement names urls a replacement failed on just now (830-18).
		failedReplacement []string
		url               string
		want              bool
	}{
		{name: "a primary in rotation", ranks: map[string]int{"primary-1": switchedOff}, url: "primary-2", want: true},
		{name: "a backup while no primary is in rotation", ranks: map[string]int{"primary-1": switchedOff, "primary-2": headStalled}, url: "backup-1", want: true},
		{name: "a backup while a primary is in rotation", ranks: map[string]int{"primary-1": switchedOff}, url: "backup-1"},
		{name: "a url out of rotation while one in rotation is left", ranks: map[string]int{"primary-1": headStalled}, url: "primary-1"},
		{
			name:  "a url out of rotation with nothing usable in rotation",
			ranks: map[string]int{"primary-1": headStalled, "primary-2": switchedOff, "backup-1": switchedOff},
			url:   "primary-1",
		},
		{name: "a url held off after a 429", ranks: map[string]int{"primary-1": switchedOff}, heldOff: []string{"primary-2"}, url: "primary-2"},
		{
			name:  "a url a replacement failed on, within the probe backoff",
			ranks: map[string]int{"primary-1": switchedOff}, failedReplacement: []string{"primary-2"}, url: "primary-2",
		},
		{
			name:  "a url in rotation while another failed a replacement",
			ranks: map[string]int{"primary-1": switchedOff}, failedReplacement: []string{"primary-1"}, url: "primary-2", want: true,
		},
	}
	for _, scenario := range scenarios {
		t.Run(scenario.name, func(t *testing.T) {
			registry := withFreshRelayHoldoff(t)
			se := newSubscriptionEndpoints("DirectWS", "exhausted", "ETH",
				[]*common.NodeUrl{{Url: "ws://primary-1"}, {Url: "ws://primary-2"}}, []*common.NodeUrl{{Url: "ws://backup-1"}}, nil)
			ranks := map[string]int{}
			for name, rank := range scenario.ranks {
				ranks["ws://"+name] = rank
			}
			se.SetURLLendRank(func(url string) int { return ranks[url] })
			for _, name := range scenario.heldOff {
				registry.RecordRateLimit("ws://"+name, "ws://"+name, time.Minute)
			}
			for _, name := range scenario.failedReplacement {
				se.replacementFailed(context.Background(), "ws://"+name, subscriptionFeed{}, errors.New("connection refused"))
			}
			assert.Equal(t, scenario.want, se.takesAReplacement(context.Background(), "ws://"+scenario.url, subscriptionFeed{}))
		})
	}
}

// TestSelectionOrderNamesTheUrlSelectEndpointPicks pins the one place selection's walk is
// restated. The last chance and the join choose among live subscriptions by selectionOrder, so the
// url they choose must be at the place in the walk selectEndpoint's own pick is (its tier and its
// rank), over every ranking of two primaries and a backup, and whatever order the subscriptions
// were opened in: the managers list them oldest first, not in tier order. Otherwise a client would
// be attached to a node selection reaches later than the one it would choose. Two urls at the same
// place are ones the walk does not tell apart: selectEndpoint gives a new subscription the first of
// them, or the optimizer's pick.
func TestSelectionOrderNamesTheUrlSelectEndpointPicks(t *testing.T) {
	withFreshRelayHoldoff(t)
	ranks := []int{inRotationRank, 1, 2}
	for _, manager := range subscriptionManagerCases() {
		for _, first := range ranks {
			for _, second := range ranks {
				for _, backupRank := range ranks {
					primary := []*common.NodeUrl{{Url: manager.url("primary-1")}, {Url: manager.url("primary-2")}}
					backup := []*common.NodeUrl{{Url: manager.url("backup-1")}}
					cascade := manager.build(primary, backup, nil)
					byURL := map[string]int{primary[0].Url: first, primary[1].Url: second, backup[0].Url: backupRank}
					cascade.setURLLendRank(func(url string) int { return byURL[url] })
					// place is a url's tier and rank, read off this table rather than off the code
					// under test.
					place := func(url string) [2]int {
						if url == backup[0].Url {
							return [2]int{1, byURL[url]}
						}
						return [2]int{0, byURL[url]}
					}

					selected, err := cascade.selectEndpoint(context.Background(), "", "")
					require.NoError(t, err)
					for _, opened := range permutationsOf([]string{primary[0].Url, primary[1].Url, backup[0].Url}) {
						best, found := bestBySelectionOrder(cascade.endpoints, opened, func(url string) string { return url }, nil)
						require.True(t, found)
						require.Equal(t, place(selected.Url), place(best),
							"%s: ranks primary-1=%d primary-2=%d backup-1=%d, subscriptions opened in the order %v",
							manager.name, first, second, backupRank, opened)
					}
				}
			}
		}
	}
}

// permutationsOf returns every ordering of items.
func permutationsOf(items []string) [][]string {
	if len(items) <= 1 {
		return [][]string{append([]string(nil), items...)}
	}
	var all [][]string
	for i, item := range items {
		rest := append(append([]string(nil), items[:i]...), items[i+1:]...)
		for _, tail := range permutationsOf(rest) {
			all = append(all, append([]string{item}, tail...))
		}
	}
	return all
}

// TestDisplacedSubscriptionKeyCannotBeAParamsKey pins what makes displacement safe: the key a
// subscription takes when the params key is held must be one no client can ever arrive with,
// or a client would find a subscription the manager has decided it may not join.
//
// Asserted against each manager's own hashing rather than against a written-down shape, so a
// change to either one fails here instead of silently handing arriving clients a displaced
// subscription.
func TestDisplacedSubscriptionKeyCannotBeAParamsKey(t *testing.T) {
	displaced := displacedSubscriptionKey(1, "the-params-key")

	t.Run("websocket keys are a fixed-width digest", func(t *testing.T) {
		short := rpcclient.CreateHashFromParams([]byte("eth_subscribe:[\"newHeads\"]"))
		long := rpcclient.CreateHashFromParams([]byte(strings.Repeat("eth_subscribe:[\"logs\"]", 500)))
		require.Len(t, long, len(short), "a params key is a digest, so every one is the same width")
		require.Greater(t, len(displaced), len(short), "a displaced key must not be that width")
	})

	t.Run("grpc keys hold hex digits alone", func(t *testing.T) {
		manager := NewDirectGRPCSubscriptionManager(nil, "SUI", spectypes.APIInterfaceGrpc, nil, nil, nil, nil)
		paramsKey := manager.hashSubscriptionParams(streamingMethodPath, []byte("{}"))
		require.NotEmpty(t, paramsKey)
		for _, b := range []byte(paramsKey) {
			require.True(t, strings.IndexByte("0123456789abcdefABCDEF", b) >= 0,
				"a params key is hex, so a key holding anything else cannot be one")
		}
		require.Contains(t, displaced, displacedSubscriptionKeyPrefix)
		require.False(t, isHex(displaced), "a displaced key must hold something that is not a hex digit")
	})

	t.Run("each displacement takes a key of its own", func(t *testing.T) {
		require.NotEqual(t, displaced, displacedSubscriptionKey(2, "the-params-key"))
	})
}

func isHex(s string) bool {
	for _, b := range []byte(s) {
		if strings.IndexByte("0123456789abcdefABCDEF", b) < 0 {
			return false
		}
	}
	return true
}

// --- WebSocket ---------------------------------------------------------------

// displacementHarness is a manager over two nodes, so a subscription can be left on one while
// the router takes that one out of rotation.
type displacementHarness struct {
	*releaseHarness
	first  *mockSubscriptionServer
	second *mockSubscriptionServer
	// ranks is swapped whole rather than written in place: selection reads the ranking off
	// the manager's lock, so a map mutated under the test's feet would be a data race.
	ranks atomic.Pointer[map[string]int]
}

func newDisplacementHarness(t *testing.T) *displacementHarness {
	t.Helper()

	node := func(subscriptionID string) *mockSubscriptionServer {
		srv := newMockSubscriptionServer()
		srv.messageInterval = 20 * time.Millisecond
		// Distinct ids per node: the id mapper is keyed by upstream id, and two live
		// subscriptions answering "0xfff…" would share its entries.
		srv.subscriptionID = subscriptionID
		t.Cleanup(srv.Close)
		return srv
	}
	first, second := node("0x"+strings.Repeat("a", 32)), node("0x"+strings.Repeat("b", 32))

	manager := NewDirectWSSubscriptionManager(
		getTestMetricsManager(),
		"jsonrpc", "ETH", "jsonrpc",
		[]*common.NodeUrl{{Url: first.URL()}, {Url: second.URL()}},
		nil, nil, nil,
	)
	t.Cleanup(manager.Close)

	h := &displacementHarness{
		releaseHarness: &releaseHarness{t: t, srv: first, manager: manager},
		first:          first,
		second:         second,
	}
	h.ranks.Store(&map[string]int{})
	manager.SetURLLendRank(func(url string) int { return (*h.ranks.Load())[url] })
	return h
}

// takeOutOfRotation ranks a node's url the way the router ranks one it has switched off after
// repeated node errors.
func (h *displacementHarness) takeOutOfRotation(nodes ...*mockSubscriptionServer) {
	ranks := map[string]int{}
	for url, rank := range *h.ranks.Load() {
		ranks[url] = rank
	}
	for _, node := range nodes {
		ranks[node.URL()] = 2
	}
	h.ranks.Store(&ranks)
}

// subscribeCalls counts the eth_subscribe frames one node was sent.
func subscribeCalls(node *mockSubscriptionServer) int {
	n := 0
	for _, method := range node.ObservedMethods() {
		if method == "eth_subscribe" {
			n++
		}
	}
	return n
}

// urlOfSubscriptionFor returns the url the subscription a client is on is open on.
func (h *displacementHarness) urlOfSubscriptionFor(clientKey string) string {
	h.manager.lock.RLock()
	defer h.manager.lock.RUnlock()
	for _, sub := range h.manager.activeSubscriptions {
		if _, ok := sub.connectedClients[clientKey]; ok {
			return upstreamURLOf(sub)
		}
	}
	return ""
}

func (h *displacementHarness) activeSubscriptionCountLocked() int {
	h.manager.lock.RLock()
	defer h.manager.lock.RUnlock()
	return len(h.manager.activeSubscriptions)
}

func (h *displacementHarness) joinableSubscriptionCount() int {
	h.manager.lock.RLock()
	defer h.manager.lock.RUnlock()
	return len(h.manager.joinableSubscriptions)
}

// awaitReplacementOn waits until the subscription a client arriving now joins is open on node:
// the replacement opened in the background for a feed whose live subscriptions are all displaced
// (replaceInBackground).
func (h *displacementHarness) awaitReplacementOn(node *mockSubscriptionServer) {
	h.t.Helper()
	require.Eventually(h.t, func() bool {
		h.manager.lock.RLock()
		defer h.manager.lock.RUnlock()
		for _, sub := range h.manager.joinableSubscriptions {
			if upstreamURLOf(sub) == node.URL() {
				return true
			}
		}
		return false
	}, 5*time.Second, 10*time.Millisecond, "no replacement was opened on the node in rotation")
}

// requirePush fails unless the client is still being served.
func requirePush(t *testing.T, replies <-chan *pairingtypes.RelayReply, who string) {
	t.Helper()
	select {
	case reply, open := <-replies:
		require.True(t, open, who+"'s channel closed instead of delivering a push")
		require.NotNil(t, reply)
	case <-time.After(10 * time.Second):
		t.Fatal(who + " stopped receiving pushes")
	}
}

// TestWSJoin_NewClientJoinsAtOnceAndLaterClientsJoinTheReplacement is MAG-5405 on the WebSocket
// side, as the error rulebook has it: never block traffic while a provider might serve, and
// subscriptions as they are today.
//
// A client already holds newHeads on the first node when the router takes that node out of
// rotation. The arriving client is served at once by the live subscription, as on main, and the
// node in rotation gets an eth_subscribe in the background. Once that is up, a further client joins
// it rather than the first node's frozen heads. The clients already on the first node stay there:
// moving a live subscription is separate work.
func TestWSJoin_NewClientJoinsAtOnceAndLaterClientsJoinTheReplacement(t *testing.T) {
	h := newDisplacementHarness(t)

	first := h.subscribe("ws-first")
	t.Cleanup(first.disconnect)
	require.Equal(t, 1, subscribeCalls(h.first), "the first client's subscription opens on the first node")
	require.Equal(t, 0, subscribeCalls(h.second))
	require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(first.clientKey))

	h.takeOutOfRotation(h.first)

	second := h.subscribe("ws-second")
	t.Cleanup(second.disconnect)
	require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(second.clientKey),
		"the arriving client joins the live subscription at once")
	requirePush(t, second.replies, "the client that joined at once")

	h.awaitReplacementOn(h.second)
	require.Equal(t, 1, subscribeCalls(h.second), "the node in rotation gets one subscribe, in the background")
	require.Equal(t, 1, subscribeCalls(h.first), "and the node out of rotation is asked nothing more")
	require.Equal(t, 2, h.activeSubscriptionCountLocked(), "two upstream subscriptions, one per node")
	require.Equal(t, int64(2), h.manager.totalSubscriptions.Load())
	require.Equal(t, 1, h.joinableSubscriptionCount(),
		"only the subscription in rotation is the one a further client joins")

	// A third client joins the replacement rather than the frozen node or a third subscription.
	third := h.subscribe("ws-third")
	t.Cleanup(third.disconnect)
	require.Equal(t, h.second.URL(), h.urlOfSubscriptionFor(third.clientKey))
	require.Equal(t, 1, subscribeCalls(h.second), "a further client joins the subscription in rotation")
	require.Equal(t, 2, h.activeSubscriptionCountLocked())
	require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(first.clientKey), "the clients already on the first node stay")
	require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(second.clientKey))

	requirePush(t, first.replies, "the client on the node out of rotation")
	requirePush(t, third.replies, "the client on the replacement")
}

// TestWSJoin_NewClientDoesNotJoinASubscriptionOnAUrlThatLeftTheTiers: the first node's
// provider leaves the live pairing (a failed re-verification), so its url leaves both tiers and
// the session manager, which holds no endpoint for it any more, ranks it in rotation. The
// subscription on it keeps its clients, an arriving client is served by it at once, and the
// replacement opens on the node still in the tiers, which the next client joins.
func TestWSJoin_NewClientDoesNotJoinASubscriptionOnAUrlThatLeftTheTiers(t *testing.T) {
	h := newDisplacementHarness(t)

	first := h.subscribe("ws-first")
	t.Cleanup(first.disconnect)
	require.Equal(t, 1, subscribeCalls(h.first))

	h.manager.SetEndpoints([]*common.NodeUrl{{Url: h.second.URL()}}, nil)

	second := h.subscribe("ws-second")
	t.Cleanup(second.disconnect)
	require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(second.clientKey), "served at once by the live subscription")
	h.awaitReplacementOn(h.second)

	third := h.subscribe("ws-third")
	t.Cleanup(third.disconnect)
	require.Equal(t, 1, subscribeCalls(h.second), "the replacement opens on the node still in the tiers")
	require.Equal(t, 1, subscribeCalls(h.first))
	require.Equal(t, h.second.URL(), h.urlOfSubscriptionFor(third.clientKey))
	require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(first.clientKey), "the client already on it stays")
	requirePush(t, first.replies, "the client on the url that left the tiers")
	requirePush(t, third.replies, "the client on the replacement")
}

// TestWSJoin_ClientJoiningTheSuccessorIsReleased: the replacement takes a key of its own, because
// the displaced subscription still holds the params key. A client that joins it must be tracked
// under that key, or both ways a client leaves would look up the displaced subscription instead
// and leave it attached for good: the socket closing (UnsubscribeAll reads the client's entry) and
// the client's context ending (its watcher).
func TestWSJoin_ClientJoiningTheSuccessorIsReleased(t *testing.T) {
	h := newDisplacementHarness(t)

	first := h.subscribe("ws-first")
	t.Cleanup(first.disconnect)
	h.takeOutOfRotation(h.first)
	second := h.subscribe("ws-second")
	t.Cleanup(second.disconnect)
	h.awaitReplacementOn(h.second)
	third := h.subscribe("ws-third")
	t.Cleanup(third.disconnect)
	fourth := h.subscribe("ws-fourth")
	t.Cleanup(fourth.disconnect)
	require.Equal(t, 1, subscribeCalls(h.second), "the third and fourth clients joined the successor")
	require.Equal(t, h.second.URL(), h.urlOfSubscriptionFor(third.clientKey))
	require.Equal(t, h.second.URL(), h.urlOfSubscriptionFor(fourth.clientKey))

	h.connectionClosed(third)
	require.False(t, h.attached(third.clientKey), "a client on the successor was not released when its socket closed")

	// The successor's last client leaves: its node is told, and the displaced one is all that is left.
	fourth.disconnect()
	require.Eventually(t, func() bool { return !h.attached(fourth.clientKey) },
		5*time.Second, 10*time.Millisecond, "a client on the successor was not released when its context ended")
	require.Eventually(t, func() bool { return h.second.liveSubscriptions() == 0 },
		5*time.Second, 10*time.Millisecond, "the node in rotation was never told to stop publishing")
	require.Equal(t, 1, h.activeSubscriptionCountLocked())
	require.Equal(t, int64(1), h.manager.totalSubscriptions.Load())
	require.True(t, h.attached(first.clientKey))
	require.True(t, h.attached(second.clientKey))
	requirePush(t, first.replies, "the client on the displaced subscription")
}

// TestWSJoin_StillJoinsWhenNoUrlIsInRotation keeps the last chance: with every url out of
// rotation there is nowhere better to put a new subscription, so joining the live one — a node
// behind the chain, or one that kept failing — beats refusing the client.
func TestWSJoin_StillJoinsWhenNoUrlIsInRotation(t *testing.T) {
	h := newDisplacementHarness(t)

	first := h.subscribe("ws-first")
	t.Cleanup(first.disconnect)
	h.takeOutOfRotation(h.first, h.second)

	second := h.subscribe("ws-second")
	t.Cleanup(second.disconnect)

	require.Equal(t, 1, subscribeCalls(h.first), "the arriving client joined rather than subscribing again")
	require.Equal(t, 0, subscribeCalls(h.second))
	require.Equal(t, 1, h.activeSubscriptionCountLocked())
	require.Equal(t, int64(1), h.manager.totalSubscriptions.Load())
	require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(second.clientKey))
	requirePush(t, second.replies, "the client that joined the subscription out of rotation")
}

// TestWSJoin_ClientHoldingTheSubscriptionIsNotDisplaced: a client re-sending a subscribe it
// already holds gets its own reply back, even on a url out of rotation. It is already on that
// subscription, so there is nothing to keep it off, and opening a second one for it would
// leave it with two ids for one feed.
func TestWSJoin_ClientHoldingTheSubscriptionIsNotDisplaced(t *testing.T) {
	h := newDisplacementHarness(t)

	first := h.subscribe("ws-first")
	t.Cleanup(first.disconnect)
	h.takeOutOfRotation(h.first)

	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "method": "eth_subscribe", "params": []any{"newHeads"}, "id": 7,
	})
	require.NoError(t, err)
	reply, replies, err := h.manager.StartSubscription(first.ctx, &mockWSProtocolMessageWithRawData{
		mockWSProtocolMessage: mockWSProtocolMessage{method: "eth_subscribe", params: []any{"newHeads"}},
		rawData:               body,
	}, "dapp", "10.0.0.1", "ws-first", nil)
	require.NoError(t, err)
	require.Nil(t, replies, "a client already on the subscription is not attached a second time")
	var answer struct {
		Result string `json:"result"`
	}
	require.NoError(t, json.Unmarshal(reply.Data, &answer))
	require.Equal(t, first.routerID, answer.Result, "the client gets the id it already holds")
	require.Equal(t, 1, subscribeCalls(h.first))
	require.Equal(t, 0, subscribeCalls(h.second), "no second subscription is opened for it")
	require.Equal(t, 1, h.activeSubscriptionCountLocked())
	require.Equal(t, 1, h.joinableSubscriptionCount(), "and the subscription is not displaced")
}

// TestWSJoin_DisplacedSubscriptionIsStillReleasedByItsOwnClients is the regression that
// matters most about the mechanism rather than the behaviour.
//
// A displaced subscription keeps its key in activeSubscriptions, because its listener, its
// client watchers and its deferred cleanup all carry that key. Were it re-keyed instead, each
// of them would be left looking at the subscription that took the key — the replacement — so the
// displaced subscription's clients would never be released, its node would never be told to stop
// publishing, and the count would drift.
func TestWSJoin_DisplacedSubscriptionIsStillReleasedByItsOwnClients(t *testing.T) {
	h := newDisplacementHarness(t)

	first := h.subscribe("ws-first")
	t.Cleanup(first.disconnect)
	h.takeOutOfRotation(h.first)
	second := h.subscribe("ws-second")
	t.Cleanup(second.disconnect)
	h.awaitReplacementOn(h.second)
	third := h.subscribe("ws-third")
	t.Cleanup(third.disconnect)
	require.Equal(t, 2, h.activeSubscriptionCountLocked())

	// The displaced subscription's clients hang up: its own node is told, and only its own
	// subscription goes.
	h.connectionClosed(first)
	h.connectionClosed(second)

	require.Eventually(t, func() bool { return h.activeSubscriptionCountLocked() == 1 },
		5*time.Second, 10*time.Millisecond, "the displaced subscription was never released")
	require.Equal(t, int64(1), h.manager.totalSubscriptions.Load(), "the count follows the subscriptions")
	require.Eventually(t, func() bool { return subscribeCalls(h.first) == 1 && h.first.liveSubscriptions() == 0 },
		5*time.Second, 10*time.Millisecond, "the node out of rotation was never told to stop publishing")
	require.False(t, h.attached(first.clientKey))
	require.False(t, h.attached(second.clientKey))

	// The client on the replacement is untouched by any of it.
	require.True(t, h.attached(third.clientKey))
	require.Equal(t, h.second.URL(), h.urlOfSubscriptionFor(third.clientKey))
	requirePush(t, third.replies, "the client on the replacement")

	// And it can still leave through its own explicit unsubscribe.
	h.unsubscribe(third)
	require.Eventually(t, func() bool { return h.activeSubscriptionCountLocked() == 0 },
		5*time.Second, 10*time.Millisecond)
	require.Equal(t, int64(0), h.manager.totalSubscriptions.Load())
	require.Equal(t, 0, h.joinableSubscriptionCount(), "nothing is left for a client to join")
}

// TestWSJoin_DisplacedSubscriptionAnswersItsOwnClientsUnsubscribe: the clients on the displaced
// subscription unsubscribe explicitly, by the router ids they were given. The scan that finds their
// subscription runs over activeSubscriptions, which a displaced subscription is still in.
func TestWSJoin_DisplacedSubscriptionAnswersItsOwnClientsUnsubscribe(t *testing.T) {
	h := newDisplacementHarness(t)

	first := h.subscribe("ws-first")
	t.Cleanup(first.disconnect)
	h.takeOutOfRotation(h.first)
	second := h.subscribe("ws-second")
	t.Cleanup(second.disconnect)
	h.awaitReplacementOn(h.second)
	third := h.subscribe("ws-third")
	t.Cleanup(third.disconnect)

	h.unsubscribe(first)
	h.unsubscribe(second)

	require.Eventually(t, func() bool { return h.first.liveSubscriptions() == 0 },
		5*time.Second, 10*time.Millisecond, "the node was never told to drop the displaced subscription")
	require.Equal(t, 1, h.activeSubscriptionCountLocked())
	require.False(t, h.attached(first.clientKey))
	require.False(t, h.attached(second.clientKey))
	require.True(t, h.attached(third.clientKey))
}

// setRanks ranks each node's url as given, every other url in rotation.
func (h *displacementHarness) setRanks(ranks map[*mockSubscriptionServer]int) {
	byURL := map[string]int{}
	for node, rank := range ranks {
		byURL[node.URL()] = rank
	}
	h.ranks.Store(&byURL)
}

// TestWSJoin_JoinsTheDisplacedSubscriptionWhenTheUrlInRotationCannotTakeIt: the first node is out
// of rotation and holds a live subscription; the second is the only url in rotation, and its
// WebSocket refuses every connection. Every arriving client is served at once by the live
// subscription out of rotation, a node behind the chain beating no subscription, and none of
// them waits on the url in rotation: the replacement is tried there in the background, and fails.
// The node out of rotation holds one subscription for the feed, not one per client.
//
// Once the url in rotation recovers and its hold-off for replacements has ended, the next arriving
// client is again served at once, the replacement opens there, and the client after that joins it.
func TestWSJoin_JoinsTheDisplacedSubscriptionWhenTheUrlInRotationCannotTakeIt(t *testing.T) {
	h := newDisplacementHarness(t)
	clock := withReplacementClock(&h.manager.subscriptionEndpoints)

	first := h.subscribe("ws-first")
	t.Cleanup(first.disconnect)
	h.takeOutOfRotation(h.first)
	h.second.setRefusing(true)

	const joiners = 5
	for i := 0; i < joiners; i++ {
		joiner := h.subscribe("ws-joiner-" + string(rune('a'+i)))
		t.Cleanup(joiner.disconnect)
		require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(joiner.clientKey), "a joiner is on the live subscription out of rotation")
		requirePush(t, joiner.replies, "a joiner")
	}

	require.Eventually(t, func() bool { return h.second.refusedDials.Load() > 0 },
		5*time.Second, 10*time.Millisecond, "the replacement was tried on the url in rotation")
	require.Equal(t, 0, subscribeCalls(h.second))
	require.Equal(t, 1, subscribeCalls(h.first), "one subscription on the node out of rotation, whatever the number of clients")
	require.Equal(t, 1, h.first.liveSubscriptions())
	require.Equal(t, 1, h.activeSubscriptionCountLocked())
	require.Equal(t, int64(1), h.manager.totalSubscriptions.Load())
	require.Equal(t, 0, h.joinableSubscriptionCount(), "it stays displaced: a later client's replacement tries the url in rotation again once its hold-off ends")
	requirePush(t, first.replies, "the client already on the subscription")

	// The url in rotation recovers, and its hold-off ends: the next client is served at once, and the
	// replacement opens.
	h.second.setRefusing(false)
	clock.advance(pastHoldoff(1))
	recovered := h.subscribe("ws-after-recovery")
	t.Cleanup(recovered.disconnect)
	require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(recovered.clientKey))
	h.awaitReplacementOn(h.second)
	next := h.subscribe("ws-next")
	t.Cleanup(next.disconnect)
	require.Equal(t, 1, subscribeCalls(h.second))
	require.Equal(t, h.second.URL(), h.urlOfSubscriptionFor(next.clientKey))
}

// TestWSJoin_DisplacedSubscriptionTakesClientsAgainOnceItsUrlIsBackInRotation: whether a client may
// join a subscription is read off its url when the client arrives, as selection reads a url, so a
// displaced subscription whose url is back in rotation takes clients again.
//
// The first node leaves rotation while the second refuses every connection, so no replacement
// opens. The first node comes back, and selection would now pick the second (it comes first in the
// tier). A further client joins the live subscription on the first node rather than opening one on
// the second: a url in rotation already carries the feed, and each rotation change would otherwise
// leave one more upstream subscription for it.
func TestWSJoin_DisplacedSubscriptionTakesClientsAgainOnceItsUrlIsBackInRotation(t *testing.T) {
	h := newDisplacementHarness(t)

	first := h.subscribe("ws-first")
	t.Cleanup(first.disconnect)
	h.takeOutOfRotation(h.first)
	h.second.setRefusing(true)
	second := h.subscribe("ws-second")
	t.Cleanup(second.disconnect)
	require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(second.clientKey))
	require.Eventually(t, func() bool { return h.second.refusedDials.Load() > 0 },
		5*time.Second, 10*time.Millisecond, "the replacement was tried on the url in rotation")
	require.Equal(t, 0, h.joinableSubscriptionCount())

	h.setRanks(map[*mockSubscriptionServer]int{})
	h.manager.SetEndpoints([]*common.NodeUrl{{Url: h.second.URL()}, {Url: h.first.URL()}}, nil)

	third := h.subscribe("ws-third")
	t.Cleanup(third.disconnect)
	require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(third.clientKey), "the third client joins the subscription back in rotation")
	require.Equal(t, 0, subscribeCalls(h.second), "no subscription is opened on the url selection would have picked")
	require.Equal(t, 1, subscribeCalls(h.first))
	require.Equal(t, 1, h.activeSubscriptionCountLocked())
	require.Equal(t, 1, h.joinableSubscriptionCount(), "it is the one a further client joins")
	requirePush(t, third.replies, "the client that joined the subscription back in rotation")
}

// TestWSJoin_OfTwoLiveSubscriptionsAtOnePlaceTheJoinableOneTakesTheClient: the first node leaves
// rotation, so the replacement opens on the second node and becomes the one a further client joins.
// The first node comes back, and both urls are at one place in selection's walk. A further client
// joins the second node's subscription, the joinable one, rather than the older one: which one is
// joinable does not flip on every arrival between two equally placed urls.
func TestWSJoin_OfTwoLiveSubscriptionsAtOnePlaceTheJoinableOneTakesTheClient(t *testing.T) {
	h := newDisplacementHarness(t)

	first := h.subscribe("ws-first")
	t.Cleanup(first.disconnect)
	h.takeOutOfRotation(h.first)
	second := h.subscribe("ws-second")
	t.Cleanup(second.disconnect)
	h.awaitReplacementOn(h.second)

	h.setRanks(map[*mockSubscriptionServer]int{})
	third := h.subscribe("ws-third")
	t.Cleanup(third.disconnect)
	require.Equal(t, h.second.URL(), h.urlOfSubscriptionFor(third.clientKey), "the joinable subscription takes the client")
	require.Equal(t, 1, subscribeCalls(h.first))
	require.Equal(t, 1, subscribeCalls(h.second))
	require.Equal(t, 1, h.joinableSubscriptionCount())
}

// newTierHarness is newDisplacementHarness with the second node in the backup tier.
func newTierHarness(t *testing.T) *displacementHarness {
	t.Helper()
	h := newDisplacementHarness(t)
	h.manager.SetEndpoints([]*common.NodeUrl{{Url: h.first.URL()}}, []*common.NodeUrl{{Url: h.second.URL()}})
	return h
}

// TestWSJoin_LaterClientsReturnToThePrimaryOnceItRecovers: selection uses the backup tier only when
// no primary is in rotation, and a join follows it. While the primary is head-stalled for a moment,
// an arriving client is served at once by the primary's live subscription and a replacement opens
// on the backup, which the clients after it join. Once the primary is back in rotation, later
// clients of the feed go to the primary. Before, the backup subscription stayed the one every
// later client joined, for as long as anyone held the feed, while a brand-new feed went to the
// primary.
func TestWSJoin_LaterClientsReturnToThePrimaryOnceItRecovers(t *testing.T) {
	h := newTierHarness(t)

	first := h.subscribe("ws-first")
	t.Cleanup(first.disconnect)
	require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(first.clientKey))

	h.setRanks(map[*mockSubscriptionServer]int{h.first: 1})
	atOnce := h.subscribe("ws-at-the-blip")
	t.Cleanup(atOnce.disconnect)
	require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(atOnce.clientKey), "served at once by the live subscription")
	h.awaitReplacementOn(h.second)
	blip := h.subscribe("ws-during-the-blip")
	t.Cleanup(blip.disconnect)
	require.Equal(t, h.second.URL(), h.urlOfSubscriptionFor(blip.clientKey), "with no primary in rotation, the backup")

	h.setRanks(map[*mockSubscriptionServer]int{})
	for i := 0; i < 3; i++ {
		later := h.subscribe("ws-later-" + string(rune('a'+i)))
		t.Cleanup(later.disconnect)
		require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(later.clientKey), "later client %d is on the primary", i)
		requirePush(t, later.replies, "a later client")
	}
	require.Equal(t, 1, subscribeCalls(h.first), "the later clients joined the primary's live subscription")
	require.Equal(t, 1, subscribeCalls(h.second))
	require.Equal(t, h.second.URL(), h.urlOfSubscriptionFor(blip.clientKey), "the client on the backup stays on it")
	requirePush(t, blip.replies, "the client on the backup")
}

// TestWSJoin_AClientOpensOnTheRecoveredPrimaryRatherThanJoinTheBackup: as above, with the primary's
// subscription gone by the time it recovers. The next client is served at once by the backup's
// live subscription, as on main, and a replacement opens on the primary, which a further client
// joins. The backup's subscription is left to drain as its clients leave.
func TestWSJoin_AClientOpensOnTheRecoveredPrimaryRatherThanJoinTheBackup(t *testing.T) {
	h := newTierHarness(t)

	first := h.subscribe("ws-first")
	t.Cleanup(first.disconnect)
	h.setRanks(map[*mockSubscriptionServer]int{h.first: 1})
	atOnce := h.subscribe("ws-at-the-blip")
	t.Cleanup(atOnce.disconnect)
	h.awaitReplacementOn(h.second)
	blip := h.subscribe("ws-during-the-blip")
	t.Cleanup(blip.disconnect)
	require.Equal(t, h.second.URL(), h.urlOfSubscriptionFor(blip.clientKey))
	h.connectionClosed(first)
	h.connectionClosed(atOnce)
	require.Eventually(t, func() bool { return h.first.liveSubscriptions() == 0 },
		5*time.Second, 10*time.Millisecond, "the primary's subscription went with its last client")

	h.setRanks(map[*mockSubscriptionServer]int{})
	later := h.subscribe("ws-later")
	t.Cleanup(later.disconnect)
	require.Equal(t, h.second.URL(), h.urlOfSubscriptionFor(later.clientKey), "served at once by the backup's live subscription")
	h.awaitReplacementOn(h.first)
	require.Equal(t, 2, subscribeCalls(h.first), "the replacement opens on the primary")
	further := h.subscribe("ws-further")
	t.Cleanup(further.disconnect)
	require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(further.clientKey), "and a further client joins it")
	require.Equal(t, 2, subscribeCalls(h.first))

	require.Equal(t, 1, subscribeCalls(h.second))
	h.connectionClosed(blip)
	h.connectionClosed(later)
	require.Eventually(t, func() bool { return h.second.liveSubscriptions() == 0 },
		5*time.Second, 10*time.Millisecond, "the backup's subscription drains with its last client")
}

// TestWSJoin_JoinsTheLiveSubscriptionOnTheUrlSelectionPicks: with nothing in rotation left, an
// arriving client joins the live subscription whose url selection's walk reaches first, and no
// subscription is opened anywhere: there is no url in rotation for a replacement.
func TestWSJoin_JoinsTheLiveSubscriptionOnTheUrlSelectionPicks(t *testing.T) {
	h := newDisplacementHarness(t)

	first := h.subscribe("ws-first")
	t.Cleanup(first.disconnect)
	h.takeOutOfRotation(h.first)
	second := h.subscribe("ws-second")
	t.Cleanup(second.disconnect)
	h.awaitReplacementOn(h.second)

	// Then nothing is in rotation: the first node head-stalled, the second switched off, so
	// selection's walk reaches the first before the second.
	h.setRanks(map[*mockSubscriptionServer]int{h.first: 1, h.second: 2})

	third := h.subscribe("ws-third")
	t.Cleanup(third.disconnect)
	require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(third.clientKey))
	require.Equal(t, 1, subscribeCalls(h.first), "no second subscription is opened on the node selection picked")
	require.Equal(t, 1, subscribeCalls(h.second))
	require.Equal(t, 1, h.joinableSubscriptionCount(), "it is the one a further client joins")
	requirePush(t, third.replies, "the client that joined")
}

// TestWSJoin_ClientOnADisplacedSubscriptionGetsItsOwnReplyBack: a client re-sending a subscribe it
// already holds gets its own id back even once that subscription is displaced. It is already
// attached, and joining the subscription that replaced it would give it two ids for one feed.
func TestWSJoin_ClientOnADisplacedSubscriptionGetsItsOwnReplyBack(t *testing.T) {
	h := newDisplacementHarness(t)

	first := h.subscribe("ws-first")
	t.Cleanup(first.disconnect)
	h.takeOutOfRotation(h.first)
	second := h.subscribe("ws-second")
	t.Cleanup(second.disconnect)
	h.awaitReplacementOn(h.second)

	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "method": "eth_subscribe", "params": []any{"newHeads"}, "id": 7,
	})
	require.NoError(t, err)
	reply, replies, err := h.manager.StartSubscription(first.ctx, &mockWSProtocolMessageWithRawData{
		mockWSProtocolMessage: mockWSProtocolMessage{method: "eth_subscribe", params: []any{"newHeads"}},
		rawData:               body,
	}, "dapp", "10.0.0.1", "ws-first", nil)
	require.NoError(t, err)
	require.Nil(t, replies, "the client is not attached a second time")
	var answer struct {
		Result string `json:"result"`
	}
	require.NoError(t, json.Unmarshal(reply.Data, &answer))
	require.Equal(t, first.routerID, answer.Result, "the client gets the id it already holds")
	require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(first.clientKey))

	key := onlyJoinableKey(t, h.manager)
	h.manager.lock.RLock()
	successor := h.manager.joinableSubscriptions[key]
	_, onSuccessor := successor.connectedClients[first.clientKey]
	h.manager.lock.RUnlock()
	require.False(t, onSuccessor, "the client was attached to the subscription that replaced its own")
}

// onlyJoinableKey returns the params key of the one joinable subscription.
func onlyJoinableKey(t *testing.T, manager *DirectWSSubscriptionManager) string {
	t.Helper()
	manager.lock.RLock()
	defer manager.lock.RUnlock()
	require.Len(t, manager.joinableSubscriptions, 1)
	for key := range manager.joinableSubscriptions {
		return key
	}
	return ""
}

// TestWSJoin_AReplacementNobodyJoinsClosesWithItsFeed: a replacement no client has joined yet is
// kept while the feed's clients are on the displaced subscription, for the next client to join, and
// the sweep closes it once the feed has no client left anywhere: the node in rotation is told.
func TestWSJoin_AReplacementNobodyJoinsClosesWithItsFeed(t *testing.T) {
	h := newDisplacementHarness(t)

	first := h.subscribe("ws-first")
	t.Cleanup(first.disconnect)
	h.takeOutOfRotation(h.first)
	second := h.subscribe("ws-second")
	t.Cleanup(second.disconnect)
	h.awaitReplacementOn(h.second)

	h.manager.performCleanup()
	require.Equal(t, 2, h.activeSubscriptionCountLocked(), "the sweep keeps the replacement while the feed has clients")
	require.Equal(t, 1, h.second.liveSubscriptions())

	h.connectionClosed(first)
	h.connectionClosed(second)
	require.Eventually(t, func() bool { return h.first.liveSubscriptions() == 0 },
		5*time.Second, 10*time.Millisecond, "the displaced subscription went with its last client")

	h.manager.performCleanup()
	require.Equal(t, 0, h.activeSubscriptionCountLocked(), "the sweep closes a replacement whose feed has no client")
	require.Equal(t, int64(0), h.manager.totalSubscriptions.Load())
	require.Eventually(t, func() bool { return h.second.liveSubscriptions() == 0 },
		5*time.Second, 10*time.Millisecond, "the node in rotation was never told to drop the replacement")
}

// TestWSJoin_AWriteSubscriptionIsNeverOpenedAgainInTheBackground: a write subscription (the spec's
// stateful category, Substrate's submit-and-watch among them) carries its write in the subscribe.
// A client joining one whose url left rotation is served at once, as any client is, and no
// replacement is opened: it would send the write again.
func TestWSJoin_AWriteSubscriptionIsNeverOpenedAgainInTheBackground(t *testing.T) {
	h := newDisplacementHarness(t)
	subscribeWrite := func(uid string) string {
		ctx, disconnect := context.WithCancel(context.Background())
		t.Cleanup(disconnect)
		body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": "eth_subscribe", "params": []any{"newHeads"}, "id": 1})
		require.NoError(t, err)
		_, replies, err := h.manager.StartSubscription(ctx, &mockWSProtocolMessageWithRawData{
			mockWSProtocolMessage: mockWSProtocolMessage{method: "eth_subscribe", params: []any{"newHeads"}, stateful: true},
			rawData:               body,
		}, "dapp", "10.0.0.1", uid, nil)
		require.NoError(t, err)
		require.NotNil(t, replies)
		return h.urlOfSubscriptionFor(h.manager.CreateWebSocketConnectionUniqueKey("dapp", "10.0.0.1", uid))
	}

	require.Equal(t, h.first.URL(), subscribeWrite("ws-first"))
	h.takeOutOfRotation(h.first)
	require.Equal(t, h.first.URL(), subscribeWrite("ws-second"), "served at once by the live write subscription")
	require.Never(t, func() bool { return subscribeCalls(h.second) > 0 }, 300*time.Millisecond, 10*time.Millisecond,
		"the write was sent again for a replacement")
	require.Equal(t, 1, h.activeSubscriptionCountLocked())
}

// TestWSJoin_AUrlHeldOffForSubscriptionsIsNotUsable: the url in rotation said it serves as many
// subscribing clients as it allows, so it is held off for subscriptions alone. A subscribe sent there
// is refused, so it is not a usable url: the live subscription out of rotation takes the arriving
// client as the one to join, and no replacement is tried on the held-off url.
func TestWSJoin_AUrlHeldOffForSubscriptionsIsNotUsable(t *testing.T) {
	h := newDisplacementHarness(t)

	first := h.subscribe("ws-first")
	t.Cleanup(first.disconnect)
	h.manager.holdOffSubscriptionsOn(h.second.URL())
	h.takeOutOfRotation(h.first)

	second := h.subscribe("ws-second")
	t.Cleanup(second.disconnect)
	require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(second.clientKey))
	require.Equal(t, 1, h.joinableSubscriptionCount(), "no usable url comes before it, so it is not displaced")
	require.Never(t, func() bool { return subscribeCalls(h.second) > 0 }, 300*time.Millisecond, 10*time.Millisecond,
		"a subscribe was sent to the url held off for subscriptions")
}

// TestWSJoin_AReplacementsWalkEndsAtAUrlOutOfRotation: the replacement's walk moves past the url in
// rotation, which refuses the connection, and the next url selection offers is out of rotation and
// holds no subscription for the feed. The walk ends there: a replacement never goes on a url out of
// rotation, where the live subscription already serves as the last chance.
func TestWSJoin_AReplacementsWalkEndsAtAUrlOutOfRotation(t *testing.T) {
	nodeA := newMockSubscriptionServer()
	nodeA.messageInterval = 20 * time.Millisecond
	t.Cleanup(nodeA.Close)
	nodeB := newMockSubscriptionServer()
	t.Cleanup(nodeB.Close)
	nodeB.setRefusing(true)
	nodeC := newMockSubscriptionServer()
	nodeC.subscriptionID = "0x" + strings.Repeat("c", 32)
	t.Cleanup(nodeC.Close)
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "ETH", "jsonrpc",
		[]*common.NodeUrl{{Url: nodeA.URL()}, {Url: nodeB.URL()}, {Url: nodeC.URL()}}, nil, nil, nil)
	t.Cleanup(manager.Close)
	ranks := &atomic.Pointer[map[string]int]{}
	ranks.Store(&map[string]int{})
	manager.SetURLLendRank(func(url string) int { return (*ranks.Load())[url] })

	first := lastChanceSubscribe(context.Background(), manager, "first")
	require.NoError(t, first.err)
	require.Equal(t, nodeA.URL(), first.servedFrom)
	// The first node switched off and the third head-stalled: past the second, the walk reaches the
	// third before the first.
	ranks.Store(&map[string]int{nodeA.URL(): 2, nodeC.URL(): 1})

	joiner := lastChanceSubscribe(context.Background(), manager, "joiner")
	require.NoError(t, joiner.err)
	require.Equal(t, nodeA.URL(), joiner.servedFrom)
	require.Eventually(t, func() bool { return nodeB.refusedDials.Load() > 0 && wsNoOpenInFlight(manager) },
		5*time.Second, 10*time.Millisecond, "the replacement was never tried on the url in rotation")
	require.Zero(t, nodeC.acceptedDials.Load(), "the replacement dialed a url out of rotation")
	require.Zero(t, subscribeCalls(nodeC), "the replacement went on a url out of rotation")
}

// --- gRPC --------------------------------------------------------------------

// newGRPCManagerAgainstUpstreams points a manager at several fake upstreams, seeding each
// endpoint's descriptor cache as newManagerAgainstUpstream does for one, so no subscribe here
// ever calls reflection.
func newGRPCManagerAgainstUpstreams(t *testing.T, addrs ...string) (*DirectGRPCSubscriptionManager, []*common.NodeUrl) {
	t.Helper()

	endpoints := make([]*common.NodeUrl, 0, len(addrs))
	for _, addr := range addrs {
		endpoints = append(endpoints, &common.NodeUrl{
			Url:        "grpc://" + addr,
			GrpcConfig: common.GrpcConfig{AllowInsecure: true},
		})
	}

	manager := NewDirectGRPCSubscriptionManager(nil, "SUI", spectypes.APIInterfaceGrpc,
		endpoints, nil, nil, nil)
	for _, endpoint := range endpoints {
		pool, err := manager.getOrCreatePool(endpoint)
		require.NoError(t, err)
		conn, err := pool.take(context.Background(), false)
		require.NoError(t, err)
		conn.descriptors.cache.Store("grpc.reflection.v1.ServerReflection.ServerReflectionInfo", streamingMethodDescriptor(t))
	}
	return manager, endpoints
}

// awaitGRPCReplacementOn waits until the stream a client arriving now joins is open on url: the
// replacement opened in the background for params whose live streams are all displaced
// (replaceInBackground).
func awaitGRPCReplacementOn(t *testing.T, manager *DirectGRPCSubscriptionManager, url string) {
	t.Helper()
	require.Eventually(t, func() bool {
		manager.lock.RLock()
		defer manager.lock.RUnlock()
		for _, sub := range manager.joinableSubscriptions {
			if sub.endpointURL == url {
				return true
			}
		}
		return false
	}, 5*time.Second, 10*time.Millisecond, "no replacement was opened on the node in rotation")
}

// grpcNoOpenInFlight reports whether no stream is being opened for any params: no client's open
// and no replacement's.
func grpcNoOpenInFlight(manager *DirectGRPCSubscriptionManager) bool {
	manager.lock.RLock()
	defer manager.lock.RUnlock()
	return len(manager.pendingSubscriptions) == 0
}

// TestGRPCJoin_NewClientJoinsAtOnceAndLaterClientsJoinTheReplacement is MAG-5405 on the gRPC side.
// Sharing is on by default. The arriving client is served at once by the stream on the url the
// router stopped sending relays to, as on main, and the replacement opens on the url in rotation in
// the background; a further client joins it.
func TestGRPCJoin_NewClientJoinsAtOnceAndLaterClientsJoinTheReplacement(t *testing.T) {
	firstNode, secondNode := startFakeStreamingUpstream(t), startFakeStreamingUpstream(t)
	manager, endpoints := newGRPCManagerAgainstUpstreams(t, firstNode.addr, secondNode.addr)
	defer manager.Stop()

	ctx := context.Background()
	message := newGrpcSubscriptionMessage(t)

	_, firstReplies, err := manager.StartSubscription(ctx, message, "dapp", "1.1.1.1", "stream-1", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, firstNode)

	ranks := map[string]int{endpoints[0].Url: 2}
	manager.SetURLLendRank(func(url string) int { return ranks[url] })

	_, secondReplies, err := manager.StartSubscription(ctx, message, "dapp", "2.2.2.2", "stream-2", nil)
	require.NoError(t, err)
	require.Equal(t, endpoints[0].Url, grpcEndpointOfClient(manager, manager.ClientKey("dapp", "2.2.2.2", "stream-2")),
		"the arriving client joins the live stream at once")
	requireUpstreamStreamOpened(t, secondNode)
	awaitGRPCReplacementOn(t, manager, endpoints[1].Url)

	manager.lock.RLock()
	active, joinable := len(manager.activeSubscriptions), len(manager.joinableSubscriptions)
	manager.lock.RUnlock()
	require.Equal(t, 2, active, "the replacement is a stream of its own on the url in rotation")
	require.Equal(t, 1, joinable, "only the stream in rotation is the one a further client joins")
	require.Equal(t, int64(2), manager.totalSubscriptions.Load())

	_, thirdReplies, err := manager.StartSubscription(ctx, message, "dapp", "3.3.3.3", "stream-3", nil)
	require.NoError(t, err)
	require.Equal(t, endpoints[1].Url, grpcEndpointOfClient(manager, manager.ClientKey("dapp", "3.3.3.3", "stream-3")))

	// Each stream is fed by its own node; the clients already on the first were not moved.
	firstNode.messages <- marshalStreamPayload(t, "from-the-url-out-of-rotation")
	require.Equal(t, "from-the-url-out-of-rotation", awaitStreamPayload(t, firstReplies))
	require.Equal(t, "from-the-url-out-of-rotation", awaitStreamPayload(t, secondReplies))
	secondNode.messages <- marshalStreamPayload(t, "from-the-url-in-rotation")
	require.Equal(t, "from-the-url-in-rotation", awaitStreamPayload(t, thirdReplies))
}

// TestGRPCJoin_StillJoinsWhenNoUrlIsInRotation is the gRPC half of the last chance: with every
// url out of rotation, sharing the live stream beats refusing the client.
func TestGRPCJoin_StillJoinsWhenNoUrlIsInRotation(t *testing.T) {
	firstNode, secondNode := startFakeStreamingUpstream(t), startFakeStreamingUpstream(t)
	manager, endpoints := newGRPCManagerAgainstUpstreams(t, firstNode.addr, secondNode.addr)
	defer manager.Stop()

	ctx := context.Background()
	message := newGrpcSubscriptionMessage(t)

	_, _, err := manager.StartSubscription(ctx, message, "dapp", "1.1.1.1", "stream-1", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, firstNode)

	ranks := map[string]int{endpoints[0].Url: 2, endpoints[1].Url: 2}
	manager.SetURLLendRank(func(url string) int { return ranks[url] })

	_, secondReplies, err := manager.StartSubscription(ctx, message, "dapp", "2.2.2.2", "stream-2", nil)
	require.NoError(t, err)

	manager.lock.RLock()
	active := len(manager.activeSubscriptions)
	manager.lock.RUnlock()
	require.Equal(t, 1, active, "the arriving client joined the live stream")
	require.Equal(t, int64(1), manager.totalSubscriptions.Load())

	select {
	case <-secondNode.streamsOpen:
		t.Fatal("the url in rotation was asked for a stream, though none was in rotation")
	case <-time.After(300 * time.Millisecond):
	}

	firstNode.messages <- marshalStreamPayload(t, "shared")
	require.Equal(t, "shared", awaitStreamPayload(t, secondReplies))
}

// TestGRPCJoin_DisplacedStreamIsStillReleasedByItsOwnClient is the gRPC counterpart of the
// WebSocket release regression: a displaced stream keeps its activeSubscriptions key, so the
// listener and the per-client tracking it was registered with still find it.
func TestGRPCJoin_DisplacedStreamIsStillReleasedByItsOwnClient(t *testing.T) {
	firstNode, secondNode := startFakeStreamingUpstream(t), startFakeStreamingUpstream(t)
	manager, endpoints := newGRPCManagerAgainstUpstreams(t, firstNode.addr, secondNode.addr)
	defer manager.Stop()

	ctx := context.Background()
	message := newGrpcSubscriptionMessage(t)
	firstKey := manager.ClientKey("dapp", "1.1.1.1", "stream-1")
	secondKey := manager.ClientKey("dapp", "2.2.2.2", "stream-2")

	_, _, err := manager.StartSubscription(ctx, message, "dapp", "1.1.1.1", "stream-1", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, firstNode)

	ranks := map[string]int{endpoints[0].Url: 2}
	manager.SetURLLendRank(func(url string) int { return ranks[url] })

	_, _, err = manager.StartSubscription(ctx, message, "dapp", "2.2.2.2", "stream-2", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, secondNode)
	awaitGRPCReplacementOn(t, manager, endpoints[1].Url)

	// The displaced stream's clients go, the way the listener releases one.
	require.NoError(t, manager.UnsubscribeAll(ctx, firstKey))
	require.NoError(t, manager.UnsubscribeAll(ctx, secondKey))

	require.Eventually(t, func() bool {
		manager.lock.RLock()
		defer manager.lock.RUnlock()
		return len(manager.activeSubscriptions) == 1
	}, 5*time.Second, 10*time.Millisecond, "the displaced stream was never released")
	require.Equal(t, int64(1), manager.totalSubscriptions.Load())
	require.Equal(t, 0, manager.GetClientSubscriptionCount(firstKey),
		"the client must be untracked, or its limit ratchets on a dead stream")
	select {
	case <-firstNode.streamEnded:
	case <-time.After(10 * time.Second):
		t.Fatal("the upstream stream on the url out of rotation was never closed")
	}
}

// TestGRPCJoin_AClientDoesNotWaitOnAnOpenInFlightWhileALiveStreamIsLeft: another client is opening
// a stream for these params when a client arrives, and the live stream for them is on a url out of
// rotation. The arriving client joins the live stream at once rather than wait on the open: never
// block traffic while a provider might serve. No replacement is started beside the open in flight.
func TestGRPCJoin_AClientDoesNotWaitOnAnOpenInFlightWhileALiveStreamIsLeft(t *testing.T) {
	firstNode, secondNode := startFakeStreamingUpstream(t), startFakeStreamingUpstream(t)
	manager, endpoints := newGRPCManagerAgainstUpstreams(t, firstNode.addr, secondNode.addr)
	defer manager.Stop()

	ctx := context.Background()
	message := newGrpcSubscriptionMessage(t)

	_, _, err := manager.StartSubscription(ctx, message, "dapp", "1.1.1.1", "stream-1", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, firstNode)

	ranks := map[string]int{endpoints[0].Url: 2}
	manager.SetURLLendRank(func(url string) int { return ranks[url] })

	// Another client is creating a subscription for these params right now.
	paramsKey := onlyRegisteredSubscriptionKey(t, manager)
	manager.lock.Lock()
	manager.pendingSubscriptions[paramsKey] = &pendingSubscriptionsBroadcastManager{}
	manager.lock.Unlock()

	done := make(chan error, 1)
	go func() {
		_, _, joinErr := manager.StartSubscription(ctx, message, "dapp", "2.2.2.2", "stream-2", nil)
		done <- joinErr
	}()
	select {
	case joinErr := <-done:
		require.NoError(t, joinErr)
	case <-time.After(5 * time.Second):
		t.Fatal("the arriving client waited on the open in flight")
	}
	require.Equal(t, endpoints[0].Url, grpcEndpointOfClient(manager, manager.ClientKey("dapp", "2.2.2.2", "stream-2")))
	select {
	case <-secondNode.streamsOpen:
		t.Fatal("a replacement was started beside the open in flight")
	case <-time.After(300 * time.Millisecond):
	}
	manager.settlePendingSubscription(paramsKey, false)
}

// TestGRPCJoin_ClientJoiningTheSuccessorIsReleased is the gRPC half: a client that joins the
// replacement is tracked under that stream's own key, so UnsubscribeAll releases it from that
// stream and not from the displaced one that holds the params key.
func TestGRPCJoin_ClientJoiningTheSuccessorIsReleased(t *testing.T) {
	firstNode, secondNode := startFakeStreamingUpstream(t), startFakeStreamingUpstream(t)
	manager, endpoints := newGRPCManagerAgainstUpstreams(t, firstNode.addr, secondNode.addr)
	defer manager.Stop()

	ctx := context.Background()
	message := newGrpcSubscriptionMessage(t)

	_, _, err := manager.StartSubscription(ctx, message, "dapp", "1.1.1.1", "stream-1", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, firstNode)

	ranks := map[string]int{endpoints[0].Url: 2}
	manager.SetURLLendRank(func(url string) int { return ranks[url] })

	_, _, err = manager.StartSubscription(ctx, message, "dapp", "2.2.2.2", "stream-2", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, secondNode)
	awaitGRPCReplacementOn(t, manager, endpoints[1].Url)

	thirdKey := manager.ClientKey("dapp", "3.3.3.3", "stream-3")
	_, thirdReplies, err := manager.StartSubscription(ctx, message, "dapp", "3.3.3.3", "stream-3", nil)
	require.NoError(t, err)
	require.Equal(t, endpoints[1].Url, grpcEndpointOfClient(manager, thirdKey), "the third client joined the successor")
	manager.lock.RLock()
	active := len(manager.activeSubscriptions)
	manager.lock.RUnlock()
	require.Equal(t, 2, active)

	require.NoError(t, manager.UnsubscribeAll(ctx, thirdKey))
	require.Equal(t, 0, manager.GetClientSubscriptionCount(thirdKey))
	select {
	case _, open := <-thirdReplies:
		require.False(t, open, "the third client's stream must end with its release")
	case <-time.After(5 * time.Second):
		t.Fatal("the client on the successor was never released from it")
	}
}

// TestGRPCJoin_JoinsTheDisplacedStreamWhenTheUrlInRotationCannotTakeIt is the gRPC half: the first
// node is out of rotation and holds a live stream, and the second, the only url in rotation, cannot
// open one (it describes the method as unary). The client joins the live stream at once, and the
// replacement tried in the background fails there.
func TestGRPCJoin_JoinsTheDisplacedStreamWhenTheUrlInRotationCannotTakeIt(t *testing.T) {
	firstNode, secondNode := startFakeStreamingUpstream(t), startFakeStreamingUpstream(t)
	manager, endpoints := newGRPCManagerAgainstUpstreams(t, firstNode.addr, secondNode.addr)
	defer manager.Stop()

	ctx := context.Background()
	message := newGrpcSubscriptionMessage(t)

	_, firstReplies, err := manager.StartSubscription(ctx, message, "dapp", "1.1.1.1", "stream-1", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, firstNode)

	ranks := map[string]int{endpoints[0].Url: 2}
	manager.SetURLLendRank(func(url string) int { return ranks[url] })
	describeAsUnary(t, manager, endpoints[1])

	_, joinerReplies, err := manager.StartSubscription(ctx, message, "dapp", "2.2.2.2", "stream-2", nil)
	require.NoError(t, err, "the client joins the live stream instead of getting the failure")
	require.Eventually(t, func() bool { return grpcNoOpenInFlight(manager) }, 5*time.Second, 10*time.Millisecond,
		"the replacement's open never ended")

	manager.lock.RLock()
	active, joinable := len(manager.activeSubscriptions), len(manager.joinableSubscriptions)
	manager.lock.RUnlock()
	require.Equal(t, 1, active)
	require.Equal(t, 0, joinable, "it stays displaced: a later client's replacement tries the url in rotation again once its hold-off ends")
	require.Equal(t, int64(1), manager.totalSubscriptions.Load())

	firstNode.messages <- marshalStreamPayload(t, "shared")
	require.Equal(t, "shared", awaitStreamPayload(t, firstReplies))
	require.Equal(t, "shared", awaitStreamPayload(t, joinerReplies))
	select {
	case <-secondNode.streamsOpen:
		t.Fatal("a stream opened on the node that cannot serve the method as a stream")
	case <-time.After(300 * time.Millisecond):
	}
}

// TestGRPCJoin_DisplacedStreamTakesClientsAgainOnceItsUrlIsBackInRotation is the gRPC half: the
// first node leaves rotation while the second cannot open the stream, so no replacement opens; then
// the first comes back while selection would pick the second. A further client joins the stream on
// the first node rather than opening one on the second.
func TestGRPCJoin_DisplacedStreamTakesClientsAgainOnceItsUrlIsBackInRotation(t *testing.T) {
	firstNode, secondNode := startFakeStreamingUpstream(t), startFakeStreamingUpstream(t)
	manager, endpoints := newGRPCManagerAgainstUpstreams(t, firstNode.addr, secondNode.addr)
	defer manager.Stop()

	ctx := context.Background()
	message := newGrpcSubscriptionMessage(t)

	_, _, err := manager.StartSubscription(ctx, message, "dapp", "1.1.1.1", "stream-1", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, firstNode)

	ranks := atomic.Pointer[map[string]int]{}
	ranks.Store(&map[string]int{endpoints[0].Url: 2})
	manager.SetURLLendRank(func(url string) int { return (*ranks.Load())[url] })
	describeAsUnary(t, manager, endpoints[1])

	_, _, err = manager.StartSubscription(ctx, message, "dapp", "2.2.2.2", "stream-2", nil)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return grpcNoOpenInFlight(manager) }, 5*time.Second, 10*time.Millisecond,
		"the replacement's open never ended")

	ranks.Store(&map[string]int{})
	manager.SetEndpoints([]*common.NodeUrl{endpoints[1], endpoints[0]}, nil)

	_, thirdReplies, err := manager.StartSubscription(ctx, message, "dapp", "3.3.3.3", "stream-3", nil)
	require.NoError(t, err)

	manager.lock.RLock()
	active := len(manager.activeSubscriptions)
	manager.lock.RUnlock()
	require.Equal(t, 1, active, "the third client joined the stream back in rotation")
	select {
	case <-secondNode.streamsOpen:
		t.Fatal("a stream opened on the url selection would have picked")
	case <-firstNode.streamsOpen:
		t.Fatal("a second stream opened on the node back in rotation")
	case <-time.After(300 * time.Millisecond):
	}
	firstNode.messages <- marshalStreamPayload(t, "back-in-rotation")
	require.Equal(t, "back-in-rotation", awaitStreamPayload(t, thirdReplies))
}

// TestGRPCJoin_LaterClientsReturnToThePrimaryOnceItRecovers is the gRPC half: while the primary is
// head-stalled for a moment, an arriving client is served at once by its stream and a replacement
// opens on the backup; that replacement does not take the clients that arrive once the primary is
// back in rotation.
func TestGRPCJoin_LaterClientsReturnToThePrimaryOnceItRecovers(t *testing.T) {
	primaryNode, backupNode := startFakeStreamingUpstream(t), startFakeStreamingUpstream(t)
	manager, endpoints := newGRPCManagerAgainstUpstreams(t, primaryNode.addr, backupNode.addr)
	defer manager.Stop()
	manager.SetEndpoints(endpoints[:1], endpoints[1:])
	ranks := atomic.Pointer[map[string]int]{}
	ranks.Store(&map[string]int{})
	manager.SetURLLendRank(func(url string) int { return (*ranks.Load())[url] })

	ctx := context.Background()
	message := newGrpcSubscriptionMessage(t)
	subscribe := func(uid string) string {
		_, _, err := manager.StartSubscription(ctx, message, "dapp", "1.1.1.1", uid, nil)
		require.NoError(t, err)
		return grpcEndpointOfClient(manager, manager.ClientKey("dapp", "1.1.1.1", uid))
	}

	require.Equal(t, endpoints[0].Url, subscribe("stream-first"))
	requireUpstreamStreamOpened(t, primaryNode)
	ranks.Store(&map[string]int{endpoints[0].Url: 1})
	require.Equal(t, endpoints[0].Url, subscribe("stream-at-the-blip"), "served at once by the live stream")
	requireUpstreamStreamOpened(t, backupNode)
	awaitGRPCReplacementOn(t, manager, endpoints[1].Url)
	require.Equal(t, endpoints[1].Url, subscribe("stream-during-the-blip"), "with no primary in rotation, the backup")

	ranks.Store(&map[string]int{})
	for i := 0; i < 3; i++ {
		require.Equal(t, endpoints[0].Url, subscribe("stream-later-"+string(rune('a'+i))), "later client %d is on the primary", i)
	}
	select {
	case <-primaryNode.streamsOpen:
		t.Fatal("the later clients opened a stream rather than join the primary's")
	case <-backupNode.streamsOpen:
		t.Fatal("a later client opened a stream on the backup")
	case <-time.After(300 * time.Millisecond):
	}
}

// TestGRPCJoin_AReplacementNobodyJoinsClosesWithItsFeed is the gRPC half: the sweep keeps a
// replacement no client has joined while the request's clients are on the displaced stream, and
// closes it once they are gone.
func TestGRPCJoin_AReplacementNobodyJoinsClosesWithItsFeed(t *testing.T) {
	firstNode, secondNode := startFakeStreamingUpstream(t), startFakeStreamingUpstream(t)
	manager, endpoints := newGRPCManagerAgainstUpstreams(t, firstNode.addr, secondNode.addr)
	defer manager.Stop()

	ctx := context.Background()
	message := newGrpcSubscriptionMessage(t)
	firstKey := manager.ClientKey("dapp", "1.1.1.1", "stream-1")
	secondKey := manager.ClientKey("dapp", "2.2.2.2", "stream-2")

	_, _, err := manager.StartSubscription(ctx, message, "dapp", "1.1.1.1", "stream-1", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, firstNode)
	ranks := map[string]int{endpoints[0].Url: 2}
	manager.SetURLLendRank(func(url string) int { return ranks[url] })
	_, _, err = manager.StartSubscription(ctx, message, "dapp", "2.2.2.2", "stream-2", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, secondNode)
	awaitGRPCReplacementOn(t, manager, endpoints[1].Url)

	active := func() int {
		manager.lock.RLock()
		defer manager.lock.RUnlock()
		return len(manager.activeSubscriptions)
	}
	manager.cleanupStaleSubscriptions()
	require.Equal(t, 2, active(), "the sweep keeps the replacement while the request has clients")

	require.NoError(t, manager.UnsubscribeAll(ctx, firstKey))
	require.NoError(t, manager.UnsubscribeAll(ctx, secondKey))
	require.Eventually(t, func() bool { return active() == 1 }, 5*time.Second, 10*time.Millisecond,
		"the displaced stream went with its last client")

	manager.cleanupStaleSubscriptions()
	require.Eventually(t, func() bool { return active() == 0 }, 5*time.Second, 10*time.Millisecond,
		"the sweep closes a replacement whose request has no client")
	require.Equal(t, int64(0), manager.totalSubscriptions.Load())
	for _, node := range []*fakeStreamingUpstream{firstNode, secondNode} {
		select {
		case <-node.streamEnded:
		case <-time.After(10 * time.Second):
			t.Fatal("an upstream stream was never closed")
		}
	}
}

// unattendedTestStream is a live stream registered with no client on it.
func unattendedTestStream(ctx context.Context, cancel context.CancelFunc) *grpcActiveSubscription {
	return &grpcActiveSubscription{
		upstreamPool:     NewUpstreamGRPCPool(&common.NodeUrl{Url: "grpc://127.0.0.1:1"}),
		clientRouterIDs:  map[string]string{},
		connectedClients: map[string]*common.SafeChannelSender[*pairingtypes.RelayReply]{},
		ctx:              ctx,
		cancel:           cancel,
		closeSubChan:     make(chan struct{}),
		endpointURL:      "grpc://127.0.0.1:1",
		methodPath:       streamingMethodPath,
	}
}

// TestGRPCJoin_TheSweepLeavesAReplacementAClientJoinedMeanwhile: the sweep ends a replacement no
// client has joined once its params have no client on any other stream. It reads the replacement's
// clients first, and a client can join the replacement before the sweep ends it, since a join
// attaches under the stream's own lock. The client keeps its stream: ended, it would close right
// after the client's subscribe was answered.
//
// Here the sweep has read the replacement as having no client and is reading the params' other
// stream, one going away (its last client left, its listener has not released it yet), when the
// client joins.
func TestGRPCJoin_TheSweepLeavesAReplacementAClientJoinedMeanwhile(t *testing.T) {
	manager := NewDirectGRPCSubscriptionManager(nil, "SUI", spectypes.APIInterfaceGrpc,
		[]*common.NodeUrl{{Url: "grpc://127.0.0.1:1"}}, nil, nil, nil)
	defer manager.Stop()

	goingCtx, goingCancel := context.WithCancel(context.Background())
	goingCancel()
	going := unattendedTestStream(goingCtx, goingCancel)
	replacementCtx, replacementCancel := context.WithCancel(context.Background())
	replacement := unattendedTestStream(replacementCtx, replacementCancel)
	manager.lock.Lock()
	manager.registerSubscriptionLocked("params", going)
	manager.registerSubscriptionLocked("params", replacement)
	manager.lock.Unlock()
	manager.totalSubscriptions.Add(2)

	// Held, so the sweep stops at the stream going away, past its read of the replacement.
	going.lock.Lock()
	swept := make(chan struct{})
	go func() {
		defer close(swept)
		manager.cleanupStaleSubscriptions()
	}()
	require.Eventually(t, func() bool {
		return goroutinesRunning("(*DirectGRPCSubscriptionManager).keepsForClientsLocked") == 1
	}, 5*time.Second, time.Millisecond, "the sweep never read the params' other stream")

	// The client joins the replacement, the stream its params join.
	type joinResult struct {
		replies <-chan *pairingtypes.RelayReply
		err     error
	}
	joined := make(chan joinResult, 1)
	go func() {
		_, replies, err := manager.joinExistingSubscription(context.Background(), replacement, "client", "params")
		joined <- joinResult{replies, err}
	}()
	require.Eventually(t, func() bool {
		replacement.lock.RLock()
		defer replacement.lock.RUnlock()
		return len(replacement.connectedClients) == 1
	}, 5*time.Second, time.Millisecond, "the client never joined")

	going.lock.Unlock()
	<-swept
	join := <-joined
	require.NoError(t, join.err)

	select {
	case _, open := <-join.replies:
		require.True(t, open, "the sweep ended the stream a client had joined")
	default:
	}
	require.False(t, replacement.cleanedUp.Load(), "the sweep ended the stream a client had joined")
	require.NoError(t, replacementCtx.Err(), "the sweep ended the stream a client had joined")
	require.True(t, going.cleanedUp.Load(), "the stream going away is released")
}

// closedPortAddr returns an address nothing listens on, so a dial to it is refused at once.
func closedPortAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())
	return addr
}

// TestGRPCJoin_AReplacementsWalkEndsAtAUrlOutOfRotation is the gRPC half: the url in rotation
// refuses the connection, and the next url selection offers is out of rotation and holds no stream
// for the request. The walk ends there.
func TestGRPCJoin_AReplacementsWalkEndsAtAUrlOutOfRotation(t *testing.T) {
	nodeA, nodeC := startFakeStreamingUpstream(t), startFakeStreamingUpstream(t)
	cfg := DefaultGRPCStreamingConfig()
	cfg.ConnectionTimeout = 2 * time.Second
	endpoints := []*common.NodeUrl{
		{Url: "grpc://" + nodeA.addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
		{Url: "grpc://" + closedPortAddr(t), GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
		{Url: "grpc://" + nodeC.addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true}},
	}
	manager := NewDirectGRPCSubscriptionManager(nil, "SUI", spectypes.APIInterfaceGrpc, endpoints, nil, nil, cfg)
	defer manager.Stop()
	for _, i := range []int{0, 2} {
		pool, err := manager.getOrCreatePool(endpoints[i])
		require.NoError(t, err)
		pool.descriptors.cache.Store("grpc.reflection.v1.ServerReflection.ServerReflectionInfo", streamingMethodDescriptor(t))
	}
	message := newGrpcSubscriptionMessage(t)
	_, _, err := manager.StartSubscription(context.Background(), message, "dapp", "1.1.1.1", "stream-first", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, nodeA)
	// The first node switched off and the third head-stalled: past the second, the walk reaches the
	// third before the first.
	ranks := map[string]int{endpoints[0].Url: 2, endpoints[2].Url: 1}
	manager.SetURLLendRank(func(url string) int { return ranks[url] })

	_, _, err = manager.StartSubscription(context.Background(), message, "dapp", "2.2.2.2", "stream-joiner", nil)
	require.NoError(t, err)
	require.Equal(t, endpoints[0].Url, grpcEndpointOfClient(manager, manager.ClientKey("dapp", "2.2.2.2", "stream-joiner")))
	require.Eventually(t, func() bool { return grpcNoOpenInFlight(manager) }, 5*time.Second, 10*time.Millisecond,
		"the replacement's walk never ended")
	select {
	case <-nodeC.streamsOpen:
		t.Fatal("the replacement went on a url out of rotation")
	case <-time.After(300 * time.Millisecond):
	}
}

// TestGRPCJoin_AWriteStreamIsNeverOpenedAgainInTheBackground is the gRPC half of the write rule: a
// write stream (the spec's stateful category) carries its write in the request. A client joining
// one whose url left rotation is served at once, as any client is, and no replacement is opened: it
// would send the write again.
func TestGRPCJoin_AWriteStreamIsNeverOpenedAgainInTheBackground(t *testing.T) {
	firstNode, secondNode := startFakeStreamingUpstream(t), startFakeStreamingUpstream(t)
	manager, endpoints := newGRPCManagerAgainstUpstreams(t, firstNode.addr, secondNode.addr)
	defer manager.Stop()
	write := newGrpcSubscriptionMessageWithCategory(t, []byte("{}"),
		spectypes.SpecCategory{HangingApi: true, Stateful: common.CONSISTENCY_SELECT_ALL_PROVIDERS})

	_, _, err := manager.StartSubscription(context.Background(), write, "dapp", "1.1.1.1", "stream-1", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, firstNode)
	ranks := map[string]int{endpoints[0].Url: 2}
	manager.SetURLLendRank(func(url string) int { return ranks[url] })

	_, _, err = manager.StartSubscription(context.Background(), write, "dapp", "2.2.2.2", "stream-2", nil)
	require.NoError(t, err)
	require.Equal(t, endpoints[0].Url, grpcEndpointOfClient(manager, manager.ClientKey("dapp", "2.2.2.2", "stream-2")),
		"served at once by the live write stream")
	select {
	case <-secondNode.streamsOpen:
		t.Fatal("the write was sent again for a replacement")
	case <-time.After(300 * time.Millisecond):
	}
	require.True(t, grpcNoOpenInFlight(manager))
}

// grpcEndpointOfClient returns the url of the stream clientKey is on, "" when it is on none.
func grpcEndpointOfClient(manager *DirectGRPCSubscriptionManager, clientKey string) string {
	manager.lock.RLock()
	defer manager.lock.RUnlock()
	for _, sub := range manager.activeSubscriptions {
		sub.lock.RLock()
		_, on := sub.connectedClients[clientKey]
		sub.lock.RUnlock()
		if on {
			return sub.endpointURL
		}
	}
	return ""
}

// TestGRPCJoin_JoinsTheLiveStreamOnTheUrlSelectionPicks is the gRPC half: with nothing in rotation
// left, an arriving client joins the live stream whose url selection's walk reaches first, and no
// stream is opened anywhere.
func TestGRPCJoin_JoinsTheLiveStreamOnTheUrlSelectionPicks(t *testing.T) {
	firstNode, secondNode := startFakeStreamingUpstream(t), startFakeStreamingUpstream(t)
	manager, endpoints := newGRPCManagerAgainstUpstreams(t, firstNode.addr, secondNode.addr)
	defer manager.Stop()

	ctx := context.Background()
	message := newGrpcSubscriptionMessage(t)

	_, _, err := manager.StartSubscription(ctx, message, "dapp", "1.1.1.1", "stream-1", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, firstNode)

	ranks := atomic.Pointer[map[string]int]{}
	ranks.Store(&map[string]int{endpoints[0].Url: 2})
	manager.SetURLLendRank(func(url string) int { return (*ranks.Load())[url] })

	_, _, err = manager.StartSubscription(ctx, message, "dapp", "2.2.2.2", "stream-2", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, secondNode)
	awaitGRPCReplacementOn(t, manager, endpoints[1].Url)

	// Nothing in rotation: the walk reaches the first node before the second.
	ranks.Store(&map[string]int{endpoints[0].Url: 1, endpoints[1].Url: 2})

	_, thirdReplies, err := manager.StartSubscription(ctx, message, "dapp", "3.3.3.3", "stream-3", nil)
	require.NoError(t, err)
	require.Equal(t, endpoints[0].Url, grpcEndpointOfClient(manager, manager.ClientKey("dapp", "3.3.3.3", "stream-3")))
	select {
	case <-firstNode.streamsOpen:
		t.Fatal("a second stream opened on the node selection picked")
	case <-secondNode.streamsOpen:
		t.Fatal("a stream opened on a url out of rotation")
	case <-time.After(300 * time.Millisecond):
	}
	firstNode.messages <- marshalStreamPayload(t, "last-chance")
	require.Equal(t, "last-chance", awaitStreamPayload(t, thirdReplies))
}

// TestGRPCJoin_WaiterAsksTheRotationQuestion: a client that waited for another client's creation
// looks again once the creator settles, and that look asks whether the stream's url is still in
// rotation, as the first one does. Here the stream the creator registered is on a url that left
// rotation while the client waited, so the client is served by it at once and the replacement opens
// on the url in rotation, rather than the client being handed the stream as the joinable one.
func TestGRPCJoin_WaiterAsksTheRotationQuestion(t *testing.T) {
	firstNode, secondNode := startFakeStreamingUpstream(t), startFakeStreamingUpstream(t)
	manager, endpoints := newGRPCManagerAgainstUpstreams(t, firstNode.addr, secondNode.addr)
	defer manager.Stop()

	ctx := context.Background()
	message := newGrpcSubscriptionMessage(t)
	grpcMessage, ok := message.GetRPCMessage().(*rpcInterfaceMessages.GrpcMessage)
	require.True(t, ok)
	paramsKey := manager.hashSubscriptionParams(grpcMessage.Path, grpcMessage.Msg)

	// A creator is opening a stream for these params, so the arriving client, with no live stream to
	// join, waits on it.
	manager.lock.Lock()
	manager.pendingSubscriptions[paramsKey] = &pendingSubscriptionsBroadcastManager{}
	manager.lock.Unlock()
	waiterDone := make(chan error, 1)
	go func() {
		_, _, waitErr := manager.StartSubscription(ctx, message, "dapp", "2.2.2.2", "stream-2", nil)
		waiterDone <- waitErr
	}()
	require.Eventually(t, func() bool {
		manager.lock.RLock()
		defer manager.lock.RUnlock()
		pending := manager.pendingSubscriptions[paramsKey]
		return pending != nil && len(pending.broadcastChannelList) == 1
	}, 5*time.Second, 10*time.Millisecond, "the arriving client never waited on the creator")

	// The creator's stream opens on the first node, which then leaves rotation, and the creator settles.
	_, _, err := manager.createNewSubscription(ctx, endpoints[0], nil, grpcMessage.Path, "", grpcMessage.Msg, nil, paramsKey,
		manager.ClientKey("dapp", "1.1.1.1", "stream-1"), false)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, firstNode)
	ranks := map[string]int{endpoints[0].Url: 2}
	manager.SetURLLendRank(func(url string) int { return ranks[url] })
	manager.settlePendingSubscription(paramsKey, true)

	select {
	case waitErr := <-waiterDone:
		require.NoError(t, waitErr)
	case <-time.After(10 * time.Second):
		t.Fatal("the waiting client never returned")
	}
	require.Equal(t, endpoints[0].Url, grpcEndpointOfClient(manager, manager.ClientKey("dapp", "2.2.2.2", "stream-2")),
		"served at once by the stream the creator opened")
	requireUpstreamStreamOpened(t, secondNode)
	awaitGRPCReplacementOn(t, manager, endpoints[1].Url)
	manager.lock.RLock()
	active := len(manager.activeSubscriptions)
	manager.lock.RUnlock()
	require.Equal(t, 2, active, "the replacement opened on the url in rotation")
}

// describeAsUnary makes endpoint's node describe the subscription's method as unary, so opening a
// stream on it fails before anything is sent.
func describeAsUnary(t *testing.T, manager *DirectGRPCSubscriptionManager, endpoint *common.NodeUrl) {
	t.Helper()
	pool, err := manager.getOrCreatePool(endpoint)
	require.NoError(t, err)
	conn, err := pool.take(context.Background(), false)
	require.NoError(t, err)
	conn.descriptors.cache.Store("grpc.reflection.v1.ServerReflection.ServerReflectionInfo", unaryMethodDescriptor(t))
}
