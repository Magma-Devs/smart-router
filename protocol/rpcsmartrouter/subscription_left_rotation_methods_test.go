package rpcsmartrouter

import (
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A subscription whose url left rotation is ended only while another url would take a subscribe to
// its own method: a url whose methods list leaves the subscribe api out is no such url (forMethod),
// as selection never places the subscription there. The only other url in rotation is restricted to
// eth_call, so the client, ended, would be placed back on the url it just left, and ended again
// after twice the grace, then four times it. It is never ended, and it keeps its subscription.
func TestWSLeftRotation_ASubscriptionNoOtherURLsMethodsListTakesIsNotEnded(t *testing.T) {
	const grace = leftRotationTestGrace
	first, restricted := newMethodsListWSNode(t, "a"), newMethodsListWSNode(t, "b")
	h := newMethodsListWSHarness(t, []*mockSubscriptionServer{first, restricted}, nil,
		map[*mockSubscriptionServer][]string{restricted: {"eth_call"}})

	client := h.subscribe("ws-1")
	t.Cleanup(client.disconnect)
	require.Equal(t, first.URL(), h.urlOfSubscriptionFor(client.clientKey))

	h.takeOutOfRotation(first)
	t0 := time.Now()
	for _, wait := range []time.Duration{0, grace, 2 * grace, 10 * grace} {
		require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(t0.Add(wait), grace),
			"%s after it left rotation: no other url may take eth_subscribe", wait)
	}
	requirePush(t, client.replies, "the client keeps its subscription")
	require.NoError(t, h.manager.SubscriptionEndError("dapp", "10.0.0.1", client.uid))
	require.Zero(t, subscribeCalls(restricted))
}

// The gRPC half: the only other url in rotation is restricted to a unary method, so the stream on
// the url out of rotation is never ended.
func TestGRPCLeftRotation_AStreamNoOtherURLsMethodsListTakesIsNotEnded(t *testing.T) {
	const grace = leftRotationTestGrace
	first, restricted := startRestoreUpstream(t), startRestoreUpstream(t)
	tier := []*common.NodeUrl{methodsListGRPCURL(first), methodsListGRPCURL(restricted, "cosmos.bank.v1beta1.Query/AllBalances")}
	manager, ranks := newMethodsListGRPCManager(t, tier, nil)

	subscribeHostFrom(t, manager, "feed", "stream-1")
	require.Eventually(t, func() bool { return first.totalOpened() == 1 }, 5*time.Second, 10*time.Millisecond)

	ranks.Store(&map[string]int{tier[0].Url: 2})
	t0 := time.Now()
	for _, wait := range []time.Duration{0, grace, 2 * grace, 10 * grace} {
		require.Zero(t, manager.EndSubscriptionsOutOfRotation(t0.Add(wait), grace),
			"%s after it left rotation: no other url may take the stream", wait)
	}
	require.NoError(t, manager.SubscriptionEndError(manager.ClientKey("dapp", "1.1.1.1", "stream-1")))
	require.EqualValues(t, 1, manager.GetActiveSubscriptionCount(), "the stream stays")
	require.Zero(t, restricted.totalOpened())
}

// TestLeftRotationURLs_EndsOnlyTheSubscriptionsAnotherURLMayTake is the rule per method, over both
// managers: the url out of rotation carries subscriptions to two methods, and the only other url in
// rotation names one of them in its methods list. The url's clock runs, and once it is due only
// the subscriptions to the method the other url names are ended. With only the other method left on
// it, the clock pauses: nothing on it can go elsewhere.
func TestLeftRotationURLs_EndsOnlyTheSubscriptionsAnotherURLMayTake(t *testing.T) {
	const grace = leftRotationTestGrace
	for _, manager := range subscriptionManagerCases() {
		t.Run(manager.name, func(t *testing.T) {
			withFreshRelayHoldoff(t)
			first, second := manager.url("primary-1"), manager.url("primary-2")
			cascade := manager.build([]*common.NodeUrl{{Url: first}, {Url: second, Methods: []string{"named"}}}, nil, nil)
			ranks := map[string]int{first: 2}
			cascade.setURLLendRank(func(url string) int { return ranks[url] })

			both := map[string]map[subscriptionFeed]struct{}{first: {{method: "named"}: {}, {method: "unnamed"}: {}}}
			t0 := time.Unix(1_800_000_000, 0)
			standing := cascade.endpoints.leftRotationURLs(both, t0, grace)[first]
			require.True(t, standing.eligible, "another url may take the subscriptions to named")
			require.False(t, standing.due)

			standing = cascade.endpoints.leftRotationURLs(both, t0.Add(grace), grace)[first]
			require.True(t, standing.due)
			require.True(t, standing.takes(subscriptionFeed{method: "named"}), "the url in rotation names it")
			require.False(t, standing.takes(subscriptionFeed{method: "unnamed"}), "the url in rotation is restricted to named")

			unnamedOnly := map[string]map[subscriptionFeed]struct{}{first: {{method: "unnamed"}: {}}}
			standing = cascade.endpoints.leftRotationURLs(unnamedOnly, t0.Add(2*grace), grace)[first]
			require.False(t, standing.eligible, "nothing on the url can go elsewhere")
			require.False(t, standing.due)
		})
	}
}

// The rule is per subscription, not per url: the url out of rotation carries two read
// subscriptions and a write, and the other url names only one of their methods in its list. Only
// that one is ended; the other read keeps its subscription, and the write is not ended either. A
// chain whose WebSocket api has two subscribe methods (Solana's accountSubscribe and logsSubscribe,
// say) is stood in for by renaming the logs subscription's method to one the other url's list
// leaves out.
func TestWSLeftRotation_OnlyTheSubscriptionsAnotherURLMayTakeAreEnded(t *testing.T) {
	const grace = leftRotationTestGrace
	first, other := newMethodsListWSNode(t, "a"), newMethodsListWSNode(t, "b")
	h := newMethodsListWSHarness(t, []*mockSubscriptionServer{first, other}, nil,
		map[*mockSubscriptionServer][]string{other: {"eth_subscribe"}})

	h.takeOutOfRotation(other) // both subscriptions open on the first node
	heads := h.subscribe("ws-heads")
	t.Cleanup(heads.disconnect)
	logs := h.subscribeToLogs("ws-logs")
	write := h.subscribeWrite("ws-write")
	t.Cleanup(write.disconnect)
	require.Equal(t, first.URL(), h.urlOfSubscriptionFor(write.clientKey))
	require.Equal(t, first.URL(), h.urlOfSubscriptionFor(heads.clientKey))
	require.Equal(t, first.URL(), h.urlOfSubscriptionFor(logs.clientKey))
	logsSub := h.subscriptionOf(logs.clientKey)
	h.manager.lock.Lock()
	logsSub.subscribeMethod = "logs_subscribe"
	h.manager.lock.Unlock()

	h.setRanks(map[*mockSubscriptionServer]int{first: 2}) // the first node out, the other in rotation
	t0 := time.Now()
	require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(t0, grace))
	require.Equal(t, 1, h.manager.EndSubscriptionsOutOfRotation(t0.Add(grace), grace), "only the subscription to eth_subscribe")
	require.True(t, channelClosed(heads.replies, 5*time.Second))
	require.ErrorIs(t, h.manager.SubscriptionEndError("dapp", "10.0.0.1", heads.uid), chainlib.ErrSubscriptionUpstreamLeftRotation)
	require.NoError(t, h.manager.SubscriptionEndError("dapp", "10.0.0.1", logs.uid), "no other url may take logs_subscribe")
	require.Equal(t, first.URL(), h.urlOfSubscriptionFor(write.clientKey), "nor the write's method")
	require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(t0.Add(10*grace), grace), "nothing left on the url can go elsewhere")
	requirePush(t, logs.replies, "the logs subscription goes on")
}

// The gRPC half: two streams on the url out of rotation, the other url naming only one of their
// methods. Only that stream is ended.
func TestGRPCLeftRotation_OnlyTheStreamsAnotherURLMayTakeAreEnded(t *testing.T) {
	const grace = leftRotationTestGrace
	first, other := startRestoreUpstream(t), startRestoreUpstream(t)
	tier := []*common.NodeUrl{methodsListGRPCURL(first), methodsListGRPCURL(other, streamingMethodPath)}
	manager, ranks := newMethodsListGRPCManager(t, tier, nil)

	ranks.Store(&map[string]int{tier[1].Url: 2}) // both streams open on the first node
	feedReplies := subscribeHostFrom(t, manager, "feed", "stream-feed")
	otherReplies := subscribeHostFrom(t, manager, "other", "stream-other")
	require.Eventually(t, func() bool { return first.totalOpened() == 2 }, 5*time.Second, 10*time.Millisecond)
	// The listener reads a stream's method at its first message, so the rename waits for that one.
	awaitStreamPayload(t, feedReplies)
	awaitStreamPayload(t, otherReplies)
	renamed := manager.ClientKey("dapp", "1.1.1.1", "stream-other")
	manager.lock.Lock()
	for _, sub := range manager.activeSubscriptions {
		sub.lock.RLock()
		_, on := sub.connectedClients[renamed]
		sub.lock.RUnlock()
		if on {
			sub.apiName = "sui.rpc.v2.LedgerService/StreamOther"
		}
	}
	manager.lock.Unlock()

	ranks.Store(&map[string]int{tier[0].Url: 2}) // the first node out, the other in rotation
	t0 := time.Now()
	require.Zero(t, manager.EndSubscriptionsOutOfRotation(t0, grace))
	require.Equal(t, 1, manager.EndSubscriptionsOutOfRotation(t0.Add(grace), grace), "only the stream the other url names")
	endErr := manager.SubscriptionEndError(manager.ClientKey("dapp", "1.1.1.1", "stream-feed"))
	require.Equal(t, codes.Unavailable, status.Code(endErr), "got %v", endErr)
	require.NoError(t, manager.SubscriptionEndError(renamed))
	require.Zero(t, manager.EndSubscriptionsOutOfRotation(t0.Add(10*grace), grace))
}
