package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointstate"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// leftRotationTestGrace is the head-stall grace of a chain with 12 s blocks, 6 block times
// (endpointstate.EndpointMonitor.StallGrace). The tests below hand it to
// EndSubscriptionsOutOfRotation with synthetic times, as the probe cycle hands the monitor's.
const leftRotationTestGrace = 72 * time.Second

// TestLeftRotationForAnother is the question the probe cycle asks of each url a live subscription
// with clients is open on (MAG-5868), over both managers: is the url out of rotation while a
// subscribe sent now would be placed on another url? Only then is the grace counted, since a
// client ended with no such url left would be placed back on the url it just left.
func TestLeftRotationForAnother(t *testing.T) {
	const inRotation, headStalled, switchedOff = inRotationRank, 1, 2
	thisFeed := subscriptionFeed{method: "this-method", params: "this-feed"}

	scenarios := []struct {
		name string
		// ranks is the router's ranking of each endpoint, by name. Absent means no ranking is
		// wired at all.
		ranks map[string]int
		// heldOff names the endpoints held off after a 429.
		heldOff []string
		// heldOffForSubscriptions names the endpoints held off for subscriptions alone.
		heldOffForSubscriptions []string
		// refusing names the endpoints that would refuse a subscription now (a full pool).
		refusing []string
		// heldOffForReplacements names the endpoints held off for replacements after one failed
		// there (replacementHoldoff).
		heldOffForReplacements []string
		// endedReplacement names the endpoints that just ended replacements, with the feeds each end
		// spoke for (holdOffReplacements). The live subscription is to thisFeed.
		endedReplacement map[string][]subscriptionFeed
		// url is the endpoint the live subscription is on.
		url  string
		want bool
	}{
		{name: "no ranking wired: nothing has left rotation", url: "primary-1"},
		{name: "in rotation", ranks: map[string]int{"primary-1": inRotation, "primary-2": inRotation}, url: "primary-1"},
		{
			name:  "head-stalled while another primary is in rotation",
			ranks: map[string]int{"primary-1": headStalled, "primary-2": inRotation},
			url:   "primary-1", want: true,
		},
		{
			name:  "switched off while another primary is in rotation",
			ranks: map[string]int{"primary-1": switchedOff, "primary-2": inRotation},
			url:   "primary-1", want: true,
		},
		{
			name:  "out of rotation while only a backup is in rotation",
			ranks: map[string]int{"primary-1": switchedOff, "primary-2": switchedOff, "backup-1": inRotation},
			url:   "primary-1", want: true,
		},
		{
			name:  "a backup out of rotation while a primary is in rotation",
			ranks: map[string]int{"primary-1": inRotation, "primary-2": switchedOff, "backup-1": switchedOff},
			url:   "backup-1", want: true,
		},
		{
			name:  "out of rotation while nothing in rotation is left",
			ranks: map[string]int{"primary-1": switchedOff, "primary-2": headStalled, "backup-1": switchedOff},
			url:   "primary-1",
		},
		{
			name:    "out of rotation while the only url in rotation is held off after a 429",
			ranks:   map[string]int{"primary-1": switchedOff, "primary-2": inRotation, "backup-1": switchedOff},
			heldOff: []string{"primary-2"},
			url:     "primary-1",
		},
		{
			name:                    "out of rotation while the only url in rotation is held off for subscriptions",
			ranks:                   map[string]int{"primary-1": switchedOff, "primary-2": inRotation, "backup-1": switchedOff},
			heldOffForSubscriptions: []string{"primary-2"},
			url:                     "primary-1",
		},
		{
			// Selection would try it, be refused, and fall back to the last chance: the url just left.
			name:     "out of rotation while the only url in rotation refuses subscriptions",
			ranks:    map[string]int{"primary-1": switchedOff, "primary-2": inRotation, "backup-1": switchedOff},
			refusing: []string{"primary-2"},
			url:      "primary-1",
		},
		{
			// A replacement already failed there (MAG-5405's signal): a client sent there would most
			// likely fail as it did and fall back to the url it just left.
			name:                   "out of rotation while the only url in rotation is held off for replacements",
			ranks:                  map[string]int{"primary-1": switchedOff, "primary-2": inRotation, "backup-1": switchedOff},
			heldOffForReplacements: []string{"primary-2"},
			url:                    "primary-1",
		},
		{
			name:             "out of rotation while the only url in rotation just ended this feed's replacement",
			ranks:            map[string]int{"primary-1": switchedOff, "primary-2": inRotation, "backup-1": switchedOff},
			endedReplacement: map[string][]subscriptionFeed{"primary-2": {thisFeed}},
			url:              "primary-1",
		},
		{
			name:             "out of rotation while the only url in rotation just said it does not offer this feed's method",
			ranks:            map[string]int{"primary-1": switchedOff, "primary-2": inRotation, "backup-1": switchedOff},
			endedReplacement: map[string][]subscriptionFeed{"primary-2": {{method: thisFeed.method}}},
			url:              "primary-1",
		},
		{
			// The node did not serve those feeds, nor that method. It may serve this one. Several of
			// them, since the registry holds a provider off once two of its urls are.
			name:  "out of rotation while the only url in rotation just ended other feeds' replacements",
			ranks: map[string]int{"primary-1": switchedOff, "primary-2": inRotation, "backup-1": switchedOff},
			endedReplacement: map[string][]subscriptionFeed{"primary-2": {
				{method: thisFeed.method, params: "another-feed"}, {method: thisFeed.method, params: "a-third-feed"}, {method: "another-method"},
			}},
			url: "primary-1", want: true,
		},
		{
			name:     "out of rotation while one url in rotation refuses and another takes it",
			ranks:    map[string]int{"primary-1": switchedOff, "primary-2": inRotation, "backup-1": inRotation},
			refusing: []string{"primary-2"},
			url:      "primary-1", want: true,
		},
		{
			// The session manager ranks a url it holds no endpoint for in rotation (URLLendRank).
			name:  "a url that left the tiers ranks in rotation and has not left it",
			ranks: map[string]int{"primary-1": inRotation},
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
				for _, name := range scenario.heldOffForReplacements {
					cascade.endpoints.replacementHoldoffs().RecordRateLimit(manager.url(name), manager.url(name), 0)
				}
				for name, feeds := range scenario.endedReplacement {
					for _, feed := range feeds {
						cascade.endpoints.holdOffReplacements(manager.url(name), feed)
					}
				}
				named := func(names []string) func(url string) bool {
					return func(url string) bool {
						return slices.ContainsFunc(names, func(name string) bool { return manager.url(name) == url })
					}
				}
				if scenario.heldOffForSubscriptions != nil {
					cascade.endpoints.heldOffForSubscriptions = named(scenario.heldOffForSubscriptions)
				}
				if scenario.refusing != nil {
					refusing := named(scenario.refusing)
					cascade.endpoints.refusing = func(_ context.Context, url string) bool { return refusing(url) }
				}

				assert.Equal(t, scenario.want, cascade.endpoints.leftRotationForAnother(manager.url(scenario.url), thisFeed))
			})
		}
	}
}

// TestURLsLeftRotation is the clock the probe cycle keeps per url: a url is ended once it has been
// out of rotation, with another url to go to, for its wait since a cycle first saw it so or last
// ended it: the grace, doubled per end since it left rotation. Without a url to go to, or without a
// live subscription, the clock pauses and keeps its count of ends; seen back in rotation, live
// subscription or not, it is forgotten, and the next time it goes out the wait is the grace again.
func TestURLsLeftRotation(t *testing.T) {
	const grace = leftRotationTestGrace
	for _, manager := range subscriptionManagerCases() {
		t.Run(manager.name, func(t *testing.T) {
			withFreshRelayHoldoff(t)
			first, second := manager.url("primary-1"), manager.url("primary-2")
			cascade := manager.build([]*common.NodeUrl{{Url: first}, {Url: second}}, nil, nil)
			var ranks atomic.Pointer[map[string]int]
			rank := func(byURL map[string]int) { ranks.Store(&byURL) }
			rank(map[string]int{})
			cascade.setURLLendRank(func(url string) int { return (*ranks.Load())[url] })

			// live is each url a live subscription with clients is on, with the subscriptions'
			// methods: the empty method, which every url may take.
			subscribed := map[subscriptionFeed]struct{}{{}: {}}
			live := map[string]map[subscriptionFeed]struct{}{first: subscribed}
			// endsAt is one probe cycle at at that ends every subscription of each url due, as the
			// managers do: an end is counted against the url's wait once one is ended.
			endsAt := func(at time.Time) []string {
				var ended []string
				for url, standing := range cascade.endpoints.leftRotationURLs(live, at, grace) {
					if standing.due {
						cascade.endpoints.leftRotationEnded(url, at, grace)
						ended = append(ended, url)
					}
				}
				return ended
			}
			t0 := time.Unix(1_800_000_000, 0)

			require.Empty(t, endsAt(t0), "in rotation")

			rank(map[string]int{first: 2})
			require.Empty(t, endsAt(t0), "not at first sight")
			require.Empty(t, endsAt(t0.Add(grace-time.Second)), "not within the grace")
			require.Equal(t, []string{first}, endsAt(t0.Add(grace)), "once the grace has passed")

			rank(map[string]int{})
			require.Empty(t, endsAt(t0.Add(grace+5*time.Second)), "back in rotation")
			rank(map[string]int{first: 1})
			out := t0.Add(grace + 10*time.Second)
			require.Empty(t, endsAt(out), "out again: the grace starts over")
			require.Empty(t, endsAt(out.Add(grace-time.Second)))
			require.Equal(t, []string{first}, endsAt(out.Add(grace)))

			// No live subscription on it at one cycle: the clock pauses, and runs again once a
			// subscription is on it again, for twice the grace: it was ended once since it left.
			live = map[string]map[subscriptionFeed]struct{}{}
			require.Empty(t, endsAt(out.Add(grace+time.Second)))
			live = map[string]map[subscriptionFeed]struct{}{first: subscribed}
			again := out.Add(2 * grace)
			require.Empty(t, endsAt(again), "the wait starts over once a subscription is on it again")
			require.Empty(t, endsAt(again.Add(2*grace-time.Second)), "not within twice the grace")
			require.Equal(t, []string{first}, endsAt(again.Add(2*grace)), "ended a second time")

			// With no url left to go to the clock does not run, and starts once one is back, for
			// four times the grace now.
			rank(map[string]int{first: 2, second: 2})
			noneLeft := again.Add(3 * grace)
			require.Empty(t, endsAt(noneLeft))
			require.Empty(t, endsAt(noneLeft.Add(10*grace)), "never, while no url is left to go to")
			rank(map[string]int{first: 2})
			back := noneLeft.Add(11 * grace)
			require.Empty(t, endsAt(back), "a url to go to is back: the wait starts now")
			require.Empty(t, endsAt(back.Add(4*grace-time.Second)))
			require.Equal(t, []string{first}, endsAt(back.Add(4*grace)))

			// Seen back in rotation with no live subscription on it, it is forgotten all the same:
			// out again, the wait is the grace.
			live = map[string]map[subscriptionFeed]struct{}{}
			rank(map[string]int{})
			require.Empty(t, endsAt(back.Add(5*grace)))
			live = map[string]map[subscriptionFeed]struct{}{first: subscribed}
			rank(map[string]int{first: 2})
			outAgain := back.Add(6 * grace)
			require.Empty(t, endsAt(outAgain))
			require.Equal(t, []string{first}, endsAt(outAgain.Add(grace)), "the grace, not eight times it")
		})
	}
}

// TestLeftRotationWait is the wait before a url's subscriptions are ended once more: the grace,
// doubled per earlier end, up to the probe backoff's ceiling of 30 min (holdoff.MaxHoldoff). A grace
// already past the ceiling is never shortened.
func TestLeftRotationWait(t *testing.T) {
	require.Equal(t, 30*time.Minute, holdoff.MaxHoldoff)
	for _, tc := range []struct {
		grace time.Duration
		want  []time.Duration // by ends: 0, 1, 2, ...
	}{
		{grace: 72 * time.Second, want: []time.Duration{72 * time.Second, 144 * time.Second, 288 * time.Second, 576 * time.Second, 1152 * time.Second, 30 * time.Minute, 30 * time.Minute}},
		{grace: 30 * time.Second, want: []time.Duration{30 * time.Second, time.Minute, 2 * time.Minute, 4 * time.Minute, 8 * time.Minute, 16 * time.Minute, 30 * time.Minute}},
		{grace: time.Hour, want: []time.Duration{time.Hour, time.Hour, time.Hour}},
	} {
		for ends, want := range tc.want {
			require.Equal(t, want, leftRotationWait(tc.grace, ends), "grace %s, %d ends", tc.grace, ends)
		}
		require.Equal(t, max(tc.grace, holdoff.MaxHoldoff), leftRotationWait(tc.grace, 1000), "grace %s: capped, never overflowing", tc.grace)
	}
}

// --- WebSocket ---------------------------------------------------------------

// TestWSLeftRotation_ClientsAreEndedAfterTheGrace is MAG-5868's headline on the WebSocket side: two
// clients share a subscription on the first node when the router takes that node out of rotation.
// They keep their pushes through the grace, and once it has passed both are ended with
// ErrSubscriptionUpstreamLeftRotation, the reason the ingress closes their sockets with 1013 on,
// each with a subscription_end naming left_rotation, and the node is told to drop the subscription.
// A client subscribing again is placed on the node in rotation.
func TestWSLeftRotation_ClientsAreEndedAfterTheGrace(t *testing.T) {
	const grace = leftRotationTestGrace
	read := captureSubscriptionEnds(t)
	h := newDisplacementHarness(t)
	h.manager.SetEndpointNames(map[string]string{h.first.URL(): "node-a", h.second.URL(): "node-b"})

	creator := h.subscribe("ws-1")
	t.Cleanup(creator.disconnect)
	joiner := h.subscribe("ws-2")
	t.Cleanup(joiner.disconnect)
	require.Equal(t, 1, subscribeCalls(h.first), "the joiner shares the creator's subscription")
	require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(joiner.clientKey))

	h.takeOutOfRotation(h.first)
	t0 := time.Now()
	require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(t0, grace), "nobody is ended at first sight")
	require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(t0.Add(grace-time.Second), grace),
		"nobody is ended within the grace")
	requirePush(t, creator.replies, "the creator, within the grace")
	requirePush(t, joiner.replies, "the joiner, within the grace")

	require.Equal(t, 1, h.manager.EndSubscriptionsOutOfRotation(t0.Add(grace), grace))
	require.True(t, channelClosed(creator.replies, 5*time.Second), "the creator was not ended")
	require.True(t, channelClosed(joiner.replies, 5*time.Second), "the joiner was not ended")
	for _, sub := range []subscription{creator, joiner} {
		require.ErrorIs(t, h.manager.SubscriptionEndError("dapp", "10.0.0.1", sub.uid), chainlib.ErrSubscriptionUpstreamLeftRotation,
			"the reason the ingress closes the socket on")
	}
	require.Zero(t, h.activeSubscriptionCountLocked())
	require.Eventually(t, func() bool { return h.first.liveSubscriptions() == 0 }, 5*time.Second, 10*time.Millisecond,
		"the node out of rotation is told to drop the subscription")
	for _, event := range subscriptionEnds(t, read, 2) {
		require.Equal(t, "left_rotation", event["end_reason"])
		require.Equal(t, "node-a", event["upstream"])
	}
	require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(t0.Add(2*grace), grace), "nothing is left to end")

	again := h.subscribe("ws-1-again")
	t.Cleanup(again.disconnect)
	require.Equal(t, h.second.URL(), h.urlOfSubscriptionFor(again.clientKey), "subscribed again on the node in rotation")
	require.Equal(t, 1, subscribeCalls(h.second))
	require.Equal(t, 1, subscribeCalls(h.first), "the node out of rotation is asked nothing more")
	requirePush(t, again.replies, "the client subscribed again")
}

// TestWSLeftRotation_TheSocketClosesWith1013AndTheClientSubscribesAgainInRotation is the same end
// through the real listener: the client's socket closes with 1013 (try again later) and the reason,
// as for a subscription the router lost (MAG-5022), and on a new socket its subscribe lands on the
// node in rotation and is served.
func TestWSLeftRotation_TheSocketClosesWith1013AndTheClientSubscribesAgainInRotation(t *testing.T) {
	const grace = leftRotationTestGrace
	h := newDisplacementHarness(t)
	client := dialIngress(t, h.manager)
	subscribeOverSocket(t, client, 1, "newHeads")
	require.Equal(t, 1, subscribeCalls(h.first))

	h.takeOutOfRotation(h.first)
	t0 := time.Now()
	require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(t0, grace))
	require.Equal(t, 1, h.manager.EndSubscriptionsOutOfRotation(t0.Add(grace), grace))

	for {
		_ = client.SetReadDeadline(time.Now().Add(10 * time.Second))
		_, _, err := client.ReadMessage()
		if err == nil {
			continue // a push sent before the end
		}
		var closeErr *websocket.CloseError
		require.ErrorAs(t, err, &closeErr, "the client got %v instead of a close frame: nobody told it", err)
		require.Equal(t, websocket.CloseTryAgainLater, closeErr.Code, "the close tells the client to reconnect")
		require.Equal(t, chainlib.ErrSubscriptionUpstreamLeftRotation.Error(), closeErr.Text)
		break
	}

	again := dialIngress(t, h.manager)
	subscribeOverSocket(t, again, 1, "newHeads")
	require.Equal(t, 1, subscribeCalls(h.second), "the subscribe lands on the node in rotation")
	require.Equal(t, 1, subscribeCalls(h.first))
	_ = again.SetReadDeadline(time.Now().Add(10 * time.Second))
	_, push, err := again.ReadMessage()
	require.NoError(t, err, "the client subscribed again is served")
	require.Contains(t, string(push), `"eth_subscription"`)
}

// TestWSLeftRotation_AStallThatClearsWithinTheGraceEndsNobody: the first node head-stalls and comes
// back before the grace has passed. Nobody is ended, then or later, and the next time it goes out
// the grace starts over rather than from the first stall.
func TestWSLeftRotation_AStallThatClearsWithinTheGraceEndsNobody(t *testing.T) {
	const grace = leftRotationTestGrace
	h := newDisplacementHarness(t)
	sub := h.subscribe("ws-1")
	t.Cleanup(sub.disconnect)

	h.setRanks(map[*mockSubscriptionServer]int{h.first: 1}) // head-stalled
	t0 := time.Now()
	require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(t0, grace))
	require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(t0.Add(grace/2), grace))

	h.setRanks(map[*mockSubscriptionServer]int{h.first: inRotationRank}) // its head moves again
	require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(t0.Add(grace), grace))
	require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(t0.Add(3*grace), grace))

	h.setRanks(map[*mockSubscriptionServer]int{h.first: 1})
	require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(t0.Add(3*grace+time.Second), grace),
		"stalled again: the grace starts over, not from the first stall")
	require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(t0.Add(4*grace), grace))

	requirePush(t, sub.replies, "the client through both stalls")
	require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(sub.clientKey), "the client stays where it was")
	require.NoError(t, h.manager.SubscriptionEndError("dapp", "10.0.0.1", sub.uid))
	require.Equal(t, 0, subscribeCalls(h.second))
}

// TestWSLeftRotation_NobodyIsEndedWithoutAURLToGoTo: with both nodes out of rotation, the one the
// subscription is on is the last chance a subscribe is placed on again, so nobody is ended however
// long it stays out. Once the other node is back in rotation the grace starts.
func TestWSLeftRotation_NobodyIsEndedWithoutAURLToGoTo(t *testing.T) {
	const grace = leftRotationTestGrace
	h := newDisplacementHarness(t)
	sub := h.subscribe("ws-1")
	t.Cleanup(sub.disconnect)

	h.takeOutOfRotation(h.first, h.second)
	t0 := time.Now()
	for _, at := range []time.Time{t0, t0.Add(grace), t0.Add(10 * grace)} {
		require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(at, grace))
	}
	requirePush(t, sub.replies, "the client on the last chance")

	h.setRanks(map[*mockSubscriptionServer]int{h.first: 2})
	back := t0.Add(11 * grace)
	require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(back, grace), "a url to go to is back: the grace starts now")
	require.Equal(t, 1, h.manager.EndSubscriptionsOutOfRotation(back.Add(grace), grace))
	require.True(t, channelClosed(sub.replies, 5*time.Second))
}

// writeSubscribeCalls counts the write subscribe frames one node was sent.
func writeSubscribeCalls(node *mockSubscriptionServer) int {
	n := 0
	for _, method := range node.ObservedMethods() {
		if method == writeSubscribeMethod {
			n++
		}
	}
	return n
}

// TestWSLeftRotation_AWriteSubscriptionGetsItsFinalFrameAndIsNotSentAgain: a write subscription on a
// url that left rotation is ended as when its upstream drops (MAG-5331): its client gets the final
// frame naming the outcome unknown, on a connection that stays open, and the write is sent to no
// node again, the one it was on or the one in rotation.
func TestWSLeftRotation_AWriteSubscriptionGetsItsFinalFrameAndIsNotSentAgain(t *testing.T) {
	const grace = leftRotationTestGrace
	read := captureSubscriptionEnds(t)
	h := newDisplacementHarness(t)
	sub := h.subscribeWrite("ws-write")
	t.Cleanup(sub.disconnect)
	require.Equal(t, 1, writeSubscribeCalls(h.first))

	h.takeOutOfRotation(h.first)
	t0 := time.Now()
	require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(t0, grace))
	require.Equal(t, 1, h.manager.EndSubscriptionsOutOfRotation(t0.Add(grace), grace))

	frame := requireFinalWriteFrame(t, sub)
	require.Equal(t, sub.routerID, frame.Params.Subscription)
	require.NotZero(t, frame.Params.Error.Code)
	require.Equal(t, errUnclearWriteWatchStopped.Error(), frame.Params.Error.Message,
		"the true reason (MAG-4380): nothing broke, the router stopped watching the write")
	require.NoError(t, h.manager.SubscriptionEndError("dapp", "10.0.0.1", sub.uid),
		"an ended write subscription must not close the client's socket")
	require.Nil(t, sub.ctx.Err())
	require.Eventually(t, func() bool { return h.activeSubscriptionCountLocked() == 0 }, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, "left_rotation", subscriptionEnds(t, read, 1)[0]["end_reason"])

	require.Equal(t, 1, writeSubscribeCalls(h.first), "the write is never sent again")
	require.Equal(t, 0, writeSubscribeCalls(h.second), "nor moved to the node in rotation")
}

// TestWSLeftRotation_AConnectionWithAReadAndAWriteOnTheUrl: one connection holds a read and a write
// subscription on the url that left rotation (polkadot.js keeps a feed and a submit-and-watch on one
// socket). Once the wait has passed the write is ended alone: its final frame names the true reason,
// the socket stays open, and the write is sent to no node again. The read, whose end closes the
// socket, is left live that cycle, since its connection carried the write as the cycle began, and is
// ended at the next one, once the write's frame is on its way. The two ends are one wait's end: the
// url's next wait runs from the write's.
func TestWSLeftRotation_AConnectionWithAReadAndAWriteOnTheUrl(t *testing.T) {
	const grace = leftRotationTestGrace
	const cycle = 5 * time.Second
	read := captureSubscriptionEnds(t)
	h := newDisplacementHarness(t)
	heads := h.subscribe("conn-1")
	t.Cleanup(heads.disconnect)
	require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(heads.clientKey))
	write := h.subscribeWrite("conn-1")
	t.Cleanup(write.disconnect)
	require.Equal(t, 1, writeSubscribeCalls(h.first))

	h.takeOutOfRotation(h.first)
	t0 := time.Now()
	require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(t0, grace))
	require.Equal(t, 1, h.manager.EndSubscriptionsOutOfRotation(t0.Add(grace), grace), "the write alone")

	frame := requireFinalWriteFrame(t, write)
	require.Equal(t, errUnclearWriteWatchStopped.Error(), frame.Params.Error.Message)
	require.NoError(t, h.manager.SubscriptionEndError("dapp", "10.0.0.1", "conn-1"),
		"nothing marks the connection in the cycle that ended its write")
	requirePush(t, heads.replies, "the read, in the cycle that ended its connection's write")
	require.Equal(t, writeSubscribeMethod, subscriptionEnds(t, read, 1)[0]["method"])

	require.Equal(t, 1, h.manager.EndSubscriptionsOutOfRotation(t0.Add(grace+cycle), grace), "the read, at the next cycle")
	require.True(t, channelClosed(heads.replies, 5*time.Second))
	require.ErrorIs(t, h.manager.SubscriptionEndError("dapp", "10.0.0.1", "conn-1"), chainlib.ErrSubscriptionUpstreamLeftRotation,
		"the read's end marks the connection: the ingress closes it with 1013, after the write's frame")
	events := subscriptionEnds(t, read, 2)
	require.Equal(t, "eth_subscribe", events[1]["method"])
	for _, event := range events {
		require.Equal(t, "left_rotation", event["end_reason"])
	}
	clock := leftRotationClockOf(h, h.first.URL())
	require.Equal(t, 1, clock.ends, "one wait's end, not two")
	require.True(t, clock.since.Equal(t0.Add(grace)), "the next wait runs from the write's end, not the read's")
	require.Equal(t, 1, writeSubscribeCalls(h.first), "the write is never sent again")
	require.Equal(t, 0, writeSubscribeCalls(h.second), "nor moved to the node in rotation")
}

// leftRotationClockOf returns the clock the manager keeps for url (leftRotationURLs).
func leftRotationClockOf(h *displacementHarness, url string) leftRotationClock {
	h.manager.leftRotationLock.Lock()
	defer h.manager.leftRotationLock.Unlock()
	return h.manager.leftRotation[url]
}

// leftRotationEndsOf returns the subscription_end events read has seen with end_reason left_rotation.
func leftRotationEndsOf(read func() []map[string]any) []map[string]any {
	var ends []map[string]any
	for _, event := range read() {
		if event["end_reason"] == "left_rotation" {
			ends = append(ends, event)
		}
	}
	return ends
}

// TestWSLeftRotation_AReadIsNotEndedWhileItsConnectionWatchesAWriteElsewhere: the connection's read
// is on the url that left rotation, and its write was placed on the url in rotation. Ending the read
// would close the socket, and the healthy write with it, its outcome never sent (MAG-5331). So the
// read is left live for as long as the write is, cycle after cycle, with nothing ended, written or
// counted against the url's wait, and is ended at the first cycle after the write is gone.
func TestWSLeftRotation_AReadIsNotEndedWhileItsConnectionWatchesAWriteElsewhere(t *testing.T) {
	const grace = leftRotationTestGrace
	const cycle = 5 * time.Second
	read := captureSubscriptionEnds(t)
	h := newDisplacementHarness(t)
	heads := h.subscribe("conn-1")
	t.Cleanup(heads.disconnect)
	require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(heads.clientKey))
	h.takeOutOfRotation(h.first)
	write := h.subscribeWrite("conn-1")
	t.Cleanup(write.disconnect)
	require.Equal(t, 1, writeSubscribeCalls(h.second), "the write went to the node in rotation")

	t0 := time.Now()
	require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(t0, grace))
	for i := range 3 {
		at := t0.Add(grace + time.Duration(i)*cycle)
		require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(at, grace), "cycle %d: the read is left live while the write is", i)
	}
	requirePush(t, heads.replies, "the read")
	requirePush(t, write.replies, "the write on the node in rotation")
	require.NoError(t, h.manager.SubscriptionEndError("dapp", "10.0.0.1", "conn-1"), "nothing marks the connection")
	require.Empty(t, read(), "a read left live is not an end")
	clock := leftRotationClockOf(h, h.first.URL())
	require.Zero(t, clock.ends, "nor counted against the url's wait")
	require.True(t, clock.since.Equal(t0), "and the wait runs on from the first sight")

	h.unsubscribe(write) // the client has its write's outcome and drops the watch
	ended := t0.Add(grace + 3*cycle)
	require.Equal(t, 1, h.manager.EndSubscriptionsOutOfRotation(ended, grace), "the read, at the first cycle without the write")
	require.True(t, channelClosed(heads.replies, 5*time.Second))
	require.ErrorIs(t, h.manager.SubscriptionEndError("dapp", "10.0.0.1", "conn-1"), chainlib.ErrSubscriptionUpstreamLeftRotation)
	require.Eventually(t, func() bool { return len(leftRotationEndsOf(read)) == 1 }, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, "eth_subscribe", leftRotationEndsOf(read)[0]["method"])
	clock = leftRotationClockOf(h, h.first.URL())
	require.Equal(t, 1, clock.ends)
	require.True(t, clock.since.Equal(ended), "the next wait runs from the read's end")
	require.Equal(t, 1, writeSubscribeCalls(h.second), "the write was sent once")
}

// TestWSLeftRotation_OnlyAReadWhoseConnectionWatchesAWriteWaits is the control: two connections have
// reads on the url that left rotation, conn-1's beside a write on the url in rotation, conn-2's alone.
// At the wait's end conn-2's read is ended as ever and conn-1's is left live. Once the write is gone
// conn-1's read is ended at the next cycle, though the url's next wait, twice the grace, has not
// passed: it was due at that wait's end, which conn-2's end already counted, and is not counted again.
func TestWSLeftRotation_OnlyAReadWhoseConnectionWatchesAWriteWaits(t *testing.T) {
	const grace = leftRotationTestGrace
	const cycle = 5 * time.Second
	h := newDisplacementHarness(t)
	heads := h.subscribe("conn-1")
	t.Cleanup(heads.disconnect)
	logs := h.subscribeToLogs("conn-2")
	require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(logs.clientKey))
	h.takeOutOfRotation(h.first)
	write := h.subscribeWrite("conn-1")
	t.Cleanup(write.disconnect)
	require.Equal(t, 1, writeSubscribeCalls(h.second))

	t0 := time.Now()
	require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(t0, grace))
	require.Equal(t, 1, h.manager.EndSubscriptionsOutOfRotation(t0.Add(grace), grace), "conn-2's read alone")
	require.True(t, channelClosed(logs.replies, 5*time.Second), "the read on a connection with no write is ended")
	require.ErrorIs(t, h.manager.SubscriptionEndError("dapp", "10.0.0.1", "conn-2"), chainlib.ErrSubscriptionUpstreamLeftRotation)
	requirePush(t, heads.replies, "conn-1's read, beside its write")
	require.NoError(t, h.manager.SubscriptionEndError("dapp", "10.0.0.1", "conn-1"))
	clock := leftRotationClockOf(h, h.first.URL())
	require.Equal(t, 1, clock.ends)
	require.True(t, clock.since.Equal(t0.Add(grace)))

	require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(t0.Add(grace+cycle), grace), "conn-1's read waits while the write is live")
	h.unsubscribe(write)
	require.Equal(t, 1, h.manager.EndSubscriptionsOutOfRotation(t0.Add(grace+2*cycle), grace),
		"conn-1's read, at the first cycle without the write, the url's next wait not passed")
	require.True(t, channelClosed(heads.replies, 5*time.Second))
	require.ErrorIs(t, h.manager.SubscriptionEndError("dapp", "10.0.0.1", "conn-1"), chainlib.ErrSubscriptionUpstreamLeftRotation)
	clock = leftRotationClockOf(h, h.first.URL())
	require.Equal(t, 1, clock.ends, "one wait's end, counted once")
	require.True(t, clock.since.Equal(t0.Add(grace)))
}

// TestWSLeftRotation_TheClientReadsItsWritesOutcomeBeforeItsSocketCloses is the mixed connection
// through the real listener: one socket holds a newHeads feed and a submit-and-watch, both on the url
// that left rotation. The client reads the write's final frame, naming its outcome unknown, on a
// socket that stays open and goes on carrying the feed; at the next cycle the socket closes with 1013.
func TestWSLeftRotation_TheClientReadsItsWritesOutcomeBeforeItsSocketCloses(t *testing.T) {
	const grace = leftRotationTestGrace
	const cycle = 5 * time.Second
	h := newDisplacementHarness(t)
	client := dialIngress(t, h.manager)
	subscribeOverSocket(t, client, 1, "newHeads")
	writeOverSocket(t, client, 2)
	require.Equal(t, 1, subscribeCalls(h.first))
	require.Equal(t, 1, writeSubscribeCalls(h.first))

	h.takeOutOfRotation(h.first)
	t0 := time.Now()
	require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(t0, grace))
	require.Equal(t, 1, h.manager.EndSubscriptionsOutOfRotation(t0.Add(grace), grace), "the write alone")

	var final finalWriteFrame
	for final.Params.Error.Code == 0 {
		_ = client.SetReadDeadline(time.Now().Add(10 * time.Second))
		_, frame, err := client.ReadMessage()
		require.NoError(t, err, "the socket ended before the client read its write's outcome")
		final = finalWriteFrame{}
		require.NoError(t, json.Unmarshal(frame, &final))
	}
	require.Equal(t, errUnclearWriteWatchStopped.Error(), final.Params.Error.Message)
	_ = client.SetReadDeadline(time.Now().Add(10 * time.Second))
	_, push, err := client.ReadMessage()
	require.NoError(t, err, "the socket stays open after the write's end")
	require.Contains(t, string(push), `"eth_subscription"`, "and goes on carrying the feed")

	require.Equal(t, 1, h.manager.EndSubscriptionsOutOfRotation(t0.Add(grace+cycle), grace), "the read, at the next cycle")
	for {
		_ = client.SetReadDeadline(time.Now().Add(10 * time.Second))
		_, _, err := client.ReadMessage()
		if err == nil {
			continue // a push sent before the end
		}
		var closeErr *websocket.CloseError
		require.ErrorAs(t, err, &closeErr, "the client got %v instead of a close frame", err)
		require.Equal(t, websocket.CloseTryAgainLater, closeErr.Code)
		require.Equal(t, chainlib.ErrSubscriptionUpstreamLeftRotation.Error(), closeErr.Text)
		break
	}
}

// writeOverSocket sends a write subscribe (writeSubscribeMethod) on the client socket and reads up to
// its acknowledgement, past the pushes of the subscriptions already on the socket.
func writeOverSocket(t *testing.T, client *websocket.Conn, id int) {
	t.Helper()
	request, err := json.Marshal(map[string]interface{}{"jsonrpc": "2.0", "method": writeSubscribeMethod, "params": writeSubscribeParams, "id": id})
	require.NoError(t, err)
	require.NoError(t, client.WriteMessage(websocket.TextMessage, request))
	for {
		_ = client.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, frame, err := client.ReadMessage()
		require.NoError(t, err)
		var reply struct {
			ID     *int            `json:"id"`
			Result json.RawMessage `json:"result"`
		}
		require.NoError(t, json.Unmarshal(frame, &reply))
		if reply.ID != nil && *reply.ID == id {
			require.NotEmpty(t, reply.Result, "the write subscribe is acknowledged: %s", frame)
			return
		}
	}
}

// TestWSLeftRotation_AClientBackOnTheUrlWaitsTwiceAsLong: the url in rotation refuses every
// connection, so a client ended off the url out of rotation subscribes again, and selection falls
// back to that same url, its last chance. It is not ended again at the next probe cycle, 5 s later,
// but once twice the grace has passed, then four times it. Once the url is seen back in rotation the
// count is forgotten: out again, its clients wait the grace.
func TestWSLeftRotation_AClientBackOnTheUrlWaitsTwiceAsLong(t *testing.T) {
	const grace = leftRotationTestGrace
	const cycle = 5 * time.Second
	h := newDisplacementHarness(t)
	sub := h.subscribe("ws-1")
	t.Cleanup(sub.disconnect)
	h.takeOutOfRotation(h.first)
	h.second.setRefusing(true)

	t0 := time.Now()
	require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(t0, grace))
	require.Equal(t, 1, h.manager.EndSubscriptionsOutOfRotation(t0.Add(grace), grace))
	require.True(t, channelClosed(sub.replies, 5*time.Second))

	backOnTheURL := func(name string) subscription {
		t.Helper()
		again := h.subscribe(name)
		t.Cleanup(again.disconnect)
		require.Equal(t, h.first.URL(), h.urlOfSubscriptionFor(again.clientKey),
			"the url in rotation refused it: back on its last chance, the url it left")
		requirePush(t, again.replies, name)
		return again
	}
	endedAt := t0.Add(grace)
	for round, wait := range []time.Duration{2 * grace, 4 * grace} {
		again := backOnTheURL(fmt.Sprintf("ws-again-%d", round))
		require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(endedAt.Add(cycle), grace), "round %d: not at the next probe cycle", round)
		require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(endedAt.Add(wait-time.Second), grace), "round %d: not within %s", round, wait)
		require.Equal(t, 1, h.manager.EndSubscriptionsOutOfRotation(endedAt.Add(wait), grace), "round %d", round)
		require.True(t, channelClosed(again.replies, 5*time.Second))
		endedAt = endedAt.Add(wait)
	}

	again := backOnTheURL("ws-again-before-recovery")
	h.setRanks(map[*mockSubscriptionServer]int{}) // the node comes back
	require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(endedAt.Add(cycle), grace))
	h.takeOutOfRotation(h.first)
	out := endedAt.Add(2 * cycle)
	require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(out, grace))
	require.Equal(t, 1, h.manager.EndSubscriptionsOutOfRotation(out.Add(grace), grace), "out again: the grace, not eight times it")
	require.True(t, channelClosed(again.replies, 5*time.Second))
	require.Equal(t, 0, subscribeCalls(h.second), "the url in rotation never opened a subscription")
}

// TestProbeCycle_EndsTheClientsOfAWebSocketURLWhoseHTTPSSiblingLeftRotation is the wiring end to
// end, with the session manager's own ranking (URLLendRank) and the probe cycle's call: each provider
// takes relays on an https url and subscriptions on a ws one, and nothing ever switches a ws url off,
// since it takes no relay. It leaves rotation when its https sibling does, and once the head-stall
// grace has passed the probe cycle ends its clients, who subscribe again on the other provider's url.
func TestProbeCycle_EndsTheClientsOfAWebSocketURLWhoseHTTPSSiblingLeftRotation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	f := newReconcileFixture(t, ctx)

	node := func(subscriptionID string) *mockSubscriptionServer {
		srv := newMockSubscriptionServer()
		srv.messageInterval = 20 * time.Millisecond
		srv.subscriptionID = subscriptionID
		t.Cleanup(srv.Close)
		return srv
	}
	first, second := node("0x"+strings.Repeat("a", 32)), node("0x"+strings.Repeat("b", 32))
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "ETH1", "jsonrpc",
		[]*common.NodeUrl{{Url: first.URL()}, {Url: second.URL()}}, nil, nil, nil)
	t.Cleanup(manager.Close)
	manager.SetURLLendRank(f.csm.URLLendRank)
	f.server.wsSubscriptionManager = manager

	endpoint := func(url string) *routersession.Endpoint {
		conn, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: url}, 5, "jsonrpc")
		require.NoError(t, err)
		return &routersession.Endpoint{NetworkAddress: url, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{conn}}
	}
	// Closed ports: an http connection is built without dialing, and nothing here relays.
	firstHTTPS := endpoint("http://127.0.0.1:1")
	require.NoError(t, f.csm.UpdateAllProviders(f.epoch, map[uint64]*routersession.ConsumerSessionsWithProvider{
		0: routersession.NewConsumerSessionWithProvider("provider-a",
			[]*routersession.Endpoint{firstHTTPS, endpoint(first.URL())}, 999999, f.epoch, int64(1)),
		1: routersession.NewConsumerSessionWithProvider("provider-b",
			[]*routersession.Endpoint{endpoint("http://127.0.0.1:2"), endpoint(second.URL())}, 999999, f.epoch, int64(1)),
	}, nil))

	h := &releaseHarness{t: t, srv: first, manager: manager}
	sub := h.subscribe("ws-1")
	t.Cleanup(sub.disconnect)
	require.Equal(t, first.URL(), (&displacementHarness{releaseHarness: h}).urlOfSubscriptionFor(sub.clientKey))
	f.server.runProbeCycle(nil, probeCfg())
	requirePush(t, sub.replies, "the client, its url in rotation")

	for i := 0; i < 1000 && firstHTTPS.IsEnabled(); i++ {
		firstHTTPS.MarkUnhealthy(routersession.EndpointDisableNodeError)
	}
	require.False(t, firstHTTPS.IsEnabled(), "the https url is switched off after repeated node errors")
	require.Equal(t, 2, f.csm.URLLendRank(first.URL()), "the ws url takes its https sibling's rank")
	require.Zero(t, f.csm.URLLendRank(second.URL()))

	grace := f.monitor.StallGrace()
	require.Zero(t, manager.EndSubscriptionsOutOfRotation(time.Now().Add(-grace-time.Second), grace),
		"first seen out of rotation a grace ago")
	f.server.runProbeCycle(nil, probeCfg())
	require.True(t, channelClosed(sub.replies, 5*time.Second), "the probe cycle did not end the client")
	require.ErrorIs(t, manager.SubscriptionEndError("dapp", "10.0.0.1", sub.uid), chainlib.ErrSubscriptionUpstreamLeftRotation)

	again := h.subscribe("ws-1-again")
	t.Cleanup(again.disconnect)
	require.Equal(t, second.URL(), (&displacementHarness{releaseHarness: h}).urlOfSubscriptionFor(again.clientKey),
		"subscribed again on the other provider's url")
	requirePush(t, again.replies, "the client subscribed again")
}

// --- gRPC --------------------------------------------------------------------

// TestGRPCLeftRotation_StreamsEndWithUnavailableAfterTheGrace is the gRPC half of the headline: two
// clients share a stream on the first node when the router takes it out of rotation. They keep the
// node's messages through the grace; once it has passed both are ended with UNAVAILABLE and the
// reason, the node's stream is closed, and a client subscribing again gets a stream on the node in
// rotation.
func TestGRPCLeftRotation_StreamsEndWithUnavailableAfterTheGrace(t *testing.T) {
	const grace = leftRotationTestGrace
	firstNode, secondNode := startFakeStreamingUpstream(t), startFakeStreamingUpstream(t)
	manager, endpoints := newGRPCManagerAgainstUpstreams(t, firstNode.addr, secondNode.addr)
	defer manager.Stop()
	var ranks atomic.Pointer[map[string]int]
	ranks.Store(&map[string]int{})
	manager.SetURLLendRank(func(url string) int { return (*ranks.Load())[url] })

	ctx := context.Background()
	message := newGrpcSubscriptionMessage(t)
	_, firstReplies, err := manager.StartSubscription(ctx, message, "dapp", "1.1.1.1", "stream-1", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, firstNode)
	_, secondReplies, err := manager.StartSubscription(ctx, message, "dapp", "2.2.2.2", "stream-2", nil)
	require.NoError(t, err)
	require.Equal(t, endpoints[0].Url, grpcEndpointOfClient(manager, manager.ClientKey("dapp", "2.2.2.2", "stream-2")),
		"the second client shares the first's stream")

	ranks.Store(&map[string]int{endpoints[0].Url: 2})
	t0 := time.Now()
	require.Zero(t, manager.EndSubscriptionsOutOfRotation(t0, grace))
	require.Zero(t, manager.EndSubscriptionsOutOfRotation(t0.Add(grace-time.Second), grace))
	firstNode.messages <- marshalStreamPayload(t, "within-the-grace")
	require.Equal(t, "within-the-grace", awaitStreamPayload(t, firstReplies))
	require.Equal(t, "within-the-grace", awaitStreamPayload(t, secondReplies))

	require.Equal(t, 1, manager.EndSubscriptionsOutOfRotation(t0.Add(grace), grace))
	awaitClosed(t, firstReplies, 5*time.Second)
	awaitClosed(t, secondReplies, 5*time.Second)
	for _, client := range [][2]string{{"1.1.1.1", "stream-1"}, {"2.2.2.2", "stream-2"}} {
		endErr := manager.SubscriptionEndError(manager.ClientKey("dapp", client[0], client[1]))
		require.Equal(t, codes.Unavailable, status.Code(endErr), "got %v", endErr)
		require.Equal(t, chainlib.ErrSubscriptionUpstreamLeftRotation.Error(), status.Convert(endErr).Message())
	}
	select {
	case <-firstNode.streamEnded:
	case <-time.After(5 * time.Second):
		t.Fatal("the node out of rotation kept its stream")
	}
	require.Eventually(t, func() bool { return manager.GetActiveSubscriptionCount() == 0 }, 5*time.Second, 10*time.Millisecond)

	_, againReplies, err := manager.StartSubscription(ctx, message, "dapp", "1.1.1.1", "stream-1-again", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, secondNode)
	require.Equal(t, endpoints[1].Url, grpcEndpointOfClient(manager, manager.ClientKey("dapp", "1.1.1.1", "stream-1-again")),
		"subscribed again on the node in rotation")
	secondNode.messages <- marshalStreamPayload(t, "from-the-url-in-rotation")
	require.Equal(t, "from-the-url-in-rotation", awaitStreamPayload(t, againReplies))
	select {
	case <-firstNode.streamsOpen:
		t.Fatal("the node out of rotation was asked for a stream again")
	case <-time.After(300 * time.Millisecond):
	}
}

// newGRPCManagerWithAnIdleSecondURL is newManagerAgainstUpstream with a second url in the primary
// tier that nothing dials (a closed port): the url in rotation a stream whose url left rotation
// could be placed on. Only the node's pool exists, which dialRestoreListener requires.
func newGRPCManagerWithAnIdleSecondURL(t *testing.T, addr string) (manager *DirectGRPCSubscriptionManager, nodeURL, idleURL string) {
	t.Helper()
	node := &common.NodeUrl{Url: "grpc://" + addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true}}
	idle := &common.NodeUrl{Url: "grpc://" + closedPortAddr(t), GrpcConfig: common.GrpcConfig{AllowInsecure: true}}
	manager = NewDirectGRPCSubscriptionManager(nil, "SUI", spectypes.APIInterfaceGrpc,
		[]*common.NodeUrl{node, idle}, nil, nil, nil)
	pool, err := manager.getOrCreatePool(node)
	require.NoError(t, err)
	conn, err := pool.take(context.Background(), false)
	require.NoError(t, err)
	conn.descriptors.cache.Store("grpc.reflection.v1.ServerReflection.ServerReflectionInfo", streamingMethodDescriptor(t))
	return manager, node.Url, idle.Url
}

// TestGRPCLeftRotation_TheClientsStreamEndsWithUnavailable is the gRPC end through the real
// listener: the client's stream ends with UNAVAILABLE and the reason, as for a stream the router
// gave up, and its subscription_end names left_rotation.
func TestGRPCLeftRotation_TheClientsStreamEndsWithUnavailable(t *testing.T) {
	const grace = leftRotationTestGrace
	read := captureSubscriptionEnds(t)
	upstream := startFakeStreamingUpstream(t)
	manager, nodeURL, idleURL := newGRPCManagerWithAnIdleSecondURL(t, upstream.addr)
	t.Cleanup(manager.Stop)
	manager.SetEndpointNames(map[string]string{nodeURL: "node-g"})
	var ranks atomic.Pointer[map[string]int]
	ranks.Store(&map[string]int{idleURL: 2}) // the subscribe goes to the node
	manager.SetURLLendRank(func(url string) int { return (*ranks.Load())[url] })
	h := &grpcSubscriptionEndHarness{manager: manager, conn: dialRestoreListener(t, manager), read: read}

	stream, _ := h.subscribe(t, "host-param-1")
	requireUpstreamStreamOpened(t, upstream)
	h.attached(t, 1)

	ranks.Store(&map[string]int{nodeURL: 2})
	t0 := time.Now()
	require.Zero(t, manager.EndSubscriptionsOutOfRotation(t0, grace))
	require.Equal(t, 1, manager.EndSubscriptionsOutOfRotation(t0.Add(grace), grace))

	endErr := streamEndsWith(t, stream)
	require.Equal(t, codes.Unavailable, status.Code(endErr), "got %v", endErr)
	require.Equal(t, chainlib.ErrSubscriptionUpstreamLeftRotation.Error(), status.Convert(endErr).Message())
	event := subscriptionEnds(t, read, 1)[0]
	require.Equal(t, "left_rotation", event["end_reason"])
	requireGRPCEvent(t, event, upstream.addr, "host-param-1")
}

// TestGRPCLeftRotation_TheClientsStatusAndEventNameOneEnd: the cycle records why it ends a stream
// only once it has won the stream's cleanup, and only when no other path recorded an end first. The
// node has ended the stream with OK and its listener has recorded upstream_ended, but not yet run its
// cleanup, when the probe cycle ends the stream for its url having left rotation. The cycle releases
// the stream, but the end is the node's: the client's stream ends with OK and its subscription_end
// names upstream_ended, never the cycle's UNAVAILABLE beside the node's event, and the cycle counts
// nothing, neither in what it returns nor against the url's wait. Once another path has won the
// cleanup, the cycle records nothing on the stream.
func TestGRPCLeftRotation_TheClientsStatusAndEventNameOneEnd(t *testing.T) {
	t.Run("an end recorded first is the end, whoever releases the stream", func(t *testing.T) {
		const grace = leftRotationTestGrace
		read := captureSubscriptionEnds(t)
		upstream := startFakeStreamingUpstream(t)
		manager, nodeURL, idleURL := newGRPCManagerWithAnIdleSecondURL(t, upstream.addr)
		t.Cleanup(manager.Stop)
		var ranks atomic.Pointer[map[string]int]
		ranks.Store(&map[string]int{idleURL: 2}) // the subscribe goes to the node
		manager.SetURLLendRank(func(url string) int { return (*ranks.Load())[url] })
		h := &grpcSubscriptionEndHarness{manager: manager, conn: dialRestoreListener(t, manager), read: read}

		stream, _ := h.subscribe(t, "host-param-1")
		requireUpstreamStreamOpened(t, upstream)
		h.attached(t, 1)

		ranks.Store(&map[string]int{nodeURL: 2})
		t0 := time.Now()
		require.Zero(t, manager.EndSubscriptionsOutOfRotation(t0, grace))
		manager.lock.RLock()
		require.Len(t, manager.activeSubscriptions, 1)
		for _, sub := range manager.activeSubscriptions {
			sub.endsFor(subscriptionEndUpstreamEnded) // the listener's record, its cleanup still to come
		}
		manager.lock.RUnlock()
		require.Zero(t, manager.EndSubscriptionsOutOfRotation(t0.Add(grace), grace), "the node's end, not the cycle's")
		manager.leftRotationLock.Lock()
		clock := manager.leftRotation[nodeURL]
		manager.leftRotationLock.Unlock()
		require.Zero(t, clock.ends, "an end the cycle did not make is not counted against the url's wait")
		require.True(t, clock.since.Equal(t0), "nor restarts it")

		require.ErrorIs(t, streamEndsWith(t, stream), io.EOF, "the client's stream ends with the node's OK")
		require.Equal(t, "upstream_ended", subscriptionEnds(t, read, 1)[0]["end_reason"])
		require.Eventually(t, func() bool { return manager.GetActiveSubscriptionCount() == 0 }, 5*time.Second, 10*time.Millisecond,
			"the cycle released the stream all the same")
	})

	t.Run("after another path's cleanup the cycle records nothing", func(t *testing.T) {
		sub := &grpcActiveSubscription{}
		sub.cleanedUp.Store(true) // the last client left: the stream closes with OK and no reason
		manager := &DirectGRPCSubscriptionManager{}
		require.False(t, manager.endSubscriptionFor("params", sub, errSubscriptionLeftRotation, subscriptionEndLeftRotation))
		require.NoError(t, sub.endError())
		require.Equal(t, subscriptionEndSubscriptionClosed, sub.clientsEndReason())
	})
}

// TestGRPCLeftRotation_AClientBackOnTheUrlWaitsTwiceAsLong is the gRPC half: the url in rotation
// cannot be dialled, so a client whose stream was ended off the url out of rotation subscribes again
// on that same url. It is not ended at the next probe cycle, but once twice the grace has passed.
func TestGRPCLeftRotation_AClientBackOnTheUrlWaitsTwiceAsLong(t *testing.T) {
	const grace = leftRotationTestGrace
	read := captureSubscriptionEnds(t)
	upstream := startFakeStreamingUpstream(t)
	manager, nodeURL, idleURL := newGRPCManagerWithAnIdleSecondURL(t, upstream.addr)
	t.Cleanup(manager.Stop)
	var ranks atomic.Pointer[map[string]int]
	ranks.Store(&map[string]int{idleURL: 2}) // the first subscribe goes to the node
	manager.SetURLLendRank(func(url string) int { return (*ranks.Load())[url] })
	h := &grpcSubscriptionEndHarness{manager: manager, conn: dialRestoreListener(t, manager), read: read}

	stream, _ := h.subscribe(t, "host-param-1")
	requireUpstreamStreamOpened(t, upstream)
	h.attached(t, 1)

	ranks.Store(&map[string]int{nodeURL: 2})
	t0 := time.Now()
	require.Zero(t, manager.EndSubscriptionsOutOfRotation(t0, grace))
	require.Equal(t, 1, manager.EndSubscriptionsOutOfRotation(t0.Add(grace), grace))
	require.Equal(t, codes.Unavailable, status.Code(streamEndsWith(t, stream)))

	again, _ := h.subscribe(t, "host-param-1")
	requireUpstreamStreamOpened(t, upstream) // the url in rotation could not be dialled: back on the node
	h.attached(t, 1)
	endedAt := t0.Add(grace)
	require.Zero(t, manager.EndSubscriptionsOutOfRotation(endedAt.Add(5*time.Second), grace), "not at the next probe cycle")
	require.Zero(t, manager.EndSubscriptionsOutOfRotation(endedAt.Add(2*grace-time.Second), grace))
	require.Equal(t, 1, manager.EndSubscriptionsOutOfRotation(endedAt.Add(2*grace), grace))
	require.Equal(t, codes.Unavailable, status.Code(streamEndsWith(t, again)))
}

// TestGRPCLeftRotation_AStallThatClearsWithinTheGraceEndsNobody is the gRPC half: the node
// head-stalls and comes back within the grace, and its clients keep their stream.
func TestGRPCLeftRotation_AStallThatClearsWithinTheGraceEndsNobody(t *testing.T) {
	const grace = leftRotationTestGrace
	firstNode, secondNode := startFakeStreamingUpstream(t), startFakeStreamingUpstream(t)
	manager, endpoints := newGRPCManagerAgainstUpstreams(t, firstNode.addr, secondNode.addr)
	defer manager.Stop()
	var ranks atomic.Pointer[map[string]int]
	ranks.Store(&map[string]int{})
	manager.SetURLLendRank(func(url string) int { return (*ranks.Load())[url] })

	_, replies, err := manager.StartSubscription(context.Background(), newGrpcSubscriptionMessage(t), "dapp", "1.1.1.1", "stream-1", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, firstNode)

	ranks.Store(&map[string]int{endpoints[0].Url: 1}) // head-stalled
	t0 := time.Now()
	require.Zero(t, manager.EndSubscriptionsOutOfRotation(t0, grace))
	require.Zero(t, manager.EndSubscriptionsOutOfRotation(t0.Add(grace/2), grace))
	ranks.Store(&map[string]int{}) // its head moves again
	require.Zero(t, manager.EndSubscriptionsOutOfRotation(t0.Add(grace), grace))
	require.Zero(t, manager.EndSubscriptionsOutOfRotation(t0.Add(3*grace), grace))

	firstNode.messages <- marshalStreamPayload(t, "after-the-stall")
	require.Equal(t, "after-the-stall", awaitStreamPayload(t, replies))
	require.NoError(t, manager.SubscriptionEndError(manager.ClientKey("dapp", "1.1.1.1", "stream-1")))
	require.Equal(t, endpoints[0].Url, grpcEndpointOfClient(manager, manager.ClientKey("dapp", "1.1.1.1", "stream-1")))
	select {
	case <-secondNode.streamsOpen:
		t.Fatal("the node in rotation was asked for a stream")
	case <-time.After(300 * time.Millisecond):
	}
}

// --- probe cycle -------------------------------------------------------------

// recordingOutOfRotationEnder is a WebSocket manager that records what the probe cycle hands it.
type recordingOutOfRotationEnder struct {
	*NoOpWSSubscriptionManager
	nows   []time.Time
	graces []time.Duration
}

func (r *recordingOutOfRotationEnder) EndSubscriptionsOutOfRotation(now time.Time, grace time.Duration) int {
	r.nows = append(r.nows, now)
	r.graces = append(r.graces, grace)
	return 0
}

// TestEndSubscriptionsOutOfRotation_HandsTheManagersTheHeadStallGrace: the probe cycle's grace is
// the head-stall detector's, read off the listener's endpoint monitor (6 block times, at least
// 30 s), and with no monitor nothing is ended.
func TestEndSubscriptionsOutOfRotation_HandsTheManagersTheHeadStallGrace(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	ender := &recordingOutOfRotationEnder{NoOpWSSubscriptionManager: NewNoOpWSSubscriptionManager("ETH1", "jsonrpc")}
	rpcss := &RPCSmartRouterServer{wsSubscriptionManager: ender}
	rpcss.endSubscriptionsOutOfRotation(time.Now())
	require.Empty(t, ender.graces, "no endpoint monitor, no grace, nothing ended")

	parser := newRealChainParserForHarvest(t, "ETH1")
	for _, chain := range []struct {
		blockTime time.Duration
		grace     time.Duration
	}{
		{blockTime: 12 * time.Second, grace: 72 * time.Second},
		{blockTime: 400 * time.Millisecond, grace: 30 * time.Second},
	} {
		ctx, cancel := context.WithCancel(context.Background())
		monitor := endpointstate.NewEndpointMonitor(ctx, endpointstate.EndpointChainTrackerConfig{
			ChainParser:      parser,
			ChainID:          "ETH1",
			ApiInterface:     "jsonrpc",
			AverageBlockTime: chain.blockTime,
			BlocksToSave:     1,
		})
		rpcss.endpointChainTrackerManager = monitor
		ender.nows, ender.graces = nil, nil
		now := time.Unix(1_800_000_000, 0)
		rpcss.endSubscriptionsOutOfRotation(now)
		monitor.Stop()
		cancel()

		require.Equal(t, []time.Duration{chain.grace}, ender.graces, "block time %s", chain.blockTime)
		require.Equal(t, monitor.StallGrace(), ender.graces[0])
		require.Equal(t, []time.Time{now}, ender.nows)
	}
}
