package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
)

// MAG-6836: a WebSocket replacement the node refused holds its url off for what the node's answer
// speaks for, as a gRPC one does (refusedFeeds, MAG-6835): one feed, or every feed of a method. Any
// other failure holds it off for every feed, as before.

// The feeds of wsTwoFeedHarness, by the kind eth_subscribe names in its params.
const (
	wsRefusedFeed = "newPendingTransactions"
	wsServedFeed  = "newHeads"
)

// wsTwoFeedHarness is two feeds of eth_subscribe, wsRefusedFeed and wsServedFeed, each live on a node
// out of rotation (first). The one node in rotation (second) serves the second feed, and answers a
// subscribe to the first with an error of the test's choice.
type wsTwoFeedHarness struct {
	*displacementHarness
	clock *movableClock
}

func newWSTwoFeedHarness(t *testing.T, refusal *rpcclient.JsonError) *wsTwoFeedHarness {
	t.Helper()
	h := &wsTwoFeedHarness{displacementHarness: newDisplacementHarness(t)}
	h.clock = withReplacementClock(&h.manager.subscriptionEndpoints)
	if refusal != nil {
		h.second.refuse(func(_ string, params any) *rpcclient.JsonError {
			if firstParamOf(params) == wsRefusedFeed {
				return refusal
			}
			return nil
		})
	}
	for _, feed := range []string{wsRefusedFeed, wsServedFeed} {
		require.Equal(t, h.first.URL(), h.join(feed, "first-"+feed), "premise: each feed is live on the first node")
	}
	h.takeOutOfRotation(h.first)
	return h
}

// refuse sets which subscribes the node refuses, and with what (refuseFeed).
func (ms *mockSubscriptionServer) refuse(refusal func(method string, params any) *rpcclient.JsonError) {
	ms.refuseFeed.Store(&refusal)
}

// firstParamOf is the first of a request's params, when it is a string.
func firstParamOf(params any) string {
	list, _ := params.([]any)
	if len(list) == 0 {
		return ""
	}
	first, _ := list[0].(string)
	return first
}

// subscribesTo counts the subscribes to method a node was sent whose first param is feed.
func (ms *mockSubscriptionServer) subscribesTo(method, feed string) (n int) {
	ms.lock.RLock()
	defer ms.lock.RUnlock()
	for _, frame := range ms.observedFrames {
		var request struct {
			Method string `json:"method"`
			Params any    `json:"params"`
		}
		if json.Unmarshal(frame, &request) == nil && request.Method == method && firstParamOf(request.Params) == feed {
			n++
		}
	}
	return n
}

// join subscribes a new client to feed and returns the url it is served from, once no open is in flight.
func (h *wsTwoFeedHarness) join(feed, uid string) string {
	h.t.Helper()
	joined := lastChanceSubscribeTo(context.Background(), h.manager, uid, []any{feed})
	require.NoError(h.t, joined.err, uid)
	require.Eventually(h.t, func() bool { return wsNoOpenInFlight(h.manager) }, 10*time.Second, 5*time.Millisecond)
	return joined.servedFrom
}

// urlOfFirst is the url feed's first client is on, "" once its subscription ended.
func (h *wsTwoFeedHarness) urlOfFirst(feed string) string {
	return h.urlOfSubscriptionFor(h.manager.CreateWebSocketConnectionUniqueKey("dapp", "10.0.0.1", "first-"+feed))
}

// wsFeedRefusals are answers a node refuses one subscription with that say nothing of its others: the
// kind of subscription it does not offer, whose code is method-not-found's, and a request it does not
// take (common.RouterError.RequestOrDataAnswer).
var wsFeedRefusals = map[string]*rpcclient.JsonError{
	"a kind it does not offer":       {Code: -32601, Message: `no "newPendingTransactions" subscription in eth namespace`},
	"params it does not take":        {Code: -32602, Message: "unsupported subscription type"},
	"a method it does not support":   {Code: -32004, Message: "method not supported"},
	"a request it refuses as formed": {Code: -32600, Message: "Unsupported subscription type: newPendingTransactions"},
}

// TestWSJoin_AFeedTheUrlInRotationRefusesHoldsNoOtherFeedBack: a node that refused one feed may serve
// the others, so another feed's replacement still opens there at once, and only the refused feed waits
// for its hold-off. Held off for every feed, the url took no replacement for as long as the refused
// feed's clients kept arriving, and newHeads stayed on the url out of rotation.
func TestWSJoin_AFeedTheUrlInRotationRefusesHoldsNoOtherFeedBack(t *testing.T) {
	for name, refusal := range wsFeedRefusals {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newWSTwoFeedHarness(t, refusal)
			attempts := func() int { return h.second.subscribesTo("eth_subscribe", wsRefusedFeed) }
			require.Equal(t, h.first.URL(), h.join(wsRefusedFeed, "refused-1"))
			require.Equal(t, 1, attempts(), "premise: the node in rotation refused the feed's replacement")

			require.Equal(t, h.first.URL(), h.join(wsServedFeed, "served-1"), "served at once by its live subscription")
			require.Equal(t, h.second.URL(), h.join(wsServedFeed, "served-2"), "its replacement is open on the node in rotation")

			// The node's answer to the served feed clears nothing of what it said about the refused one.
			require.Equal(t, h.first.URL(), h.join(wsRefusedFeed, "refused-2"))
			require.Equal(t, 1, attempts(), "the refused feed's replacement waits for the hold-off")
			h.clock.advance(pastHoldoff(1))
			h.join(wsRefusedFeed, "refused-3")
			require.Equal(t, 2, attempts(), "and tries again once it ended")
		})
	}
}

// TestWSLeftRotation_OnlyTheFeedTheUrlInRotationRefusesStays is the same rule for the clients already on
// the url out of rotation (MAG-5868): the served feed's are ended after the grace, for them to subscribe
// again on the node in rotation, and the refused feed's stay where they are served.
func TestWSLeftRotation_OnlyTheFeedTheUrlInRotationRefusesStays(t *testing.T) {
	for name, refusal := range wsFeedRefusals {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newWSTwoFeedHarness(t, refusal)
			h.join(wsRefusedFeed, "refused-1")
			require.Equal(t, 1, h.second.subscribesTo("eth_subscribe", wsRefusedFeed), "premise: the node in rotation refused the feed's replacement")

			const grace = holdoff.InitialHoldoff / 2 // it ends within the refused feed's hold-off
			require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(h.clock.Now(), grace))
			h.clock.advance(grace)
			require.Equal(t, 1, h.manager.EndSubscriptionsOutOfRotation(h.clock.Now(), grace))
			require.Empty(t, h.urlOfFirst(wsServedFeed), "the node in rotation can take the served feed's clients")
			require.Equal(t, h.first.URL(), h.urlOfFirst(wsRefusedFeed), "and not the refused feed's")
			require.Equal(t, h.second.URL(), h.join(wsServedFeed, "served-again"), "the served feed's client subscribes again there")
		})
	}
}

// TestWSJoin_AUrlInRotationThatFailsOneFeedIsHeldOffForTheOthers: a node that failed, that refuses the
// router itself or cannot be reached would do the same to the next feed, and so may one whose answer the
// registry does not know. So one failed replacement holds the url off for the other feeds too: none is
// sent one, and none has its clients ended for a url that takes none of them (MAG-5868).
func TestWSJoin_AUrlInRotationThatFailsOneFeedIsHeldOffForTheOthers(t *testing.T) {
	answers := func(code int, message string) func(h *wsTwoFeedHarness) {
		return func(h *wsTwoFeedHarness) {
			h.second.refuse(func(string, any) *rpcclient.JsonError { return &rpcclient.JsonError{Code: code, Message: message} })
		}
	}
	for name, fail := range map[string]func(h *wsTwoFeedHarness){
		"it cannot be reached":              func(h *wsTwoFeedHarness) { h.second.setRefusing(true) },
		"it rejects the router's key":       func(h *wsTwoFeedHarness) { h.second.refuseUpgradesWith(http.StatusUnauthorized) },
		"it bars the router's key":          func(h *wsTwoFeedHarness) { h.second.refuseUpgradesWith(http.StatusForbidden) },
		"it limits the router's rate":       func(h *wsTwoFeedHarness) { h.second.refuseUpgradesWith(http.StatusTooManyRequests) },
		"it drops the connection":           func(h *wsTwoFeedHarness) { h.second.dropSubscribes.Store(true) },
		"its own error":                     answers(-32603, "Internal error"),
		"its own state":                     answers(-32000, "node is syncing"),
		"its limit":                         answers(-32005, "limit exceeded"),
		"an answer the registry can't read": answers(-32000, "something went wrong"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newWSTwoFeedHarness(t, nil)
			fail(h)
			require.Equal(t, h.first.URL(), h.join(wsRefusedFeed, "failed-1"))
			heads := subscriptionFeed{method: "eth_subscribe", params: "another feed's params"}
			require.True(t, h.manager.heldOffForReplacements(h.second.URL(), heads), "the url is held off for replacements of the other feeds")

			require.Equal(t, h.first.URL(), h.join(wsServedFeed, "other-1"))
			require.Zero(t, h.second.subscribesTo("eth_subscribe", wsServedFeed), "the other feed's replacement waits for the hold-off")

			const grace = holdoff.InitialHoldoff / 2 // it ends within the hold-off
			require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(h.clock.Now(), grace))
			h.clock.advance(grace)
			require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(h.clock.Now(), grace))
			require.Equal(t, h.first.URL(), h.urlOfFirst(wsServedFeed), "its clients stay on the subscription that serves them")
		})
	}
}

// TestWSJoin_AMethodTheUrlInRotationDoesNotOfferIsHeldOffWhole: on a chain that gives each kind of feed
// a method of its own, a node that does not know the method would refuse every feed of it. So the url is
// held off for those, and for no feed of another method.
func TestWSJoin_AMethodTheUrlInRotationDoesNotOfferIsHeldOffWhole(t *testing.T) {
	first, second := newSolanaMockServer(), newSolanaMockServer()
	second.firstNumericID += 1000 // no id of the first node's
	t.Cleanup(first.Close)
	t.Cleanup(second.Close)
	second.refuse(func(method string, _ any) *rpcclient.JsonError {
		if method == "programSubscribe" {
			return &rpcclient.JsonError{Code: -32601, Message: "Method not found"}
		}
		return nil
	})
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "SOLANA", "jsonrpc",
		[]*common.NodeUrl{{Url: first.URL()}, {Url: second.URL()}}, nil, nil, nil)
	t.Cleanup(manager.Close)
	h := &displacementHarness{releaseHarness: &releaseHarness{t: t, srv: first, manager: manager}, first: first, second: second}
	h.ranks.Store(&map[string]int{})
	manager.SetURLLendRank(func(url string) int { return (*h.ranks.Load())[url] })
	clock := withReplacementClock(&manager.subscriptionEndpoints)

	join := func(method, params, uid string) string {
		t.Helper()
		body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": method, "params": []any{params}, "id": 1})
		require.NoError(t, err)
		_, replies, err := manager.StartSubscription(chainlib.WithSubscriptionUpstream(context.Background()), &mockWSProtocolMessageWithRawData{
			mockWSProtocolMessage: mockWSProtocolMessage{
				method: method, params: []any{params},
				parseDirectives: subscriptionDirectives([2]string{"accountSubscribe", "accountUnsubscribe"}, [2]string{"programSubscribe", "programUnsubscribe"}),
			},
			rawData: body,
		}, "dapp", "10.0.0.1", uid, nil)
		require.NoError(t, err)
		go func() {
			for range replies {
			}
		}()
		require.Eventually(t, func() bool { return wsNoOpenInFlight(manager) }, 5*time.Second, 5*time.Millisecond)
		return h.urlOfSubscriptionFor(manager.CreateWebSocketConnectionUniqueKey("dapp", "10.0.0.1", uid))
	}
	feeds := []struct{ method, params string }{{"programSubscribe", "one"}, {"programSubscribe", "another"}, {"accountSubscribe", "one"}}
	for _, feed := range feeds {
		require.Equal(t, first.URL(), join(feed.method, feed.params, "first-"+feed.method+feed.params))
	}
	h.takeOutOfRotation(first)

	join("programSubscribe", "one", "refused-1")
	require.Equal(t, 1, second.subscribesTo("programSubscribe", "one"), "premise: the node in rotation does not know the method")
	join("programSubscribe", "another", "refused-2")
	require.Zero(t, second.subscribesTo("programSubscribe", "another"), "another feed of the method waits for the hold-off")

	const grace = holdoff.InitialHoldoff / 2 // it ends within the hold-off
	require.Zero(t, manager.EndSubscriptionsOutOfRotation(clock.Now(), grace))
	clock.advance(grace)
	require.Equal(t, 1, manager.EndSubscriptionsOutOfRotation(clock.Now(), grace), "the other method's client alone has a url to go to")
	require.Equal(t, second.URL(), join("accountSubscribe", "one", "served-again"), "a feed of another method opens there")
}

// TestRefusedSubscribeFeeds is which feeds each way a WebSocket replacement fails speaks for: the one it
// was opened for, every feed of its method, or every feed.
func TestRefusedSubscribeFeeds(t *testing.T) {
	answer := func(code int, message string) error {
		return fmt.Errorf("failed to create upstream subscription: %w", &rpcclient.JsonError{Code: code, Message: message})
	}
	for name, tt := range map[string]struct {
		chainID, method string
		err             error
		feed, everyOf   bool // the feed alone, or every feed of its method; neither is every feed
	}{
		"eth_subscribe, a kind not offered":       {chainID: "ETH1", method: "eth_subscribe", err: answer(-32601, "the method eth_subscribe does not exist/is not available"), feed: true},
		"another namespace's subscribe":           {chainID: "ETH1", method: "debug_subscribe", err: answer(-32601, "Method not found"), feed: true},
		"Filecoin's subscribe":                    {chainID: "FVM", method: "Filecoin.EthSubscribe", err: answer(-32601, "method 'Filecoin.EthSubscribe' not found"), feed: true},
		"the bare subscribe":                      {chainID: "XRP", method: "subscribe", err: answer(-32601, "Method not found"), feed: true},
		"a method of one kind, not offered":       {chainID: "SOLANA", method: "blockSubscribe", err: answer(-32601, "Method not found"), everyOf: true},
		"a Substrate method, not offered":         {chainID: "DOT", method: "chain_subscribeNewHeads", err: answer(-32601, "Method not found"), everyOf: true},
		"a method of one kind, its params":        {chainID: "SOLANA", method: "blockSubscribe", err: answer(-32602, "Invalid params"), feed: true},
		"a method the node knows and won't serve": {chainID: "ETH1", method: "eth_subscribe", err: answer(-32004, "method not supported"), feed: true},
		"a node's own error":                      {chainID: "ETH1", method: "eth_subscribe", err: answer(-32603, "Internal error")},
		"a rate limit":                            {chainID: "ETH1", method: "eth_subscribe", err: answer(-32005, "limit exceeded")},
		"access denied":                           {chainID: "ETH1", method: "eth_subscribe", err: answer(403, "Forbidden")},
		"an answer the registry does not know":    {chainID: "ETH1", method: "eth_subscribe", err: answer(-32000, "something went wrong")},
		"no answer":                               {chainID: "ETH1", method: "eth_subscribe", err: errors.New("connection refused")},
		"a subscribe that ran out of time":        {chainID: "ETH1", method: "eth_subscribe", err: context.DeadlineExceeded},
	} {
		t.Run(name, func(t *testing.T) {
			manager := &DirectWSSubscriptionManager{chainID: tt.chainID}
			feed, want := subscriptionFeed{method: tt.method, params: "the params"}, subscriptionFeed{}
			switch {
			case tt.feed:
				want = feed
			case tt.everyOf:
				want.method = feed.method
			}
			require.Equal(t, want, manager.refusedSubscribeFeeds(feed, tt.err))
		})
	}
}

// TestWSJoin_AnAnswerClearsWhatHoldsItsFeedOff: a subscribe the node answers clears what stood against
// its feed there, for every feed, for its method's and for it alone, so the feed's next failure is held
// off 30 s again. What stood against another feed alone stays.
func TestWSJoin_AnAnswerClearsWhatHoldsItsFeedOff(t *testing.T) {
	h := newWSTwoFeedHarness(t, nil)
	served := subscriptionFeed{method: "eth_subscribe", params: h.paramsKeyOf(wsServedFeed)}
	refused := subscriptionFeed{method: "eth_subscribe", params: h.paramsKeyOf(wsRefusedFeed)}
	scopes := []subscriptionFeed{{}, {method: "eth_subscribe"}, served, refused}
	for _, scope := range scopes {
		h.manager.holdOffReplacements(h.second.URL(), scope)
	}
	h.join(wsServedFeed, "held")
	require.Zero(t, h.second.subscribesTo("eth_subscribe", wsServedFeed), "premise: the url is held off")

	h.clock.advance(pastHoldoff(1))
	h.join(wsServedFeed, "joiner")
	h.awaitReplacementOn(h.second)
	for _, scope := range scopes {
		want := holdoff.InitialHoldoff
		if scope == refused {
			want *= 2
		}
		key := replacementHoldoffKey(h.second.URL(), scope)
		require.Equal(t, want, h.manager.replacementHoldoffs().RecordRateLimit(key, key, 0), "%v", scope)
	}
}

// paramsKeyOf is the params key of feed's live subscription.
func (h *wsTwoFeedHarness) paramsKeyOf(feed string) string {
	h.t.Helper()
	client := h.manager.CreateWebSocketConnectionUniqueKey("dapp", "10.0.0.1", "first-"+feed)
	h.manager.lock.RLock()
	defer h.manager.lock.RUnlock()
	for _, sub := range h.manager.activeSubscriptions {
		if _, on := sub.connectedClients[client]; on {
			return sub.paramsHash
		}
	}
	h.t.Fatalf("%s has no live subscription", feed)
	return ""
}
