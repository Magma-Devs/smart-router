package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/require"
)

// A node that answers a subscribe with a JSON-RPC error refused it. That is the node's answer, not
// evidence that the endpoint is broken, so the optimizer gets a failure only when the registry
// reads the refusal as the endpoint's fault, and a refusal it reads as a rate limit holds the
// endpoint off instead. A node that serves as many subscribing clients as it allows is held off
// for subscriptions alone. A subscribe that never reached the node books nothing and holds nothing
// off. A subscribe that got no answer at all is scored as before.

func refusedSubscribe(code int, message string) error {
	return fmt.Errorf("upstream rejected subscribe: %w", &rpcclient.JsonError{Code: code, Message: message})
}

// cometBFTRefusal is a CometBFT node's refusal of a subscribe: -32603 "Internal error", with the
// reason in data.
func cometBFTRefusal(reason string) error {
	return fmt.Errorf("upstream rejected subscribe: %w", &rpcclient.JsonError{Code: -32603, Message: "Internal error", Data: reason})
}

func TestWSNoteSubscribeFailure_ANodesRefusalIsReadByTheRegistry(t *testing.T) {
	const url = "wss://node.example/ws"
	for _, tc := range []struct {
		name    string
		chainID string // ETH1 when empty
		err     error
		scored  bool
		heldOff bool // in the shared registry, which the url's relays and chain tracker read
		// heldOffForSubscriptions is in the manager's own registry, which only its selection reads.
		heldOffForSubscriptions bool
	}{
		{name: "method not found", err: refusedSubscribe(-32601, "the method eth_subscribe does not exist/is not available")},
		{name: "invalid params", err: refusedSubscribe(-32602, "invalid params")},
		{name: "a node without subscriptions", err: refusedSubscribe(-32601, "notifications not supported")},
		// A rate limit is read by a provider's own code and sentence (MAG-5487); a vendor's wording alone
		// decides nothing (MAG-5248).
		{name: "a rate limit", err: refusedSubscribe(-32090, "Too many requests"), heldOff: true},
		{name: "a vendor's rate-limit wording alone", err: refusedSubscribe(-32000, "rate limit exceeded")},
		{name: "the node's own internal error", err: refusedSubscribe(-32603, "Internal error"), scored: true},
		// The data of a CometBFT -32603 names the cause, and decides the verdict: read alone, the
		// message is the node's internal error.
		{name: "an internal error whose data names a block the node does not have yet", chainID: "TENDERMINT", err: cometBFTRefusal("height 50 must be less than or equal to the current blockchain height 40")},
		// CometBFT's refusals of a subscribe. The connection holds as many subscriptions
		// as the node allows one client, which the router's pooling reaches, or holds this one
		// already: neither scored nor held off. The node serves as many subscribing clients as it
		// allows: held off for subscriptions alone, and not scored.
		{name: "CometBFT: the connection holds as many subscriptions as a client may", chainID: "TENDERMINT", err: cometBFTRefusal("max_subscriptions_per_client 5 reached")},
		{name: "CometBFT: the connection already holds this subscription", chainID: "TENDERMINT", err: cometBFTRefusal("already subscribed")},
		{name: "CometBFT: the node serves as many subscribing clients as it may", chainID: "TENDERMINT", err: cometBFTRefusal("max_subscription_clients 100 reached"), heldOffForSubscriptions: true},
		{name: "CometBFT: the same refusal on an IBC chain", chainID: "IBC", err: cometBFTRefusal("max_subscriptions_per_client 5 reached")},
		// The chain's family decides: an XRP Ledger node's names mean nothing to another chain's rows.
		{name: "an XRP Ledger node too busy", chainID: "XRP", err: refusedSubscribe(0, "tooBusy: The server is too busy to help you now."), heldOff: true},
		{name: "an XRP Ledger node's own internal error", chainID: "XRP", err: refusedSubscribe(0, "internal: Internal error."), scored: true},
		{name: "an XRP Ledger subscribe the router could not build", chainID: "XRP", err: fmt.Errorf("failed to create upstream subscription: %w", errSubscribeNotSent)},
		{name: "a subscribe rpcclient could not build", err: fmt.Errorf("upstream subscribe failed: %w", fmt.Errorf("built nothing: %w", rpcclient.ErrRequestNotSent))},
		// The router refused the slot itself, so the node is not scored, and nothing is held off:
		// selection leaves the url out while its pool stays full (refusesSubscription).
		{name: "every connection of the url taken", chainID: "XRP", err: fmt.Errorf("failed to get WebSocket connection: %w", ErrNoFreeUpstreamConnection)},
		// The same for an account subscription refused the url's last free connection, which is
		// left to subscriptions to streams (connectionsLeftFree): the url is not at fault.
		{name: "the url's last connection kept for streams", chainID: "XRP", err: fmt.Errorf("failed to get WebSocket connection: %w", ErrUpstreamConnectionsKeptFree)},
		{name: "no answer: the connection failed", err: errors.New("connection refused"), scored: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := withFreshRelayHoldoff(t)
			opt := &recordingOptimizer{}
			chainID := tc.chainID
			if chainID == "" {
				chainID = "ETH1"
			}
			apiInterface := "jsonrpc"
			if common.GetChainFamilyOrDefault(chainID) == common.ChainFamilyCosmosSDK {
				apiInterface = "tendermintrpc"
			}
			dwsm := &DirectWSSubscriptionManager{chainID: chainID, apiInterface: apiInterface, subscriptionEndpoints: subscriptionEndpoints{optimizer: opt}}

			dwsm.noteSubscribeFailure(url, tc.err, sentForClient)

			if tc.scored {
				require.Equal(t, []string{url}, opt.failures)
			} else {
				require.Empty(t, opt.failures, "a node's refusal is its answer, not a failure of the endpoint")
			}
			require.Equal(t, tc.heldOff, reg.HeldOff(url, url), "held off in the shared registry")
			require.Equal(t, tc.heldOffForSubscriptions, dwsm.subscriptionHoldoffs().HeldOff(url, url), "held off for subscriptions alone")
		})
	}
}

// End to end, through StartSubscription and the real upstream connection: a node that refuses the
// subscribe is not scored; a node that cannot be reached is.
func TestWSSubscribe_ANodesRefusalIsNotScored(t *testing.T) {
	subscribe := func(t *testing.T, srv *mockSubscriptionServer, opt *recordingOptimizer) {
		t.Helper()
		manager := NewDirectWSSubscriptionManager(
			getTestMetricsManager(), "jsonrpc", "ETH1", "jsonrpc",
			[]*common.NodeUrl{{Url: srv.URL()}}, nil, opt, nil,
		)
		t.Cleanup(manager.Close)
		body, err := json.Marshal(map[string]interface{}{
			"jsonrpc": "2.0", "method": "eth_subscribe", "params": []interface{}{"newHeads"}, "id": 1,
		})
		require.NoError(t, err)
		msg := &mockWSProtocolMessageWithRawData{
			mockWSProtocolMessage: mockWSProtocolMessage{method: "eth_subscribe", params: []interface{}{"newHeads"}},
			rawData:               body,
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		t.Cleanup(cancel)
		_, _, err = manager.StartSubscription(ctx, msg, "dapp", "10.0.0.1", "ws-1", nil)
		require.Error(t, err)
	}

	for _, refusal := range []map[string]interface{}{
		{"code": -32601, "message": "the method eth_subscribe does not exist/is not available"},
		{"code": -32602, "message": "invalid params"},
	} {
		t.Run(fmt.Sprintf("the node refuses with %v", refusal["code"]), func(t *testing.T) {
			withFreshRelayHoldoff(t)
			srv := newMockSubscriptionServer()
			srv.messageInterval = time.Hour
			t.Cleanup(srv.Close)
			srv.rejectSubscribes.Store(true)
			srv.rejectWith.Store(&refusal)
			opt := &recordingOptimizer{}

			subscribe(t, srv, opt)

			opt.mu.Lock()
			defer opt.mu.Unlock()
			require.Empty(t, opt.failures, "the node answered the subscribe; the endpoint is not at fault")
		})
	}

	t.Run("control: the node cannot be reached", func(t *testing.T) {
		withFreshRelayHoldoff(t)
		srv := newMockSubscriptionServer()
		t.Cleanup(srv.Close)
		srv.setRefusing(true)
		opt := &recordingOptimizer{}

		subscribe(t, srv, opt)

		opt.mu.Lock()
		defer opt.mu.Unlock()
		require.NotEmpty(t, opt.failures, "a subscribe that got no answer is still scored")
	})
}

// A client's params can fail the subscribe before anything is sent: an object without a query,
// which only a Tendermint subscribe has, or a lone value. The node was never asked, so the url is
// not scored for it.
func TestWSSubscribe_ParamsThatMakeNoRequestAreNotScored(t *testing.T) {
	for _, params := range []interface{}{
		map[string]interface{}{"newHeads": true},
		"newHeads",
	} {
		t.Run(fmt.Sprintf("%T", params), func(t *testing.T) {
			withFreshRelayHoldoff(t)
			srv := newMockSubscriptionServer()
			srv.messageInterval = time.Hour
			t.Cleanup(srv.Close)
			opt := &recordingOptimizer{}
			manager := NewDirectWSSubscriptionManager(
				getTestMetricsManager(), "jsonrpc", "ETH1", "jsonrpc",
				[]*common.NodeUrl{{Url: srv.URL()}}, nil, opt, nil,
			)
			t.Cleanup(manager.Close)
			body, err := json.Marshal(map[string]interface{}{"jsonrpc": "2.0", "method": "eth_subscribe", "params": params, "id": 1})
			require.NoError(t, err)
			msg := &mockWSProtocolMessageWithRawData{
				mockWSProtocolMessage: mockWSProtocolMessage{method: "eth_subscribe", params: params},
				rawData:               body,
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			t.Cleanup(cancel)

			_, _, err = manager.StartSubscription(ctx, msg, "dapp", "10.0.0.1", "ws-1", nil)
			require.Error(t, err)

			require.Empty(t, srv.ObservedMethods(), "nothing reached the node")
			opt.mu.Lock()
			defer opt.mu.Unlock()
			require.Empty(t, opt.failures, "the node was never asked; the endpoint is not at fault")
		})
	}
}

// A CometBFT node that serves as many subscribing clients as it allows refuses the next subscribe,
// on any connection. That says nothing of its other requests, so the url is held off for
// subscriptions alone: the next subscription goes to another url, the url is not scored, and the
// shared registry, which the url's relays and its chain tracker's poll read, holds nothing. It held
// the url off there, as a rate limit.
func TestWSSubscribe_ACometBFTNodeAtItsSubscriberLimitIsHeldOffForSubscriptionsAlone(t *testing.T) {
	registry := withFreshRelayHoldoff(t)
	full := newMockSubscriptionServer()
	full.messageInterval = time.Hour
	t.Cleanup(full.Close)
	full.rejectSubscribes.Store(true)
	refusal := map[string]interface{}{"code": -32603, "message": "Internal error", "data": "max_subscription_clients 100 reached"}
	full.rejectWith.Store(&refusal)
	other := newCometBFTWSNode(t)
	opt := &recordingOptimizer{}
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "tendermintrpc", "COSMOSHUB", "tendermintrpc",
		[]*common.NodeUrl{{Url: full.URL()}, {Url: other.url()}}, nil, opt, nil)
	t.Cleanup(manager.Close)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	_, _, err := manager.StartSubscription(ctx, tendermintSubscribe("tm.event='NewBlock'"), "dapp", "1.1.1.1", "client-a", nil)
	require.NoError(t, err, "the first url is chosen first, and refuses; the subscribe moves on to the other url")
	require.Equal(t, 1, other.subscribeCount("tm.event='NewBlock'"), "the other url took the subscription")
	require.True(t, manager.subscriptionHoldoffs().HeldOff(full.URL(), full.URL()), "held off for subscriptions")
	require.False(t, registry.HeldOff(full.URL(), full.URL()), "and nowhere the url's relays or chain tracker read")
	require.Empty(t, opt.snapshotFailures(), "the node answered; it is not scored")

	_, replies, err := manager.StartSubscription(ctx, tendermintSubscribe("tm.event='Tx'"), "dapp", "1.1.1.1", "client-b", nil)
	require.NoError(t, err)
	require.Equal(t, 1, other.subscribeCount("tm.event='Tx'"), "the next subscription went to the other url")
	other.push("tm.event='Tx'", 1)
	requirePushReceived(t, replies)

	// With every url held off for subscriptions, they all stay in selection, and a subscribe a
	// held url answers clears it.
	full.rejectSubscribes.Store(false)
	manager.subscriptionHoldoffs().RecordRateLimit(other.url(), other.url(), 0)
	_, _, err = manager.StartSubscription(ctx, tendermintSubscribe("tm.event='Vote'"), "dapp", "1.1.1.1", "client-c", nil)
	require.NoError(t, err)
	require.False(t, manager.subscriptionHoldoffs().HeldOff(full.URL(), full.URL()), "the url answered a subscribe")
}

// A Tendermint subscribe may name its query by position, as a CometBFT node allows. Asked that way,
// the node's answer named no subscription the router could read, and every such subscribe, though
// the node took it, was scored against the url. The router asks the node by name, and the two forms
// are one subscription.
func TestWSSubscribe_ATendermintQueryNamedByPositionIsServed(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newCometBFTWSNode(t)
	opt := &recordingOptimizer{}
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "tendermintrpc", "COSMOSHUB", "tendermintrpc",
		[]*common.NodeUrl{{Url: node.url()}}, nil, opt, nil)
	t.Cleanup(manager.Close)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	const query = "tm.event='NewBlock'"

	positional := &mockWSProtocolMessage{method: "subscribe", params: []interface{}{query}}
	_, replies, err := manager.StartSubscription(ctx, positional, "dapp", "1.1.1.1", "client-a", nil)
	require.NoError(t, err)
	require.Equal(t, 1, node.subscribeCount(query), "the node was asked for the query by name")
	node.push(query, 1)
	requirePushReceived(t, replies)

	_, joined, err := manager.StartSubscription(ctx, tendermintSubscribe(query), "dapp", "1.1.1.2", "client-b", nil)
	require.NoError(t, err)
	require.Equal(t, 1, node.subscribeCount(query), "the named form joined the positional one")
	node.push(query, 2)
	requirePushReceived(t, joined)
	require.Empty(t, opt.snapshotFailures(), "nothing is scored against the url")

	unsubscribe := &mockWSProtocolMessage{method: "unsubscribe", params: []interface{}{query}}
	_, err = manager.Unsubscribe(ctx, unsubscribe, "dapp", "1.1.1.1", "client-a", nil)
	require.NoError(t, err, "unsubscribed by position too")
}

// A url in rotation held off for subscriptions still comes before a ready url out of rotation, as a
// url held off for a rate limit does: it answers the subscribe itself. It was left out for a url
// switched off after node errors.
func TestWSSubscribe_AURLHeldOffForSubscriptionsComesBeforeOneOutOfRotation(t *testing.T) {
	withFreshRelayHoldoff(t)
	held := newCometBFTWSNode(t)
	switchedOff := newCometBFTWSNode(t)
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "tendermintrpc", "COSMOSHUB", "tendermintrpc",
		[]*common.NodeUrl{{Url: held.url()}, {Url: switchedOff.url()}}, nil, &recordingOptimizer{}, nil)
	t.Cleanup(manager.Close)
	manager.SetURLLendRank(func(url string) int {
		if url == switchedOff.url() {
			return inRotationRank + 2
		}
		return inRotationRank
	})
	manager.subscriptionHoldoffs().RecordRateLimit(held.url(), held.url(), 0)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	_, _, err := manager.StartSubscription(ctx, tendermintSubscribe("tm.event='NewBlock'"), "dapp", "1.1.1.1", "client-a", nil)
	require.NoError(t, err)
	require.Equal(t, 1, held.subscribeCount("tm.event='NewBlock'"), "the url in rotation answered")
	require.Zero(t, switchedOff.subscribeCount("tm.event='NewBlock'"))
}

// A node that answered the subscribe spent the walk's retry, though its answer is that it is at its
// subscriber limit and the router then holds it off for subscriptions, so it would refuse the next
// one too (MAG-4730). The node was asked. Only a url whose own pool had no room, refused before any
// contact with the node, is passed without spending one (reserveRefusedForRoom). At a retry limit
// of 0 the subscribe fails, and the other url gets nothing.
func TestWSSubscribe_ANodeAtItsSubscriberLimitSpendsTheRetry(t *testing.T) {
	withFreshRelayHoldoff(t)
	full := newMockSubscriptionServer()
	full.messageInterval = time.Hour
	t.Cleanup(full.Close)
	full.rejectSubscribes.Store(true)
	refusal := map[string]interface{}{"code": -32603, "message": "Internal error", "data": "max_subscription_clients 100 reached"}
	full.rejectWith.Store(&refusal)
	other := newCometBFTWSNode(t)
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "tendermintrpc", "COSMOSHUB", "tendermintrpc",
		[]*common.NodeUrl{{Url: full.URL()}, {Url: other.url()}}, nil, &recordingOptimizer{}, nil)
	t.Cleanup(manager.Close)
	manager.relayRetryLimit = func() int { return 0 }
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	_, _, err := manager.StartSubscription(ctx, tendermintSubscribe("tm.event='NewBlock'"), "dapp", "1.1.1.1", "client-a", nil)
	require.Error(t, err, "the node answered, which spent the one attempt")
	require.True(t, manager.subscriptionHoldoffs().HeldOff(full.URL(), full.URL()), "premise: the url is held off for subscriptions, so it would refuse one now")
	require.Zero(t, other.subscribeCount("tm.event='NewBlock'"), "the other url got nothing")
}
