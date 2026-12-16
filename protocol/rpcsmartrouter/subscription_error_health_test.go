package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// PRD §5.7 and §8.2: an error frame the node delivers on an open subscription is counted with
// source="subscription", and the url's health stays as before the count: the frame ends the
// subscription and scores no failure against the url.
func TestSubscriptionErrorFrameScoresNoFailureAgainstTheURL(t *testing.T) {
	srv := newMockSubscriptionServer()
	srv.messageInterval = time.Hour
	t.Cleanup(srv.Close)
	optimizer := &recordingOptimizer{}
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "ETH1", "jsonrpc",
		[]*common.NodeUrl{{Url: srv.URL()}}, nil, optimizer, nil)
	t.Cleanup(manager.Close)
	h := &releaseHarness{t: t, srv: srv, manager: manager}
	client := dialIngress(t, manager)
	counted := captureCountedErrors(t)

	subscribeOverSocket(t, client, 1, "newHeads")
	require.Empty(t, optimizer.snapshotFailures(), "precondition: an acknowledged subscribe scores no failure")
	srv.writeToRouter(t, func(write func([]byte)) {
		frame, err := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"method":  "eth_subscription",
			"params":  map[string]any{"subscription": srv.subscriptionID, "result": nil},
			"error":   map[string]any{"code": -32000, "message": "subscription ended by the node"},
		})
		require.NoError(t, err)
		write(frame)
	})
	require.Eventually(t, func() bool { return h.activeSubscriptionCount() == 0 }, 5*time.Second, 5*time.Millisecond,
		"the node ended the subscription")
	require.Eventually(t, func() bool { return len(counted()) == 1 }, 2*time.Second, 5*time.Millisecond)
	// An unmatched -32000 has no row since MAG-5248: the frame counts as unknown.
	require.Equal(t, []countedError{{name: "UNKNOWN_ERROR", chainID: "ETH1", apiInterface: spectypes.APIInterfaceJsonRPC, source: common.ErrorSourceSubscription}}, counted())
	require.Never(t, func() bool { return len(optimizer.snapshotFailures()) > 0 }, 300*time.Millisecond, 10*time.Millisecond,
		"the error frame scores no failure against the url")
}

// PRD §8.2 names both interfaces: on tendermintrpc too, a refused subscribe scores the url by its
// verdict, as TestRefusedSubscribeIsCountedAsTheSubscriptions asserts on jsonrpc.
func TestTendermintRefusedSubscribeScoresTheURLByItsVerdict(t *testing.T) {
	for _, tc := range []struct {
		name     string
		code     int
		message  string
		verdict  string
		failures func(url string) []string
	}{
		{
			name:     "the node lacks the method: not at fault",
			code:     -32601,
			message:  "Method not found",
			verdict:  "NODE_METHOD_NOT_FOUND",
			failures: func(string) []string { return nil },
		},
		{
			name:     "the node fails it: at fault",
			code:     -32603,
			message:  "Internal error",
			verdict:  "NODE_INTERNAL_ERROR",
			failures: func(url string) []string { return []string{url} },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withFreshRelayHoldoff(t)
			node := newCometBFTWSNode(t)
			node.refuse(tc.code, tc.message)
			optimizer := &recordingOptimizer{}
			manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "tendermintrpc", "COSMOSHUB", "tendermintrpc",
				[]*common.NodeUrl{{Url: node.url()}}, nil, optimizer, nil)
			t.Cleanup(manager.Close)
			counted := captureCountedErrors(t)

			_, _, err := manager.StartSubscription(t.Context(), tendermintSubscribe("tm.event='NewBlock'"), "dapp", "1.1.1.1", "client-a", nil)
			require.Error(t, err, "the client is refused")
			require.Equal(t, []countedError{{name: tc.verdict, chainID: "COSMOSHUB", apiInterface: spectypes.APIInterfaceTendermintRPC, source: common.ErrorSourceSubscription}}, counted())
			require.Equal(t, tc.failures(node.url()), optimizer.snapshotFailures(), "the url's health counts the refusal by its verdict, as on jsonrpc")
		})
	}
}

// An error frame on an open tendermintrpc subscription, injected into the subscription's error
// channel as PRD §8.2 allows, ends the subscription, is counted once and scores no failure against
// the subscription's url: neither CometBFT's own cancel nor a frame whose verdict puts a node at fault.
func TestTendermintErrorFrameScoresNoFailureAgainstTheURL(t *testing.T) {
	for _, tc := range []struct {
		name    string
		frame   *rpcclient.JsonError
		verdict string
	}{
		{
			// CometBFT's own cancel, as rpc/core/events.go sends it: RPCServerError's -32000 "Server
			// error", with the reason in data (the cancel helper in
			// direct_ws_subscription_node_cancel_test.go sends the same shape).
			name:    "CometBFT cancels the subscription",
			frame:   &rpcclient.JsonError{Code: -32000, Message: "Server error", Data: "subscription was canceled (reason: CometBFT exited)"},
			verdict: "UNKNOWN_ERROR",
		},
		{
			name:    "a frame whose verdict puts a node at fault",
			frame:   &rpcclient.JsonError{Code: -32603, Message: "Internal error"},
			verdict: "NODE_INTERNAL_ERROR",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const url = "wss://cometbft.example/websocket"
			optimizer := &recordingOptimizer{}
			manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "tendermintrpc", "COSMOSHUB", "tendermintrpc",
				[]*common.NodeUrl{{Url: url}}, nil, optimizer, nil)
			t.Cleanup(manager.Close)
			counted := captureCountedErrors(t)

			subCtx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			const hp = "hp-cometbft-error-frame-health"
			activeSub := &directActiveSubscription{
				// The subscription holds its url through its pool, as on a live subscription: without it
				// a change that scores the subscription's url would have no url to score here.
				upstreamPool:     manager.GetOrCreatePool(&common.NodeUrl{Url: url}),
				upstreamID:       "1#event",
				hashedParams:     hp,
				subscribeMethod:  "subscribe",
				connectedClients: map[string]*common.SafeChannelSender[*pairingtypes.RelayReply]{},
				clientRouterIDs:  map[string]string{},
				ctx:              subCtx,
				cancel:           cancel,
				closeSubChan:     make(chan struct{}),
				messagesChan:     make(chan *rpcclient.JsonrpcMessage, 1),
			}
			manager.lock.Lock()
			manager.activeSubscriptions[hp] = activeSub
			manager.lock.Unlock()
			// As StartSubscription counts it: the listener's cleanup retires the subscription and
			// takes it back off the count.
			manager.totalSubscriptions.Add(1)

			errCh := make(chan error, 1)
			errCh <- tc.frame
			done := make(chan struct{})
			go func() {
				defer close(done)
				manager.listenForUpstreamMessages(subCtx, hp, activeSub, fakeUpstreamErrSource{ch: errCh}, activeSub.messagesChan)
			}()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("the error frame must end the subscription")
			}
			require.Len(t, counted(), 1, "the frame is counted once")
			require.Equal(t, tc.verdict, counted()[0].name)
			require.Equal(t, int64(0), manager.totalSubscriptions.Load(), "the frame ended the subscription")
			// The upstream teardown the cleanup starts runs on a goroutine of its own, so the url's
			// health is watched for a while, as in the jsonrpc test, not read once.
			require.Never(t, func() bool { return len(optimizer.snapshotFailures()) > 0 }, 300*time.Millisecond, 10*time.Millisecond,
				"the error frame scores no failure against the url")
		})
	}
}

// PRD §5.7: the restore's re-subscribe is a subscribe too. PRD §8.2: the url's health stays as
// today, so a re-subscribe the node refuses scores no failure against the url, even when its verdict
// would put the node at fault on a first subscribe.
func TestRefusedRestoreScoresNoFailureAgainstTheURL(t *testing.T) {
	srv := newMockSubscriptionServer()
	srv.messageInterval = time.Hour
	t.Cleanup(srv.Close)
	optimizer := &recordingOptimizer{}
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "ETH1", "jsonrpc",
		[]*common.NodeUrl{{Url: srv.URL()}}, nil, optimizer, nil)
	t.Cleanup(manager.Close)
	h := &releaseHarness{t: t, srv: srv, manager: manager}
	client := dialIngress(t, manager)
	counted := captureCountedErrors(t)

	subscribeOverSocket(t, client, 1, "newHeads")
	require.Empty(t, optimizer.snapshotFailures(), "precondition: an acknowledged subscribe scores no failure")
	refusal := map[string]interface{}{"code": -32603, "message": "Internal error"}
	srv.rejectWith.Store(&refusal)
	srv.rejectSubscribes.Store(true)
	srv.dropConnections()
	require.Eventually(t, func() bool { return h.upstreamCalls("eth_subscribe") >= 2 }, 15*time.Second, 10*time.Millisecond,
		"the router re-subscribed after the drop")
	require.Eventually(t, func() bool { return h.activeSubscriptionCount() == 0 }, 15*time.Second, 10*time.Millisecond,
		"the refused restore cleans the subscription up")
	require.Eventually(t, func() bool { return len(counted()) == 1 }, 2*time.Second, 5*time.Millisecond)
	require.Equal(t, "NODE_INTERNAL_ERROR", counted()[0].name, "precondition: the refusal's verdict puts the node at fault")
	require.Never(t, func() bool { return len(optimizer.snapshotFailures()) > 0 }, 300*time.Millisecond, 10*time.Millisecond,
		"the refused restore scores no failure against the url")
}
