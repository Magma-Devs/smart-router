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
	require.Equal(t, []countedError{{name: "NODE_SERVER_ERROR", chainID: "ETH1", apiInterface: spectypes.APIInterfaceJsonRPC, source: common.ErrorSourceSubscription}}, counted())
	require.Never(t, func() bool { return len(optimizer.snapshotFailures()) > 0 }, 300*time.Millisecond, 10*time.Millisecond,
		"the error frame scores no failure against the url")
}

// The same two cases on tendermintrpc (PRD §8.2 names both interfaces): a refused subscribe is
// scored by its verdict, and an error frame scores nothing.
func TestTendermintRefusedSubscribeScoresTheURLByItsVerdict(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newCometBFTWSNode(t)
	node.refuse(-32603, "Internal error")
	optimizer := &recordingOptimizer{}
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "tendermintrpc", "COSMOSHUB", "tendermintrpc",
		[]*common.NodeUrl{{Url: node.url()}}, nil, optimizer, nil)
	t.Cleanup(manager.Close)
	counted := captureCountedErrors(t)

	_, _, err := manager.StartSubscription(t.Context(), tendermintSubscribe("tm.event='NewBlock'"), "dapp", "1.1.1.1", "client-a", nil)
	require.Error(t, err, "the client is refused")
	require.Equal(t, []countedError{{name: "NODE_INTERNAL_ERROR", chainID: "COSMOSHUB", apiInterface: spectypes.APIInterfaceTendermintRPC, source: common.ErrorSourceSubscription}}, counted())
	require.Equal(t, []string{node.url()}, optimizer.snapshotFailures(), "an internal error puts the endpoint at fault: one failure, as on jsonrpc")
}

func TestTendermintErrorFrameScoresNoFailureAgainstTheURL(t *testing.T) {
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

	errCh := make(chan error, 1)
	errCh <- &rpcclient.JsonError{Code: -32000, Message: "subscription was cancelled (reason: CometBFT exited)"}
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
	require.Empty(t, optimizer.snapshotFailures(), "the error frame scores no failure against the url")
}
