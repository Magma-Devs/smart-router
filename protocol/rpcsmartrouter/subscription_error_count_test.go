package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// countedError is one increment of smartrouter_errors_total, as the callback sees it.
type countedError struct {
	name, chainID, apiInterface string
	source                      common.ErrorSource
}

// captureCountedErrors records every increment of smartrouter_errors_total until the test ends.
func captureCountedErrors(t *testing.T) func() []countedError {
	t.Helper()
	var mu sync.Mutex
	var counted []countedError
	common.SetErrorMetricsCallback(func(_ uint32, name, _ string, _ bool, chainID, apiInterface string, source common.ErrorSource) {
		mu.Lock()
		defer mu.Unlock()
		counted = append(counted, countedError{name: name, chainID: chainID, apiInterface: apiInterface, source: source})
	})
	t.Cleanup(func() { common.SetErrorMetricsCallback(nil) })
	return func() []countedError {
		mu.Lock()
		defer mu.Unlock()
		return append([]countedError(nil), counted...)
	}
}

type reportedFrame struct {
	method, upstream string
	nodeCode         int
	errorName        string
}

// PRD §5.7: an error frame the node sends on an open subscription builds a record, takes its verdict
// through the order, and is counted with source="subscription" and in relay_end. The subscription
// ends as it always did (TestWebSocketSubscriptionTheNodeEndsKeepsTheSocket).
func TestSubscriptionErrorFrameIsCountedAsTheSubscriptions(t *testing.T) {
	srv := newMockSubscriptionServer()
	srv.messageInterval = time.Hour
	t.Cleanup(srv.Close)
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "ETH1", "jsonrpc",
		[]*common.NodeUrl{{Url: srv.URL()}}, nil, nil, nil)
	t.Cleanup(manager.Close)
	manager.SetEndpointNames(map[string]string{srv.URL(): "node-ws"})
	var mu sync.Mutex
	var reported []reportedFrame
	manager.SetErrorFrameReporter(func(method, upstream string, nodeErr *rpcclient.JsonError, routerError *common.RouterError) {
		mu.Lock()
		defer mu.Unlock()
		reported = append(reported, reportedFrame{method: method, upstream: upstream, nodeCode: nodeErr.Code, errorName: routerError.Name})
	})
	h := &releaseHarness{t: t, srv: srv, manager: manager}
	client := dialIngress(t, manager)
	counted := captureCountedErrors(t)

	subscribeOverSocket(t, client, 1, "newHeads")
	require.Empty(t, counted(), "a subscribe the node acknowledged counts nothing")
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
	got := counted()[0]
	require.Equal(t, common.ErrorSourceSubscription, got.source)
	require.Equal(t, spectypes.APIInterfaceJsonRPC, got.apiInterface)
	require.Equal(t, "ETH1", got.chainID)
	require.Equal(t, "UNKNOWN_ERROR", got.name, "the verdict the order gives the frame's record: a -32000 no row reads (MAG-5248 item 2)")

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []reportedFrame{{method: "eth_subscribe", upstream: "node-ws", nodeCode: -32000, errorName: got.name}}, reported,
		"relay_end writes the frame once, under the same name the counter recorded")
}

// PRD §5.7: a subscribe the node refuses is counted with source="subscription", once, and the url's
// health counts the refusal as it did before the count (noteSubscribeFailure, unchanged): by its
// verdict, a refusal that puts the endpoint at fault once, and one that does not (the node lacks the
// method) not at all.
func TestRefusedSubscribeIsCountedAsTheSubscriptions(t *testing.T) {
	for _, tc := range []struct {
		name     string
		refusal  map[string]interface{}
		verdict  string
		failures func(url string) []string
	}{
		{
			name:     "the node lacks the method: not at fault",
			refusal:  map[string]interface{}{"code": -32601, "message": "the method eth_subscribe does not exist"},
			verdict:  "NODE_METHOD_NOT_FOUND",
			failures: func(string) []string { return nil },
		},
		{
			name:     "the node fails it: at fault",
			refusal:  map[string]interface{}{"code": -32603, "message": "Internal error"},
			verdict:  "NODE_INTERNAL_ERROR",
			failures: func(url string) []string { return []string{url} },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withFreshRelayHoldoff(t)
			srv := newMockSubscriptionServer()
			srv.rejectSubscribes.Store(true)
			srv.rejectWith.Store(&tc.refusal)
			t.Cleanup(srv.Close)
			optimizer := &recordingOptimizer{}
			manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "ETH1", "jsonrpc",
				[]*common.NodeUrl{{Url: srv.URL()}}, nil, optimizer, nil)
			t.Cleanup(manager.Close)
			client := dialIngress(t, manager)
			counted := captureCountedErrors(t)

			request, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": "eth_subscribe", "params": []any{"newHeads"}, "id": 1})
			require.NoError(t, err)
			require.NoError(t, client.WriteMessage(websocket.TextMessage, request))
			_ = client.SetReadDeadline(time.Now().Add(5 * time.Second))
			_, reply, err := client.ReadMessage()
			require.NoError(t, err)
			// The client is refused with the router's own sentence; the node's answer stays in the log
			// and relay_end.
			require.Contains(t, string(reply), "could not start subscription", "the client is refused")
			require.NotContains(t, string(reply), "upstream rejected subscribe", "the node's answer is not handed to the client")

			require.Eventually(t, func() bool { return len(counted()) == 1 }, 2*time.Second, 5*time.Millisecond)
			require.Equal(t, []countedError{{name: tc.verdict, chainID: "ETH1", apiInterface: spectypes.APIInterfaceJsonRPC, source: common.ErrorSourceSubscription}}, counted())
			require.Equal(t, tc.failures(srv.URL()), optimizer.snapshotFailures(), "the url's health counts the refusal by its verdict, as before")
		})
	}
}

// PRD §5.7: the restore's re-subscribe is a subscribe too. When the node drops the socket and then
// refuses the re-subscribe, the refusal is counted with source="subscription", once, and the
// subscription is cleaned up as before.
func TestRefusedRestoreIsCountedAsTheSubscriptions(t *testing.T) {
	srv := newMockSubscriptionServer()
	srv.messageInterval = time.Hour
	t.Cleanup(srv.Close)
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "ETH1", "jsonrpc",
		[]*common.NodeUrl{{Url: srv.URL()}}, nil, nil, nil)
	t.Cleanup(manager.Close)
	h := &releaseHarness{t: t, srv: srv, manager: manager}
	client := dialIngress(t, manager)
	counted := captureCountedErrors(t)

	subscribeOverSocket(t, client, 1, "newHeads")
	require.Equal(t, 1, h.activeSubscriptionCount())
	require.Empty(t, counted(), "a subscribe the node acknowledged counts nothing")

	srv.rejectSubscribes.Store(true)
	srv.dropConnections()
	require.Eventually(t, func() bool { return h.upstreamCalls("eth_subscribe") >= 2 }, 15*time.Second, 10*time.Millisecond,
		"the router re-subscribed after the drop")
	require.Eventually(t, func() bool { return h.activeSubscriptionCount() == 0 }, 15*time.Second, 10*time.Millisecond,
		"the refused restore cleans the subscription up")

	require.Eventually(t, func() bool { return len(counted()) == 1 }, 2*time.Second, 5*time.Millisecond)
	require.Equal(t, []countedError{{name: "NODE_METHOD_NOT_FOUND", chainID: "ETH1", apiInterface: spectypes.APIInterfaceJsonRPC, source: common.ErrorSourceSubscription}}, counted())
}

// The relay_end of an error frame: no request is in flight, so it names no GUID; the provider that
// ended the subscription is its one attempt, a node error under the counted name.
func TestRelayEnd_SubscriptionErrorFrame(t *testing.T) {
	server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t))
	nodeErr := &rpcclient.JsonError{Code: -32603, Message: "subscription ended by the node"}
	routerError := subscriptionNodeErrorVerdict("ETH1", spectypes.APIInterfaceJsonRPC, "eth_subscribe", false, nodeErr)
	require.Equal(t, "NODE_INTERNAL_ERROR", routerError.Name)

	end := server.buildSubscriptionErrorFrameRelayEnd("eth_subscribe", "node-ws", nodeErr, routerError)
	require.Empty(t, end.guid)
	require.Equal(t, relayEndSelectionSubscription, end.selection)
	require.Equal(t, relayOutcomeNodeError, end.outcome)
	require.Equal(t, "node-ws", end.servedBy)
	require.Equal(t, routerError.Name, end.errorCode)
	require.Len(t, end.attempts, 1)
	require.Equal(t, attemptOutcomeNodeError, end.attempts[0].outcome)
	require.Equal(t, -32603, end.attempts[0].nodeCode)
	require.Equal(t, routerError.Name, end.attempts[0].errorCode)
	require.Equal(t, "subscription ended by the node", end.attempts[0].message)
	require.Equal(t, "subscription ended by the node", end.errorText)
}

// A CometBFT node names its reason for a -32603 in data. The frame's relay_end writes it, as a
// refused subscribe's attempt does (subscriptionAttempt).
func TestRelayEnd_SubscriptionErrorFrameWritesCometBFTsReason(t *testing.T) {
	server := newRelayEndServer(t, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, nil)
	nodeErr := &rpcclient.JsonError{Code: -32603, Message: "Internal error", Data: "subscription was cancelled (reason: CometBFT exited)"}
	routerError := subscriptionNodeErrorVerdict("COSMOSHUB", spectypes.APIInterfaceTendermintRPC, "subscribe", false, nodeErr)

	end := server.buildSubscriptionErrorFrameRelayEnd("subscribe", "node-ws", nodeErr, routerError)
	const want = "Internal error: subscription was cancelled (reason: CometBFT exited)"
	require.Equal(t, want, end.errorText)
	require.Len(t, end.attempts, 1)
	require.Equal(t, want, end.attempts[0].message)
}

// The server hands a direct WebSocket manager its error-frame reporter when it takes the manager,
// so an error frame the manager counts also writes a relay_end through the server (MAG-5598).
func TestServerWritesTheRelayEndOfASubscriptionErrorFrame(t *testing.T) {
	read := captureRelayEnds(t)
	server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t))
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "ETH1", "jsonrpc",
		[]*common.NodeUrl{{Url: "ws://node.example/ws"}}, nil, nil, nil)
	t.Cleanup(manager.Close)

	server.setWSSubscriptionManager(manager)
	require.Same(t, manager, server.wsSubscriptionManager)
	reporter := manager.errorFrameReporter.Load()
	require.NotNil(t, reporter, "the server handed the manager its reporter")

	nodeErr := &rpcclient.JsonError{Code: -32603, Message: "subscription ended by the node"}
	(*reporter)("eth_subscribe", "node-ws", nodeErr, subscriptionNodeErrorVerdict("ETH1", spectypes.APIInterfaceJsonRPC, "eth_subscribe", false, nodeErr))
	var lines []string
	require.Eventually(t, func() bool { lines = read(); return len(lines) == 1 }, 2*time.Second, 5*time.Millisecond)
	require.Contains(t, lines[0], `"selection":"subscription"`)
	require.Contains(t, lines[0], `"served_by":"node-ws"`)
	require.Contains(t, lines[0], `NODE_INTERNAL_ERROR`)
}

// The boot checks' errors are counted, as they were, but with source="boot", so the SLA's
// source=~"client|" leaves them out; a client's request after boot is a client's. Measured on main
// before MAG-5598: a url that refuses connections adds PROTOCOL_CONNECTION_REFUSED at boot with no
// client request at all.
func TestBootChecksCountTheirErrorsAsBoot(t *testing.T) {
	counted := captureCountedErrors(t)
	up := newFakeUpstreams(t)
	server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{
		{Name: "healthy", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: up.httpURL("/e/" + upArchive)}}},
		{Name: "refused", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: "http://127.0.0.1:1/"}}},
	}, nil, nil)

	atBoot := counted()
	require.NotEmpty(t, atBoot, "the refused url's boot checks are counted")
	for _, c := range atBoot {
		require.Equal(t, common.ErrorSourceBoot, c.source, "%+v", c)
		require.Equal(t, spectypes.APIInterfaceJsonRPC, c.apiInterface, "%+v", c)
		require.Equal(t, "ETH1", c.chainID, "%+v", c)
	}

	relayGetBalance(t, server)
	require.Eventually(t, func() bool { return len(counted()) > len(atBoot) }, 2*time.Second, 5*time.Millisecond)
	for _, c := range counted()[len(atBoot):] {
		require.Equal(t, common.ErrorSourceClient, c.source, "the client's request: %+v", c)
		require.Equal(t, spectypes.APIInterfaceJsonRPC, c.apiInterface, "%+v", c)
	}
}

// relayGetBalance sends one eth_getBalance through the listener, as a client would. The fake
// upstreams answer it with -32601, so it is counted.
func relayGetBalance(t *testing.T, server *RPCSmartRouterServer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	body := `{"jsonrpc":"2.0","id":7,"method":"eth_getBalance","params":["0x1111111111111111111111111111111111111111","latest"]}`
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+server.GetListeningAddress()+"/", strings.NewReader(body))
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	_, _ = io.Copy(io.Discard, response.Body)
	require.NoError(t, response.Body.Close())
}

// PRD §8.2's WebSocket gate on tendermintrpc: the error frame is injected into the subscription's
// error channel, as a CometBFT node ending the subscription delivers it, and is counted under the
// manager's own interface with source="subscription"; the subscription still ends. -32000 is the EVM
// node software's server error, and COSMOSHUB serves no EVM JSON-RPC, so no row reads CometBFT's
// -32000: UNKNOWN_ERROR, as a relay's reply reads on such a chain (MAG-5489).
func TestTendermintSubscriptionErrorFrameIsCountedAsTheSubscriptions(t *testing.T) {
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "tendermintrpc", "COSMOSHUB", "tendermintrpc",
		[]*common.NodeUrl{{Url: "wss://cometbft.example/websocket"}}, nil, nil, nil)
	t.Cleanup(manager.Close)
	var reported []reportedFrame
	manager.SetErrorFrameReporter(func(method, upstream string, nodeErr *rpcclient.JsonError, routerError *common.RouterError) {
		reported = append(reported, reportedFrame{method: method, upstream: upstream, nodeCode: nodeErr.Code, errorName: routerError.Name})
	})
	counted := captureCountedErrors(t)

	subCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	const hp = "hp-cometbft-error-frame"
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

	nodeErr := &rpcclient.JsonError{Code: -32000, Message: "subscription was cancelled (reason: CometBFT exited)"}
	errCh := make(chan error, 1)
	errCh <- nodeErr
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

	manager.lock.RLock()
	_, stillOpen := manager.activeSubscriptions[hp]
	manager.lock.RUnlock()
	require.False(t, stillOpen, "the node ended it: cleaned up, not restored")
	require.Equal(t, []countedError{{name: "UNKNOWN_ERROR", chainID: "COSMOSHUB", apiInterface: spectypes.APIInterfaceTendermintRPC, source: common.ErrorSourceSubscription}}, counted())
	require.Equal(t, []reportedFrame{{method: "subscribe", nodeCode: -32000, errorName: "UNKNOWN_ERROR"}}, reported)
}

// A subscribe a CometBFT node refuses with a JSON-RPC error is counted under tendermintrpc, through
// StartSubscription as a client's subscribe reaches it (PRD §5.7).
func TestTendermintRefusedSubscribeIsCountedAsTheSubscriptions(t *testing.T) {
	node := newCometBFTWSNode(t)
	node.refuse(-32603, "max_subscriptions_per_client 5 reached")
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "tendermintrpc", "COSMOSHUB", "tendermintrpc",
		[]*common.NodeUrl{{Url: node.url()}}, nil, nil, nil)
	t.Cleanup(manager.Close)
	counted := captureCountedErrors(t)

	_, _, err := manager.StartSubscription(t.Context(), tendermintSubscribe("tm.event='NewBlock'"), "dapp", "1.1.1.1", "client-a", nil)
	require.ErrorContains(t, err, "max_subscriptions_per_client", "the client is refused with the node's error")

	require.Equal(t, []countedError{{name: "NODE_INTERNAL_ERROR", chainID: "COSMOSHUB", apiInterface: spectypes.APIInterfaceTendermintRPC, source: common.ErrorSourceSubscription}}, counted())
}

// A subscribe the transport failed is the connection's (PRD §5.7): countRefusedSubscribe counts only
// a node's JSON-RPC error.
func TestSubscribeTransportFailureIsNotCounted(t *testing.T) {
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "tendermintrpc", "COSMOSHUB", "tendermintrpc",
		[]*common.NodeUrl{{Url: "wss://cometbft.example/websocket"}}, nil, nil, nil)
	t.Cleanup(manager.Close)
	counted := captureCountedErrors(t)

	manager.countRefusedSubscribe("subscribe", false, fmt.Errorf("upstream subscribe failed: %w", errors.New("websocket: close 1006 (abnormal closure)")))
	require.Empty(t, counted())
}

// A subscription's node error is read in the chain's scope (common.ChainScopeOf), as a relay's reply
// is (MAG-5489): on a chain that serves EVM JSON-RPC, whatever its family, geth's -32000 is the EVM
// node software's server error and "already known" its duplicate. COSMOSEVM imports COSMOSSDK50 and
// then ETH1, as Sei does; NEWEVMRPC is ETH1's spec under a name no family covers. Read by the family
// alone, both were UNKNOWN_ERROR. The counter and relay_end name the same verdict. COSMOSHUB serves
// no EVM JSON-RPC and reads neither row.
func TestSubscriptionNodeErrorIsReadInTheChainsScope(t *testing.T) {
	evmJSONRPCTestParsers(t)
	for _, tc := range []struct {
		chainID, message, want string
	}{
		{"COSMOSEVM", "already known", "CHAIN_TX_ALREADY_KNOWN"},
		// -32000 with no row is unknown in every scope since MAG-5248 item 2.
		{"COSMOSEVM", "subscription ended by the node", "UNKNOWN_ERROR"},
		{"NEWEVMRPC", "already known", "CHAIN_TX_ALREADY_KNOWN"},
		{"NEWEVMRPC", "subscription ended by the node", "UNKNOWN_ERROR"},
		{"COSMOSHUB", "already known", "UNKNOWN_ERROR"},
		{"COSMOSHUB", "subscription ended by the node", "UNKNOWN_ERROR"},
	} {
		t.Run(tc.chainID+"/"+tc.message, func(t *testing.T) {
			nodeErr := &rpcclient.JsonError{Code: -32000, Message: tc.message}
			counted := captureCountedErrors(t)
			require.Equal(t, tc.want, countSubscriptionNodeError(tc.chainID, spectypes.APIInterfaceJsonRPC, "eth_subscribe", false, nodeErr).Name)
			require.Equal(t, []countedError{{name: tc.want, chainID: tc.chainID, apiInterface: spectypes.APIInterfaceJsonRPC, source: common.ErrorSourceSubscription}}, counted())

			server := &RPCSmartRouterServer{listenEndpoint: &routersession.RPCEndpoint{ChainID: tc.chainID, ApiInterface: spectypes.APIInterfaceJsonRPC}}
			attempt := server.subscriptionAttempt(chainlib.SubscriptionUpstreamRecord{Upstream: "node-ws", Sent: true, Err: nodeErr}, time.Now(), true, nil)
			require.Equal(t, tc.want, attempt.routerError.Name, "relay_end names the counted verdict")
		})
	}
}
