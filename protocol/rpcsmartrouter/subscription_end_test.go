package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	zerolog "github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// subscriptionEndFields is the event's allowlist: every field docs/SUBSCRIPTION-END-EVENT.md lists
// and the three the logger adds. A field outside it fails every test that reads an event.
var subscriptionEndFields = []string{
	"GUID", "api_interface", "chain", "connection", "customer", "duration_ms", "end_reason", "event",
	"level", "message", "method", "pushes", "schema", "shared", "time", "upstream",
}

// captureSubscriptionEnds turns on the in-memory log sink, which LogEvent writes to like the others,
// and returns a reader for the subscription_end events written since.
func captureSubscriptionEnds(t *testing.T) func() []map[string]any {
	t.Helper()
	utils.EnableDebugLogBuffer(200000)
	t.Cleanup(utils.DisableDebugLogBuffer)
	return func() []map[string]any {
		var events []map[string]any
		for _, record := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 200000) {
			if !strings.Contains(string(record), `"event":"subscription_end"`) {
				continue
			}
			var event map[string]any
			require.NoError(t, json.Unmarshal(record, &event), string(record))
			events = append(events, event)
		}
		return events
	}
}

// subscriptionEnds waits for count events and returns them, failing on one more and on a field
// outside the allowlist.
func subscriptionEnds(t *testing.T, read func() []map[string]any, count int) []map[string]any {
	t.Helper()
	require.Eventually(t, func() bool { return len(read()) >= count }, 20*time.Second, 10*time.Millisecond,
		"a client's subscription ended without a subscription_end event")
	// A second event for the same end would follow the first at once.
	time.Sleep(100 * time.Millisecond)
	events := read()
	require.Len(t, events, count, "exactly one subscription_end per client subscription")
	for _, event := range events {
		line, err := json.Marshal(event)
		require.NoError(t, err)
		t.Logf("subscription_end: %s", line)
		fields := make([]string, 0, len(event))
		for field := range event {
			fields = append(fields, field)
		}
		sort.Strings(fields)
		for _, field := range fields {
			require.Contains(t, subscriptionEndFields, field, "a field outside the event's allowlist")
		}
		require.Equal(t, "subscription_end", event["message"])
		require.Equal(t, "info", event["level"])
		require.Equal(t, float64(1), event["schema"])
	}
	return events
}

// requireAPush reads one push off a client's reply channel.
func requireAPush(t *testing.T, replies <-chan *pairingtypes.RelayReply) {
	t.Helper()
	select {
	case _, open := <-replies:
		require.True(t, open, "the subscription ended before a push arrived")
	case <-time.After(5 * time.Second):
		t.Fatal("no push arrived")
	}
}

func namedReleaseHarness(t *testing.T) *releaseHarness {
	t.Helper()
	h := newReleaseHarness(t)
	h.manager.SetEndpointNames(map[string]string{h.srv.URL(): "node-a"})
	return h
}

// A client that unsubscribes: one event, with the pushes it was sent, and nothing more when its
// connection closes afterwards by both of the paths a closing connection takes.
func TestSubscriptionEnd_ClientUnsubscribed(t *testing.T) {
	read := captureSubscriptionEnds(t)
	h := namedReleaseHarness(t)
	sub := h.subscribe("ws-1")
	requireAPush(t, sub.replies)

	h.unsubscribe(sub)
	sub.disconnect()
	h.connectionClosed(sub)

	event := subscriptionEnds(t, read, 1)[0]
	require.Equal(t, "client_unsubscribed", event["end_reason"])
	require.Equal(t, "ETH", event["chain"])
	require.Equal(t, "jsonrpc", event["api_interface"])
	require.Equal(t, "eth_subscribe", event["method"])
	require.Equal(t, "node-a", event["upstream"])
	require.Equal(t, false, event["shared"])
	require.Equal(t, "dapp", event["customer"])
	require.GreaterOrEqual(t, event["pushes"], float64(1))
	require.GreaterOrEqual(t, event["duration_ms"], float64(0))
}

// An unsubscribe-all request is the client unsubscribing; the same call from a closing connection,
// which answers no request, is the connection closing.
func TestSubscriptionEnd_UnsubscribeAll(t *testing.T) {
	t.Run("a request", func(t *testing.T) {
		read := captureSubscriptionEnds(t)
		h := namedReleaseHarness(t)
		sub := h.subscribe("ws-1")
		require.NoError(t, h.manager.UnsubscribeAll(chainlib.WithSubscriptionUpstream(sub.ctx), "dapp", "10.0.0.1", sub.uid, nil))
		require.Equal(t, "client_unsubscribed", subscriptionEnds(t, read, 1)[0]["end_reason"])
	})
	t.Run("a closing connection", func(t *testing.T) {
		read := captureSubscriptionEnds(t)
		h := namedReleaseHarness(t)
		sub := h.subscribe("ws-1")
		h.connectionClosed(sub)
		require.Equal(t, "connection_closed", subscriptionEnds(t, read, 1)[0]["end_reason"])
	})
}

// A client whose connection context ends without the connection's own teardown reaching the manager.
func TestSubscriptionEnd_ClientDisconnected(t *testing.T) {
	read := captureSubscriptionEnds(t)
	h := namedReleaseHarness(t)
	sub := h.subscribe("ws-1")
	sub.disconnect()
	require.Equal(t, "connection_closed", subscriptionEnds(t, read, 1)[0]["end_reason"])
}

// Two clients on one upstream subscription: each ends in its own event, the second marked shared,
// each with its own count of pushes.
func TestSubscriptionEnd_SharedSubscription(t *testing.T) {
	read := captureSubscriptionEnds(t)
	h := namedReleaseHarness(t)
	first := h.subscribe("ws-1")
	requireAPush(t, first.replies)
	second := h.subscribe("ws-2")
	require.Equal(t, 1, h.activeSubscriptionCount(), "both clients share one upstream subscription")
	requireAPush(t, second.replies)

	h.unsubscribe(second)
	shared := subscriptionEnds(t, read, 1)[0]
	require.Equal(t, true, shared["shared"])
	require.Equal(t, "client_unsubscribed", shared["end_reason"])

	h.connectionClosed(first)
	events := subscriptionEnds(t, read, 2)
	require.Equal(t, false, events[1]["shared"])
	require.Equal(t, "connection_closed", events[1]["end_reason"])
	require.Greater(t, events[1]["pushes"], float64(0))
}

// A client that never reads is dropped, and its event says so; the client that keeps up has no event.
func TestSubscriptionEnd_ClientTooSlow(t *testing.T) {
	read := captureSubscriptionEnds(t)
	srv := newMockSubscriptionServer()
	srv.messageInterval = time.Millisecond
	t.Cleanup(srv.Close)
	manager := NewDirectWSSubscriptionManager(&droppedClientsCounter{}, "jsonrpc", "ETH", "jsonrpc",
		[]*common.NodeUrl{{Url: srv.URL()}}, nil, nil, nil)
	t.Cleanup(manager.Close)
	h := &releaseHarness{t: t, srv: srv, manager: manager}

	fast := h.subscribe("ws-fast")
	slow := h.subscribe("ws-slow")
	countReplies(fast)
	require.Eventually(t, func() bool { return !h.attached(slow.clientKey) }, 10*time.Second, 10*time.Millisecond)

	event := subscriptionEnds(t, read, 1)[0]
	require.Equal(t, "client_too_slow", event["end_reason"])
	require.Equal(t, true, event["shared"], "the slow client joined the fast one's subscription")
	require.True(t, h.attached(fast.clientKey))
}

// The router loses the subscription and the node refuses the resubscribe: given up.
func TestSubscriptionEnd_UpstreamLost(t *testing.T) {
	read := captureSubscriptionEnds(t)
	h := namedReleaseHarness(t)
	sub := h.subscribe("ws-1")
	t.Cleanup(sub.disconnect)
	countReplies(sub)

	h.srv.rejectSubscribes.Store(true)
	h.srv.dropConnections()

	require.Equal(t, "upstream_lost", subscriptionEnds(t, read, 1)[0]["end_reason"])
}

// The node ends the subscription with an error on a connection that stays up.
func TestSubscriptionEnd_UpstreamEnded(t *testing.T) {
	read := captureSubscriptionEnds(t)
	const cancelled = "tm.event='NewBlock'"
	node := newCometBFTWSNode(t)
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "tendermintrpc", "COSMOSHUB", "tendermintrpc",
		[]*common.NodeUrl{{Url: node.url()}}, nil, nil, nil)
	t.Cleanup(manager.Close)
	manager.SetEndpointNames(map[string]string{node.url(): "node-a"})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	_, replies, err := manager.StartSubscription(ctx, tendermintSubscribe(cancelled), "dapp", "1.1.1.1", "client-a", nil)
	require.NoError(t, err)
	node.push(cancelled, 1)
	requirePushReceived(t, replies)
	node.cancel(cancelled, false)

	event := subscriptionEnds(t, read, 1)[0]
	require.Equal(t, "upstream_ended", event["end_reason"])
	require.Equal(t, "subscribe", event["method"])
	require.Equal(t, "tendermintrpc", event["api_interface"])
	require.Equal(t, float64(1), event["pushes"])
	line, err := json.Marshal(event)
	require.NoError(t, err)
	require.NotContains(t, string(line), "NewBlock", "the subscription's params are not written")
}

// A write subscription whose upstream drops is ended for every client on it, never restored.
func TestSubscriptionEnd_WriteEnded(t *testing.T) {
	read := captureSubscriptionEnds(t)
	h := newWriteHarness(t)
	creator := h.subscribeWrite("ws-1")
	joiner := h.subscribeWrite("ws-2")
	requireFirstPush(t, creator)
	requireFirstPush(t, joiner)

	h.srv.dropConnections()

	for _, event := range subscriptionEnds(t, read, 2) {
		require.Equal(t, "write_ended", event["end_reason"])
		require.Equal(t, writeSubscribeMethod, event["method"])
	}
}

// The router shutting down ends every client's subscription.
func TestSubscriptionEnd_RouterShutdown(t *testing.T) {
	read := captureSubscriptionEnds(t)
	h := namedReleaseHarness(t)
	h.subscribe("ws-1")
	h.subscribe("ws-2")

	h.manager.Close()

	for _, event := range subscriptionEnds(t, read, 2) {
		require.Equal(t, "router_shutdown", event["end_reason"])
	}
}

// requireSocketClosedWith reads a client socket to its close frame, past any push still on its way.
func requireSocketClosedWith(t *testing.T, client *websocket.Conn, code int) {
	t.Helper()
	for {
		_ = client.SetReadDeadline(time.Now().Add(10 * time.Second))
		_, _, err := client.ReadMessage()
		if err == nil {
			continue
		}
		var closeErr *websocket.CloseError
		require.ErrorAs(t, err, &closeErr, "the socket ended without a close frame")
		require.Equal(t, code, closeErr.Code)
		return
	}
}

// startedIngress serves a manager behind the real JSON-RPC listener the way the router wires the
// two: the manager is started on the context the listener serves under, the one a stop cancels.
func startedIngress(t *testing.T) (manager *DirectWSSubscriptionManager, listener *chainlib.JsonRPCChainListener, client *websocket.Conn, stop context.CancelFunc) {
	t.Helper()
	srv := newMockSubscriptionServer()
	srv.messageInterval = time.Hour
	t.Cleanup(srv.Close)
	manager = newRelayEndSubscriptionManager(t, "ETH1", srv.URL())
	routerCtx, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	manager.Start(routerCtx)
	listener, client = dialIngressUnder(routerCtx, t, manager)
	return manager, listener, client, stop
}

// The router stops in the order RPCSmartRouter.Stop finds it in: the context the listeners serve
// under is cancelled first, so each connection closes with 1001 and hands its subscriptions back
// while the listener drains, and the manager closes afterwards with no client left on it.
func TestSubscriptionEnd_RouterStopDrainsTheListenerFirst(t *testing.T) {
	read := captureSubscriptionEnds(t)
	manager, listener, client, stop := startedIngress(t)
	subscribeOverSocket(t, client, 1, "newHeads")

	stop()
	requireSocketClosedWith(t, client, websocket.CloseGoingAway)
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelDrain()
	require.NoError(t, listener.Shutdown(drainCtx))

	// Read before the manager closes: the drain alone ended the subscription.
	event := subscriptionEnds(t, read, 1)[0]
	require.Equal(t, "router_shutdown", event["end_reason"])
	require.Equal(t, "node-ws", event["upstream"])

	manager.Close()
	subscriptionEnds(t, read, 1)
}

// The same stop on an endpoint the router wired itself (CreateSmartRouterEndpoint): the manager it
// started and the listener it serves read one context, so the subscription of a connection the stop
// closed ends router_shutdown while the listener drains, before the manager closes.
func TestSubscriptionEnd_RouterStopOnABootedEndpoint(t *testing.T) {
	rand.InitRandomSeed()
	shortenRetryIntervals(t)
	node := newRippledLikeNode(t, 100000)
	specPath := filepath.Join(t.TempDir(), "ripple.json")
	require.NoError(t, os.WriteFile(specPath, []byte(xrplTestSpec), 0o600))

	routerCtx, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	rpsr := createTestRPCSmartRouter()
	rpsr.reverifyInputs = make(map[string]*chainReverifyInputs)
	endpoint := &routersession.RPCEndpoint{ChainID: "XRPT", ApiInterface: spectypes.APIInterfaceJsonRPC, NetworkAddress: "127.0.0.1:0"}
	metricsManager := metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{})
	logs, err := metrics.NewRPCConsumerLogs(metricsManager, nil, nil)
	require.NoError(t, err)
	options := &rpcSmartRouterStartOptions{
		rpcEndpoints: []*routersession.RPCEndpoint{endpoint},
		strategy:     provideroptimizer.StrategyBalanced,
		cmdFlags:     common.ConsumerCmdFlags{StaticSpecPaths: []string{specPath}},
		staticProvidersList: []*routersession.RPCStaticProviderEndpoint{{
			Name: "node-a", ChainID: "XRPT", ApiInterface: spectypes.APIInterfaceJsonRPC,
			NodeUrls: []common.NodeUrl{{Url: node.URL}, {Url: "ws" + strings.TrimPrefix(node.URL, "http")}},
		}},
	}
	require.NoError(t, rpsr.CreateSmartRouterEndpoint(routerCtx, endpoint, make(chan error, 1), &common.SafeSyncMap[string, *provideroptimizer.ProviderOptimizer]{},
		map[string]*sync.Mutex{"XRPT": {}}, options, "test-router", logs, nil, metricsManager, nil))
	rpsr.mu.Lock()
	server := rpsr.rpcServers[endpoint.Key()]
	rpsr.mu.Unlock()
	require.NotNil(t, server)
	manager, isDirect := server.wsSubscriptionManager.(*DirectWSSubscriptionManager)
	require.True(t, isDirect, "an endpoint with a websocket url gets the direct subscription manager")
	t.Cleanup(manager.Close)
	require.Eventually(t, func() bool { return server.GetListeningAddress() != "" }, 5*time.Second, time.Millisecond)

	read := captureSubscriptionEnds(t)
	client, _, err := websocket.DefaultDialer.Dial("ws://"+server.GetListeningAddress()+"/ws", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte(`{"jsonrpc":"2.0","id":1,"method":"subscribe","params":[{"streams":["ledger"]}]}`)))
	_ = client.SetReadDeadline(time.Now().Add(10 * time.Second))
	_, ack, err := client.ReadMessage()
	require.NoError(t, err)
	require.Contains(t, string(ack), `"result"`, "the subscribe is acknowledged")

	stop()
	requireSocketClosedWith(t, client, websocket.CloseGoingAway)
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelDrain()
	require.NoError(t, server.chainListener.Shutdown(drainCtx))

	event := subscriptionEnds(t, read, 1)[0]
	require.Equal(t, "router_shutdown", event["end_reason"])
	require.Equal(t, "XRPT", event["chain"])
	require.Equal(t, "subscribe", event["method"])
	require.Equal(t, "node-a", event["upstream"])

	manager.Close()
	subscriptionEnds(t, read, 1)
}

// A client that closes its own socket on a router that is not stopping is its connection closing.
func TestSubscriptionEnd_ClientClosesItsSocketOnARunningRouter(t *testing.T) {
	read := captureSubscriptionEnds(t)
	_, _, client, _ := startedIngress(t)
	subscribeOverSocket(t, client, 1, "newHeads")

	require.NoError(t, client.Close())

	require.Equal(t, "connection_closed", subscriptionEnds(t, read, 1)[0]["end_reason"])
}

// A started manager names a closing connection by whether the router is stopping, on both paths a
// closing connection takes; a request the client sends is the client's own on a stopping router too.
func TestSubscriptionEnd_ClosingConnectionOnAStartedManager(t *testing.T) {
	teardown := func(h *releaseHarness, sub subscription) { h.connectionClosed(sub) }
	contextEnds := func(_ *releaseHarness, sub subscription) { sub.disconnect() }
	unsubscribe := func(h *releaseHarness, sub subscription) { h.unsubscribe(sub) }
	unsubscribeAll := func(h *releaseHarness, sub subscription) {
		require.NoError(h.t, h.manager.UnsubscribeAll(chainlib.WithSubscriptionUpstream(sub.ctx), "dapp", "10.0.0.1", sub.uid, nil))
	}
	cases := []struct {
		name     string
		stopping bool
		end      func(h *releaseHarness, sub subscription)
		want     string
	}{
		{"the connection's teardown on a running router", false, teardown, "connection_closed"},
		{"the connection's context on a running router", false, contextEnds, "connection_closed"},
		{"the connection's teardown on a stopping router", true, teardown, "router_shutdown"},
		{"the connection's context on a stopping router", true, contextEnds, "router_shutdown"},
		{"an unsubscribe on a stopping router", true, unsubscribe, "client_unsubscribed"},
		{"an unsubscribe-all request on a stopping router", true, unsubscribeAll, "client_unsubscribed"},
	}
	for tcIndex, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			read := captureSubscriptionEnds(t)
			h := namedReleaseHarness(t)
			routerCtx, stop := context.WithCancel(context.Background())
			t.Cleanup(stop)
			h.manager.Start(routerCtx)
			sub := h.subscribe("ws-1")

			if tc.stopping {
				stop()
			}
			tc.end(h, sub)
			require.Equal(t, tc.want, subscriptionEnds(t, read, 1)[0]["end_reason"], "tc #%d", tcIndex)

			h.manager.Close()
			subscriptionEnds(t, read, 1)
		})
	}
}

// A subscription torn down with a client still on it and no reason noted still ends in an event.
func TestSubscriptionEnd_SubscriptionClosed(t *testing.T) {
	read := captureSubscriptionEnds(t)
	h := namedReleaseHarness(t)
	sub := h.subscribe("ws-1")
	activeSub := h.subscriptionOf(sub.clientKey)
	require.NotNil(t, activeSub)

	activeSub.cancel()

	require.Equal(t, "subscription_closed", subscriptionEnds(t, read, 1)[0]["end_reason"])
}

// The event carries the subscribe request's GUID and connection, the ids its relay_end carries, and
// nothing of the node's url, its credentials, the client's address or the subscription's params,
// whether or not the manager was given provider names.
func TestSubscriptionEnd_IdentityAndNothingSecret(t *testing.T) {
	for _, named := range []bool{true, false} {
		name := "fingerprint when unnamed"
		if named {
			name = "provider name"
		}
		t.Run(name, func(t *testing.T) {
			read := captureSubscriptionEnds(t)
			srv := newMockSubscriptionServer()
			srv.messageInterval = 20 * time.Millisecond
			t.Cleanup(srv.Close)
			parsed, err := url.Parse(srv.URL())
			require.NoError(t, err)
			secretURL := "ws://url-secret-user:url-secret-password@" + parsed.Host + "/path-secret-key?apikey=query-secret-key"
			manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "ETH", "jsonrpc",
				[]*common.NodeUrl{{Url: secretURL, AuthConfig: common.AuthConfig{
					AuthHeaders: map[string]string{"Authorization": "Bearer header-secret-token"},
					AuthQuery:   "auth=auth-query-secret",
				}}}, nil, nil, nil)
			t.Cleanup(manager.Close)
			if named {
				manager.SetEndpointNames(map[string]string{secretURL: "node-a"})
			}

			ctx := utils.WithConnectionIdentifier(utils.WithUniqueIdentifier(context.Background(), 7_001), 7_000)
			body := []byte(`{"jsonrpc":"2.0","method":"eth_subscribe","params":["logs",{"address":"params-secret-address"}],"id":1}`)
			msg := &mockWSProtocolMessageWithRawData{
				mockWSProtocolMessage: mockWSProtocolMessage{method: "eth_subscribe", params: []interface{}{"logs", map[string]interface{}{"address": "params-secret-address"}}},
				rawData:               body,
			}
			_, _, err = manager.StartSubscription(ctx, msg, "acme", "203.0.113.7", "ws-uid-secret", nil)
			require.NoError(t, err)
			require.NoError(t, manager.UnsubscribeAll(ctx, "acme", "203.0.113.7", "ws-uid-secret", nil))

			event := subscriptionEnds(t, read, 1)[0]
			require.Equal(t, "7001", event["GUID"], "the subscribe request's GUID, as its relay_end writes it")
			require.Equal(t, "7000", event["connection"])
			require.Equal(t, "acme", event["customer"])
			if named {
				require.Equal(t, "node-a", event["upstream"])
			} else {
				require.Equal(t, metrics.URLFingerprint(secretURL), event["upstream"], "the url's fingerprint, as relay_end names an unnamed upstream")
				require.NotContains(t, event["upstream"], parsed.Hostname(), "never the node's host")
			}
			line, err := json.Marshal(event)
			require.NoError(t, err)
			for _, secret := range []string{
				"url-secret-user", "url-secret-password", "path-secret-key", "query-secret-key",
				"header-secret-token", "auth-query-secret", "params-secret-address", "203.0.113.7", "ws-uid-secret", "ws://",
			} {
				require.NotContains(t, string(line), secret)
			}
		})
	}
}

// A request that names no customer writes none, as relay_end does.
func TestSubscriptionEnd_NoCustomer(t *testing.T) {
	client := newSubscriptionClient(context.Background(), relayEndNoCustomerID)
	require.Empty(t, client.customer)
	require.Empty(t, client.guid)
	require.Empty(t, client.connection)

	var line bytes.Buffer
	logger := zerolog.New(&line)
	logger.Log().EmbedObject(&subscriptionEnd{guid: "1"}).Send()
	require.NotContains(t, line.String(), "customer")
	require.NotContains(t, line.String(), "connection")
}

// A client attached without a record, as a caller outside StartSubscription attaches one, ends
// without an event, and a record is reported once however often its client is released.
func TestSubscriptionEnd_ReportedOncePerRecord(t *testing.T) {
	var reported []string
	sub := &directActiveSubscription{
		connectedClients: map[string]*common.SafeChannelSender[*pairingtypes.RelayReply]{},
		clientRouterIDs:  map[string]string{},
		onClientEnd:      func(_ *subscriptionClient, reason string) { reported = append(reported, reason) },
	}
	sub.noteClientLocked("no-record", nil, false)
	sub.releaseClientLocked("no-record")
	require.Empty(t, reported)

	sub.noteClientLocked("client", &subscriptionClient{}, false)
	sub.noteEndLocked("client", subscriptionEndClientTooSlow)
	sub.noteEndLocked("client", subscriptionEndConnectionClosed) // the first reason is kept
	sub.releaseClientLocked("client")
	sub.releaseClientLocked("client")
	require.Equal(t, []string{subscriptionEndClientTooSlow}, reported)
}

// lockedLogBuffer is a log sink the manager's goroutines write while the test reads.
type lockedLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// The event is written whatever the log level is: a router at warn writes it to stderr too, while
// the subscription's INFO narrative stays out.
func TestSubscriptionEnd_WrittenAtWarn(t *testing.T) {
	stderr := &lockedLogBuffer{}
	restore := utils.SetStdLogger(zerolog.New(stderr).Level(zerolog.WarnLevel))
	defer restore()

	h := namedReleaseHarness(t)
	sub := h.subscribe("ws-1")
	h.unsubscribe(sub)

	require.Eventually(t, func() bool { return strings.Contains(stderr.String(), `"event":"subscription_end"`) },
		10*time.Second, 10*time.Millisecond, "a router at warn wrote no subscription_end")
	require.Equal(t, 1, strings.Count(stderr.String(), `"event":"subscription_end"`))
	require.NotContains(t, stderr.String(), "DirectWS: subscription started", "the level still filters the narrative lines")
}

// At --log-level info a client's subscription writes its subscription_end and not the start line the
// event and the subscribe's relay_end carry: that line is debug.
func TestSubscriptionEnd_AtInfoTheStartLineIsDebug(t *testing.T) {
	utils.SetGlobalLoggingLevel("info")
	t.Cleanup(func() { utils.SetGlobalLoggingLevel("debug") })
	stderr := &lockedLogBuffer{}
	t.Cleanup(utils.SetStdLogger(zerolog.New(stderr).Level(zerolog.InfoLevel)))

	h := namedReleaseHarness(t)
	sub := h.subscribe("ws-1")
	h.unsubscribe(sub)

	require.Eventually(t, func() bool { return strings.Contains(stderr.String(), `"event":"subscription_end"`) },
		10*time.Second, 10*time.Millisecond, "a router at info wrote no subscription_end")
	require.Equal(t, 1, strings.Count(stderr.String(), `"event":"subscription_end"`))
	require.NotContains(t, stderr.String(), "DirectWS: subscription started")
}
