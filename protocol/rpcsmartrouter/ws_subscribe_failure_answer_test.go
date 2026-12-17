package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/stretchr/testify/require"
)

// closedLocalPort is a local TCP port nothing listens on.
func closedLocalPort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr, ok := listener.Addr().(*net.TCPAddr)
	require.True(t, ok)
	require.NoError(t, listener.Close())
	return addr.Port
}

// resettingNode is a WebSocket endpoint that accepts the connection, reads the first request on it
// and resets the connection, so the router's read of the answer fails with the socket's addresses
// in its text. It returns the endpoint's url and the spellings of its address.
func resettingNode(t *testing.T) (string, []string) {
	t.Helper()
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		_, _, _ = conn.ReadMessage()
		if tcp, ok := conn.UnderlyingConn().(*net.TCPConn); ok {
			_ = tcp.SetLinger(0) // the close sends a reset
		}
		_ = conn.UnderlyingConn().Close()
	}))
	t.Cleanup(server.Close)
	host := strings.TrimPrefix(server.URL, "http://")
	_, port, err := net.SplitHostPort(host)
	require.NoError(t, err)
	return "ws://" + host, []string{host, ":" + port}
}

// requireNoAddress fails when text holds any of addresses as a whole: not followed by a letter, a
// digit or an underscore, so the port in "127.0.0.1:1" is not matched inside a longer one.
func requireNoAddress(t *testing.T, text string, addresses []string, msg string) {
	t.Helper()
	for _, address := range addresses {
		require.NotRegexp(t, regexp.QuoteMeta(address)+`\b`, text, msg)
	}
}

// subscriptionFailureEnvelope reads the {"Error_Received": ...} frame a failed subscribe or
// unsubscribe is answered with: the request's GUID and the sentence the client is told.
func subscriptionFailureEnvelope(t *testing.T, frame string) (guid, message string) {
	t.Helper()
	var outer struct {
		ErrorReceived string `json:"Error_Received"`
	}
	require.NoError(t, json.Unmarshal([]byte(frame), &outer), frame)
	var inner struct {
		ErrorGUID string `json:"Error_GUID"`
		Error     string `json:"Error"`
	}
	require.NoError(t, json.Unmarshal([]byte(outer.ErrorReceived), &inner), frame)
	require.NotEmpty(t, inner.ErrorGUID, "the frame carries the request's GUID: %s", frame)
	return inner.ErrorGUID, inner.Error
}

// requestLines are the log lines written since seen that carry guid, the request's GUID, relay_end
// among them.
func requestLines(seen int, guid string) []string {
	var lines []string
	for i, record := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 200000) {
		if i < seen {
			continue
		}
		if line := strings.TrimSpace(string(record)); strings.Contains(line, guid) {
			lines = append(lines, line)
		}
	}
	return lines
}

// A subscribe the router cannot start is answered, through the real WebSocket listener, with the
// router's own sentence and the request's GUID, whatever the endpoint is and however it failed: a
// url by IP or by name with nothing listening, a name that does not resolve, an endpoint that turns
// the connection away, and one that answers the subscribe with an error of its own. The client frame
// names no endpoint and carries none of the endpoint's text. The request's log lines and its
// relay_end keep the reason, with an IP address written [address] and the endpoint's host written
// as relay_end names the upstream, by provider (common.WithNodeAddressAs).
func TestWebSocketSubscribeFailure_TheClientIsAnsweredWithTheRoutersSentence(t *testing.T) {
	type endpoint struct {
		url string
		// address is every spelling of the endpoint's address the reason could carry, each matched
		// as a whole (requireNoAddress). The client's own address is 127.0.0.1 too, so an address on
		// the loopback is spelled with its port.
		address []string
		// answer is text from the endpoint's own answer, which only the log and relay_end keep.
		answer []string
	}
	mockNode := func(t *testing.T) (*mockSubscriptionServer, []string) {
		node := newMockSubscriptionServer()
		node.messageInterval = time.Hour
		t.Cleanup(node.Close)
		host := strings.TrimPrefix(node.URL(), "ws://")
		_, port, err := net.SplitHostPort(host)
		require.NoError(t, err)
		return node, []string{host, ":" + port}
	}
	cases := []struct {
		name string
		node func(t *testing.T) endpoint
		// redacted marks a reason that names an IP address, which relay_end writes [address]; named
		// marks one that names the endpoint's host, which relay_end writes as it names the upstream,
		// by provider.
		redacted, named bool
	}{
		// Port 1 is closed and is never a port the system hands a socket of this test, the client's
		// or the listener's, whose addresses are in the request's log lines.
		{"an IP nothing listens on", func(t *testing.T) endpoint {
			return endpoint{url: "ws://127.0.0.1:1", address: []string{"127.0.0.1:1"}}
		}, true, false},
		{"a name nothing listens on", func(t *testing.T) endpoint {
			return endpoint{url: "ws://localhost:1", address: []string{"localhost", "127.0.0.1:1", "[::1]:1"}}
		}, true, false},
		{"a name that does not resolve", func(t *testing.T) endpoint {
			return endpoint{url: "ws://subscribe-node.invalid:7002", address: []string{"subscribe-node.invalid", ":7002"}}
		}, false, true},
		{"an endpoint that turns the connection away", func(t *testing.T) endpoint {
			node, address := mockNode(t)
			node.setRefusing(true)
			return endpoint{url: node.URL(), address: address}
		}, false, false},
		{"an endpoint that resets the connection on the subscribe", func(t *testing.T) endpoint {
			url, address := resettingNode(t)
			return endpoint{url: url, address: address}
		}, true, false},
		{"an endpoint that refuses the subscribe naming an address", func(t *testing.T) endpoint {
			node, address := mockNode(t)
			node.subscribeRefusal.Store(&rpcclient.JsonError{Code: -32000, Message: "upstream 192.0.2.30:7003 is not available"})
			return endpoint{url: node.URL(), address: address, answer: []string{"192.0.2.30", "not available"}}
		}, true, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			read := captureRelayEnds(t)
			node := c.node(t)
			manager := newRelayEndSubscriptionManager(t, "ETH1", node.url)
			dial := serveRelayEndSubscriptions(t, newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t)), manager)
			client := dial()

			seenLines := len(utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 200000))
			seen := len(read())
			frame := relayEndExchange(t, client, `{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}`)
			guid, message := subscriptionFailureEnvelope(t, frame)
			require.Equal(t, "could not start subscription", message, "the client is told the router's sentence: %s", frame)
			requireNoAddress(t, frame, node.address, "the client frame names the endpoint")
			for _, text := range node.answer {
				require.NotContains(t, frame, text, "the client frame carries the endpoint's text")
			}

			events := newRelayEndsSince(read, seen)
			require.Len(t, events, 1, "one relay_end for the subscribe")
			require.Contains(t, events[0], guid, "relay_end is the request's")
			if c.redacted {
				require.Contains(t, events[0], "[address]", "relay_end keeps the reason, with the address replaced: %s", events[0])
			}
			if c.named {
				var event struct {
					Error string `json:"error"`
				}
				require.NoError(t, json.Unmarshal([]byte(events[0]), &event), events[0])
				require.Contains(t, event.Error, manager.endpointNames.name(node.url), "relay_end keeps the reason, with the host written as the upstream's name: %s", events[0])
			}
			lines := requestLines(seenLines, guid)
			require.GreaterOrEqual(t, len(lines), 3, "the request's log lines: %v", lines)
			for _, line := range lines {
				requireNoAddress(t, line, node.address, "a log line of the request names the endpoint")
			}
		})
	}
}

// relay_end's attempt quotes the endpoint's answer to a refused subscribe with the node named as the
// attempt's error names it: an IP address as [address], the endpoint's host as relay_end names the
// upstream, by provider. The endpoint is by IP or by name, named in the answer's message or in an
// internal error's data.
func TestWebSocketSubscribeFailure_RelayEndQuotesTheEndpointsAnswerWithItsAddressReplaced(t *testing.T) {
	answers := []struct {
		name string
		// answer is the endpoint's refusal, naming the node as node.
		answer func(node string) *rpcclient.JsonError
	}{
		{"in its message", func(node string) *rpcclient.JsonError {
			return &rpcclient.JsonError{Code: -32000, Message: "upstream " + node + " is not available"}
		}},
		{"in an internal error's data", func(node string) *rpcclient.JsonError {
			return &rpcclient.JsonError{Code: -32603, Message: "Internal error", Data: "dial tcp " + node + ": connect: connection refused"}
		}},
	}
	for _, byName := range []bool{false, true} {
		for _, a := range answers {
			name := "by IP " + a.name
			if byName {
				name = "by name " + a.name
			}
			t.Run(name, func(t *testing.T) {
				read := captureRelayEnds(t)
				node := newMockSubscriptionServer()
				node.messageInterval = time.Hour
				t.Cleanup(node.Close)
				host := strings.TrimPrefix(node.URL(), "ws://")
				_, port, err := net.SplitHostPort(host)
				require.NoError(t, err)
				url, named, address := node.URL(), host, []string{host, ":" + port}
				if byName {
					url, named = "ws://localhost:"+port, "localhost:"+port
					address = append(address, "localhost")
				}
				node.subscribeRefusal.Store(a.answer(named))
				manager := newRelayEndSubscriptionManager(t, "ETH1", url)
				dial := serveRelayEndSubscriptions(t, newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t)), manager)
				client := dial()

				seenLines := len(utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 200000))
				seen := len(read())
				frame := relayEndExchange(t, client, `{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}`)
				guid, message := subscriptionFailureEnvelope(t, frame)
				require.Equal(t, "could not start subscription", message, "the client is told the router's sentence: %s", frame)

				events := newRelayEndsSince(read, seen)
				require.Len(t, events, 1, "one relay_end for the subscribe")
				var event struct {
					Error    string `json:"error"`
					Attempts []struct {
						Upstream string `json:"upstream"`
						Message  string `json:"message"`
					} `json:"attempts"`
				}
				require.NoError(t, json.Unmarshal([]byte(events[0]), &event), events[0])
				require.Len(t, event.Attempts, 1, events[0])
				upstream := manager.endpointNames.name(url)
				require.Equal(t, upstream, event.Attempts[0].Upstream)
				nodeName := "[address]"
				if byName {
					nodeName = upstream
				}
				quoted := a.answer(nodeName)
				require.Equal(t, common.JSONRPCErrorText(quoted.Code, quoted.Message, quoted.Data), event.Attempts[0].Message,
					"the attempt quotes the answer, naming the node as relay_end names it: %s", events[0])
				require.Contains(t, event.Error, quoted.Message, "the error names the node as the attempt does: %s", events[0])
				lines := requestLines(seenLines, guid)
				require.GreaterOrEqual(t, len(lines), 3, "the request's log lines: %v", lines)
				for _, line := range lines {
					requireNoAddress(t, line, address, "a log line of the request names the endpoint")
				}
			})
		}
	}
}

// A subscribe the router refuses itself, before it chooses an endpoint, keeps the answer it always
// had: the client learns what to change. Here the params name no subscription the router can send.
// With errors masked, the client is told the fixed sentence alone.
func TestWebSocketSubscribeFailure_TheRoutersOwnRefusalKeepsItsSentence(t *testing.T) {
	for masked, want := range map[string]string{
		"false": `could not start subscription ErrMsg: the subscribe request cannot be built: a params object names its subscription with a string "query"`,
		"true":  "could not start subscription",
	} {
		t.Run("masked="+masked, func(t *testing.T) {
			previous := metrics.ReturnMaskedErrors
			metrics.ReturnMaskedErrors = masked
			t.Cleanup(func() { metrics.ReturnMaskedErrors = previous })
			node := newMockSubscriptionServer()
			node.messageInterval = time.Hour
			t.Cleanup(node.Close)
			manager := newRelayEndSubscriptionManager(t, "ETH1", node.URL())
			dial := serveRelayEndSubscriptions(t, newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t)), manager)

			frame := relayEndExchange(t, dial(), `{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":{"topic":"newHeads"}}`)
			_, message := subscriptionFailureEnvelope(t, frame)
			require.Equal(t, want, message)
			require.Empty(t, node.ObservedMethods(), "the router refused it before sending anything")
		})
	}
}

// A chain whose WebSocket endpoints are all gone from selection refuses the subscribe itself, and
// the client is told that no endpoint is available, as the router words it.
func TestWebSocketSubscribeFailure_NoEndpointLeftIsTold(t *testing.T) {
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), spectypes.APIInterfaceJsonRPC, "ETH1", spectypes.APIInterfaceJsonRPC, nil, nil, nil, nil)
	t.Cleanup(manager.Close)
	dial := serveRelayEndSubscriptions(t, newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t)), manager)

	frame := relayEndExchange(t, dial(), `{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}`)
	_, message := subscriptionFailureEnvelope(t, frame)
	require.Equal(t, "could not start subscription ErrMsg: failed to select WebSocket endpoint: no WebSocket endpoints available (primary and backup both exhausted)", message)
}

// An endpoint that turns the WebSocket connection away with 429 makes the subscribe fail, and the
// client is told the upstream is rate limiting subscriptions, with the status, in the router's words.
// Nothing else from the endpoint reaches the client; relay_end keeps the reason.
func TestWebSocketSubscribeFailure_AnUpstreamRateLimitIsNamed(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "1")
		http.Error(w, "slow down, quota 7f3a exceeded", http.StatusTooManyRequests)
	}))
	t.Cleanup(server.Close)
	host := strings.TrimPrefix(server.URL, "http://")
	_, port, err := net.SplitHostPort(host)
	require.NoError(t, err)

	read := captureRelayEnds(t)
	manager := newRelayEndSubscriptionManager(t, "ETH1", "ws://"+host)
	dial := serveRelayEndSubscriptions(t, newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t)), manager)

	seen := len(read())
	frame := relayEndExchange(t, dial(), `{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}`)
	_, message := subscriptionFailureEnvelope(t, frame)
	require.Equal(t, "could not start subscription ErrMsg: the upstream is rate limiting subscriptions (HTTP status 429 Too Many Requests)", message)
	require.Contains(t, strings.ToLower(frame), "too many requests")
	requireNoAddress(t, frame, []string{":" + port}, "the client frame names the endpoint")
	for _, text := range []string{"7f3a", "retry after"} {
		require.NotContains(t, frame, text)
	}
	events := newRelayEndsSince(read, seen)
	require.Len(t, events, 1, "one relay_end for the subscribe")
	require.Contains(t, events[0], "429", "relay_end keeps the reason: %s", events[0])
	requireNoAddress(t, events[0], []string{":" + port}, "relay_end names the endpoint")
}

// Every subscribe and unsubscribe the manager refuses itself, before it chooses an endpoint, is
// marked as the router's own refusal (chainlib.SubscriptionRefusedByRouter), with its text as it
// was, so the client is told it. A failure at the endpoint is not marked.
func TestWebSocketSubscriptionRefusals_AreMarkedAsTheRoutersOwn(t *testing.T) {
	limits := func(edit func(*SubscriptionLimits)) *WebsocketConfig {
		config := DefaultWebsocketConfig()
		edit(&config.SubscriptionLimits)
		return config
	}
	newManager := func(t *testing.T, config *WebsocketConfig) *DirectWSSubscriptionManager {
		manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "ETH1", "jsonrpc",
			[]*common.NodeUrl{{Url: "ws://127.0.0.1:" + strconv.Itoa(closedLocalPort(t))}}, nil, nil, config)
		t.Cleanup(manager.Close)
		return manager
	}
	subscribe := func(manager chainlib.WSSubscriptionManager, params interface{}) error {
		_, _, err := manager.StartSubscription(context.Background(), &mockWSProtocolMessage{method: "eth_subscribe", params: params}, "dapp", "10.0.0.1", "ws-1", nil)
		return err
	}
	unsubscribe := func(manager chainlib.WSSubscriptionManager, params interface{}) error {
		_, err := manager.Unsubscribe(context.Background(), &mockWSProtocolMessage{method: "eth_unsubscribe", params: params}, "dapp", "10.0.0.1", "ws-1", nil)
		return err
	}
	cases := []struct {
		name string
		err  func(t *testing.T) error
		text string
	}{
		{"params that do not marshal", func(t *testing.T) error {
			return subscribe(newManager(t, nil), []interface{}{make(chan int)})
		}, "could not marshal params"},
		{"params the subscribe cannot be built from", func(t *testing.T) error {
			return subscribe(newManager(t, nil), map[string]interface{}{"topic": "newHeads"})
		}, "the subscribe request cannot be built"},
		{"the client's subscribes per minute", func(t *testing.T) error {
			manager := newManager(t, limits(func(l *SubscriptionLimits) { l.SubscriptionsPerMinutePerClient = 1 }))
			_ = subscribe(manager, []interface{}{"newHeads"})
			return subscribe(manager, []interface{}{"newHeads"})
		}, "subscription rate limit exceeded"},
		{"the client's subscriptions", func(t *testing.T) error {
			return subscribe(newManager(t, limits(func(l *SubscriptionLimits) {
				l.MaxSubscriptionsPerClient, l.PerClientLimitEnforcement = 0, "reject"
			})), []interface{}{"newHeads"})
		}, "subscription limit exceeded"},
		{"every client's subscriptions", func(t *testing.T) error {
			return subscribe(newManager(t, limits(func(l *SubscriptionLimits) {
				l.MaxTotalSubscriptions, l.TotalLimitEnforcement = 0, "reject"
			})), []interface{}{"newHeads"})
		}, "global subscription limit exceeded"},
		{"a chain with no WebSocket endpoint", func(t *testing.T) error {
			return subscribe(NewNoOpWSSubscriptionManager("ETH1", "jsonrpc"), []interface{}{"newHeads"})
		}, "WebSocket subscriptions not available"},
		{"an unsubscribe that names no subscription id", func(t *testing.T) error {
			return unsubscribe(newManager(t, nil), []interface{}{})
		}, "failed to extract subscription ID"},
		{"the client's unsubscribes per minute", func(t *testing.T) error {
			manager := newManager(t, limits(func(l *SubscriptionLimits) { l.UnsubscribesPerMinutePerClient = 1 }))
			_ = unsubscribe(manager, []interface{}{"0x1"})
			return unsubscribe(manager, []interface{}{"0x1"})
		}, "unsubscribe rate limit exceeded"},
		{"no endpoint left to choose", func(t *testing.T) error {
			manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "ETH1", "jsonrpc", nil, nil, nil, nil)
			t.Cleanup(manager.Close)
			return subscribe(manager, []interface{}{"newHeads"})
		}, "no WebSocket endpoints available"},
		{"an unsubscribe on a chain with no WebSocket endpoint", func(t *testing.T) error {
			return unsubscribe(NewNoOpWSSubscriptionManager("ETH1", "jsonrpc"), []interface{}{"0x1"})
		}, "WebSocket subscriptions not available"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := c.err(t)
			var refused *chainlib.SubscriptionRefusedByRouter
			require.ErrorAs(t, err, &refused, "%v", err)
			require.Contains(t, refused.Error(), c.text)
			require.Equal(t, err.Error(), refused.Error(), "the refusal's text is as it was")
		})
	}

	t.Run("a dial the endpoint refused", func(t *testing.T) {
		port := strconv.Itoa(closedLocalPort(t))
		manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "ETH1", "jsonrpc",
			[]*common.NodeUrl{{Url: "ws://127.0.0.1:" + port}}, nil, nil, nil)
		t.Cleanup(manager.Close)
		err := subscribe(manager, []interface{}{"newHeads"})
		require.Error(t, err)
		require.False(t, errors.As(err, new(*chainlib.SubscriptionRefusedByRouter)), "a failure at the endpoint is not the router's refusal: %v", err)
		require.NotContains(t, err.Error(), port, "the endpoint's address is written [address]")
		require.Contains(t, err.Error(), "dial tcp [address]: connect: connection refused")
	})
}

// An unsubscribe whose call the endpoint cuts off with a reset is answered with the router's
// sentence, and its relay_end and the request's log lines write the endpoint's address as
// [address]. The client's subscription still ends.
func TestWebSocketUnsubscribeFailure_TheClientIsAnsweredWithTheRoutersSentence(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		for {
			_, frame, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var request struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
			}
			_ = json.Unmarshal(frame, &request)
			if request.Method != "eth_subscribe" {
				if tcp, ok := conn.UnderlyingConn().(*net.TCPConn); ok {
					_ = tcp.SetLinger(0) // the close sends a reset
				}
				_ = conn.UnderlyingConn().Close()
				return
			}
			_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"jsonrpc":"2.0","id":`+string(request.ID)+`,"result":"0xabc"}`))
		}
	}))
	t.Cleanup(server.Close)
	host := strings.TrimPrefix(server.URL, "http://")
	_, port, err := net.SplitHostPort(host)
	require.NoError(t, err)

	read := captureRelayEnds(t)
	manager := newRelayEndSubscriptionManager(t, "ETH1", "ws://"+host)
	dial := serveRelayEndSubscriptions(t, newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t)), manager)
	client := dial()
	id := relayEndSubscriptionID(t, relayEndExchange(t, client, `{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}`))

	seenLines := len(utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 200000))
	seen := len(read())
	frame := relayEndExchange(t, client, `{"jsonrpc":"2.0","id":2,"method":"eth_unsubscribe","params":["`+id+`"]}`)
	guid, message := subscriptionFailureEnvelope(t, frame)
	require.Equal(t, "upstream unsubscribe failed", message, "the client is told the router's sentence: %s", frame)
	requireNoAddress(t, frame, []string{":" + port}, "the client frame names the endpoint")

	events := newRelayEndsSince(read, seen)
	require.Len(t, events, 1, "one relay_end for the unsubscribe")
	require.Contains(t, events[0], "[address]", "relay_end keeps the reason, with the address replaced: %s", events[0])
	for _, line := range requestLines(seenLines, guid) {
		requireNoAddress(t, line, []string{":" + port}, "a log line of the request names the endpoint")
	}
	require.Eventually(t, func() bool { return manager.totalSubscriptions.Load() == 0 }, 5*time.Second, 5*time.Millisecond,
		"the client's subscription ends")
}
