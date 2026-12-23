package chainlib

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// failingSubscriptionManager fails every subscribe with subscribeErr and every unsubscribe with
// unsubscribeErr.
type failingSubscriptionManager struct {
	WSSubscriptionManager
	subscribeErr, unsubscribeErr error
}

func (m failingSubscriptionManager) StartSubscription(context.Context, ProtocolMessage, string, string, string, *metrics.RelayMetrics) (*pairingtypes.RelayReply, <-chan *pairingtypes.RelayReply, error) {
	return nil, nil, m.subscribeErr
}

func (m failingSubscriptionManager) Unsubscribe(context.Context, ProtocolMessage, string, string, string, *metrics.RelayMetrics) ([]byte, error) {
	return nil, m.unsubscribeErr
}

// UnsubscribeAll runs when the connection closes; there is nothing to tear down.
func (failingSubscriptionManager) UnsubscribeAll(context.Context, string, string, string, *metrics.RelayMetrics) error {
	return nil
}

// unsubscribeRelayMessage is an eth_unsubscribe as the ingress hands it to the manager.
type unsubscribeRelayMessage struct{ subscribeRelayMessage }

func (unsubscribeRelayMessage) GetParseDirective() *spectypes.ParseDirective {
	return &spectypes.ParseDirective{FunctionTag: spectypes.FUNCTION_TAG_UNSUBSCRIBE}
}

func (unsubscribeRelayMessage) GetApi() *spectypes.Api {
	return &spectypes.Api{Name: "eth_unsubscribe"}
}

// dialFailingSubscriptions serves manager behind the real JSON-RPC listener. A frame naming
// eth_unsubscribe is parsed as an unsubscribe, any other as a subscribe.
func dialFailingSubscriptions(t *testing.T, manager WSSubscriptionManager) *websocket.Conn {
	t.Helper()
	relay := newWSRelay()
	relay.parse = func(call relayCall) (ProtocolMessage, error) {
		if strings.Contains(call.req, "eth_unsubscribe") {
			return unsubscribeRelayMessage{}, nil
		}
		return subscribeRelayMessage{}, nil
	}
	serveCtx, cancelServe := context.WithCancel(context.Background())
	t.Cleanup(cancelServe)
	logger, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	listener, addr := startTestJsonRPCListenerWithSubscriptions(t, serveCtx, "/health", relay, logger, manager)
	t.Cleanup(func() {
		shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelShutdown()
		_ = listener.Shutdown(shutdownCtx)
	})
	client, _, err := websocket.DefaultDialer.Dial("ws://"+addr+"/ws", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// failureAnswer sends frame and reads the {"Error_Received": ...} answer: the GUID and the text.
func failureAnswer(t *testing.T, client *websocket.Conn, frame string) (raw, guid, message string) {
	t.Helper()
	require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte(frame)))
	_ = client.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, reply, err := client.ReadMessage()
	require.NoError(t, err, "every failed request is answered")
	var outer struct {
		ErrorReceived string `json:"Error_Received"`
	}
	require.NoError(t, json.Unmarshal(reply, &outer), string(reply))
	var inner struct {
		ErrorGUID string `json:"Error_GUID"`
		Error     string `json:"Error"`
	}
	require.NoError(t, json.Unmarshal([]byte(outer.ErrorReceived), &inner), string(reply))
	return string(reply), inner.ErrorGUID, inner.Error
}

// A WebSocket subscribe or unsubscribe that fails is answered with a sentence the router wrote and
// the request's GUID. A refusal the manager marks as the router's own (SubscriptionRefusedByRouter)
// keeps its text, with any secret in it withheld, and nothing around it reaches the client. An
// upstream that turned the subscribe away with 429 is named as rate limiting, in the router's words.
// Any other failure is answered with a fixed sentence: the endpoint's address and the transport's
// text stay in the log. A failure whose text reads like a closed socket is answered too. With errors
// masked, every failure is answered with the fixed sentence alone.
func TestWebSocketSubscriptionFailure_IsAnsweredWithTheRoutersSentence(t *testing.T) {
	const (
		endpointAddress   = "192.0.2.10:7001"
		subscribeFailed   = "could not start subscription"
		unsubscribeFailed = "upstream unsubscribe failed"
		unsubscribeFrame  = `{"jsonrpc":"2.0","method":"eth_unsubscribe","params":["0x1"],"id":2}`
	)
	refusal := NewSubscriptionRefusedByRouter(errors.New("subscription rate limit exceeded: max 10 subscriptions per minute"))
	cases := []struct {
		name   string
		frame  string
		err    error
		answer string
		masked string
	}{
		{
			"a dial the endpoint refused", subscribeFrame,
			fmt.Errorf("failed to get WebSocket connection: failed to dial WebSocket %s: dial tcp %s: connect: connection refused", endpointAddress, endpointAddress),
			subscribeFailed, subscribeFailed,
		},
		{
			"a name that does not resolve", subscribeFrame,
			errors.New("failed to get WebSocket connection: failed to dial WebSocket upstream.invalid:7001: dial tcp: lookup upstream.invalid: no such host"),
			subscribeFailed, subscribeFailed,
		},
		{
			"the endpoint's own refusal", subscribeFrame,
			errors.New("failed to create upstream subscription: upstream rejected subscribe: upstream 192.0.2.10:7001 is not available"),
			subscribeFailed, subscribeFailed,
		},
		{
			"an upstream socket that closed", subscribeFrame,
			errors.New("failed to create upstream subscription: websocket: close 1006 (abnormal closure): unexpected EOF"),
			subscribeFailed, subscribeFailed,
		},
		{
			"an upstream that turned the connection away with 429", subscribeFrame,
			fmt.Errorf("failed to get WebSocket connection: failed to dial WebSocket %s: %w", endpointAddress, &common.RateLimitedError{RetryAfter: 2 * time.Second}),
			"could not start subscription ErrMsg: the upstream is rate limiting subscriptions (HTTP status 429 Too Many Requests)", subscribeFailed,
		},
		{
			"the router's own refusal", subscribeFrame, refusal,
			"could not start subscription ErrMsg: subscription rate limit exceeded: max 10 subscriptions per minute", subscribeFailed,
		},
		{
			"the router's own refusal inside text naming an endpoint", subscribeFrame,
			fmt.Errorf("attempt on %s: %w", endpointAddress, refusal),
			"could not start subscription ErrMsg: subscription rate limit exceeded: max 10 subscriptions per minute", subscribeFailed,
		},
		{
			"an unsubscribe the endpoint did not confirm", unsubscribeFrame,
			fmt.Errorf("upstream unsubscribe failed: write tcp 192.0.2.20:51234->%s: write: broken pipe", endpointAddress),
			unsubscribeFailed, unsubscribeFailed,
		},
		{
			"an unsubscribe the router refused", `{"jsonrpc":"2.0","method":"eth_unsubscribe","params":[],"id":2}`,
			NewSubscriptionRefusedByRouter(errors.New("failed to extract subscription ID: no params")),
			"failed to extract subscription ID: no params", unsubscribeFailed,
		},
	}
	for _, masked := range []string{"false", "true"} {
		for _, c := range cases {
			t.Run(fmt.Sprintf("masked=%s/%s", masked, c.name), func(t *testing.T) {
				previous := metrics.ReturnMaskedErrors
				metrics.ReturnMaskedErrors = masked
				t.Cleanup(func() { metrics.ReturnMaskedErrors = previous })

				manager := failingSubscriptionManager{subscribeErr: c.err, unsubscribeErr: c.err}
				raw, guid, message := failureAnswer(t, dialFailingSubscriptions(t, manager), c.frame)
				require.NotEmpty(t, guid, "the answer carries the request's GUID: %s", raw)
				want := c.answer
				if masked == "true" {
					want = c.masked
				}
				require.Equal(t, want, message, raw)
				// The GUID is a random number, whose digits can hold a port's.
				withoutGUID := strings.ReplaceAll(raw, guid, "")
				for _, text := range []string{"192.0.2.10", "7001", "upstream.invalid", "192.0.2.20", "not available", "broken pipe", "retry after"} {
					require.NotContains(t, withoutGUID, text)
				}
			})
		}
	}
}

// A refusal's sentence can quote the client's request, so a url in it is withheld, as in every
// answer the router writes (common.RedactAddresses).
func TestWebSocketSubscriptionFailure_ARefusalsSecretsAreWithheld(t *testing.T) {
	const key = "0123456789abcdef0123456789abcdef"
	manager := failingSubscriptionManager{subscribeErr: NewSubscriptionRefusedByRouter(
		fmt.Errorf("the subscribe request cannot be built: params name wss://rpc.example.invalid/v3/%s", key))}
	raw, _, message := failureAnswer(t, dialFailingSubscriptions(t, manager), subscribeFrame)
	require.True(t, strings.HasPrefix(message, "could not start subscription ErrMsg: the subscribe request cannot be built: params name "), raw)
	require.NotContains(t, raw, key)
}

// A refusal's sentence names no address, as no answer the router writes does: a url in it, its host
// included, and an IP address with its port are written [address] (common.RedactAddresses).
func TestWebSocketSubscriptionFailure_ARefusalNamesNoAddress(t *testing.T) {
	manager := failingSubscriptionManager{subscribeErr: NewSubscriptionRefusedByRouter(
		errors.New("the subscribe request cannot be built: params name wss://rpc.example.invalid:8546/ws and 192.0.2.7:8545"))}
	raw, _, message := failureAnswer(t, dialFailingSubscriptions(t, manager), subscribeFrame)
	require.Equal(t, "could not start subscription ErrMsg: the subscribe request cannot be built: params name [address] and [address]", message, raw)
	require.NotContains(t, raw, "rpc.example.invalid")
	require.NotContains(t, raw, "192.0.2.7")
}
