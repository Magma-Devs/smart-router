package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
)

// The config loader refuses a provider with no name, on the primary and the backup lists alike, so
// every upstream a relay is sent to has one: its session's address, which the sender writes as the
// provider of its result and relay_end writes as served_by and attempts[].upstream.
func TestParseStaticProviderEndpoints_RefusesAProviderWithNoName(t *testing.T) {
	for _, list := range []string{common.DirectRPCConfigName, common.BackupDirectRPCConfigName} {
		config := list + `:
  - chain-id: ETH1
    api-interface: jsonrpc
    node-urls:
      - url: https://eth.example
`
		v := viper.New()
		v.SetConfigType("yaml")
		require.NoError(t, v.ReadConfig(strings.NewReader(config)))

		_, err := ParseStaticProviderEndpoints(v, list)
		require.Error(t, err, list)
		require.Contains(t, err.Error(), "provider name cannot be empty", list)
	}
}

// unnamedUpstreamSecret is a key-shaped host label. It is built at run time so that no key-shaped
// literal is in the source.
var unnamedUpstreamSecret = "apikey" + strings.Repeat("7f", 8)

// A subscription manager names a node url by the provider name the router gives it for that url. A
// url it holds no name for is named by its fingerprint, the url label of the url's per-url series,
// in relay_end's served_by and attempts[].upstream alike, and nothing of the url reaches the line.
func TestRelayEnd_SubscriptionUpstreamWithNoNameIsItsURLFingerprint(t *testing.T) {
	nodeURL := "wss://" + unnamedUpstreamSecret + ".mainnet.vendor.example/ws"
	fingerprint := metrics.URLFingerprint(nodeURL)
	server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t))
	subscribe, err := server.ParseRelay(context.Background(), "", `{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}`, http.MethodPost, relayEndNoCustomerID, "", nil)
	require.NoError(t, err)

	var otherNames subscriptionEndpointNames
	otherNames.set(map[string]string{"wss://other.vendor.example/ws": "node-other"})
	for name, names := range map[string]*subscriptionEndpointNames{
		"a manager given no names":            {},
		"a manager given no name for the url": &otherNames,
	} {
		t.Run(name, func(t *testing.T) {
			upstream := names.name(nodeURL)
			require.Equal(t, fingerprint, upstream)

			read := captureRelayEnds(t)
			start := time.Now()
			emit := func(guid uint64, record func(*chainlib.SubscriptionUpstream), err error) map[string]any {
				ctx := chainlib.WithSubscriptionUpstream(utils.WithUniqueIdentifier(context.Background(), guid))
				record(chainlib.SubscriptionUpstreamFrom(ctx))
				seen := len(read())
				emitRelayEnd(server.buildSubscriptionRelayEnd(ctx, subscribe, start, err))
				events := newRelayEndsSince(read, seen)
				require.Len(t, events, 1)
				require.NotContains(t, events[0], unnamedUpstreamSecret, "the line holds nothing of the node url")
				require.NotContains(t, events[0], "vendor.example", "the line holds nothing of the node url")
				var event map[string]any
				require.NoError(t, json.Unmarshal([]byte(events[0]), &event), events[0])
				return event
			}

			joined := emit(1, func(u *chainlib.SubscriptionUpstream) { u.Joined(upstream) }, nil)
			require.Equal(t, fingerprint, joined["served_by"])

			refusal := fmt.Errorf("upstream rejected subscribe: %w", &rpcclient.JsonError{Code: -32601, Message: "the method eth_subscribe does not exist/is not available"})
			refused := emit(2, func(u *chainlib.SubscriptionUpstream) { u.Sent(upstream, start, time.Millisecond, refusal) },
				fmt.Errorf("failed to create upstream subscription: %w", refusal))
			attempts, ok := refused["attempts"].([]any)
			require.True(t, ok, "a refused subscribe lists its attempt")
			require.Len(t, attempts, 1)
			attempt, ok := attempts[0].(map[string]any)
			require.True(t, ok)
			require.Equal(t, fingerprint, attempt["upstream"])
		})
	}
}

// The WebSocket manager itself names an upstream it holds no name for by the url's fingerprint.
func TestWSSubscription_UpstreamWithNoNameIsItsURLFingerprint(t *testing.T) {
	node := newMockSubscriptionServer()
	node.messageInterval = time.Hour
	t.Cleanup(node.Close)
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), spectypes.APIInterfaceJsonRPC, "ETH1", spectypes.APIInterfaceJsonRPC,
		[]*common.NodeUrl{{Url: node.URL()}}, nil, nil, nil)
	t.Cleanup(manager.Close)

	ctx := chainlib.WithSubscriptionUpstream(utils.WithUniqueIdentifier(context.Background(), 1))
	msg := &mockWSProtocolMessageWithRawData{
		mockWSProtocolMessage: mockWSProtocolMessage{method: "eth_subscribe", params: []interface{}{"newHeads"}},
		rawData:               []byte(`{"jsonrpc":"2.0","method":"eth_subscribe","params":["newHeads"],"id":1}`),
	}
	_, _, err := manager.StartSubscription(ctx, msg, "dapp", "203.0.113.7", "conn-1", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = manager.UnsubscribeAll(context.Background(), "dapp", "203.0.113.7", "conn-1", nil) })

	record := chainlib.SubscriptionUpstreamFrom(ctx).Record()
	require.True(t, record.Sent)
	require.Equal(t, metrics.URLFingerprint(node.URL()), record.Upstream)
}

// A sender built without a provider name names its upstream by its url's fingerprint, never "",
// which relaycore reads as a cache answer.
func TestDirectRPCRelaySender_WithNoNameIsItsURLFingerprint(t *testing.T) {
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":"0x10"}`))
	}))
	t.Cleanup(node.Close)
	conn, err := routersession.NewDirectRPCConnection(context.Background(), common.NodeUrl{Url: node.URL}, 5, "")
	require.NoError(t, err)

	sender := &DirectRPCRelaySender{directConnection: conn}
	result, err := sender.SendDirectRelay(context.Background(), createMockChainMessage(t, `{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}`), 5*time.Second)
	require.NoError(t, err)
	require.Equal(t, metrics.URLFingerprint(node.URL), result.ProviderInfo.ProviderAddress)
}

// A subscribe whose connection fails names the node in relay_end's error and in its attempt's
// message as relay_end names the upstream: by its provider name, or by its url's fingerprint with
// none. The client's reply is the router's own sentence. The host is in neither.
func TestRelayEnd_WebSocketSubscribeFailureNamesTheNodeByProvider(t *testing.T) {
	host := unnamedUpstreamSecret + ".mainnet.vendor.invalid"
	nodeURL := "ws://" + host + ":8546/ws"
	for name, names := range map[string]map[string]string{
		"node-ws":                       {nodeURL: "node-ws"},
		metrics.URLFingerprint(nodeURL): nil,
	} {
		t.Run(name, func(t *testing.T) {
			read := captureRelayEnds(t)
			manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), spectypes.APIInterfaceJsonRPC, "ETH1", spectypes.APIInterfaceJsonRPC,
				[]*common.NodeUrl{{Url: nodeURL}}, nil, nil, nil)
			t.Cleanup(manager.Close)
			if names != nil {
				manager.SetEndpointNames(names)
			}
			dial := serveRelayEndSubscriptions(t, newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t)), manager)

			seen := len(read())
			reply := relayEndExchange(t, dial(), `{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}`)
			events := newRelayEndsSince(read, seen)
			require.Len(t, events, 1)
			t.Logf("relay_end: %s", events[0])
			var event map[string]any
			require.NoError(t, json.Unmarshal([]byte(events[0]), &event), events[0])
			attempts, ok := event["attempts"].([]any)
			require.True(t, ok, events[0])
			require.Len(t, attempts, 1)
			attempt, ok := attempts[0].(map[string]any)
			require.True(t, ok)
			require.Equal(t, name, attempt["upstream"])
			require.Contains(t, event["error"], name, "the error names the node as the attempt does")
			require.Contains(t, attempt["message"], name)
			for _, text := range []string{events[0], reply} {
				require.NotContains(t, text, unnamedUpstreamSecret)
				require.NotContains(t, text, "vendor.invalid")
			}
		})
	}
}

// newRelayEndServerOnURL is a real router whose one upstream, name, is at url.
func newRelayEndServerOnURL(t *testing.T, name, url string) *RPCSmartRouterServer {
	t.Helper()
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t))
	connection, err := routersession.NewDirectRPCConnection(context.Background(), common.NodeUrl{Url: url}, 5, "")
	require.NoError(t, err)
	endpoint := &routersession.Endpoint{NetworkAddress: url, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{connection}}
	provider := routersession.NewConsumerSessionWithProvider(name, []*routersession.Endpoint{endpoint}, 100000, 1, 1)
	provider.StaticProvider = true
	require.NoError(t, server.sessionManager.UpdateAllProviders(1, map[uint64]*routersession.ConsumerSessionsWithProvider{0: provider}, nil))
	server.sessionManager.SetConfiguredProviderNames([]string{name})
	return server
}

// A relay whose upstream fails in transport names the node in relay_end's error and attempt
// message and in the error SendRelay returns, as relay_end names the upstream: a host by the
// provider's name, an IP address as [address]. The client's no-answer reply names only the kind of
// failure, never the node (MAG-5200). The error is still classified by what failed.
func TestRelayEnd_TransportErrorNamesTheNodeByProvider(t *testing.T) {
	refused := httptest.NewServer(http.NotFoundHandler())
	refusedURL := refused.URL
	refused.Close()
	for _, tc := range []struct {
		name, url, code, absent, named string
	}{
		{"a DNS failure", "http://" + unnamedUpstreamSecret + ".mainnet.vendor.invalid:8545/", common.RouterErrorDNSFailure.Name, unnamedUpstreamSecret, "node-a"},
		{"a refused connection", refusedURL, common.RouterErrorConnectionRefused.Name, "127.0.0.1", "[address]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			read := captureRelayEnds(t)
			server := newRelayEndServerOnURL(t, "node-a", tc.url)
			seen := len(read())
			result, err := sendRelayEnd(t, server, 9_001, relayEndShortWait, "", relayEndRead)
			require.Error(t, err)
			// The client's reply to a relay no node answered keeps its code and names no node.
			clientFacing := result.GetClientFacing()
			require.NotNil(t, clientFacing, "a transport failure is answered as no answer")
			require.Equal(t, tc.code, clientFacing.RouterErrorName)
			reply := clientFacing.NoAnswerMessage()
			t.Logf("client reply: %s", reply)
			require.True(t, strings.HasPrefix(reply, "no answer from upstream: "), reply)
			require.NotContains(t, reply, tc.named, "the reply names only the kind of failure")
			events := newRelayEndsSince(read, seen)
			require.Len(t, events, 1)
			t.Logf("relay_end: %s", events[0])
			var event map[string]any
			require.NoError(t, json.Unmarshal([]byte(events[0]), &event), events[0])
			require.Equal(t, tc.code, event["error_code"], "classified by what failed")
			attempts, ok := event["attempts"].([]any)
			require.True(t, ok, events[0])
			require.NotEmpty(t, attempts)
			attempt, ok := attempts[0].(map[string]any)
			require.True(t, ok)
			require.Equal(t, "node-a", attempt["upstream"])
			require.Equal(t, tc.code, attempt["error_code"])
			require.Contains(t, attempt["message"], tc.named, "a host is the provider's name, an IP address [address]")
			for _, text := range []string{events[0], err.Error(), reply} {
				require.NotContains(t, text, tc.absent)
				require.NotContains(t, text, "vendor.invalid")
			}
		})
	}
}
