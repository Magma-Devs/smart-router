package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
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
