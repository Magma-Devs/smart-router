package rpcsmartrouter

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-5279 end to end: a subscription method over HTTP is refused through the real JSON-RPC and
// Tendermint RPC parsers, before the router's sender or any provider is reached.

// providerRouterOn is threeProviderRouter's router for chainID on apiInterface, with one provider
// whose requests are counted. It is for requests refused before any provider is asked.
func providerRouterOn(t *testing.T, chainID, apiInterface string) (*RPCSmartRouterServer, *atomic.Int64) {
	t.Helper()
	ctx := context.Background()
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, chainID, apiInterface, noop, nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)

	rpcEndpoint := &routersession.RPCEndpoint{ChainID: chainID, ApiInterface: apiInterface}
	csm := routersession.NewConsumerSessionManager(rpcEndpoint, newScoringSpy(chainID), nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage())
	hits := &atomic.Int64{}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(replyUnderRequestID(r, `{"jsonrpc":"2.0","id":1,"result":"0x1"}`))
	}))
	t.Cleanup(upstream.Close)
	connection, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: upstream.URL}, 5, "")
	require.NoError(t, err)
	endpoint := &routersession.Endpoint{NetworkAddress: upstream.URL, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{connection}}
	provider := routersession.NewConsumerSessionWithProvider("node-a", []*routersession.Endpoint{endpoint}, 100000, 1, 1)
	provider.StaticProvider = true
	require.NoError(t, csm.UpdateAllProviders(1, map[uint64]*routersession.ConsumerSessionsWithProvider{0: provider}, nil))

	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	return &RPCSmartRouterServer{
		listenEndpoint:             rpcEndpoint,
		chainParser:                chainParser,
		consistencyConfig:          relaycore.DefaultConsistencyValidationConfig(),
		sessionManager:             csm,
		rpcSmartRouterLogs:         logs,
		smartRouterEndpointMetrics: metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{}),
	}, hits
}

// Ticket test 4: a subscription method over HTTP is refused before any provider is asked, on
// JSON-RPC (eth_subscribe, eth_unsubscribe over POST) and on Tendermint RPC (subscribe, unsubscribe,
// unsubscribe_all over POST, and subscribe as a URI GET). A read over the same listener is still
// relayed. Before, the request went to a provider, and any reply to a subscribe counted as a success.
func TestSubscriptionOverHTTP_IsRefusedBeforeAnyProvider(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct {
		name           string
		chainID        string
		apiInterface   string
		url            string
		body           string
		connectionType string
		refused        bool
	}{
		{"eth_subscribe over POST", "ETH1", spectypes.APIInterfaceJsonRPC, "", `{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}`, http.MethodPost, true},
		{"eth_unsubscribe over POST", "ETH1", spectypes.APIInterfaceJsonRPC, "", `{"jsonrpc":"2.0","id":"u","method":"eth_unsubscribe","params":["0x9cef478923ff08bf67fde6c64013158d"]}`, http.MethodPost, true},
		{"Tendermint subscribe over POST", "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, "", `{"jsonrpc":"2.0","id":1,"method":"subscribe","params":{"query":"tm.event='NewBlock'"}}`, "", true},
		{"Tendermint unsubscribe over POST", "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, "", `{"jsonrpc":"2.0","id":1,"method":"unsubscribe","params":{"query":"tm.event='NewBlock'"}}`, "", true},
		{"Tendermint unsubscribe_all over POST", "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, "", `{"jsonrpc":"2.0","id":1,"method":"unsubscribe_all","params":{}}`, "", true},
		{"Tendermint subscribe as a URI GET", "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, "subscribe?query=%22tm.event%3D%27NewBlock%27%22", "", "", true},

		{"a JSON-RPC batch holding eth_subscribe", "ETH1", spectypes.APIInterfaceJsonRPC, "", `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_subscribe","params":["newHeads"]}]`, http.MethodPost, true},
		{"a JSON-RPC batch whose first request is eth_unsubscribe", "ETH1", spectypes.APIInterfaceJsonRPC, "", `[{"jsonrpc":"2.0","id":1,"method":"eth_unsubscribe","params":["0x1"]},{"jsonrpc":"2.0","id":2,"method":"eth_blockNumber","params":[]}]`, http.MethodPost, true},
		{"a JSON-RPC batch of eth_subscribe alone", "ETH1", spectypes.APIInterfaceJsonRPC, "", `[{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}]`, http.MethodPost, true},
		{"a JSON-RPC batch holding a write and eth_subscribe", "ETH1", spectypes.APIInterfaceJsonRPC, "", `[{"jsonrpc":"2.0","id":1,"method":"eth_sendRawTransaction","params":["0x02f8"]},{"jsonrpc":"2.0","id":2,"method":"eth_subscribe","params":["newHeads"]}]`, http.MethodPost, true},
		{"a Tendermint batch holding subscribe", "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, "", `[{"jsonrpc":"2.0","id":1,"method":"status","params":[]},{"jsonrpc":"2.0","id":2,"method":"subscribe","params":{"query":"tm.event='NewBlock'"}}]`, "", true},

		{"a read over the JSON-RPC listener is relayed", "ETH1", spectypes.APIInterfaceJsonRPC, "", `{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}`, http.MethodPost, false},
		{"a batch of reads over the JSON-RPC listener is relayed", "ETH1", spectypes.APIInterfaceJsonRPC, "", `[{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_blockNumber","params":[]}]`, http.MethodPost, false},
		{"a read over the Tendermint listener is relayed", "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, "", `{"jsonrpc":"2.0","id":1,"method":"status","params":[]}`, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, hits := providerRouterOn(t, tc.chainID, tc.apiInterface)
			ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), 1), 10*time.Second)
			defer cancel()
			analytics := metrics.NewRelayAnalytics(relayEndNoCustomerID, tc.chainID, tc.apiInterface)

			result, err := server.SendRelay(ctx, tc.url, tc.body, tc.connectionType, relayEndNoCustomerID, "", analytics, nil)

			if !tc.refused {
				require.NoError(t, err)
				require.Equal(t, int64(1), hits.Load(), "setup: the listener relays a read")
				return
			}
			require.True(t, errors.Is(err, chainlib.ErrSubscriptionOverHTTP), "refused: %v", err)
			require.Nil(t, result)
			require.Zero(t, hits.Load(), "no provider is asked")
		})
	}
}

// A batch holding a subscription method is refused whole, and the error says what the listener's
// reply needs: that it is a batch (one error object under id null, rulebook Part I R-C) and whether
// the batch holds a write (data.write_outcome: not_sent).
func TestSubscriptionOverHTTP_ABatchIsRefusedWhole(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct {
		name, body string
		write      bool
	}{
		{"a batch of reads and eth_subscribe", `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_subscribe","params":["newHeads"]}]`, false},
		{"a batch holding a write and eth_subscribe", `[{"jsonrpc":"2.0","id":1,"method":"eth_sendRawTransaction","params":["0x02f8"]},{"jsonrpc":"2.0","id":2,"method":"eth_subscribe","params":["newHeads"]}]`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, hits := providerRouterOn(t, "ETH1", spectypes.APIInterfaceJsonRPC)
			ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), 1), 10*time.Second)
			defer cancel()
			analytics := metrics.NewRelayAnalytics(relayEndNoCustomerID, "ETH1", spectypes.APIInterfaceJsonRPC)

			_, err := server.SendRelay(ctx, "", tc.body, http.MethodPost, relayEndNoCustomerID, "", analytics, nil)

			require.ErrorIs(t, err, chainlib.ErrSubscriptionInBatchOverHTTP)
			require.Equal(t, tc.write, errors.Is(err, chainlib.ErrSubscriptionInWriteBatchOverHTTP))
			require.Zero(t, hits.Load(), "nothing in the batch is sent")
		})
	}
}

// Through the real router and listener: a refused batch that holds a write carries Router-Write-Outcome
// with one value per request, not_sent for each write and - for any other (rulebook Part I R-C, "Lava-
// Write-Outcome then carries one value per element, not_sent for each write element"). A refused
// batch of reads carries none. Before, the refused write batch had no Router-Write-Outcome.
func TestSubscriptionOverHTTP_ARefusedWriteBatchCarriesItsWriteOutcomes(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct {
		name, body, writeOutcomes string
	}{
		{"a write, eth_subscribe and a read", `[{"jsonrpc":"2.0","id":1,"method":"eth_sendRawTransaction","params":["0x02f8"]},{"jsonrpc":"2.0","id":2,"method":"eth_subscribe","params":["newHeads"]},{"jsonrpc":"2.0","id":3,"method":"eth_blockNumber","params":[]}]`, "not_sent, -, -"},
		{"eth_subscribe between two writes, one a notification", `[{"jsonrpc":"2.0","id":1,"method":"eth_sendRawTransaction","params":["0x02f8"]},{"jsonrpc":"2.0","id":2,"method":"eth_subscribe","params":["newHeads"]},{"jsonrpc":"2.0","method":"eth_sendRawTransaction","params":["0x02f9"]}]`, "not_sent, -, not_sent"},
		{"a read and eth_subscribe", `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_subscribe","params":["newHeads"]}]`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hits := &atomic.Int64{}
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				hits.Add(1)
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(upstream.Close)
			send, _ := startFailedReplyRouterWithEndpoints(t, failedReplyInterface{
				name: tc.name, chainID: "ETH1", apiInterface: spectypes.APIInterfaceJsonRPC, parser: lavaSpecWriteParser("ETH1", spectypes.APIInterfaceJsonRPC),
				method: http.MethodPost, path: "/", body: tc.body, jsonRpcShape: true,
			}, upstream.URL)

			read := send()

			require.Equal(t, http.StatusBadRequest, read.status, "%s", read.body)
			require.Equal(t, chainlib.RouterReplyRequestRefused.Name, gjson.Get(read.body, "error.data.router_error").String(), "%s", read.body)
			require.Equal(t, tc.writeOutcomes, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "Router-Write-Outcome")
			require.Zero(t, hits.Load(), "nothing in the batch is sent")
		})
	}
}

// The refusal's relay_end records what the client got: rejected before dispatch, HTTP 400, and the
// caller's error as its error_code (USER_INVALID_REQUEST, the code a 400 REQUEST_REFUSED the
// router answers carries in the event). Before, it recorded status 0 and no error_code.
func TestSubscriptionOverHTTP_RelayEndRecordsTheRefusal(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct {
		name, chainID, apiInterface, url, body, connectionType string
		batch                                                  bool
	}{
		{"eth_subscribe over POST", "ETH1", spectypes.APIInterfaceJsonRPC, "", `{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}`, http.MethodPost, false},
		{"a JSON-RPC batch holding eth_subscribe", "ETH1", spectypes.APIInterfaceJsonRPC, "", `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_subscribe","params":["newHeads"]}]`, http.MethodPost, true},
		{"Tendermint subscribe as a URI GET", "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, "subscribe?query=%22tm.event%3D%27NewBlock%27%22", "", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			read := captureRelayEnds(t)
			server, _ := providerRouterOn(t, tc.chainID, tc.apiInterface)
			const guid = 5279
			ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), guid), 10*time.Second)
			defer cancel()
			analytics := metrics.NewRelayAnalytics(relayEndNoCustomerID, tc.chainID, tc.apiInterface)

			_, err := server.SendRelay(ctx, tc.url, tc.body, tc.connectionType, relayEndNoCustomerID, "", analytics, nil)
			require.ErrorIs(t, err, chainlib.ErrSubscriptionOverHTTP)

			event := relayEndOfGUID(t, read, guid)
			require.Equal(t, "rejected_before_dispatch", event["outcome"])
			require.EqualValues(t, http.StatusBadRequest, event["status"], "the status the client got")
			require.Equal(t, common.RouterErrorUserInvalidRequest.Name, event["error_code"])
			require.Equal(t, tc.batch, event["is_batch"])
			require.Equal(t, false, event["has_reply"])
			require.Equal(t, "", event["selection"], "refused before any provider is selected")
		})
	}
}
