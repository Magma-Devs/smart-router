package rpcsmartrouter

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest/fixture"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// A request for a method the chain spec lists but switches off is refused before any provider is
// asked, and counted router:REQUEST_REFUSED under that method, not as unparsed: the parser's refusal
// names it (chainlib.DisabledMethodError), and the spec's names are a bounded set, as for a gRPC call
// the gate refuses (TestCustomerOutcome_AGRPCCallTheGateRefusesIsCountedRefused). A batch refused for
// such an element is counted under that element's method. On REST the label is the spec's path, not
// the one the caller wrote. Through the real router on JSON-RPC (ETH1), Tendermint RPC and REST
// (COSMOSHUB) and GraphQL (a Sui-shaped spec). The customer families count none of them, as they
// count no request the router refused while parsing it.
func TestCustomerOutcome_AMethodTheSpecSwitchesOffKeepsItsName(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct {
		name, chainID, apiInterface, off string
		parser                           func(t *testing.T) chainlib.ChainParser
		url, body, connection            string
		label                            string
	}{
		{
			name: "JSON-RPC", chainID: "ETH1", apiInterface: spectypes.APIInterfaceJsonRPC, off: "eth_getBalance",
			body: relayEndRead, connection: http.MethodPost, label: "eth_getBalance",
		},
		{
			name: "a JSON-RPC batch, under the element the spec switches off", chainID: "ETH1", apiInterface: spectypes.APIInterfaceJsonRPC, off: "eth_getBalance",
			body:       `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},` + relayEndRead + `]`,
			connection: http.MethodPost, label: "eth_getBalance",
		},
		{
			name: "Tendermint RPC", chainID: "COSMOSHUB", apiInterface: spectypes.APIInterfaceTendermintRPC, off: "abci_info",
			body: `{"jsonrpc":"2.0","method":"abci_info","params":{},"id":1}`, label: "abci_info",
		},
		{
			name: "REST, under the spec's path", chainID: "COSMOSHUB", apiInterface: spectypes.APIInterfaceRest, off: "/cosmos/bank/v1beta1/balances/{address}",
			url: outcomeCosmosBalance, connection: http.MethodGet, label: "/cosmos/bank/v1beta1/balances/{address}",
		},
		{
			name: "GraphQL, under the root field", chainID: "SUI", apiInterface: spectypes.APIInterfaceGraphQL, off: "chainIdentifier",
			parser: graphQLParserWithChainIdentifierOff,
			body:   `{"query":"query { chainIdentifier }"}`, connection: http.MethodPost, label: "chainIdentifier",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parser := tc.parser
			if parser == nil {
				parser = func(t *testing.T) chainlib.ChainParser {
					return parserWithMethodOff(t, tc.chainID, tc.apiInterface, tc.off)
				}
			}
			var asked atomic.Int64
			node := func(w http.ResponseWriter, r *http.Request) {
				asked.Add(1)
				relayEndReply(http.StatusOK, relayEndBalance, 0)(w, r)
			}
			counters := newOutcomeCounters(t)
			server := counters.on(newRelayEndServer(t, tc.chainID, tc.apiInterface, parser(t),
				relayEndNode{"node-a", node}, relayEndNode{"node-b", node}))
			_, _, err := counters.sendCounted(t, server, tc.url, tc.body, tc.connection, outcomeEthWaitShort)
			require.ErrorIs(t, err, common.APIDisabledError, "the listener refuses it as before")
			var disabled *chainlib.DisabledMethodError
			require.ErrorAs(t, err, &disabled)
			require.Equal(t, tc.off, disabled.Method)

			counters.requireCountedOnce(t, counted{outcome: string(metrics.RequestOutcomeRequestRefused), notFound: "false"})
			require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total", map[string]string{"method": tc.label}),
				"counted under the method the spec switches off")
			require.Zero(t, counters.sum(t, "smartrouter_customer_requests_total", nil), "the customer families count no request the parser refused")
			require.Zero(t, asked.Load(), "no provider is asked")
		})
	}
}

// graphQLParserWithChainIdentifierOff is a Sui-shaped GraphQL spec that lists chainIdentifier
// switched off.
func graphQLParserWithChainIdentifierOff(t *testing.T) chainlib.ChainParser {
	t.Helper()
	parser, err := chainlib.NewGraphQLChainParser()
	require.NoError(t, err)
	parser.SetSpec(spectypes.Spec{
		Index: "SUI", Enabled: true, AverageBlockTime: 400,
		ApiCollections: []*spectypes.ApiCollection{{
			Enabled:        true,
			CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceGraphQL, Type: http.MethodPost},
			Apis: []*spectypes.Api{{
				Name: "chainIdentifier", Enabled: false, ComputeUnits: 10,
				BlockParsing: spectypes.BlockParser{ParserArg: []string{""}, ParserFunc: spectypes.PARSER_FUNC_EMPTY},
			}},
		}},
	})
	return parser
}

// The WebSocket manager reports a frame that does not parse through ReportRejectedRelay. A frame for
// a method the spec switches off is counted as the same request over HTTP is: router:REQUEST_REFUSED
// under that method. Through the real JSON-RPC listener and its WebSocket manager.
func TestCustomerOutcome_AFrameForAMethodTheSpecSwitchesOffKeepsItsName(t *testing.T) {
	rand.InitRandomSeed()
	counters := newOutcomeCounters(t)
	server := counters.on(newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, parserWithMethodOff(t, "ETH1", spectypes.APIInterfaceJsonRPC, "eth_getBalance"),
		relayEndNode{"node-a", relayEndReply(http.StatusOK, relayEndBalance, 0)}))
	server.listenEndpoint.NetworkAddress = "127.0.0.1:0"
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	listener, err := chainlib.NewChainListener(ctx, server.listenEndpoint, server, nil, counters.logs, server.chainParser, nil,
		NewNoOpWSSubscriptionManager("ETH1", spectypes.APIInterfaceJsonRPC))
	require.NoError(t, err)
	go listener.Serve(ctx, common.ConsumerCmdFlags{})
	t.Cleanup(func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer shutdownCancel()
		_ = listener.Shutdown(shutdownCtx)
	})
	require.Eventually(t, func() bool { return listener.GetListeningAddress() != "" }, 3*time.Second, time.Millisecond)

	client, _, err := websocket.DefaultDialer.Dial("ws://"+listener.GetListeningAddress()+"/ws", http.Header{"customer-id": {"acme"}})
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte(relayEndRead)))
	require.NoError(t, client.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, reply, err := client.ReadMessage()
	require.NoError(t, err)
	require.Contains(t, string(reply), `"error"`, "the manager answers the frame itself")

	counters.requireCountedOnce(t, counted{outcome: string(metrics.RequestOutcomeRequestRefused), notFound: "false"})
	require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total",
		map[string]string{"method": "eth_getBalance", "apiInterface": spectypes.APIInterfaceJsonRPC}))
	require.Zero(t, counters.sum(t, "smartrouter_customer_requests_total", nil), "the customer families count no frame that does not parse")
}

// parserWithMethodOff is the chain's bundled spec on apiInterface with off switched off
// (enabled: false) in every collection that lists it.
func parserWithMethodOff(t *testing.T, chainID, apiInterface, off string) chainlib.ChainParser {
	t.Helper()
	spec, _, err := fixture.LoadSpec("../../", chainID, apiInterface)
	require.NoError(t, err)
	switched := 0
	for _, collection := range spec.ApiCollections {
		if collection.CollectionData.ApiInterface != apiInterface {
			continue
		}
		for _, api := range collection.Apis {
			if api.Name == off {
				api.Enabled = false
				switched++
			}
		}
	}
	require.Positive(t, switched, "setup: %s lists %s on %s", chainID, off, apiInterface)
	parser, err := chainlib.NewChainParser(apiInterface)
	require.NoError(t, err)
	parser.SetSpec(spec)
	return parser
}
