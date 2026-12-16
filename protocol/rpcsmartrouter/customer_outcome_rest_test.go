package rpcsmartrouter

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

const (
	// outcomeCosmosBalance is a listed REST read of the Cosmos Hub's bundled spec.
	outcomeCosmosBalance = "/cosmos/bank/v1beta1/balances/cosmos1demoacme"
	// outcomeCosmosPruned is the gRPC-gateway's answer for a height the node pruned, under its 500.
	outcomeCosmosPruned = `{"code":2,"message":"height 1 is not available, lowest height is 25280088","details":[]}`
)

// The ticket's tests 3 and 6 on REST, each through the real router on the Cosmos Hub's bundled REST
// spec, and the bare statuses Part I's bare-status table lists for REST: 404, 405 and 501 are C3, and
// 410 is "any other 4xx", C3 too.
func TestCustomerOutcome_REST(t *testing.T) {
	rand.InitRandomSeed()
	both := func(status int, body string) []relayEndNode {
		return []relayEndNode{{"node-a", relayEndReply(status, body, 0)}, {"node-b", relayEndReply(status, body, 0)}}
	}
	for _, tc := range []struct {
		name  string
		nodes []relayEndNode
		url   string
		want  counted
	}{
		// Test 3 on REST.
		{
			"a 503 from every provider is a provider fault", both(http.StatusServiceUnavailable, outcomeServiceBusy), outcomeCosmosBalance,
			counted{outcome: "provider_fault", notFound: "false"},
		},
		// Test 6 on REST.
		{
			"a pruned height from every provider is cannot serve", both(http.StatusInternalServerError, outcomeCosmosPruned), outcomeCosmosBalance,
			counted{outcome: "cannot_serve", notFound: "false"},
		},
		// The bare statuses on a listed path.
		{
			"a bare 404 is cannot serve", both(http.StatusNotFound, `<html><body><h1>404 Not Found</h1></body></html>`), outcomeCosmosBalance,
			counted{outcome: "cannot_serve", notFound: "false"},
		},
		{
			"a bare 405 is cannot serve", both(http.StatusMethodNotAllowed, ""), outcomeCosmosBalance,
			counted{outcome: "cannot_serve", notFound: "false"},
		},
		{
			"a bare 410 is cannot serve", both(http.StatusGone, ""), outcomeCosmosBalance,
			counted{outcome: "cannot_serve", notFound: "false"},
		},
		{
			"a bare 501 is cannot serve", both(http.StatusNotImplemented, ""), outcomeCosmosBalance,
			counted{outcome: "cannot_serve", notFound: "false"},
		},
		{
			// Part I's C3 row: "a 4xx no row recognises" (a 409 with no chain row). Its verdict,
			// NODE_UNRECOGNIZED_ERROR, is R-G's unknown only below a 4xx.
			"a bare 409 no row names is cannot serve", both(http.StatusConflict, ""), outcomeCosmosBalance,
			counted{outcome: "cannot_serve", notFound: "false"},
		},
		{
			// "REST: 413 C2, reason over_limit": R-D's over_limit.
			"a bare 413 is over_limit", both(http.StatusRequestEntityTooLarge, ""), outcomeCosmosBalance,
			counted{outcome: "over_limit", notFound: "false"},
		},
		// A redirect the router does not follow (ticket 5254) is no answer: the client gets the
		// router's own 502, and the request counts what the client got. Part I's bare-status table
		// reads a 3xx as unknown; on REST the router never forwards one, so no REST read counts unknown
		// from a status.
		{
			"a redirect not followed is the router's no answer", both(http.StatusMultipleChoices, ""), outcomeCosmosBalance,
			counted{outcome: "router:NO_PROVIDER_ANSWER", notFound: "false"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			counters := newOutcomeCounters(t)
			server := counters.on(newRelayEndServer(t, "COSMOSHUB", spectypes.APIInterfaceRest, relayEndSpecParser(t, "COSMOSHUB", spectypes.APIInterfaceRest), tc.nodes...))
			_, _, _ = counters.sendCounted(t, server, tc.url, "", http.MethodGet, outcomeEthWaitShort)
			counters.requireCountedOnce(t, tc.want)
		})
	}
}

// A router-providers-block that names every provider is the caller's own request refused on REST, which
// answers it 400 REQUEST_REFUSED, so it counts router:REQUEST_REFUSED, outside the rate. JSON-RPC and
// Tendermint RPC answer it as a provider that cannot be asked, PROVIDER_UNAVAILABLE (ticket 5247), so
// they count router:PROVIDER_UNAVAILABLE, a failure: the counter follows the reply the client got.
func TestCustomerOutcome_AProvidersBlockOfEveryProviderCountsTheReplyTheClientGot(t *testing.T) {
	rand.InitRandomSeed()
	blockBoth := []pairingtypes.Metadata{{Name: common.BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME, Value: "node-a,node-b"}}
	t.Run("REST refuses it", func(t *testing.T) {
		counters := newOutcomeCounters(t)
		server := counters.on(newRelayEndServer(t, "COSMOSHUB", spectypes.APIInterfaceRest, relayEndSpecParser(t, "COSMOSHUB", spectypes.APIInterfaceRest),
			relayEndNode{"node-a", relayEndReply(http.StatusOK, `{"ok":true}`, 0)},
			relayEndNode{"node-b", relayEndReply(http.StatusOK, `{"ok":true}`, 0)}))
		_, _, err := counters.sendCounted(t, server, outcomeCosmosBalance, "", http.MethodGet, outcomeEthWaitShort, blockBoth...)
		require.ErrorIs(t, err, routersession.ProvidersBlockedByCallerError)
		counters.requireCountedOnce(t, counted{outcome: "router:REQUEST_REFUSED", notFound: "false"})
	})
	t.Run("JSON-RPC answers it as a provider that cannot be asked", func(t *testing.T) {
		counters := newOutcomeCounters(t)
		server := counters.on(newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t),
			relayEndNode{"node-a", relayEndReply(http.StatusOK, relayEndBalance, 0)},
			relayEndNode{"node-b", relayEndReply(http.StatusOK, relayEndBalance, 0)}))
		_, _, err := counters.sendCounted(t, server, "", relayEndRead, http.MethodPost, outcomeEthWaitShort, blockBoth...)
		require.ErrorIs(t, err, routersession.ProvidersBlockedByCallerError)
		counters.requireCountedOnce(t, counted{outcome: "router:PROVIDER_UNAVAILABLE", notFound: "false"})
	})
	t.Run("Tendermint RPC answers it as a provider that cannot be asked", func(t *testing.T) {
		counters := newOutcomeCounters(t)
		status := `{"jsonrpc":"2.0","id":1,"result":{"node_info":{"network":"cosmoshub-4"},"sync_info":{"latest_block_height":"100"}}}`
		server := counters.on(newRelayEndServer(t, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, relayEndSpecParser(t, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC),
			relayEndNode{"node-a", relayEndReply(http.StatusOK, status, 0)},
			relayEndNode{"node-b", relayEndReply(http.StatusOK, status, 0)}))
		_, _, err := counters.sendCounted(t, server, "", `{"jsonrpc":"2.0","method":"status","params":{},"id":1}`, "", outcomeEthWaitShort, blockBoth...)
		require.ErrorIs(t, err, routersession.ProvidersBlockedByCallerError)
		counters.requireCountedOnce(t, counted{outcome: "router:PROVIDER_UNAVAILABLE", notFound: "false"})
	})
}

// TRX's REST servlet errors inside a 200 (MAG-5449), through the real router on the Tron mock spec, four
// providers answering alike. A NullPointerException is a servlet error no row recognises (the class
// catch-all names it NODE_UNRECOGNIZED_ERROR): R-G's unknown. GetBlockServlet's "id must be legal block
// hash." is a row's on purpose, a node behind the others or an id no block has, and has its own
// verdict, CHAIN_TRON_BLOCK_HASH_NOT_HELD: Part I's C3 "behind", cannot_serve. That verdict carries
// NODE_UNRECOGNIZED_ERROR's flags, so both are asked of another provider, and the reply is the node's
// own.
func TestCustomerOutcome_TronServletErrors(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct{ name, body, want string }{
		{"a servlet error no row recognises is unknown", `{"Error":"class java.lang.NullPointerException : null"}`, "unknown"},
		{"a block hash the node has not reached is cannot serve", `{"Error":"id must be legal block hash."}`, "cannot_serve"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			counters := newOutcomeCounters(t)
			optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "TRXT")
			server, hits, _ := tronServletErrorRouter(t, optimizer, tc.body)
			counters.on(server)
			const blockID = "0000000004c4b40fabcdef0123456789abcdef0123456789abcdef0123456789"
			_, result, _ := counters.sendCounted(t, server, "/wallet/getblock", `{"id_or_num":"`+blockID+`","detail":false}`, http.MethodPost, outcomeEthWaitShort)
			counters.requireCountedOnce(t, counted{outcome: tc.want, notFound: "false"})
			require.Greater(t, hits.Load(), int64(1), "asked of another provider")
			require.NotNil(t, result)
			require.JSONEq(t, tc.body, string(result.GetReply().GetData()), "the node's reply")
		})
	}
}

// An unlisted api a request names by URL is counted under method="Default-REDACTED", as relay_end
// withholds it: the path may carry a credential (Part I R-D).
func TestCustomerOutcome_AnUnlistedRESTPathIsWithheld(t *testing.T) {
	rand.InitRandomSeed()
	counters := newOutcomeCounters(t)
	server := counters.on(newRelayEndServer(t, "COSMOSHUB", spectypes.APIInterfaceRest, relayEndSpecParser(t, "COSMOSHUB", spectypes.APIInterfaceRest),
		relayEndNode{"node-a", relayEndReply(http.StatusOK, `{"ok":true}`, 0)}))
	_, _, _ = counters.sendCounted(t, server, "/not/in/the/spec/apikey0123456789abcdef", "", http.MethodGet, outcomeEthWaitShort)
	counters.requireCountedOnce(t, counted{outcome: "answer", notFound: "false"})
	require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total", map[string]string{"method": "Default-REDACTED"}))
}

// cardanoErrorsSection is the errors section lava-specs gives CARDANO (ticket 5345), as
// specvalidate's Cardano test reads it: Blockfrost's error body as a shape, and its documented
// not-found reply as a not-found row on reads.
const cardanoErrorsSection = `{"schema_version": 1,
	"shapes": [{"id": "blockfrost.error", "interface": "rest", "code": "/status_code", "message": "/message",
		"source": "https://github.com/blockfrost/openapi/tree/v0.1.93/src/responses/errors"}],
	"rows": [{"id": "blockfrost.not_found", "interface": "rest", "scope": "read", "status": 404, "code": 404,
		"contains": "The requested component has not been found", "error": "CHAIN_CARDANO_NOT_FOUND",
		"class": "C3", "reason": "not_found",
		"source": "https://github.com/blockfrost/openapi/blob/v0.1.93/src/responses/errors/404.yaml"}]}`

// blockfrostNotFound is Blockfrost's not-found reply, byte for byte as a Cardano provider sends it.
const blockfrostNotFound = `{"error":"Not Found","message":"The requested component has not been found.","status_code":404}`

// cardanoRESTParser is a REST parser for CARDANO with one listed read, /blocks/{hash_or_number}.
func cardanoRESTParser(t *testing.T) chainlib.ChainParser {
	t.Helper()
	parser, err := chainlib.NewRestChainParser()
	require.NoError(t, err)
	parser.SetSpec(spectypes.Spec{
		Index: "CARDANO", Enabled: true, AverageBlockTime: 20000,
		ApiCollections: []*spectypes.ApiCollection{{
			Enabled:        true,
			CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceRest, Type: http.MethodGet},
			Apis: []*spectypes.Api{{
				Name: "/blocks/{hash_or_number}", Enabled: true, ComputeUnits: 10,
				BlockParsing: spectypes.BlockParser{ParserArg: []string{"latest"}, ParserFunc: spectypes.PARSER_FUNC_DEFAULT},
			}},
		}},
	})
	return parser
}

// registerCardanoPolicy registers CARDANO's errors section as its bundled policy for one test.
func registerCardanoPolicy(t *testing.T) {
	t.Helper()
	var section spectypes.ErrorsSection
	require.NoError(t, json.Unmarshal([]byte(cardanoErrorsSection), &section))
	policy := common.NewChainErrorPolicy("CARDANO", &section, true)
	require.NotNil(t, policy)
	common.RegisterChainErrorPolicy("CARDANO", policy)
	t.Cleanup(func() { common.RegisterChainErrorPolicy("CARDANO", nil) })
}

// Test 2 on REST, on a real not-found row: Blockfrost's not-found 404 from every provider asked is
// an answer with not_found="true" once spec rows act on reads (stage reads or all). At shadow, the
// default stage, the row is counted and never used: the router's own rows read the 404 as an unnamed
// 4xx, "cannot serve here", so Cardano's not-found reads are failures until the stage moves.
func TestCustomerOutcome_RESTNotFoundRow(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct {
		name  string
		stage common.SpecRowsStage
		want  counted
	}{
		{"at reads, the row is a not-found answer", common.SpecRowsStageReads, counted{outcome: "answer", notFound: "true"}},
		{"at shadow, the router's own rows read an unnamed 404", common.SpecRowsStageShadow, counted{outcome: "cannot_serve", notFound: "false"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registerCardanoPolicy(t)
			withStage(t, tc.stage)
			counters := newOutcomeCounters(t)
			server := counters.on(newRelayEndServer(t, "CARDANO", spectypes.APIInterfaceRest, cardanoRESTParser(t),
				relayEndNode{"node-a", relayEndReply(http.StatusNotFound, blockfrostNotFound, 0)},
				relayEndNode{"node-b", relayEndReply(http.StatusNotFound, blockfrostNotFound, 0)}))
			_, _, _ = counters.sendCounted(t, server, "/blocks/100", "", http.MethodGet, outcomeEthWaitShort)
			counters.requireCountedOnce(t, tc.want)
		})
	}
}

// Part I's bare-status table reads a 413 as C2 over_limit on REST only: on JSON-RPC every bare 4xx is
// C3 (R-E). So a JSON-RPC bare 413 never counts over_limit. Today the router reads a bare JSON-RPC 4xx
// as not retryable, so it counts caller_error until the C3 verdict is built; this test pins only that
// it is not over_limit.
func TestCustomerOutcome_AJSONRPCBare413IsNotOverLimit(t *testing.T) {
	rand.InitRandomSeed()
	counters := newOutcomeCounters(t)
	server := counters.on(newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t),
		relayEndNode{"node-a", relayEndReply(http.StatusRequestEntityTooLarge, "<html><body>413 Request Entity Too Large</body></html>", 0)},
		relayEndNode{"node-b", relayEndReply(http.StatusRequestEntityTooLarge, "<html><body>413 Request Entity Too Large</body></html>", 0)}))
	_, _, _ = counters.sendCounted(t, server, "", relayEndRead, http.MethodPost, outcomeEthWaitShort)
	require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total", nil), "exactly one request counted")
	require.Zero(t, counters.sum(t, "smartrouter_requests_outcome_total", map[string]string{"outcome": "over_limit"}))
}
