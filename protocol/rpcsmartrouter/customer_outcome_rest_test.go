package rpcsmartrouter

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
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
// answers it 400 REQUEST_REFUSED, so it counts router:REQUEST_REFUSED, outside the rate. The other
// interfaces still answer it as a router with no provider, router:NO_PROVIDERS: the counter follows the
// reply the client got.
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
	t.Run("JSON-RPC answers it as no providers", func(t *testing.T) {
		counters := newOutcomeCounters(t)
		server := counters.on(newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t),
			relayEndNode{"node-a", relayEndReply(http.StatusOK, relayEndBalance, 0)},
			relayEndNode{"node-b", relayEndReply(http.StatusOK, relayEndBalance, 0)}))
		_, _, err := counters.sendCounted(t, server, "", relayEndRead, http.MethodPost, outcomeEthWaitShort, blockBoth...)
		require.ErrorIs(t, err, routersession.ProvidersBlockedByCallerError)
		counters.requireCountedOnce(t, counted{outcome: "router:NO_PROVIDERS", notFound: "false"})
	})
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
