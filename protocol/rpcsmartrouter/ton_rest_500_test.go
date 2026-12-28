package rpcsmartrouter

import (
	"context"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointtip"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	specutils "github.com/magma-Devs/smart-router/utils/keeper"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// End to end (MAG-6272): toncenter answers with HTTP 500 a read of a block the node does not hold and
// every message its node refuses. The rows read those bodies with a verdict that excuses the endpoint,
// so the endpoint's score does not drop for them. A 500 no row reads is still scored against it.

const (
	tonBlockNotFoundBody = `{"ok":false,"error":"LITE_SERVER_NOTREADY: cannot find block (-1,8000000000000000) seqno=999999999: ltdb: block not found (last known masterchain block: 107225627)","code":500,"@extra":"1798455886:6:5.617"}`
	tonStaleSeqnoBody    = `{"ok":false,"error":"LITE_SERVER_UNKNOWN: cannot apply external message to current state : inbound external message rejected by transaction BAD34588E8F94565FBD4D30F19C218A1A22EEB72BD1E9A0CB4250D956F55558D:\nexitcode=33, steps=33, gas_used=0\nVM Log (truncated):\n...OW\nexecute THROWIFNOT 33\n","code":500,"@extra":"1798455879:6,3,4,1:1.279"}`
	tonDuplicateBody     = `{"ok":false,"error":"LITE_SERVER_UNKNOWN: cannot send external message : duplicate message","code":500}`
	tonNotABagBody       = `{"ok":false,"error":"INVALID_BAG_OF_CELLS: bodycannot deserialize bag-of-cells: not enough bytes (3 present, 10 required)","code":500,"@extra":"1798455905:6,1,4,3:0.083"}`
	tonNoAnswerBody      = `{"ok":false,"error":"LITE_SERVER_NETWORK","code":500}`

	tonLookupBlock = "/lookupBlock?workchain=-1&shard=-9223372036854775808&seqno=999999999"
	tonSendBoc     = "/sendBoc"
)

// ton500Nodes is a router on TON's REST interface over two nodes that both answer body under a 500,
// scored by a spy. It returns the spy and a count of the nodes' requests. The chain is chainlib's
// trimmed TON spec, with lava-specs' write POST /sendBoc added to its /v2 collection. Each node's tip
// is known, so a release that excuses the endpoint gives the spy a sample too (cosmos500Nodes).
func ton500Nodes(t *testing.T, body string) (*RPCSmartRouterServer, *scoringSpyOptimizer, *atomic.Int64) {
	t.Helper()
	spec, err := specutils.GetSpecFromLocalDirs([]string{"../chainlib/testdata"}, "TON")
	require.NoError(t, err)
	posts := slices.IndexFunc(spec.ApiCollections, func(collection *spectypes.ApiCollection) bool {
		return collection.CollectionData.InternalPath == "/v2" && collection.CollectionData.Type == http.MethodPost
	})
	require.GreaterOrEqual(t, posts, 0, "setup: the spec has a /v2 POST collection")
	spec.ApiCollections[posts].Apis = append(spec.ApiCollections[posts].Apis, &spectypes.Api{
		Enabled: true, Name: tonSendBoc, ComputeUnits: 10,
		BlockParsing: spectypes.BlockParser{ParserArg: []string{"latest"}, ParserFunc: spectypes.PARSER_FUNC_DEFAULT},
		Category:     spectypes.SpecCategory{Stateful: common.CONSISTENCY_SELECT_ALL_PROVIDERS},
	})
	parser, err := chainlib.NewChainParser(spectypes.APIInterfaceRest)
	require.NoError(t, err)
	parser.SetSpec(spec)

	spy := &scoringSpyOptimizer{
		ProviderOptimizer: provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "TON"),
	}
	hits := &atomic.Int64{}
	reply := relayEndReply(http.StatusInternalServerError, body, 0)
	counted := func(w http.ResponseWriter, r *http.Request) { hits.Add(1); reply(w, r) }
	server, urls := newRelayEndServerScoredBy(t, spy, "TON", spectypes.APIInterfaceRest, parser,
		[]relayEndNode{{name: "ton-a", handler: counted}, {name: "ton-b", handler: counted}}, nil)
	for _, url := range urls {
		key := endpointtip.Key("TON", spectypes.APIInterfaceRest, url)
		endpointtip.Default().Set(key, endpointtip.Tip{Block: 107_225_627, ObservedAt: time.Now(), Source: endpointtip.SourcePoll}, time.Minute)
		t.Cleanup(func() { endpointtip.Default().Remove(key) })
	}
	return server, spy, hits
}

// A read of a block the node does not hold: another node is asked, the client gets a node's reply, and
// neither node gets a failure sample.
func TestTON500_AReadOfABlockTheNodeDoesNotHoldIsNotScored(t *testing.T) {
	rand.InitRandomSeed()
	server, spy, hits := ton500Nodes(t, tonBlockNotFoundBody)
	read := captureRelayEnds(t)
	result := sendCosmosREST(t, server, 6_272_001, http.MethodGet, tonLookupBlock, "")

	require.Equal(t, http.StatusInternalServerError, result.StatusCode)
	require.JSONEq(t, tonBlockNotFoundBody, string(result.Reply.Data), "the client gets the node's reply")
	require.EqualValues(t, 2, hits.Load(), "another node may hold the block, so it is asked")
	require.Eventually(t, func() bool { return spy.successes.Load()+spy.syncs.Load() > 0 }, 5*time.Second, 10*time.Millisecond,
		"a release that excuses the endpoint (%d failure samples)", spy.failures.Load())
	require.Zero(t, spy.failures.Load(), "a healthy node: no failure sample")
	_, attempts := relayEndAttemptCodes(t, read, 6_272_001)
	require.NotEmpty(t, attempts)
	for _, attempt := range attempts {
		require.Equal(t, relayEndAttemptCode{ErrorCode: "CHAIN_BLOCK_NOT_FOUND", Retryable: true}, attempt)
	}
}

// The control: a 500 that says the node behind toncenter did not answer, and one that is not
// toncenter's at all, are still scored against the endpoint.
func TestTON500_ThatBlamesTheEndpointIsStillScored(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct{ name, body string }{
		{"the node did not answer", tonNoAnswerBody},
		{"a proxy's page", `<html><body><h1>500 Internal Server Error</h1><hr><center>nginx</center></body></html>`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, spy, _ := ton500Nodes(t, tc.body)
			_, _ = server.SendRelay(t.Context(), tonLookupBlock, "", http.MethodGet, relayEndNoCustomerID, "", nil, nil)
			require.Eventually(t, func() bool { return spy.failures.Load() > 0 }, 5*time.Second, 10*time.Millisecond,
				"a 500 no row reads is scored against the endpoint")
		})
	}
}

// A message every node refuses: each node got it once and none gets a failure sample, and the client
// still gets the router's OUTCOME_UNKNOWN. A stale seqno is what a wallet answers a message that
// already ran, so the refusal does not tell the client that it did not.
func TestTON500_ARefusedMessageBlamesNoEndpointAndStaysUnknown(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct{ name, body, code string }{
		{"a stale seqno", tonStaleSeqnoBody, "CHAIN_TX_REJECTED"},
		{"a duplicate", tonDuplicateBody, "CHAIN_TX_ALREADY_KNOWN"},
		{"bytes that are no message", tonNotABagBody, "USER_INVALID_PARAMS"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, spy, hits := ton500Nodes(t, tc.body)
			read := captureRelayEnds(t)
			ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), 6_272_002), relayEndShortWait)
			defer cancel()
			result, _ := server.SendRelay(ctx, tonSendBoc, `{"boc":"te6ccgEBAQEAAgAAAA=="}`, http.MethodPost, relayEndNoCustomerID, "", nil, nil)

			require.NotNil(t, result)
			requireUnknownWriteResult(t, result)
			require.EqualValues(t, 2, hits.Load(), "the write went to every node, once")
			// Each copy's session is released before SendRelay returns, and one read as the node
			// failing gives its failure sample there.
			require.Zero(t, spy.failures.Load(), "the nodes refused the message: no failure sample")
			_, attempts := relayEndAttemptCodes(t, read, 6_272_002)
			require.Equal(t, []relayEndAttemptCode{{ErrorCode: tc.code}, {ErrorCode: tc.code}}, attempts)
		})
	}
}
