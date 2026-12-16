package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// relayEndAttemptErrorCode is the error_code relay_end gave the attempt asked of upstream, "" when no
// attempt was.
func relayEndAttemptErrorCode(t *testing.T, lines []string, upstream string) string {
	t.Helper()
	for _, line := range lines {
		var event struct {
			Attempts []struct {
				Upstream  string `json:"upstream"`
				ErrorCode string `json:"error_code"`
			} `json:"attempts"`
		}
		require.NoError(t, json.Unmarshal([]byte(line), &event))
		for _, attempt := range event.Attempts {
			if attempt.Upstream == upstream {
				return attempt.ErrorCode
			}
		}
	}
	return ""
}

// batchWorstElementParser is the chain's parser for the JSON-RPC chain chainID.
func batchWorstElementParser(t *testing.T, chainID string) chainlib.ChainParser {
	t.Helper()
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(context.Background(), chainID, spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	return chainParser
}

// Rulebook Part IV T18: "A batch of 3; one element fails with a provider fault → The attempt counts as
// a provider fault" (§3.6: "Each element is read on its own. The worst element decides the attempt's
// kind"; Part I R-O's acceptance: "Given a 3-element batch with one C5 element, Then it is served as
// the node sent it (no batch retry, as on main), with Lava-Identified-Node-Error, and never cached").
// MAG-5248 item 8 and Appendix C row 29, which main's rule broke: "A batch is an error only when every
// element fails". Before, the two answers masked the fault: the attempt was a clean answer, cacheable,
// without the node-error header, and the provider took no strike.
func TestJSONRPCReadBatch_T18_OneProviderFaultElementIsTheAttemptsKind_MAG5248(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	chainParser := batchWorstElementParser(t, "ETH1")

	request := []byte(`[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_chainId","params":[]},{"jsonrpc":"2.0","id":3,"method":"eth_getBalance","params":["0x0000000000000000000000000000000000000001","latest"]}]`)
	reply := `[{"jsonrpc":"2.0","id":1,"result":"0x10"},{"jsonrpc":"2.0","id":2,"error":{"code":-32603,"message":"internal error"}},{"jsonrpc":"2.0","id":3,"result":"0x0"}]`
	answer := `[{"jsonrpc":"2.0","id":1,"result":"0x10"},{"jsonrpc":"2.0","id":2,"result":"0x1"},{"jsonrpc":"2.0","id":3,"result":"0x0"}]`

	read := captureRelayEnds(t)
	hits, server, endpoints := newRefusalTestServerForChain(t, "ETH1", chainParser, logs, refusalReply{http.StatusOK, reply}, refusalReply{http.StatusOK, answer})
	result, _ := sendRefusalTestRequestBody(t, ctx, chainParser, server, request)
	require.NotNil(t, result)
	require.NotNil(t, result.Reply)
	require.JSONEq(t, reply, string(result.Reply.Data), "served as the node sent it")
	require.True(t, result.IsNodeError, "with the node-error header, and so never cached")
	require.Equal(t, [2]int64{1, 0}, loadRefusalHits(hits), "a batch is not sent again")
	// The element's fault is the node's own error document on a read, so it is held (holdReadFault):
	// it counts toward --bench-after once another provider answers the same request. A batch is not
	// sent again, so nothing answers it here and nothing is counted (TestReadBatch_ANodeErrorDocumentIsHeld
	// counts it with batch retries on).
	require.True(t, result.BatchReading.HoldsProviderFault(), "the attempt counts as a provider fault")
	require.Zero(t, endpoints[0].ConnectionRefusals, "held until another provider answers")
	require.Equal(t, attemptOutcomeNodeError, relayEndAttemptOutcome(t, read(), "refuser"))
	require.Equal(t, "NODE_INTERNAL_ERROR", relayEndAttemptErrorCode(t, read(), "refuser"), "the results manager files it under the worst element")
}

// Part I R-O: "Worst element - the order, worst first: C6, C4, C5 / unknown, C3 (other rows), C2, C3
// (a not-found row - counted answer, as when forwarded alone, R-D), C1", and "Side effects - one per
// class per reply, not per element: a C4 element pauses the provider once, a C6 element triggers one
// probe (R-I), C5 elements count once toward N. ... A composite with a C4 element never clears strikes
// (Q196)." Each case puts two classes side by side, or several elements of one, and asserts the
// attempt's kind (relay_end's error_code, which the results manager writes), the pause (the hold-off)
// and the fault toward N. That fault is the node's own error document on a read, so it is held
// (holdReadFault) and counts only once another provider answers the same request. A batch is not sent
// again in any case (by default), so no strike counts here, and the client gets the node's batch with
// the node-error header. Before, an answer beside the errors masked them all, and errors alone were
// read by their joined text: no case gave the worst element's verdict.
//
// C6 has no case here: 401, 402 and 403 refuse the router whatever the body holds (Part I §1, Part IV
// §3.1), so no element of a batch reply inside a 2xx is ever C6, and its one probe never comes from an
// element. The order puts it first all the same (common.RankBatchElement's unit test).
func TestJSONRPCReadBatch_TheWorstElementInRulebookOrderIsTheKind_MAG5248(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)

	const (
		answerElement   = `"result":"0x10"`
		rateLimited     = `"error":{"code":-32090,"message":"Too many requests"}`
		internalError   = `"error":{"code":-32603,"message":"internal error"}`
		parseError      = `"error":{"code":-32700,"message":"Parse error"}`
		unknownError    = `"error":{"code":-31999,"message":"the node says something new"}`
		prunedState     = `"error":{"code":-32000,"message":"missing trie node 0123 (path ) state 0x0123 is not available"}`
		methodNotFound  = `"error":{"code":-32601,"message":"the method eth_chainId does not exist/is not available"}`
		invalidParams   = `"error":{"code":-32602,"message":"invalid argument 0: hex string has length 3, want 40 for common.Address"}`
		btcTxNotFound   = `"error":{"code":-5,"message":"No such mempool or blockchain transaction. Use gettransaction for wallet transactions."}`
		btcParamsError  = `"error":{"code":-32602,"message":"Invalid params"}`
		ethTwoCalls     = `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_chainId","params":[]}]`
		ethThreeCalls   = `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_chainId","params":[]},{"jsonrpc":"2.0","id":3,"method":"net_version","params":[]}]`
		ethWithNullItem = `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},null]`
		btcTwoCalls     = `[{"jsonrpc":"1.0","id":1,"method":"getblockcount","params":[]},{"jsonrpc":"1.0","id":2,"method":"getrawtransaction","params":["4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b"]}]`
	)
	element := func(id, inner string) string { return `{"jsonrpc":"2.0","id":` + id + `,` + inner + `}` }
	batch := func(elements ...string) string {
		out := "["
		for i, e := range elements {
			if i > 0 {
				out += ","
			}
			out += e
		}
		return out + "]"
	}

	for _, tc := range []struct {
		name, chainID, request, reply string
		kind                          string
		paused, struck                bool
	}{
		{
			"C4 beside C5: the rate limit is the kind, the provider is paused and the fault counts once", "ETH1", ethTwoCalls,
			batch(element("1", internalError), element("2", rateLimited)), "NODE_RATE_LIMITED", true, true,
		},
		{
			"C4 beside an answer: one pause, and the batch is not sent again", "ETH1", ethTwoCalls,
			batch(element("1", answerElement), element("2", rateLimited)), "NODE_RATE_LIMITED", true, false,
		},
		{
			"C5 beside unknown: C5 is the kind, whichever comes first", "ETH1", ethTwoCalls,
			batch(element("1", unknownError), element("2", internalError)), "NODE_INTERNAL_ERROR", false, true,
		},
		{
			"several C5 elements count once toward N", "ETH1", ethThreeCalls,
			batch(element("1", internalError), element("2", internalError), element("3", internalError)), "NODE_INTERNAL_ERROR", false, true,
		},
		{
			"a node's -32700 beside an answer: C3 is the kind, no fault", "ETH1", ethTwoCalls,
			batch(element("1", answerElement), element("2", parseError)), "NODE_PARSE_ERROR", false, false,
		},
		{
			"C5 beside a node's -32700: C5 is the kind", "ETH1", ethTwoCalls,
			batch(element("1", parseError), element("2", internalError)), "NODE_INTERNAL_ERROR", false, true,
		},
		{
			"unknown beside C3: unknown is the kind, not scored", "ETH1", ethTwoCalls,
			batch(element("1", prunedState), element("2", unknownError)), "NODE_UNRECOGNIZED_ERROR", false, false,
		},
		{
			"C3 beside C2 and an answer: C3 is the kind", "ETH1", ethThreeCalls,
			batch(element("1", invalidParams), element("2", answerElement), element("3", methodNotFound)), "NODE_METHOD_NOT_FOUND", false, false,
		},
		{
			"C2 beside an answer: C2 is the kind", "ETH1", ethTwoCalls,
			batch(element("1", answerElement), element("2", invalidParams)), "USER_INVALID_PARAMS", false, false,
		},
		{
			"an element under id null with -32600 beside an answer: C2", "ETH1", ethWithNullItem,
			batch(element("1", answerElement), element("null", `"error":{"code":-32600,"message":"invalid request"}`)), "USER_INVALID_REQUEST", false, false,
		},
		{
			"C2 beside a not-found row: C2 is the kind", "BTC", btcTwoCalls,
			batch(element("1", btcParamsError), element("2", btcTxNotFound)), "USER_INVALID_PARAMS", false, false,
		},
		{
			"a not-found row beside an answer: the not-found row is the kind", "BTC", btcTwoCalls,
			batch(element("1", `"result":800000`), element("2", btcTxNotFound)), "CHAIN_TX_NOT_FOUND", false, false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chainParser := batchWorstElementParser(t, tc.chainID)
			registry := withFreshRelayHoldoff(t)
			read := captureRelayEnds(t)
			hits, server, endpoints := newRefusalTestServerForChain(t, tc.chainID, chainParser, logs, refusalReply{http.StatusOK, tc.reply}, refusalReply{http.StatusOK, `[]`})

			result, _ := sendRefusalTestRequestBody(t, ctx, chainParser, server, []byte(tc.request))
			require.NotNil(t, result)
			require.NotNil(t, result.Reply)
			require.JSONEq(t, tc.reply, string(result.Reply.Data), "the client gets the node's batch")
			require.True(t, result.IsNodeError, "an element that is not C1 gives the node-error header")
			require.Equal(t, [2]int64{1, 0}, loadRefusalHits(hits), "a batch is not sent again")
			require.Equal(t, tc.kind, relayEndAttemptErrorCode(t, read(), "refuser"), "the worst element is the attempt's kind")
			paused := false
			for _, endpoint := range server.sessionManager.GetAllDirectRPCEndpoints() {
				if endpoint.ProviderAddress == "refuser" {
					paused = registry.HeldOff(endpoint.HoldoffKey, endpoint.Endpoint.NetworkAddress)
				}
			}
			require.Equal(t, tc.paused, paused, "a C4 element pauses the provider")
			require.Equal(t, tc.struck, result.BatchReading.HoldsProviderFault(), "C5 elements are one fault toward N")
			require.Zero(t, endpoints[0].ConnectionRefusals, "held until another provider answers")
		})
	}
}

// R-0.3 and R-O: a batch whose only failed element is the caller's mistake (C2) moves nothing on the
// provider: no pause, no strike, no session failure, and its endpoint stays on. The attempt is still
// not a clean answer (the node-error header, never cached), filed as the caller's error. Before, the
// answer beside it masked it: a clean, cacheable answer.
func TestJSONRPCReadBatch_ACallersMistakeElementMovesNothingOnTheProvider_MAG5248(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	chainParser := batchWorstElementParser(t, "ETH1")

	request := []byte(`[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_getBalance","params":["0x123","latest"]}]`)
	reply := `[{"jsonrpc":"2.0","id":1,"result":"0x10"},{"jsonrpc":"2.0","id":2,"error":{"code":-32602,"message":"invalid argument 0: hex string has length 3, want 40 for common.Address"}}]`
	registry := withFreshRelayHoldoff(t)
	read := captureRelayEnds(t)
	hits, server, providers := newScoredRefusalTestServer(t, chainParser, logs, refusalReply{http.StatusOK, reply}, refusalReply{http.StatusOK, `[]`})

	result, _ := sendRefusalTestRequestBody(t, ctx, chainParser, server, request)
	require.NotNil(t, result)
	require.NotNil(t, result.Reply)
	require.JSONEq(t, reply, string(result.Reply.Data), "the client gets the node's batch")
	require.True(t, result.IsNodeError, "an element that is not C1 gives the node-error header")
	require.Equal(t, [2]int64{1, 0}, loadRefusalHits(hits))
	require.Equal(t, "USER_INVALID_PARAMS", relayEndAttemptErrorCode(t, read(), "refuser"))
	for _, endpoint := range server.sessionManager.GetAllDirectRPCEndpoints() {
		require.False(t, registry.HeldOff(endpoint.HoldoffKey, endpoint.Endpoint.NetworkAddress), "no pause: %s", endpoint.ProviderAddress)
	}
	refuser := providers[0]
	refuser.Lock.RLock()
	defer refuser.Lock.RUnlock()
	for _, session := range refuser.Sessions {
		require.Empty(t, session.ConsecutiveErrors, "no session failure")
	}
	for _, endpoint := range refuser.Endpoints {
		require.Zero(t, endpoint.ConnectionRefusals, "no strike")
		require.True(t, endpoint.HealthSnapshot().Enabled, "the endpoint stays on")
	}
}

// Part I's Tendermint RPC line: "An abci_query with result.response.code ≠ 0 is C1 unless a chain row
// marks its code as a not-found or behind row (C3), and it is never written to the cache", and R-O
// reads a batch element by element. So an application's no beside an answer is an answer batch, never
// cached, and a pruned node's no beside one is C3, the attempt's kind. Before, the answer masked both:
// a clean batch, cacheable.
func TestTendermintBatch_AnABCIQueryElementIsReadAsItIsAlone_MAG5248(t *testing.T) {
	rand.InitRandomSeed()
	const (
		request = `[{"jsonrpc":"2.0","id":1,"method":"abci_query","params":{"path":"/cosmos.bank.v1beta1.Query/Balance","data":"0a","height":"100","prove":false}},{"jsonrpc":"2.0","id":2,"method":"abci_query","params":{"path":"/cosmos.bank.v1beta1.Query/Balance","data":"0b","prove":false}}]`
		clean   = `{"jsonrpc":"2.0","id":2,"result":{"response":{"code":0,"log":"","info":"","index":"0","key":null,"value":"CgV1YXRvbRIDMTAw","proofOps":null,"height":"2000","codespace":""}}}`
		appNo   = `{"jsonrpc":"2.0","id":1,"result":{"response":{"code":22,"log":"account not found","info":"","index":"0","key":null,"value":null,"proofOps":null,"height":"2000","codespace":"sdk"}}}`
		pruned  = `{"jsonrpc":"2.0","id":1,"result":{"response":{"code":38,"log":"failed to load state at height 100; version mismatch on immutable IAVL tree; version does not exist. Version has either been pruned, or is for a future block height (latest height: 2000): not found","info":"","index":"0","key":null,"value":null,"proofOps":null,"height":"2000","codespace":"sdk"}}}`
	)
	for _, tc := range []struct {
		name, reply string
		nodeError   bool
	}{
		{"an application's no beside an answer: an answer, never cached", "[" + appNo + "," + clean + "]", false},
		{"a pruned node's no beside an answer: C3, the attempt's kind", "[" + pruned + "," + clean + "]", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "COSMOSHUB")
			hits := &atomic.Int64{}
			result, endpoint := sendToCometBFTNode(t, "COSMOSHUB", cometBFTNode(t, http.StatusOK, tc.reply, hits), request, optimizer)
			require.NotNil(t, result)
			require.NotNil(t, result.Reply)
			require.JSONEq(t, tc.reply, string(result.Reply.Data), "the client gets the node's batch")
			require.Equal(t, tc.nodeError, result.IsNodeError)
			if tc.nodeError {
				require.True(t, result.IsDataScope, "a pruned row: cannot serve here")
			} else {
				require.True(t, result.NeverCached, "an application's no is never cached")
			}
			require.Equal(t, int64(1), hits.Load())
			require.Zero(t, endpoint.ConnectionRefusals, "no strike")
		})
	}
}
