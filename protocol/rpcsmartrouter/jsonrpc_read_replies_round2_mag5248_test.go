package rpcsmartrouter

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// utf8BOM is the byte order mark some clients and proxies put ahead of a request.
const utf8BOM = "\xef\xbb\xbf"

// strictJSONNode answers as geth does: a body that does not start as JSON (a byte order mark first)
// gets -32700 under id null, and any other body gets answer. It records what it was sent.
func strictJSONNode(answer string, sent *atomic.Value) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		sent.Store(body)
		w.Header().Set("Content-Type", "application/json")
		if bytes.HasPrefix(body, []byte(utf8BOM)) {
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"parse error"}}`))
			return
		}
		_, _ = w.Write([]byte(answer))
	}
}

// MAG-5248 round 2: a request that starts with a UTF-8 byte order mark. The router reads it without
// the mark, so it sends the node the bytes it read: a node that refuses the mark (geth's -32700) never
// sees it, the first node's answer is served, and no provider is blamed for bytes the router chose to
// read. Before, the node got the mark, answered -32700, and every provider asked took a strike.
func TestJSONRPCRead_AByteOrderMarkNeverReachesTheNode_MAG5248(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	for _, tc := range []struct {
		name, request, answer string
	}{
		{"single", `{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`, refusalPeerAnswer},
		{
			"batch", `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_chainId","params":[]}]`,
			`[{"jsonrpc":"2.0","id":1,"result":"0x10"},{"jsonrpc":"2.0","id":2,"result":"0x1"}]`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sentFirst, sentPeer atomic.Value
			hits, server, endpoints := newHandlerTestServer(t, chainParser, logs, strictJSONNode(tc.answer, &sentFirst), strictJSONNode(tc.answer, &sentPeer))

			result, sendErr := sendRefusalTestRequestBody(t, ctx, chainParser, server, []byte(utf8BOM+tc.request))
			require.NoError(t, sendErr)
			require.JSONEq(t, tc.answer, string(result.Reply.Data), "the first node's answer is served")
			require.Equal(t, [2]int64{1, 0}, loadRefusalHits(hits), "one node is asked")
			sent, _ := sentFirst.Load().([]byte)
			require.Equal(t, tc.request, string(sent), "the node gets the bytes the router read, without the mark")
			require.Zero(t, endpoints[0].ConnectionRefusals, "no provider is blamed")
			require.Zero(t, endpoints[1].ConnectionRefusals)
		})
	}
}

// MAG-5248 round 2, item 8: a batch with a null member. A node answers the member it cannot read
// under id null, as JSON-RPC 2.0 asks; a null reply id is counted and not checked, as a missing one
// is, so the reply is the batch's and no provider is blamed for it. Before, the null id read as an id
// the batch does not carry, a reply for another batch: every provider asked took a strike.
func TestJSONRPCReadBatch_ANullMembersReplyUnderIDNullIsNoMismatch_MAG5248(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	request := []byte(`[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},null]`)
	reply := `[{"jsonrpc":"2.0","id":1,"result":"0x10"},{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"invalid request"}}]`
	_, server, endpoints := newRefusalTestServerForChain(t, "ETH1", chainParser, logs, refusalReply{http.StatusOK, reply}, refusalReply{http.StatusOK, reply})
	result, _ := sendRefusalTestRequestBody(t, ctx, chainParser, server, request)
	require.NotNil(t, result)
	require.NotNil(t, result.Reply)
	require.JSONEq(t, reply, string(result.Reply.Data), "the node's reply to the batch is served")
	require.Zero(t, endpoints[0].ConnectionRefusals, "no provider is blamed")
	require.Zero(t, endpoints[1].ConnectionRefusals)
}

// MAG-5248 round 2, item 8: geth answers a batch over its limit with one -32600 "batch too large"
// under the first call's id, in an array (go-ethereum rpc/handler.go, respondWithBatchTooLarge). That
// is one error for the whole batch, read by its own code as a single reply's is: the node refuses the
// request (NODE_REFUSED_REQUEST, cannot serve here), and no provider is blamed. A batch is not sent
// again by default (--disable-batch-request-retry), so the node's refusal is served; with batch
// retries on, another provider is asked. Before, its one element read as a wrong element count,
// NODE_MALFORMED_REPLY: the provider took a strike, and the client never got the node's reply.
func TestJSONRPCReadBatch_GethsBatchTooLargeIsTheNodesRefusal_MAG5248(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	request := []byte(`[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_chainId","params":[]}]`)
	tooLarge := `[{"jsonrpc":"2.0","id":1,"error":{"code":-32600,"message":"batch too large"}}]`
	answer := `[{"jsonrpc":"2.0","id":1,"result":"0x10"},{"jsonrpc":"2.0","id":2,"result":"0x1"}]`

	t.Run("batch retries on: a peer takes the batch", func(t *testing.T) {
		disabled := relaycore.DisableBatchRequestRetry
		relaycore.DisableBatchRequestRetry = false
		t.Cleanup(func() { relaycore.DisableBatchRequestRetry = disabled })
		hits, server, endpoints := newRefusalTestServerForChain(t, "ETH1", chainParser, logs, refusalReply{http.StatusOK, tooLarge}, refusalReply{http.StatusOK, answer})
		result, sendErr := sendRefusalTestRequestBody(t, ctx, chainParser, server, request)
		require.NoError(t, sendErr)
		require.JSONEq(t, answer, string(result.Reply.Data), "the peer's answer is served")
		require.Equal(t, [2]int64{1, 1}, loadRefusalHits(hits), "the peer is asked")
		require.Zero(t, endpoints[0].ConnectionRefusals, "the refusing node is not blamed")
		require.Zero(t, endpoints[1].ConnectionRefusals)
	})
	t.Run("by default: the node's refusal is served", func(t *testing.T) {
		require.True(t, relaycore.DisableBatchRequestRetry, "setup: batch retries are off by default")
		hits, server, endpoints := newRefusalTestServerForChain(t, "ETH1", chainParser, logs, refusalReply{http.StatusOK, tooLarge}, refusalReply{http.StatusOK, answer})
		result, _ := sendRefusalTestRequestBody(t, ctx, chainParser, server, request)
		require.NotNil(t, result)
		require.NotNil(t, result.Reply)
		require.JSONEq(t, tooLarge, string(result.Reply.Data), "the node's refusal is served")
		require.Equal(t, [2]int64{1, 0}, loadRefusalHits(hits), "a batch is not sent again")
		require.Zero(t, endpoints[0].ConnectionRefusals, "the refusing node is not blamed")
	})
	t.Run("batch retries on: every provider refuses it", func(t *testing.T) {
		disabled := relaycore.DisableBatchRequestRetry
		relaycore.DisableBatchRequestRetry = false
		t.Cleanup(func() { relaycore.DisableBatchRequestRetry = disabled })
		_, server, endpoints := newRefusalTestServerForChain(t, "ETH1", chainParser, logs, refusalReply{http.StatusOK, tooLarge}, refusalReply{http.StatusOK, tooLarge})
		result, _ := sendRefusalTestRequestBody(t, ctx, chainParser, server, request)
		require.NotNil(t, result)
		require.NotNil(t, result.Reply)
		require.JSONEq(t, tooLarge, string(result.Reply.Data), "the node's refusal is served")
		require.Zero(t, endpoints[0].ConnectionRefusals, "no provider is blamed")
		require.Zero(t, endpoints[1].ConnectionRefusals)
	})
}

// MAG-5248 round 2, item 10: an abci_query for a height a pruned node no longer holds. Cosmos SDK
// answers it inside an ordinary reply with result.response.code 38 (18 before v0.50) and "failed to
// load state at height ...". That is a pruned row, cannot serve here (rulebook Part I, the C3 class
// and the Tendermint RPC line: "unless a chain row marks its code as a not-found or behind row"), so
// the archive node is asked and its answer served, and the pruned node is not blamed. Before, the
// pruned node's no was served as the application's answer whenever it was asked first. Which node is
// asked first is the optimizer's pick, so the request is sent until the pruned node has been asked
// first at least once; every run must serve the archive node's answer.
func TestABCIQueryFromAPrunedNodeIsAskedOfAnArchiveNode_MAG5248(t *testing.T) {
	rand.InitRandomSeed()
	pruned := `{"jsonrpc":"2.0","id":1,"result":{"response":{"code":38,"log":"failed to load state at height 100; version mismatch on immutable IAVL tree; version does not exist. Version has either been pruned, or is for a future block height (latest height: 2000): not found","info":"","index":"0","key":null,"value":null,"proofOps":null,"height":"2000","codespace":"sdk"}}}`
	archive := `{"jsonrpc":"2.0","id":1,"result":{"response":{"code":0,"log":"","info":"","index":"0","key":null,"value":"CgV1YXRvbRIDMTAw","proofOps":null,"height":"100","codespace":""}}}`
	request := `{"jsonrpc":"2.0","id":1,"method":"abci_query","params":{"path":"/cosmos.bank.v1beta1.Query/Balance","data":"0a","height":"100","prove":false}}`

	prunedAskedFirst := false
	for run := 0; run < 20 && !prunedAskedFirst; run++ {
		optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "COSMOSHUB")
		prunedHits, archiveHits := &atomic.Int64{}, &atomic.Int64{}
		nodes := []string{
			cometBFTNode(t, http.StatusOK, pruned, prunedHits),
			cometBFTNode(t, http.StatusOK, archive, archiveHits),
		}
		result, endpoints, _ := sendToCometBFTNodes(t, "COSMOSHUB", request, optimizer, nodes...)

		require.NotNil(t, result, "run %d", run)
		require.NotNil(t, result.Reply, "run %d", run)
		require.JSONEq(t, archive, string(result.Reply.Data), "run %d: the archive node's answer is served", run)
		require.Equal(t, int64(1), archiveHits.Load(), "run %d: the archive node is asked once", run)
		for _, endpoint := range endpoints {
			require.Zero(t, endpoint.ConnectionRefusals, "run %d: no node is blamed", run)
		}
		prunedAskedFirst = prunedHits.Load() == 1
	}
	require.True(t, prunedAskedFirst, "the pruned node was asked first in at least one run")
}

// A write copy's reply under a non-2xx status is the node's answer only when a row reads the error
// itself (rulebook R-L, "When R-L applies"; Part IV §5). -32000 has no row since MAG-5248, so under a
// 413, a 404 or a 405 only a status row named a verdict, and that verdict was one the registry
// forwards: the write was rejected and the node's reply went back as its refusal. A non-2xx copy other
// than a 401, 402, 403 or 429 may have run, so the write is unknown.
func TestJSONRPCWrite_AStatusAloneNeverMakesTheNodesReplyARefusal_MAG5248(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	hash := evmRawTxKeccak(t)
	const unread = `{"jsonrpc":"2.0","id":77,"error":{"code":-32000,"message":"payload refused upstream"}}`
	for _, status := range []int{http.StatusRequestEntityTooLarge, http.StatusNotFound, http.StatusMethodNotAllowed} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			send := startFailedReplyRouter(t, evmWrite, answeringUpstream(t, status, unread, "application/json"), answeringUpstream(t, status, unread, "application/json"))
			requireUnknownWrite(t, send(), `77`, hash)
		})
	}
}
