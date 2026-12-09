package rpcsmartrouter

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/metrics"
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
		{"batch", `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_chainId","params":[]}]`,
			`[{"jsonrpc":"2.0","id":1,"result":"0x10"},{"jsonrpc":"2.0","id":2,"result":"0x1"}]`},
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
