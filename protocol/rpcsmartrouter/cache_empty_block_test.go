package rpcsmartrouter

import (
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// emptyBlockReply answers a read of a block's traces when the block has no transactions.
const emptyBlockReply = `{"jsonrpc":"2.0","id":1,"result":[]}`

// A [] is kept for the two reads that trace one block, when the request names that block. Every other []
// and every null is refused, the write and the lookup alike. The [] of eth_getBlockReceipts is refused
// for a named block too: a node can hold the block and lack its receipts.
func TestOnlyANamedBlocksEmptyListIsKept(t *testing.T) {
	const (
		nullReply = `{"jsonrpc":"2.0","id":1,"result":null}`
		emptyList = "the result is an empty list"
		null      = "the result is null"
	)
	receipts, traceNumber, traceHash := ethRequest("eth_getBlockReceipts", `["0x10"]`), ethRequest("debug_traceBlockByNumber", `["0x10",{"tracer":"callTracer"}]`), ethRequest("debug_traceBlockByHash", `["`+txHash+`",{"tracer":"callTracer"}]`)
	parser := ethJsonRPCParser(t)
	for _, tc := range []struct {
		name, request, reply, want string
	}{
		{"a trace by number", traceNumber, emptyBlockReply, ""},
		{"a trace by hash", traceHash, emptyBlockReply, ""},
		{"a trace of the genesis block", ethRequest("debug_traceBlockByNumber", `["0x0"]`), emptyBlockReply, ""},
		{"whitespace in the list", traceNumber, `{"jsonrpc":"2.0","id":1,"result": [ ] }`, ""},
		{"a null trace by number", traceNumber, nullReply, null},
		{"a null trace by hash", traceHash, nullReply, null},
		{"receipts by number", receipts, emptyBlockReply, emptyList},
		{"receipts by hash", ethRequest("eth_getBlockReceipts", `["`+txHash+`"]`), emptyBlockReply, emptyList},
		{"null receipts", receipts, nullReply, null},
		{"a trace of latest", ethRequest("debug_traceBlockByNumber", `["latest"]`), emptyBlockReply, emptyList},
		{"a trace of finalized", ethRequest("debug_traceBlockByNumber", `["finalized"]`), emptyBlockReply, emptyList},
		{"logs of one block", ethRequest("eth_getLogs", `[{"fromBlock":"0x10","toBlock":"0x10"}]`), emptyBlockReply, emptyList},
		{"a batch of traces, one block empty", "[" + traceNumber + "," + traceNumber + "]", "[" + emptyBlockReply + "," + `{"jsonrpc":"2.0","id":2,"result":[{}]}` + "]", "element 1's result is an empty list"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			message := ethProtocolMessage(t, parser, tc.request, decisionTip)
			require.Equal(t, tc.want, uncachedReplyReason(message, spectypes.APIInterfaceJsonRPC, []byte(tc.reply)))
			require.Equal(t, tc.want, readCachedEntry(message, spectypes.APIInterfaceJsonRPC, []byte(tc.reply), http.StatusOK).passOver)
		})
	}
	require.False(t, emptyBlockAnswerKept(ethProtocolMessage(t, parser, traceNumber, decisionTip), spectypes.APIInterfaceTendermintRPC))
	require.False(t, emptyBlockAnswerKept(chainlib.ChainMessage(nil), spectypes.APIInterfaceJsonRPC))
}

// Two readers ask for the trace of one block with no transactions. The second is answered from the
// cache, for as long as an answer with content would be: an entry for a final block outlives one for a
// block that a reorg can still replace. The [] of the block's receipts reaches a node both times.
func TestASecondReadOfAnEmptyBlockIsServedFromTheCache(t *testing.T) {
	rand.InitRandomSeed()
	logs, err := metrics.NewRPCLogs(nil, nil, nil)
	require.NoError(t, err)
	parser := ethJsonRPCParser(t)
	const finalBlock, tipBlock = `["0x1312000"]`, `["0x1312d00"]` // decisionTip-3328 and decisionTip
	for name, tc := range map[string]struct {
		method, block string
		wait          time.Duration
		stored        bool
		servedByNode  int64
	}{
		"a final block, ten minutes later":     {"debug_traceBlockByNumber", finalBlock, 10 * time.Minute, true, 1},
		"the tip block, a moment later":        {"debug_traceBlockByNumber", tipBlock, 0, true, 1},
		"the tip block, a minute later":        {"debug_traceBlockByNumber", tipBlock, time.Minute, true, 2},
		"a final block's receipts, right away": {"eth_getBlockReceipts", finalBlock, 0, false, 2},
	} {
		t.Run(name, func(t *testing.T) {
			reply := refusalReply{http.StatusOK, emptyBlockReply}
			hits, server, _ := newRefusalTestServerForChain(t, "ETH1", parser, logs, reply, reply, "debug")
			cache, valkey := valkeyCacheForTest(t)
			server.cache = cache
			server.chainState = freshTip("ETH1", decisionTip)
			asked := func() int64 { h := loadRefusalHits(hits); return h[0] + h[1] }

			_, err := sendRelayEnd(t, server, 9200, relayEndShortWait, "", ethRequest(tc.method, tc.block))
			require.NoError(t, err)
			require.Equal(t, int64(1), asked())
			if tc.stored {
				require.Eventually(t, func() bool { return storedEntries(valkey) == 1 }, 3*time.Second, 5*time.Millisecond)
			}
			if tc.wait > 0 {
				valkey.FastForward(tc.wait)
			}
			second, err := sendRelayEnd(t, server, 9201, relayEndShortWait, "", ethRequest(tc.method, tc.block))
			require.NoError(t, err)
			require.Equal(t, tc.servedByNode, asked())
			require.JSONEq(t, emptyBlockReply, string(second.Reply.Data))
			if !tc.stored {
				require.Never(t, func() bool { return storedEntries(valkey) != 0 }, 200*time.Millisecond, 20*time.Millisecond)
			}
		})
	}
}

// With the in-flight merge, two traces of an empty block that are out together make one provider call:
// the merge shares what the cache write stores, and this [] is stored.
func TestInflightMerge_JoinsReadsOfAnEmptyBlock(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct {
		name   string
		method string
		params string
		calls  int32
	}{
		{"a trace of an empty block", "debug_traceBlockByNumber", `["0x10"]`, 1},
		{"receipts of an empty block", "eth_getBlockReceipts", `["0x10"]`, 2},
		{"control: no logs in one block", "eth_getLogs", `[{"fromBlock":"0x10","toBlock":"0x10"}]`, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache, _ := valkeyCacheForTest(t)
			var taken atomic.Int32
			server, _ := mergeRouter(t, cache, time.Second)
			provider, _ := relayEndProvider(t, relayEndNode{"node-1", echoNode(constantResult(`[]`), 200*time.Millisecond, &taken)})
			provider.Endpoints[0].Addons = map[string]struct{}{"debug": {}} // the add-on that holds the trace methods
			require.NoError(t, server.sessionManager.UpdateAllProviders(1, map[uint64]*routersession.ProviderSessions{0: provider}, nil))
			answers := sendTogether(t, server, 9300, []string{requestWithID(1, tc.method, tc.params), requestWithID(2, tc.method, tc.params)})
			for _, answer := range answers {
				require.NoError(t, answer.err)
				require.Equal(t, `[]`, replyResult(t, answer.result))
			}
			require.Equal(t, tc.calls, taken.Load())
		})
	}
}
