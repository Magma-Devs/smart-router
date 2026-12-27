package rpcsmartrouter

import (
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// emptyBlockReply answers a read of a block's receipts or traces when the block has no transactions.
const emptyBlockReply = `{"jsonrpc":"2.0","id":1,"result":[]}`

// A [] is kept for the three reads that answer once per transaction of one block, when the request
// names that block. Every other [] and every null is refused, the write and the lookup alike.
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
		{"receipts by number", receipts, emptyBlockReply, ""},
		{"a trace by number", traceNumber, emptyBlockReply, ""},
		{"a trace by hash", traceHash, emptyBlockReply, ""},
		{"receipts of the genesis block", ethRequest("eth_getBlockReceipts", `["0x0"]`), emptyBlockReply, ""},
		{"whitespace in the list", receipts, `{"jsonrpc":"2.0","id":1,"result": [ ] }`, ""},
		{"null receipts", receipts, nullReply, null},
		{"a null trace by number", traceNumber, nullReply, null},
		{"a null trace by hash", traceHash, nullReply, null},
		{"receipts of latest", ethRequest("eth_getBlockReceipts", `["latest"]`), emptyBlockReply, emptyList},
		{"receipts of finalized", ethRequest("eth_getBlockReceipts", `["finalized"]`), emptyBlockReply, emptyList},
		{"receipts by hash, which parses like latest", ethRequest("eth_getBlockReceipts", `["`+txHash+`"]`), emptyBlockReply, emptyList},
		{"a trace of latest", ethRequest("debug_traceBlockByNumber", `["latest"]`), emptyBlockReply, emptyList},
		{"logs of one block", ethRequest("eth_getLogs", `[{"fromBlock":"0x10","toBlock":"0x10"}]`), emptyBlockReply, emptyList},
		{"a batch of receipts, one block empty", "[" + receipts + "," + receipts + "]", "[" + emptyBlockReply + "," + `{"jsonrpc":"2.0","id":2,"result":[{}]}` + "]", "element 1's result is an empty list"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			message := ethProtocolMessage(t, parser, tc.request, decisionTip)
			require.Equal(t, tc.want, uncachedReplyReason(message, spectypes.APIInterfaceJsonRPC, []byte(tc.reply)))
			require.Equal(t, tc.want, readCachedEntry(message, spectypes.APIInterfaceJsonRPC, []byte(tc.reply), http.StatusOK).passOver)
		})
	}
	require.False(t, emptyBlockAnswerKept(ethProtocolMessage(t, parser, receipts, decisionTip), spectypes.APIInterfaceTendermintRPC))
	require.False(t, emptyBlockAnswerKept(chainlib.ChainMessage(nil), spectypes.APIInterfaceJsonRPC))
}

// Two readers ask for one block with no transactions. The second is answered from the cache, for as
// long as an answer with content would be: an entry for a final block outlives one for a block that a
// reorg can still replace. A null for the same block reaches a node both times.
func TestASecondReadOfAnEmptyBlockIsServedFromTheCache(t *testing.T) {
	rand.InitRandomSeed()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	parser := ethJsonRPCParser(t)
	const finalBlock, tipBlock = `["0x1312000"]`, `["0x1312d00"]` // decisionTip-3328 and decisionTip
	for _, method := range []string{"eth_getBlockReceipts", "debug_traceBlockByNumber"} {
		for name, tc := range map[string]struct {
			block        string
			wait         time.Duration
			servedByNode int64
		}{
			"a final block, ten minutes later": {finalBlock, 10 * time.Minute, 1},
			"the tip block, a moment later":    {tipBlock, 0, 1},
			"the tip block, a minute later":    {tipBlock, time.Minute, 2},
		} {
			t.Run(method+" "+name, func(t *testing.T) {
				reply := refusalReply{http.StatusOK, emptyBlockReply}
				hits, server, _ := newRefusalTestServerForChain(t, "ETH1", parser, logs, reply, reply, "debug")
				cache, valkey := valkeyCacheForTest(t)
				server.cache = cache
				server.chainState = freshTip("ETH1", decisionTip)
				asked := func() int64 { h := loadRefusalHits(hits); return h[0] + h[1] }

				_, err := sendRelayEnd(t, server, 9200, relayEndShortWait, "", ethRequest(method, tc.block))
				require.NoError(t, err)
				require.Equal(t, int64(1), asked())
				require.Eventually(t, func() bool { return storedEntries(valkey) == 1 }, 3*time.Second, 5*time.Millisecond)
				if tc.wait > 0 {
					valkey.FastForward(tc.wait)
				}
				second, err := sendRelayEnd(t, server, 9201, relayEndShortWait, "", ethRequest(method, tc.block))
				require.NoError(t, err)
				require.Equal(t, tc.servedByNode, asked())
				require.JSONEq(t, emptyBlockReply, string(second.Reply.Data))
			})
		}
	}
}

// With the in-flight merge, two reads of an empty block that are out together make one provider call:
// the merge shares what the cache write stores, and this [] is stored.
func TestInflightMerge_JoinsReadsOfAnEmptyBlock(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct {
		name   string
		method string
		params string
		calls  int32
	}{
		{"receipts of an empty block", "eth_getBlockReceipts", `["0x10"]`, 1},
		{"control: no logs in one block", "eth_getLogs", `[{"fromBlock":"0x10","toBlock":"0x10"}]`, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache, _ := valkeyCacheForTest(t)
			var taken atomic.Int32
			server, _ := mergeRouter(t, cache, time.Second, relayEndNode{"node-1", echoNode(constantResult(`[]`), 200*time.Millisecond, &taken)})
			answers := sendTogether(t, server, 9300, []string{requestWithID(1, tc.method, tc.params), requestWithID(2, tc.method, tc.params)})
			for _, answer := range answers {
				require.NoError(t, answer.err)
				require.Equal(t, `[]`, replyResult(t, answer.result))
			}
			require.Equal(t, tc.calls, taken.Load())
		})
	}
}
