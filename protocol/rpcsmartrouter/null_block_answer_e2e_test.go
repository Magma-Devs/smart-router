package rpcsmartrouter

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainstate"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-5933 end to end: a read through the real JSON-RPC parser (the ETH1 spec), sender, relay state
// machine, policy and session manager, with three providers. A provider that answers "result": null
// for a block at or below the router's tip does not hold a block that exists: one more provider is
// asked, then the null is the answer.

const nullBlockTip = 1000

func nullBlockRequest(method string, block int64) string {
	return fmt.Sprintf(`{"jsonrpc":"2.0","id":7,"method":%q,"params":["0x%x"]}`, method, block)
}

const (
	nullBlockReply     = `{"jsonrpc":"2.0","id":7,"result":null}`
	nullBlockReceipts  = `{"jsonrpc":"2.0","id":7,"result":[{"blockNumber":"0x3e4","status":"0x1"}]}`
	nullBlockFullBlock = `{"jsonrpc":"2.0","id":7,"result":{"number":"0x3e4","transactions":[]}}`
)

// withRouterTip gives server a fresh tip, as the router's chain state holds one from its providers' polls.
func withRouterTip(server *RPCSmartRouterServer, tip int64) {
	state := chainstate.New("ETH1", chainstate.DefaultConfig(12*time.Second))
	state.SetLatestBlock(tip)
	server.chainState = state
}

// Every provider answers null for a block below the tip. One more provider is asked after the
// first, not a third, and the client gets the null as an answer: no node-error flag, marked so it is
// never cached, each attempt counted as an answer, and nothing held against any provider. Before,
// the first provider's null was served at once and no other provider was asked.
func TestNullBlockAtOrBelowTip_AskedOfOneMoreProviderThenAnswered(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct {
		name    string
		request string
	}{
		{"receipts below the tip", nullBlockRequest("eth_getBlockReceipts", nullBlockTip-4)},
		{"block below the tip", fmt.Sprintf(`{"jsonrpc":"2.0","id":7,"method":"eth_getBlockByNumber","params":["0x%x",false]}`, nullBlockTip-4)},
		{"receipts at the tip", nullBlockRequest("eth_getBlockReceipts", nullBlockTip)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			benchAfter(t, 1) // one strike would disable an endpoint
			spy := newScoringSpy("ETH1")
			server, hits, endpoints := threeProviderRouter(t, "ETH1", spy, func(int64) upstreamReply {
				return upstreamReply{http.StatusOK, nullBlockReply}
			})
			withRouterTip(server, nullBlockTip)
			servedBefore, failedBefore := attemptCounts(t, "ETH1")

			result, analytics, err := sendThroughRouter(t, server, "ETH1", tc.request)

			require.Equal(t, int64(2), hits.Load(), "one more provider is asked, not a third")
			require.NoError(t, err, "the null is the answer, not a failed relay")
			require.True(t, analytics.Success, "the request counts as a success")
			require.NotNil(t, result)
			require.Nil(t, result.GetClientFacing())
			require.Equal(t, http.StatusOK, result.StatusCode)
			require.JSONEq(t, nullBlockReply, string(result.GetReply().GetData()))
			require.False(t, result.IsNodeError, "no node-error header")
			require.True(t, result.IsNotFoundAnswer, "never cached")
			served, failed := attemptCounts(t, "ETH1")
			require.Equal(t, float64(2), served-servedBefore, "each attempt counts as an answer")
			require.Zero(t, failed-failedBefore, "no attempt counts as failed")
			requireNoProviderBlamed(t, spy, endpoints)
		})
	}
}

// The first provider answers null and the one more provider holds the block: the client gets it.
func TestNullBlockAtOrBelowTip_TheOneMoreProviderHasIt(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct {
		name    string
		request string
		answer  string
	}{
		{"receipts", nullBlockRequest("eth_getBlockReceipts", nullBlockTip-4), nullBlockReceipts},
		{"block", fmt.Sprintf(`{"jsonrpc":"2.0","id":7,"method":"eth_getBlockByNumber","params":["0x%x",false]}`, nullBlockTip-4), nullBlockFullBlock},
	} {
		t.Run(tc.name, func(t *testing.T) {
			benchAfter(t, 1)
			spy := newScoringSpy("ETH1")
			server, hits, endpoints := threeProviderRouter(t, "ETH1", spy, func(request int64) upstreamReply {
				if request == 1 {
					return upstreamReply{http.StatusOK, nullBlockReply} // the first node asked does not hold it
				}
				return upstreamReply{http.StatusOK, tc.answer}
			})
			withRouterTip(server, nullBlockTip)

			result, analytics, err := sendThroughRouter(t, server, "ETH1", tc.request)

			require.Equal(t, int64(2), hits.Load())
			require.NoError(t, err)
			require.True(t, analytics.Success)
			require.NotNil(t, result)
			require.JSONEq(t, tc.answer, string(result.GetReply().GetData()), "the one more provider's answer reaches the client")
			require.False(t, result.IsNodeError)
			require.False(t, result.IsNotFoundAnswer, "a held block is an ordinary answer")
			requireNoProviderBlamed(t, spy, endpoints)
		})
	}
}

// A null the router cannot tell from the truth is served at once, from the first provider, as before:
// above the tip the block may not be produced yet, with no fresh tip nothing is known about the
// block, and a tag or a batch names no single block to compare.
func TestNullBlock_ServedAtOnceWhenTheBlockIsNotKnownToExist(t *testing.T) {
	rand.InitRandomSeed()
	const batch = `[{"jsonrpc":"2.0","id":7,"method":"eth_getBlockReceipts","params":["0x3e4"]},{"jsonrpc":"2.0","id":8,"method":"eth_getBlockReceipts","params":["0x3e5"]}]`
	for _, tc := range []struct {
		name    string
		request string
		reply   string
		tip     int64
	}{
		{"above the tip", nullBlockRequest("eth_getBlockReceipts", nullBlockTip+1), nullBlockReply, nullBlockTip},
		{"no fresh tip", nullBlockRequest("eth_getBlockReceipts", nullBlockTip-4), nullBlockReply, 0},
		{"the latest tag", `{"jsonrpc":"2.0","id":7,"method":"eth_getBlockReceipts","params":["latest"]}`, nullBlockReply, nullBlockTip},
		{"a batch", batch, `[{"jsonrpc":"2.0","id":7,"result":null},{"jsonrpc":"2.0","id":8,"result":null}]`, nullBlockTip},
		{"a held block", nullBlockRequest("eth_getBlockReceipts", nullBlockTip-4), nullBlockReceipts, nullBlockTip},
		{"an empty list", nullBlockRequest("eth_getBlockReceipts", nullBlockTip-4), `{"jsonrpc":"2.0","id":7,"result":[]}`, nullBlockTip},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spy := newScoringSpy("ETH1")
			server, hits, _ := threeProviderRouter(t, "ETH1", spy, func(int64) upstreamReply {
				return upstreamReply{http.StatusOK, tc.reply}
			})
			if tc.tip > 0 {
				withRouterTip(server, tc.tip)
			}

			result, analytics, err := sendThroughRouter(t, server, "ETH1", tc.request)

			require.Equal(t, int64(1), hits.Load(), "no other provider is asked")
			require.NoError(t, err)
			require.True(t, analytics.Success)
			require.JSONEq(t, tc.reply, string(result.GetReply().GetData()))
			require.False(t, result.IsNotFoundAnswer)
		})
	}
}
