package rpcsmartrouter

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-5279 end to end, through the real Solana and Bitcoin JSON-RPC parsers, sender, relay state
// machine, policy and session manager, with three providers.

const (
	solanaGetBlock       = `{"jsonrpc":"2.0","id":7,"method":"getBlock","params":[397535724,{"encoding":"json","maxSupportedTransactionVersion":0}]}`
	solanaSlotLongTerm   = `{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 397535724 was skipped, or missing in long-term storage"},"id":7}`
	solanaSlotLedgerJump = `{"jsonrpc":"2.0","error":{"code":-32007,"message":"Slot 397535724 was skipped, or missing due to ledger jump to recent snapshot"},"id":7}`
	solanaBlock          = `{"jsonrpc":"2.0","result":{"blockHeight":1,"blockTime":1,"blockhash":"x","parentSlot":397535723,"previousBlockhash":"y","transactions":[]},"id":7}`

	// bitcoind's other -5, a not-found no narrower Bitcoin row reads: gettxoutproof's for a transaction
	// no block holds yet (bitcoind v28.1 src/rpc/txoutproof.cpp:89), under the 500 bitcoind answers a
	// JSON-RPC 1.0 request with, and inside the 200 it answers a JSON-RPC 2.0 request with.
	bitcoindGetTxOutProof10   = `{"jsonrpc":"1.0","id":"rf","method":"gettxoutproof","params":[["4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b"]]}`
	bitcoindGetTxOutProof20   = `{"jsonrpc":"2.0","id":"rf","method":"gettxoutproof","params":[["4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b"]]}`
	bitcoindTxNotYetInBlock   = `{"result":null,"error":{"code":-5,"message":"Transaction not yet in block"},"id":"rf"}`
	bitcoindTxNotYetInBlockV2 = `{"jsonrpc":"2.0","error":{"code":-5,"message":"Transaction not yet in block"},"id":"rf"}`
)

// Ticket test 1: every provider answers Solana's -32009, a not-found row. Exactly two providers are
// asked, then the client gets the node's reply as it came, and no provider is blamed. Before, -32009
// was the caller's mistake and the first one was the reply.
func TestNotFoundRow_SolanaMinus32009IsAskedOfOneMoreProviderThenAnswered(t *testing.T) {
	rand.InitRandomSeed()
	benchAfter(t, 1) // one strike would disable an endpoint
	spy := newScoringSpy("SOLANA")
	server, hits, endpoints := threeProviderRouter(t, "SOLANA", spy, func(int64) upstreamReply {
		return upstreamReply{http.StatusOK, solanaSlotLongTerm}
	})

	result, _, err := sendThroughRouter(t, server, "SOLANA", solanaGetBlock)

	require.Equal(t, int64(2), hits.Load(), "one more provider is asked, not a third")
	require.NoError(t, err, "the not-found is the answer, not a failed relay")
	require.NotNil(t, result)
	require.Equal(t, http.StatusOK, result.StatusCode, "the client gets the node's status")
	require.JSONEq(t, solanaSlotLongTerm, string(result.GetReply().GetData()), "and its body")
	requireNoProviderBlamed(t, spy, endpoints)
}

// The first provider says -32009 and the one more provider holds the slot: the client gets the block.
func TestNotFoundRow_SolanaTheOneMoreProviderHasTheSlot(t *testing.T) {
	rand.InitRandomSeed()
	benchAfter(t, 1)
	spy := newScoringSpy("SOLANA")
	server, hits, endpoints := threeProviderRouter(t, "SOLANA", spy, func(request int64) upstreamReply {
		if request == 1 {
			return upstreamReply{http.StatusOK, solanaSlotLongTerm}
		}
		return upstreamReply{http.StatusOK, solanaBlock}
	})

	result, _, err := sendThroughRouter(t, server, "SOLANA", solanaGetBlock)

	require.Equal(t, int64(2), hits.Load())
	require.NoError(t, err)
	require.NotNil(t, result)
	require.JSONEq(t, solanaBlock, string(result.GetReply().GetData()), "the one more provider's answer reaches the client")
	requireNoProviderBlamed(t, spy, endpoints)
}

// A C3 that is not a not-found row keeps failing over: Solana's -32007 says this node skipped the
// slot after a ledger jump (pruned), so every provider is asked.
func TestNotFoundRow_SolanaLedgerJumpStillAsksEveryProvider(t *testing.T) {
	rand.InitRandomSeed()
	server, hits, _ := threeProviderRouter(t, "SOLANA", newScoringSpy("SOLANA"), func(int64) upstreamReply {
		return upstreamReply{http.StatusOK, solanaSlotLedgerJump}
	})

	_, _, _ = sendThroughRouter(t, server, "SOLANA", solanaGetBlock)

	require.Equal(t, int64(3), hits.Load(), "every provider is asked")
}

// bitcoind's other -5, an RPC_INVALID_ADDRESS_OR_KEY no narrower Bitcoin row reads, is a not-found row
// (CHAIN_BITCOIN_INVALID_ADDRESS_OR_KEY). bitcoind answers a JSON-RPC 1.0 request's error with HTTP 500
// and a JSON-RPC 2.0 request's inside a 200, and the body's code decides whatever the status (rulebook
// Part I section 1, "Which decides the class"). Either way one more provider is asked, then the
// client, through the real listener, gets the node's reply with router-identified-node-error: true,
// which the client contract puts "also on a forwarded not-found row". Before, the one inside a 500
// went to every provider and reached the client with no node-error header.
func TestNotFoundRow_BitcoindOtherMinus5IsOneInsideA500Too(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct {
		name    string
		request string
		reply   upstreamReply
	}{
		{"JSON-RPC 1.0, inside a 500", bitcoindGetTxOutProof10, upstreamReply{http.StatusInternalServerError, bitcoindTxNotYetInBlock}},
		{"JSON-RPC 2.0, inside a 200", bitcoindGetTxOutProof20, upstreamReply{http.StatusOK, bitcoindTxNotYetInBlockV2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			benchAfter(t, 1) // one strike would disable an endpoint
			hits := &atomic.Int64{}
			upstream := func() string {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					hits.Add(1)
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(tc.reply.status)
					_, _ = w.Write([]byte(tc.reply.body))
				}))
				t.Cleanup(server.Close)
				return server.URL
			}
			send, _ := startFailedReplyRouterWithEndpoints(t, failedReplyInterface{
				name: tc.name, chainID: "BTC", apiInterface: spectypes.APIInterfaceJsonRPC, parser: lavaSpecWriteParser("BTC", spectypes.APIInterfaceJsonRPC),
				method: http.MethodPost, path: "/", body: tc.request, jsonRpcShape: true,
			}, upstream(), upstream(), upstream())

			read := send()

			require.Equal(t, int64(2), hits.Load(), "one more provider is asked, not a third")
			require.Equal(t, tc.reply.status, read.status, "the client gets the node's status")
			require.Equal(t, int64(-5), gjson.Get(read.body, "error.code").Int(), "and its reply: %s", read.body)
			require.Equal(t, "Transaction not yet in block", gjson.Get(read.body, "error.message").String())
			require.Equal(t, "true", read.nodeError, "a forwarded not-found row carries the node-error header")
		})
	}
	require.True(t, common.IsNotFoundRow(common.RouterErrorChainBitcoinInvalidAddressOrKey))
}
