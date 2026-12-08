package rpcsmartrouter

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-5279 end to end, through the real Solana JSON-RPC parser, sender, relay state machine, policy
// and session manager, with three providers.

const (
	solanaGetBlock       = `{"jsonrpc":"2.0","id":7,"method":"getBlock","params":[397535724,{"encoding":"json","maxSupportedTransactionVersion":0}]}`
	solanaSlotLongTerm   = `{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 397535724 was skipped, or missing in long-term storage"},"id":7}`
	solanaSlotLedgerJump = `{"jsonrpc":"2.0","error":{"code":-32007,"message":"Slot 397535724 was skipped, or missing due to ledger jump to recent snapshot"},"id":7}`
	solanaBlock          = `{"jsonrpc":"2.0","result":{"blockHeight":1,"blockTime":1,"blockhash":"x","parentSlot":397535723,"previousBlockhash":"y","transactions":[]},"id":7}`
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
