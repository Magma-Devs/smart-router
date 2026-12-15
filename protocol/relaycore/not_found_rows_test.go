package relaycore

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// MAG-5279: the summary counts every not-found row, a verdict that declares C3 not_found, on a single
// stateless read, beside bitcoind's -5 not-founds; a C3 of another reason and the router's own
// CHAIN_*_NOT_FOUND are not counted. Both replies come inside a 200, where the processor reads them.
func TestResultsSummary_NotFoundRows(t *testing.T) {
	const (
		getRawTransaction  = `{"jsonrpc":"1.0","id":"rf","method":"getrawtransaction","params":["4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b"]}`
		sendRawTransaction = `{"jsonrpc":"1.0","id":"rf","method":"sendrawtransaction","params":["0200000001aa"]}`
		solanaLongTerm     = `{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 397535724 was skipped, or missing in long-term storage"},"id":"rf"}`
		solanaLedgerJump   = `{"jsonrpc":"2.0","error":{"code":-32007,"message":"Slot 397535724 was skipped, or missing due to ledger jump to recent snapshot"},"id":"rf"}`
		starknetTxNotFound = `{"jsonrpc":"2.0","error":{"code":29,"message":"Transaction hash not found"},"id":"rf"}`
		starknetBlock      = `{"jsonrpc":"2.0","error":{"code":24,"message":"Block not found"},"id":"rf"}`
		// gettxoutproof's -5 for a transaction no block holds yet (bitcoind v28.1 src/rpc/txoutproof.cpp:89),
		// which no narrower Bitcoin row reads: a node without -txindex, which another may answer.
		bitcoindOtherMinus5 = `{"jsonrpc":"2.0","error":{"code":-5,"message":"Transaction not yet in block"},"id":"rf"}`
		evmBlockNotFound    = `{"jsonrpc":"2.0","error":{"code":-32000,"message":"block not found"},"id":"rf"}`
	)
	for _, tc := range []struct {
		name      string
		chain     chainGetter
		request   string
		selection Selection
		first     string
		second    string
		want      int
	}{
		{"Solana -32009", "SOLANA", getRawTransaction, Stateless, solanaLongTerm, solanaLongTerm, 2},

		{"Solana -32007 is pruned, not not-found", "SOLANA", getRawTransaction, Stateless, solanaLedgerJump, solanaLedgerJump, 0},
		{"Starknet transaction hash and block not found are behind, not not-found", "STRK", getRawTransaction, Stateless, starknetTxNotFound, starknetBlock, 0},
		{"bitcoind's other -5 is pruned, not not-found", "BTC", getRawTransaction, Stateless, bitcoindOtherMinus5, bitcoindOtherMinus5, 0},
		{"the router's own block not found is not", "ETH1", getRawTransaction, Stateless, evmBlockNotFound, evmBlockNotFound, 0},
		{"a write's is not", "SOLANA", sendRawTransaction, Stateful, solanaLongTerm, solanaLongTerm, 0},
		{"a write's is not, whatever its selection", "STRK", sendRawTransaction, Stateless, starknetTxNotFound, starknetTxNotFound, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rp := newBitcoinProcessor(t, tc.chain, tc.request, tc.selection)
			go sendNodeReply(rp, "node@a", time.Millisecond, http.StatusOK, tc.first)
			go sendNodeReply(rp, "node@b", 2*time.Millisecond, http.StatusOK, tc.second)
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			_ = rp.WaitForResults(ctx)

			_, nodeErrors, _ := rp.GetResultsData()
			require.Len(t, nodeErrors, 2, "setup: both replies are node errors")
			require.Equal(t, tc.want, rp.GetResultsSummary().NotFoundAnswers)
		})
	}
}

// Rulebook R-F for a batch of reads: the summary counts a provider's batch reply when every element
// is a not-found the rule treats as the answer, read on its own; a reply one element of which is
// another error is not counted, so such a batch fails over as before. (A reply one element of which is
// an answer is no node error at all.) A batch with a write in it is a write.
func TestResultsSummary_NotFoundRowsInABatch(t *testing.T) {
	const (
		getRawTransactions = `[{"jsonrpc":"1.0","id":1,"method":"getrawtransaction","params":["4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b"]},` +
			`{"jsonrpc":"1.0","id":2,"method":"getrawtransaction","params":["0e3e2357e806b6cdb1f70b54c3a3a17b6714ee1f0e68bebb44a74b1efd512098"]}]`
		withASend = `[{"jsonrpc":"1.0","id":1,"method":"getrawtransaction","params":["4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b"]},` +
			`{"jsonrpc":"1.0","id":2,"method":"sendrawtransaction","params":["0200000001aa"]}]`
		solanaNotFounds  = `[{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 397535724 was skipped, or missing in long-term storage"},"id":1},{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 397535725 was skipped, or missing in long-term storage"},"id":2}]`
		solanaAndFault   = `[{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 397535724 was skipped, or missing in long-term storage"},"id":1},{"jsonrpc":"2.0","error":{"code":-32603,"message":"Internal error"},"id":2}]`
		bitcoindNotFound = `[{"result":null,"error":{"code":-5,"message":"No such mempool or blockchain transaction. Use gettransaction for wallet transactions."},"id":1},{"result":null,"error":{"code":-5,"message":"Block not found"},"id":2}]`
		bitcoindAndOther = `[{"result":null,"error":{"code":-5,"message":"No such mempool or blockchain transaction. Use gettransaction for wallet transactions."},"id":1},{"result":null,"error":{"code":-5,"message":"Transaction not yet in block"},"id":2}]`
	)
	for _, tc := range []struct {
		name      string
		chain     chainGetter
		request   string
		selection Selection
		first     string
		second    string
		want      int
	}{
		{"Solana: every element -32009, twice", "SOLANA", getRawTransactions, Stateless, solanaNotFounds, solanaNotFounds, 2},
		{"Solana: one batch of not-founds, one with an internal error", "SOLANA", getRawTransactions, Stateless, solanaNotFounds, solanaAndFault, 1},
		{"bitcoind: every element a -5 not-found, twice", "BTC", getRawTransactions, Stateless, bitcoindNotFound, bitcoindNotFound, 2},

		{"Solana: -32009 beside an internal error is not", "SOLANA", getRawTransactions, Stateless, solanaAndFault, solanaAndFault, 0},
		{"bitcoind: a not-found beside its other -5 is not", "BTC", getRawTransactions, Stateless, bitcoindAndOther, bitcoindAndOther, 0},
		{"another chain's batch of -32009 is not", "ETH1", getRawTransactions, Stateless, solanaNotFounds, solanaNotFounds, 0},
		{"a batch with a write in it is not", "SOLANA", withASend, Stateful, solanaNotFounds, solanaNotFounds, 0},
		{"a batch with a write in it is not, whatever its selection", "SOLANA", withASend, Stateless, solanaNotFounds, solanaNotFounds, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rp := newBitcoinProcessor(t, tc.chain, tc.request, tc.selection)
			require.True(t, rp.RelayStateMachine.GetProtocolMessage().IsBatch(), "setup: the request is a batch")
			go sendNodeReply(rp, "node@a", time.Millisecond, http.StatusOK, tc.first)
			go sendNodeReply(rp, "node@b", 2*time.Millisecond, http.StatusOK, tc.second)
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			_ = rp.WaitForResults(ctx)

			_, nodeErrors, _ := rp.GetResultsData()
			require.Len(t, nodeErrors, 2, "setup: both replies are node errors")
			require.Equal(t, tc.want, rp.GetResultsSummary().NotFoundAnswers)
		})
	}
}
