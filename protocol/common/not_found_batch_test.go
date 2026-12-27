package common

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// Rulebook R-F for a batch: a JSON-RPC batch reply is a not-found answer only when every element is a
// not-found the rule treats as the answer, each read on its own by its own code and message. Any
// other element, an answer included, keeps the batch failing over.
func TestJSONRPCBatchNotFound(t *testing.T) {
	const (
		solanaLongTerm7   = `{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 397535724 was skipped, or missing in long-term storage"},"id":7}`
		solanaLongTerm8   = `{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 397535725 was skipped, or missing in long-term storage"},"id":8}`
		solanaLedgerJump8 = `{"jsonrpc":"2.0","error":{"code":-32007,"message":"Slot 397535725 was skipped, or missing due to ledger jump to recent snapshot"},"id":8}`
		internalError8    = `{"jsonrpc":"2.0","error":{"code":-32603,"message":"Internal error"},"id":8}`
		block8            = `{"jsonrpc":"2.0","result":{"blockhash":"x","parentSlot":397535724,"transactions":[]},"id":8}`
		stringCode8       = `{"jsonrpc":"2.0","error":{"code":"-32009","message":"Slot 397535725 was skipped, or missing in long-term storage"},"id":8}`
		noCode8           = `{"jsonrpc":"2.0","error":{"message":"Slot 397535725 was skipped, or missing in long-term storage"},"id":8}`
		// -32009 whose message also names a connection fault: the prefix reads it as no reply.
		solanaLongTermConnectionRefused8 = `{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 397535725 was skipped, or missing in long-term storage: connection refused"},"id":8}`

		bitcoindTxNotFound    = `{"result":null,"error":{"code":-5,"message":"No such mempool or blockchain transaction. Use gettransaction for wallet transactions."},"id":1}`
		bitcoindBlockNotFound = `{"result":null,"error":{"code":-5,"message":"Block not found"},"id":2}`
		bitcoindOtherMinus5   = `{"result":null,"error":{"code":-5,"message":"Transaction not yet in block"},"id":2}`
	)
	solana, bitcoin, evm := FamilyScope(ChainFamilySolana), FamilyScope(ChainFamilyBitcoin), FamilyScope(ChainFamilyEVM)
	for _, tc := range []struct {
		name  string
		scope ChainScope
		body  string
		want  bool
	}{
		{"one element, Solana -32009", solana, "[" + solanaLongTerm7 + "]", true},
		{"two elements, both Solana -32009", solana, "[" + solanaLongTerm7 + "," + solanaLongTerm8 + "]", true},
		{"whitespace before the batch", solana, "\n  [" + solanaLongTerm7 + "]", true},
		{"two elements, bitcoind's transaction and block not-found", bitcoin, "[" + bitcoindTxNotFound + "," + bitcoindBlockNotFound + "]", true},

		{"-32009 beside an internal error", solana, "[" + solanaLongTerm7 + "," + internalError8 + "]", false},
		{"-32009 beside a pruned row (-32007)", solana, "[" + solanaLongTerm7 + "," + solanaLedgerJump8 + "]", false},
		{"-32009 beside an answer", solana, "[" + solanaLongTerm7 + "," + block8 + "]", false},
		{"-32009 beside an element that is no object", solana, "[" + solanaLongTerm7 + ",1]", false},
		{"-32009 beside a string code", solana, "[" + solanaLongTerm7 + "," + stringCode8 + "]", false},
		{"-32009 beside an error with no code", solana, "[" + solanaLongTerm7 + "," + noCode8 + "]", false},
		{"-32009 naming a connection fault", solana, "[" + solanaLongTermConnectionRefused8 + "]", false},
		{"-32009 beside a -32009 naming a connection fault", solana, "[" + solanaLongTerm7 + "," + solanaLongTermConnectionRefused8 + "]", false},
		{"bitcoind's not-found beside its other -5", bitcoin, "[" + bitcoindTxNotFound + "," + bitcoindOtherMinus5 + "]", false},
		{"-32009 on a chain of another family", evm, "[" + solanaLongTerm7 + "]", false},
		{"bitcoind's -5 on a chain of another family", solana, "[" + bitcoindTxNotFound + "]", false},
		{"a single not-found, not a batch", solana, solanaLongTerm7, false},
		{"an empty batch", solana, "[]", false},
		{"no JSON", solana, "[" + solanaLongTerm7, false},
		{"no body", solana, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, JSONRPCBatchNotFound(tc.scope, spectypes.APIInterfaceJsonRPC, http.StatusOK, []byte(tc.body)))
		})
	}
}

// The prefix reads each element of a batch as the results manager reads a single reply (MAG-6332): a
// batch of not-founds under a 429 is a rate limit, not a not-found answer.
func TestJSONRPCBatchNotFound_ThePrefixDecidesFirst(t *testing.T) {
	const solanaLongTerm = `{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 397535724 was skipped, or missing in long-term storage"},"id":7}`
	solana := FamilyScope(ChainFamilySolana)
	require.True(t, JSONRPCBatchNotFound(solana, spectypes.APIInterfaceJsonRPC, http.StatusOK, []byte("["+solanaLongTerm+"]")))
	require.False(t, JSONRPCBatchNotFound(solana, spectypes.APIInterfaceJsonRPC, http.StatusTooManyRequests, []byte("["+solanaLongTerm+"]")))
}
