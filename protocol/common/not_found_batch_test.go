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

// JSONRPCErrorNotFound reads a single reply as JSONRPCBatchNotFound reads each element: a not-found
// row, or one of bitcoind's -5 not-founds, by its own code and message, whatever the HTTP status
// (MAG-6332). A not-found that declares no not-found reason is not one: that provider could not
// serve the read.
func TestJSONRPCErrorNotFound(t *testing.T) {
	const (
		solanaLongTerm      = `{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 397535724 was skipped, or missing in long-term storage"},"id":7}`
		solanaLedgerJump    = `{"jsonrpc":"2.0","error":{"code":-32007,"message":"Slot 397535724 was skipped, or missing due to ledger jump to recent snapshot"},"id":7}`
		solanaNotAvailable  = `{"jsonrpc":"2.0","error":{"code":-32004,"message":"Block not available for slot 397535724"},"id":7}`
		internalError       = `{"jsonrpc":"2.0","error":{"code":-32603,"message":"Internal error"},"id":7}`
		block               = `{"jsonrpc":"2.0","result":{"blockhash":"x","parentSlot":397535723,"transactions":[]},"id":7}`
		stringCode          = `{"jsonrpc":"2.0","error":{"code":"-32009","message":"Slot 397535724 was skipped, or missing in long-term storage"},"id":7}`
		bitcoindTxNotFound  = `{"result":null,"error":{"code":-5,"message":"No such mempool or blockchain transaction. Use gettransaction for wallet transactions."},"id":1}`
		bitcoindBlock       = `{"result":null,"error":{"code":-5,"message":"Block not found"},"id":1}`
		bitcoindOtherMinus5 = `{"result":null,"error":{"code":-5,"message":"Transaction not yet in block"},"id":1}`
		bitcoindBehind      = `{"result":null,"error":{"code":-8,"message":"Block height out of range"},"id":1}`
	)
	solana, bitcoin, evm := FamilyScope(ChainFamilySolana), FamilyScope(ChainFamilyBitcoin), FamilyScope(ChainFamilyEVM)
	for _, tc := range []struct {
		name   string
		scope  ChainScope
		status int
		body   string
		want   bool
	}{
		{"Solana -32009", solana, http.StatusOK, solanaLongTerm, true},
		{"Solana -32009 inside a 500", solana, http.StatusInternalServerError, solanaLongTerm, true},
		{"bitcoind's transaction not-found", bitcoin, http.StatusOK, bitcoindTxNotFound, true},
		{"bitcoind's block not-found inside a 500", bitcoin, http.StatusInternalServerError, bitcoindBlock, true},

		{"Solana -32007, a pruned row", solana, http.StatusOK, solanaLedgerJump, false},
		{"Solana -32004, a block not yet there", solana, http.StatusOK, solanaNotAvailable, false},
		{"bitcoind's other -5", bitcoin, http.StatusOK, bitcoindOtherMinus5, false},
		{"bitcoind's -8 past its tip", bitcoin, http.StatusOK, bitcoindBehind, false},
		{"an internal error", solana, http.StatusOK, internalError, false},
		{"an answer", solana, http.StatusOK, block, false},
		{"a string code", solana, http.StatusOK, stringCode, false},
		{"-32009 on a chain of another family", evm, http.StatusOK, solanaLongTerm, false},
		{"bitcoind's -5 on a chain of another family", solana, http.StatusOK, bitcoindTxNotFound, false},
		{"a batch of not-founds, not a single reply", solana, http.StatusOK, "[" + solanaLongTerm + "]", false},
		{"no JSON", solana, http.StatusOK, solanaLongTerm[:20], false},
		{"no body", solana, http.StatusOK, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, JSONRPCErrorNotFound(tc.scope, spectypes.APIInterfaceJsonRPC, tc.status, []byte(tc.body)))
		})
	}
}
