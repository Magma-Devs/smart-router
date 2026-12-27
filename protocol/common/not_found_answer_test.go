package common

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// MAG-4448: which bitcoind replies the not-found rule answers with, read through the classifier as a
// reply is, with bitcoind's own messages (src/rpc/rawtransaction.cpp, blockchain.cpp, mempool.cpp).
func TestIsNotFoundAnswer_BitcoindMinus5NotFoundRowsOnly(t *testing.T) {
	for _, tc := range []struct {
		name    string
		family  ChainFamily
		code    int
		message string
		want    bool
	}{
		{"-5 transaction not found", ChainFamilyBitcoin, -5, "No such mempool or blockchain transaction. Use gettransaction for wallet transactions.", true},
		{"-5 transaction not in the mempool", ChainFamilyBitcoin, -5, "Transaction not in mempool", true},
		{"-5 block not found", ChainFamilyBitcoin, -5, "Block not found", true},
		{"-5 block hash not found", ChainFamilyBitcoin, -5, "Block hash not found", true},
		{"-5 transaction not found (Zebra)", ChainFamilyBitcoin, -5, "Transaction not found in mempool or best chain", true},

		// The other -5 and -8 rows keep failing over up to the error limit.
		{"-5 no transaction index", ChainFamilyBitcoin, -5, "No such mempool transaction. Use -txindex or provide a block hash to enable blockchain transaction queries. Use gettransaction for wallet transactions.", false},
		{"-5 a key or descriptor", ChainFamilyBitcoin, -5, "Unknown filtertype", false},
		{"-5 a transaction no block holds on this node (no -txindex)", ChainFamilyBitcoin, -5, "Transaction not yet in block", false},
		{"-5 a height this node has not reached", ChainFamilyBitcoin, -5, "block height not in best chain", false},
		{"-5 invalid address", ChainFamilyBitcoin, -5, "Invalid address", false},
		{"-8 height past this node's tip, the behind row", ChainFamilyBitcoin, -8, "Block height out of range", false},
		{"-8 target height after the tip", ChainFamilyBitcoin, -8, "Target block height 900000 after current tip 870000", false},
		{"-8 block not found (Zebra)", ChainFamilyBitcoin, -8, "Block not found", false},
		{"-8 a parameter", ChainFamilyBitcoin, -8, "Invalid parameter, vout cannot be negative", false},

		// Other chains are not decided here.
		{"EVM block not found", ChainFamilyEVM, -32000, "block not found", false},
		{"EVM -5 is not bitcoind's", ChainFamilyEVM, -5, "Block not found", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			verdict := ClassifyError(nil, tc.family, TransportJsonRPC, tc.code, tc.message)
			require.Equal(t, tc.want, IsNotFoundAnswer(tc.family, tc.code, verdict), "verdict %s", verdict.Name)
		})
	}
}

// MAG-6412: the -5 rows read bitcoind's own sentence, which opens its message, read as a reply is:
// inside the 200 bitcoind answers a JSON-RPC 2.0 request with, and inside the 500 it answers a
// JSON-RPC 1.0 request with, where the rows read "HTTP 500: " ahead of it. A -5 that quotes the
// request after words of its own is none of them, whatever the request carried: bitcoind v32.1
// writes "Invalid Bitcoin address: <output>" (src/rpc/rawtransaction_util.cpp:135, createrawtransaction),
// "'<expression>' is not a valid descriptor function" (src/script/descriptor.cpp:2794, under -5 from
// src/rpc/output_script.cpp:210) and `Pubkey "<key>" must be a hex string` (src/rpc/util.cpp:227).
func TestIsNotFoundAnswer_BitcoindMinus5ReadsBitcoindsOwnSentence(t *testing.T) {
	for _, tc := range []struct {
		name    string
		message string
		want    *RouterError
	}{
		// bitcoind v32.1 src/rpc/rawtransaction.cpp:338-346, mempool.cpp:955, blockchain.cpp:895,
		// txoutproof.cpp:177; Zebra v8.0.0 zebra-rpc/src/methods.rs:1472 and :2494.
		{"transaction not found", "No such mempool or blockchain transaction. Use gettransaction for wallet transactions.", RouterErrorChainTxNotFound},
		{"transaction not in the block given", "No such transaction found in the provided block. Use gettransaction for wallet transactions.", RouterErrorChainTxNotFound},
		{"transaction not in the mempool", "Transaction not in mempool", RouterErrorChainTxNotFound},
		{"transaction not found (Zebra)", "Transaction not found in mempool or best chain", RouterErrorChainTxNotFound},
		{"block not found", "Block not found", RouterErrorChainBlockNotFound},
		{"block not found in the chain", "Block not found in chain", RouterErrorChainBlockNotFound},
		{"block not found (Zebra)", "block not found", RouterErrorChainBlockNotFound},
		{"block hash not found", "Block hash not found", RouterErrorChainBlockNotFound},
		{"no transaction index", "No such mempool transaction. Use -txindex or provide a block hash to enable blockchain transaction queries. Use gettransaction for wallet transactions.", RouterErrorNodeDataNotHeld},
		{"transaction index still being built", "No such mempool transaction. Blockchain transactions are still in the process of being indexed. Use gettransaction for wallet transactions.", RouterErrorNodeDataNotHeld},

		{"an output address quoting the words", "Invalid Bitcoin address: No such mempool or blockchain transaction", RouterErrorChainBitcoinInvalidAddressOrKey},
		{"a descriptor quoting the words", "'Block not found' is not a valid descriptor function", RouterErrorChainBitcoinInvalidAddressOrKey},
		{"a public key quoting the words", `Pubkey "transaction not in mempool" must be a hex string`, RouterErrorChainBitcoinInvalidAddressOrKey},
		{"an output address quoting Zebra's words", "Invalid Bitcoin address: transaction not found", RouterErrorChainBitcoinInvalidAddressOrKey},
		{"an output address quoting the block hash words", "Invalid Bitcoin address: block hash not found", RouterErrorChainBitcoinInvalidAddressOrKey},
		{"an output address quoting the transaction index words", "Invalid Bitcoin address: No such mempool transaction. Use -txindex", RouterErrorChainBitcoinInvalidAddressOrKey},
	} {
		for _, status := range []int{http.StatusOK, http.StatusInternalServerError} {
			t.Run(fmt.Sprintf("%s, status %d", tc.name, status), func(t *testing.T) {
				verdict := ClassifyRecord(ChainFamilyBitcoin, ErrorRecord{Interface: spectypes.APIInterfaceJsonRPC, Status: status, Code: json.Number("-5"), Text: tc.message})
				require.Same(t, tc.want, verdict, "verdict %s", verdict.Name)
				notFound := tc.want == RouterErrorChainTxNotFound || tc.want == RouterErrorChainBlockNotFound
				require.Equal(t, notFound, IsNotFoundAnswer(ChainFamilyBitcoin, -5, verdict))
			})
		}
	}
}

func TestIsNotFoundAnswer_ReadsTheVerdictItIsGiven(t *testing.T) {
	require.True(t, IsNotFoundAnswer(ChainFamilyBitcoin, -5, RouterErrorChainTxNotFound))
	require.True(t, IsNotFoundAnswer(ChainFamilyBitcoin, -5, RouterErrorChainBlockNotFound))
	require.False(t, IsNotFoundAnswer(ChainFamilyBitcoin, -5, RouterErrorChainBitcoinInvalidAddressOrKey))
	require.False(t, IsNotFoundAnswer(ChainFamilyBitcoin, -5, nil))
	require.False(t, IsNotFoundAnswer(ChainFamilyBitcoin, 0, RouterErrorChainTxNotFound), "a reply with no JSON-RPC code")
}
