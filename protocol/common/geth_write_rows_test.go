package common

import (
	"regexp"
	"testing"

	"github.com/stretchr/testify/require"
)

// gethReply is one reply to eth_sendRawTransaction, under its JSON-RPC code, with real numbers
// filled in. Sources are geth v1.17.11 (commit 8f1cb155) unless the case names another client.
type gethReply struct {
	name    string
	code    int
	message string
	want    *RouterError
}

// TestGethRefusalsReadAsTheTransactionsOwn_MAG5268: geth refuses these transactions in its own
// words under -32000, every geth node at the same head refuses them, and the call added nothing to
// the pool. Each fell to -32000's NODE_SERVER_ERROR before its row: retried on another node, and
// blamed on the endpoint for the caller's transaction.
func TestGethRefusalsReadAsTheTransactionsOwn_MAG5268(t *testing.T) {
	for _, tc := range []gethReply{
		// The bytes are not a transaction (core/types/transaction.go L40-L41, rlp/decode.go).
		{"typed transaction too short", -32000, "typed transaction too short", RouterErrorChainTxRejected},
		{"rlp, legacy", -32000, "rlp: expected input list for types.LegacyTx", RouterErrorChainTxRejected},
		{"rlp, a typed field", -32000, "rlp: non-canonical integer (leading zero bytes) for uint64, decoding into (types.DynamicFeeTx).Nonce", RouterErrorChainTxRejected},
		{"rlp, under a status", -32000, "HTTP 500: rlp: expected input list for types.LegacyTx", RouterErrorChainTxRejected},
		{"chain id or signature over 256 bits", -32000, "transaction chain id or signature value exceeds 256 bits", RouterErrorChainTxRejected},

		// The sender cannot be recovered (core/types/transaction_signing.go L470-L512, wrapped by
		// core/txpool/validation.go L119).
		{"signed for another chain", -32000, "invalid sender: invalid chain id for signer: have 17000 want 560048", RouterErrorChainInvalidSignature},
		{"signed for an oversized chain id", -32000, "invalid sender: invalid chain id for signer: have 300-bit value want 560048", RouterErrorChainInvalidSignature},
		{"v, r, s", -32000, "invalid sender: invalid transaction v, r, s values", RouterErrorChainInvalidSignature},
		{"recovery failed", -32000, "invalid sender: recovery failed", RouterErrorChainInvalidSignature},
		{"invalid public key", -32000, "invalid sender: invalid public key", RouterErrorChainInvalidSignature},

		// Protocol limits and sanity checks (core/error.go, core/txpool/validation.go L103-L123,
		// core/state_transition.go L340-L352, L589, L614, L706-L720 and L837-L844, core/vm/common.go).
		{"EIP-7825 gas cap", -32000, "transaction gas limit too high (cap: 16777216, tx: 20000000)", RouterErrorChainGasLimitExceeded},
		{"EIP-7825 gas cap, Amsterdam", -32000, "transaction gas limit too high (cap: 4294967295, tx: 4294967296)", RouterErrorChainGasLimitExceeded},
		{"EIP-3860 initcode", -32000, "max initcode size exceeded: code size 49153 limit 49152", RouterErrorChainTxRejected},
		{"fee cap over 2^256-1", -32000, "max fee per gas higher than 2^256-1", RouterErrorChainTxRejected},
		{"fee cap over 2^256-1, eth_call", -32000, "err: max fee per gas higher than 2^256-1: address 0x1111111111111111111111111111111111111111, maxFeePerGas bit length: 257 (supplied gas 50000000)", RouterErrorChainTxRejected},
		{"tip over 2^256-1", -32000, "max priority fee per gas higher than 2^256-1", RouterErrorChainTxRejected},
		{"tip above fee cap", -32000, "max priority fee per gas higher than max fee per gas", RouterErrorChainTxRejected},
		{"tip above fee cap, eth_estimateGas", -32000, "failed with 50000000 gas: max priority fee per gas higher than max fee per gas: address 0x1111111111111111111111111111111111111111, maxPriorityFeePerGas: 2, maxFeePerGas: 1", RouterErrorChainTxRejected},
		{"EIP-2681 nonce", -32000, "nonce has max value", RouterErrorChainTxRejected},
		{"EIP-7623 floor", -32000, "insufficient gas for floor data gas cost: have 21000, want 25000", RouterErrorChainGasTooLow},
		{"EIP-7623 floor, eth_call", -32000, "err: insufficient gas for floor data gas cost: have 21000, want 25000 (supplied gas 21000)", RouterErrorChainGasTooLow},
		// From Amsterdam: the intrinsic cost or the floor above the per-transaction cap of 2^24.
		{"EIP-7623 floor, the intrinsic cost over the cap", -32000, "insufficient gas for floor data gas cost: intrinsic cost 25021000, floor: 21000", RouterErrorChainGasTooLow},
		{"EIP-7702 empty auth list", -32000, "EIP-7702 transaction with empty auth list", RouterErrorChainTxRejected},

		// Blob transactions (core/txpool/validation.go L150-L218, core/types/tx_blob.go L158-L164).
		{"blob fee cap under the protocol's minimum", -32000, "transaction gas price below minimum: blob fee cap 0, minimum needed 1", RouterErrorChainTxUnderpriced},
		{"no sidecar", -32000, "missing sidecar in blob transaction", RouterErrorChainTxRejected},
		{"no blobs", -32000, "blobless blob transaction", RouterErrorChainTxRejected},
		{"commitments and hashes", -32000, "invalid number of 2 blob commitments compared to 3 blob hashes", RouterErrorChainTxRejected},
		{"commitment hash", -32000, "blob 0: computed hash 0x01aa000000000000000000000000000000000000000000000000000000000000 mismatches transaction one 0x01bb000000000000000000000000000000000000000000000000000000000000", RouterErrorChainTxRejected},
		{"blob limit", -32000, "transaction blob limit exceeded: blob count 7, limit 6", RouterErrorChainTxRejected},
		{"KZG", -32000, "KZG verification error: invalid proof", RouterErrorChainTxRejected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want.Name, ClassifyReply(ChainFamilyEVM, "jsonrpc", tc.code, tc.message).Name)

			// geth's words, read only where EVM JSON-RPC is served: elsewhere the reply is what a
			// -32000 no row reads is there, under the same status.
			status := regexp.MustCompile(`^HTTP \d+: `).FindString(tc.message)
			unread := ClassifyReply(ChainFamilySolana, "jsonrpc", tc.code, status+"a sentence no row reads")
			require.Equal(t, unread.Name, ClassifyReply(ChainFamilySolana, "jsonrpc", tc.code, tc.message).Name)

			// And only under geth's code: under another, such as a gateway's own, the reply is what
			// one no row reads is under that code and status.
			unread = ClassifyReply(ChainFamilyEVM, "jsonrpc", -32010, status+"a sentence no row reads")
			require.Equal(t, unread.Name, ClassifyReply(ChainFamilyEVM, "jsonrpc", -32010, tc.message).Name)
		})
	}
}

// TestGethRepliesTheRowsLeaveAlone_MAG5268 pins the replies the geth write rows must not read: each
// classifies as it did before them, and each waits on a decision (the numbers are MAG-5268's).
func TestGethRepliesTheRowsLeaveAlone_MAG5268(t *testing.T) {
	for _, tc := range []gethReply{
		// Decision 1: a default node answers success for these; one run with --txpool.nolocals refuses.
		{"pool full", -32000, "txpool is full", RouterErrorChainMempoolFull},
		{"underpriced", -32000, "transaction underpriced", RouterErrorChainTxUnderpriced},
		{"future replaces pending", -32000, "future transaction tries to replace pending", RouterErrorNodeServerError},
		{"gapped delegated", -32000, "gapped-nonce tx from delegated accounts", RouterErrorNodeServerError},
		{"in-flight delegated", -32000, "in-flight transaction limit reached for delegated accounts", RouterErrorNodeServerError},
		{"authority reserved", -32000, "authority already reserved", RouterErrorNodeServerError},

		// Decision 2: the node's own settings.
		{"fee cap setting", -32000, "tx fee (1.83 ether) exceeds the configured cap (1.00 ether)", RouterErrorNodeServerError},
		{"EIP-155 setting", -32000, "only replay-protected (EIP-155) transactions allowed over RPC", RouterErrorNodeServerError},
		{"minimum tip setting", -32000, "transaction gas price below minimum: gas tip cap 0, minimum needed 1", RouterErrorNodeServerError},
		{"bor's minimum tip", -32000, "transaction gas price below minimum: gas tip cap 1000000000, minimum needed 25000000000", RouterErrorNodeServerError},

		// Decision 3: not refusals.
		{"request timed out", -32002, "request timed out", RouterErrorNodeResourceUnavailable},
		{"funds", -32000, "insufficient funds for gas * price + value: balance 100, tx cost 200, overshot 100", RouterErrorChainInsufficientFunds},
		{"nonce too high", -32000, "nonce too high: tx nonce 15, gapped nonce 12", RouterErrorChainNonceTooHigh},

		// Decision 4: other wordings. geth's pool words the first three so before v1.17.11, as bor, bsc
		// and op-geth still do (geth v1.17.10 core/txpool/validation.go L140, L151 and L168); the rest
		// are Erigon's and op-geth's.
		{"intrinsic gas, geth's pool before v1.17.11", -32000, "intrinsic gas too low: gas 21000, minimum needed 53000", RouterErrorChainGasTooLow},
		{"floor, geth's pool before v1.17.11", -32000, "insufficient gas for floor data gas cost: gas 21000, minimum needed 25000", RouterErrorNodeServerError},
		{"empty auth list, geth's pool before v1.17.11", -32000, "set code tx must have at least one authorization tuple", RouterErrorNodeServerError},
		{"Erigon's chain id", -32000, "invalid chain id, expected: 560048 got: 17000", RouterErrorNodeServerError},
		{"Erigon's gas limit", -32000, "INTERNAL_ERROR: gas limit is too high", RouterErrorNodeServerError},
		{"op-geth's gas limit", -32000, "exceeds maximum per-transaction gas limit: transaction gas 40000000, limit 30000000", RouterErrorNodeServerError},

		// Decision 5: a vendor's wording.
		{"vendor gas limit", -32000, "gas limit too high - 20000000", RouterErrorNodeServerError},
		{"vendor method", -32000, "method is not allowed on this endpoint", RouterErrorNodeServerError},

		// Decision 6, the node's version: a type or a sidecar another version takes.
		{"type not supported", -32000, "transaction type not supported", RouterErrorNodeServerError},
		{"type not supported, signer", -32000, "invalid sender: transaction type not supported", RouterErrorNodeServerError},
		{"type before its fork", -32000, "transaction type not supported: type 4 rejected, pool not yet in Prague", RouterErrorNodeServerError},
		{"blob tx version", -32000, "unsupported blob tx version 2", RouterErrorNodeServerError},
		{"sidecar conversion", -32000, "blob sidecar conversion failed: bad blob", RouterErrorNodeServerError},
		{"sidecar version", -32000, "Wrong sidecar format: unexpected sidecar version, want: 1, got: 0", RouterErrorNodeServerError},
		{"sidecar proofs", -32000, "Wrong sidecar format: invalid number of 1 blob proofs expected 128", RouterErrorNodeServerError},
		{"rlp with no transaction type", -32000, "rlp: input contains more than one value", RouterErrorNodeServerError},

		// Decision 7, the node's pool and load.
		{"account limit", -32000, "account limit exceeded: pooled 16 txs", RouterErrorNodeServerError},
		{"address reserved", -32000, "address already reserved", RouterErrorNodeServerError},
		{"conversion queue", -32000, "conversion queue is overloaded", RouterErrorNodeServerError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want.Name, ClassifyReply(ChainFamilyEVM, "jsonrpc", tc.code, tc.message).Name)
		})
	}
}
