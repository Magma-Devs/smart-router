package rpcsmartrouter

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
)

// The verdicts a JSON-RPC 5xx's body can be released as (answerVerdict) that are the node out of
// capacity or timed out. Inside a 5xx each counts as the attempt's failure, as before.
var releasedAsTheNodesCapacity = []string{
	"PROTOCOL_RATE_LIMITED",
	"NODE_RATE_LIMITED",
	"NODE_HTTP2_RATE_LIMITED",
	"NODE_RESOURCE_UNAVAILABLE",  // EIP-1474 -32002, such as "request timed out"
	"NODE_ABORTED",               // CometBFT's "timed out waiting for tx to be included in a block"
	"NODE_SUBSCRIPTION_CAPACITY", // CometBFT's max_subscription_clients
	"CHAIN_MEMPOOL_FULL",         // "txpool is full", CometBFT's "mempool is full"
}

// The verdicts a JSON-RPC 5xx's body can be released as that are an answer about the request or the
// data. Inside a 5xx each counts as the same body inside a 200 does.
var releasedAsAnAnswer = []string{
	// What the node offers: a method, an endpoint, a verb, the router's access.
	"NODE_METHOD_NOT_FOUND", "NODE_METHOD_NOT_SUPPORTED", "NODE_UNIMPLEMENTED", "NODE_ENDPOINT_NOT_FOUND",
	"NODE_METHOD_NOT_ALLOWED", "NODE_UNAUTHORIZED", "NODE_ACCESS_DENIED", "NODE_UNRECOGNIZED_ERROR",
	"NODE_SUBSCRIPTION_LIMIT", "NODE_REFUSED_REQUEST", "NODE_PARSE_ERROR",
	// A limit on what the request asks, such as an eth_getLogs range.
	"NODE_LIMIT_EXCEEDED",
	// Data the node does not hold.
	"NODE_RESOURCE_NOT_FOUND", "NODE_DATA_NOT_HELD",
	// The chain's answer about a transaction or a call.
	"CHAIN_NONCE_TOO_LOW", "CHAIN_NONCE_TOO_HIGH", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_GAS_TOO_LOW",
	"CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_TX_UNDERPRICED", "CHAIN_TX_ALREADY_KNOWN", "CHAIN_TX_REPLACEMENT_UNDERPRICED",
	"CHAIN_TX_TOO_LARGE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_INVALID_SEQUENCE", "CHAIN_INSUFFICIENT_FEE",
	"CHAIN_TX_REJECTED", "CHAIN_DOUBLE_SPEND", "CHAIN_INVALID_SIGNATURE",
	"CHAIN_EXECUTION_REVERTED", "CHAIN_OUT_OF_GAS", "CHAIN_STACK_OVERFLOW", "CHAIN_INVALID_OPCODE",
	"CHAIN_WRITE_PROTECTION", "CHAIN_CONTRACT_SIZE_EXCEEDED", "CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_ZKEVM_OUT_OF_COUNTERS",
	"CHAIN_BLOCK_NOT_FOUND", "CHAIN_TX_NOT_FOUND", "CHAIN_RECEIPT_NOT_FOUND", "CHAIN_STATE_PRUNED",
	"CHAIN_DATA_NOT_AVAILABLE", "CHAIN_BLOCK_TOO_OLD", "CHAIN_LOG_RESPONSE_TOO_LARGE", "CHAIN_RESPONSE_TOO_LARGE",
	// Solana's rows.
	"CHAIN_SOLANA_MISSING_LONG_TERM", "CHAIN_SOLANA_LEDGER_JUMP", "CHAIN_SOLANA_BLOCKHASH_NOT_FOUND",
	"CHAIN_SOLANA_SIMULATION_FAILED", "CHAIN_SOLANA_SIGNATURE_VERIFY_FAILED", "CHAIN_SOLANA_EXCLUDED_FROM_INDEX",
	"CHAIN_SOLANA_SIGNATURE_LENGTH_MISMATCH", "CHAIN_SOLANA_BLOCK_STATUS_UNAVAILABLE", "CHAIN_SOLANA_TX_VERSION_UNSUPPORTED",
	"CHAIN_SOLANA_MIN_CONTEXT_SLOT_NOT_REACHED",
	// Starknet's rows.
	"CHAIN_STARKNET_FAILED_TO_RECEIVE_TX", "CHAIN_STARKNET_CLASS_NOT_FOUND", "CHAIN_STARKNET_COMPILATION_FAILED",
	"CHAIN_STARKNET_CLASS_ALREADY_DECLARED", "CHAIN_STARKNET_CONTRACT_ERROR", "CHAIN_STARKNET_TX_EXEC_ERROR",
	"CHAIN_STARKNET_INVALID_NONCE", "CHAIN_STARKNET_INSUFFICIENT_FEE", "CHAIN_STARKNET_INSUFFICIENT_BALANCE",
	"CHAIN_STARKNET_VALIDATION_FAILURE", "CHAIN_STARKNET_CONTRACT_NOT_FOUND", "CHAIN_STARKNET_BLOCK_NOT_FOUND",
	"CHAIN_STARKNET_TX_HASH_NOT_FOUND", "CHAIN_STARKNET_DUPLICATE_TX", "CHAIN_STARKNET_TX_VERSION_UNSUPPORTED",
	// Bitcoin's rows.
	"CHAIN_BITCOIN_VERIFY_ERROR", "CHAIN_BITCOIN_VERIFY_REJECTED", "CHAIN_BITCOIN_ALREADY_IN_CHAIN",
	"CHAIN_BITCOIN_WALLET_INSUFFICIENT_FUNDS", "CHAIN_BITCOIN_INVALID_PARAMETER", "CHAIN_BITCOIN_INVALID_ADDRESS_OR_KEY",
	"CHAIN_BITCOIN_DESERIALIZATION_ERROR", "CHAIN_BITCOIN_TYPE_ERROR",
	// NEAR's and Tron's rows.
	"CHAIN_NEAR_UNKNOWN_BLOCK", "CHAIN_NEAR_UNKNOWN_CHUNK", "CHAIN_NEAR_INVALID_SHARD_ID", "CHAIN_TRON_BLOCK_HASH_NOT_HELD",
	// The caller's request.
	"USER_PARSE_ERROR", "USER_INVALID_REQUEST", "USER_INVALID_PARAMS", "USER_INVALID_BLOCK_FORMAT",
	"USER_INVALID_ADDRESS", "USER_REQUEST_TOO_LARGE", "USER_INVALID_HEX",
}

// MAG-5674: every verdict a JSON-RPC 5xx's body can be released as is on one side, and
// servedAnswerInsideStatusError puts it there: the node's capacity counts as failed, an answer
// counts as served. A verdict the release starts reading fails here until it is placed.
func TestEveryReleasedVerdictHasASide(t *testing.T) {
	side := map[string]bool{} // true: counts as served
	for _, name := range releasedAsTheNodesCapacity {
		side[name] = false
	}
	for _, name := range releasedAsAnAnswer {
		_, twice := side[name]
		require.False(t, twice, "%s is on both sides", name)
		side[name] = true
	}

	placed := map[string]bool{}
	for _, verdict := range common.RegisteredRouterErrors() {
		if !answerVerdict(verdict) {
			_, listed := side[verdict.Name]
			require.False(t, listed, "%s is listed, and the release does not read it", verdict.Name)
			continue
		}
		served, listed := side[verdict.Name]
		require.True(t, listed, "%s can be released from a 5xx: place it with the node's capacity or with the answers", verdict.Name)
		placed[verdict.Name] = true
		released := &relaycore.AnswerInsideError{Verdict: verdict}
		if served {
			require.Same(t, released, servedAnswerInsideStatusError(released), "%s inside a 5xx counts as served", verdict.Name)
		} else {
			require.Nil(t, servedAnswerInsideStatusError(released), "%s inside a 5xx counts as failed", verdict.Name)
		}
	}
	for name := range side {
		require.True(t, placed[name], "%s is listed and no registered verdict has the name", name)
	}
	require.Nil(t, servedAnswerInsideStatusError(nil), "nothing released, nothing served")
}
