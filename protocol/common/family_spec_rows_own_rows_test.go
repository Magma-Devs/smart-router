package common

// The differences lava-specs #355 to #358 and #360 to #365 make in the family check
// (TestLavaSpecRowsMatchTheRouterFamilies). Each change gives a spec rows for its node software's own
// errors, and the testnets that import the spec read them. Keys are built and declared as specUpdates'
// are, and a row differs from its family in the ways family_spec_rows_spec_updates_test.go describes.
//
// One row gives a verdict of its own where a router row reads the same words, and is wrong for some of
// the replies that carry them: neutronRateLimitWordsDifference says which.

// ownEVMRowsReason is the reason for an EVM chain's rows for its own node's errors: change names the
// lava-specs change and the spec, and errors what the rows read.
func ownEVMRowsReason(change, errors string) string {
	return "lava-specs " + change + " " + errors +
		" get a verdict by their words from the chain's own rows, read ahead of the rows it imports from ETH1. The " +
		"EVM family gives none of those words another verdict: on main a reply that carries them is unknown, or " +
		"takes the verdict of its status or its code alone (-32001, -32002, -32003, -32005, -32602). Where the " +
		"check joins a row's words to a family row's in one message, the chain's row is read first"
}

var (
	plasmaRowsDifference = ownEVMRowsReason("#355: PLASMA, which PLASMAT imports.",
		"reth's request, transaction and pool errors")
	arbitrumRowsDifference = ownEVMRowsReason("#357: ARBITRUM, which ARBITRUMN and ARBITRUMS import.",
		"nitro's sequencer and conditional-transaction errors")
	celoRowsDifference = ownEVMRowsReason("#358: CELO, which ALFAJORES and CELOS import.",
		"celo-kona's fee-currency refusals")
	zeroGravityRowsDifference = ownEVMRowsReason("#360: 0G, which 0GT imports.",
		"0g-reth's transaction refusals and its block, state and log limits")
	sonicRowsDifference = ownEVMRowsReason("#361: SONIC, which SONICB and SONICT import.",
		"sonic's transaction refusals and its bundle, dag, epoch and debug errors")
	xdcRowsDifference = ownEVMRowsReason("#365: XDC, which XDCT imports.",
		"XDPoSChain's call and signature refusals")
)

const plasmaMeetsETH1RowsDifference = "lava-specs #355: PLASMA's rows add the codes -32001 and -32003 and the " +
	"words \"out of gas:\" to the replies the check builds for ETH1's rows. The router's generic row reads \"out " +
	"of gas\" anywhere in a message, where PLASMA's reads it only where it opens one, so ETH1's rows decide a " +
	"message that carries it after their words, as on OKB (#325); and ETH1's header row reads its words where the " +
	"EVM family reads those codes alone"

// ownCosmosRowsReason is ownEVMRowsReason for a Cosmos SDK chain.
func ownCosmosRowsReason(change, errors string) string {
	return "lava-specs " + change + " " + errors +
		" get a verdict by their words. The CosmosSDK family gives none of those words another verdict: on main a " +
		"reply that carries them is unknown, or takes the verdict of its REST or gRPC status alone. Where the check " +
		"joins a row's words to a family row's in one message, the chain's row is read first"
}

var (
	junoRowsDifference = ownCosmosRowsReason("#356: JUN1, which JUNT1 imports.",
		"wasmd's contract errors and juno's feemarket and tokenfactory refusals")
	fetchaiRowsDifference = ownCosmosRowsReason("#362: FETCHAI, which FETCHAIT imports.",
		"wasmd's contract errors, the account blacklist's, ibc-go's transfer errors and CometBFT's mempool refusals")
	neutronRowsDifference = ownCosmosRowsReason("#363: NEUTRON, which NEUTRONT imports.",
		"neutron's dex, interchain query, global fee and denom errors, wasmd's contract errors and CometBFT's RPC "+
			"errors")
)

// neutronRateLimitWordsDifference declares a verdict that is right for one reply and wrong for another
// with the same words. Neutron always writes something before them, its contract's own message
// (errorsmod.Wrap in x/ibc-rate-limit), and a provider that throttles the router often writes nothing
// else. The row reads both, on REST and Tendermint RPC too, where no family row reads the words and
// neutronRowsDifference declares it.
const neutronRateLimitWordsDifference = "lava-specs #363: NEUTRON's cosmossdk.ibc_rate_limit_exceeded reads \"rate " +
	"limit exceeded\" anywhere in a gRPC reply as the caller's own limit (class C2/over_limit), where " +
	"GRPCRateLimitTexts gives NODE_RATE_LIMITED. That is right for Neutron's IBC transfer quota, and wrong for a " +
	"provider that throttles the router in the same words: from the reads stage on, the client gets that " +
	"provider's refusal and no other provider is asked. The row needs narrower words in lava-specs. The check also " +
	"puts these words beside every other row's, so each of those gives its verdict in place of NODE_RATE_LIMITED " +
	"there"

const moneroRowsDifference = "lava-specs #364: monerod's JSON-RPC errors, and the status it writes inside a " +
	"result, get a verdict by their code, words and method from MONERO's rows, which MONEROT imports. The Monero " +
	"family has no rows, so on main each is unknown under a 200 and takes its status's verdict under a 500"

func init() {
	declareSpecUpdates(ownRowUpdates)
}

// ownRowUpdates are the differences init declares, a change at a time.
var ownRowUpdates = []specUpdate{
	{ // lava-specs #355: 424 keys
		chains: []string{"PLASMA", "PLASMAT"}, apiInterface: "jsonrpc", family: "EVM",
		reason: plasmaRowsDifference,
		rows: []specUpdateRow{
			{"evm.authority_already_reserved", "class C3/limit", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_OUT_OF_GAS", "CHAIN_STATE_PRUNED",
				"CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.authorization_list_missing", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_OUT_OF_GAS", "CHAIN_STATE_PRUNED",
				"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.authorization_list_not_supported", "class C3/version", []string{"CHAIN_TX_REJECTED"}},
			{"evm.blob_too_many_blobs", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_OUT_OF_GAS", "CHAIN_STATE_PRUNED",
				"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.empty_raw_transaction_data", "CHAIN_TX_REJECTED", []string{"USER_INVALID_PARAMS"}},
			{"evm.failed_to_decode_signed_transaction", "CHAIN_TX_REJECTED", []string{"USER_INVALID_PARAMS"}},
			{"evm.gas_limit_too_high", "CHAIN_GAS_LIMIT_EXCEEDED", []string{"CHAIN_TX_REJECTED"}},
			{"evm.gas_required_exceeds_allowance", "CHAIN_INSUFFICIENT_FUNDS", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_OUT_OF_GAS", "CHAIN_STATE_PRUNED",
				"CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.header_not_found", "CHAIN_BLOCK_NOT_FOUND", []string{"NODE_RESOURCE_NOT_FOUND"}},
			{"evm.inflight_tx_limit_reached_delegated", "class C3/limit", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_OUT_OF_GAS", "CHAIN_STATE_PRUNED",
				"CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.insufficient_funds", "CHAIN_INSUFFICIENT_FUNDS", []string{"CHAIN_TX_REJECTED"}},
			{"evm.intrinsic_gas_too_high", "CHAIN_GAS_LIMIT_EXCEEDED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_TOO_LOW",
				"CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_OUT_OF_GAS", "CHAIN_STATE_PRUNED",
				"CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.invalid_chain_id", "CHAIN_INVALID_SIGNATURE", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_OUT_OF_GAS", "CHAIN_STATE_PRUNED",
				"CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.invalid_sender", "CHAIN_INVALID_SIGNATURE", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_OUT_OF_GAS", "CHAIN_STATE_PRUNED",
				"CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.invalid_transaction_signature", "CHAIN_INVALID_SIGNATURE", []string{"USER_INVALID_PARAMS"}},
			{"evm.max_tx_gas_limit_exceeded", "CHAIN_GAS_LIMIT_EXCEEDED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_TOO_LOW",
				"CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_OUT_OF_GAS", "CHAIN_STATE_PRUNED",
				"CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.negative_value", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_OUT_OF_GAS", "CHAIN_STATE_PRUNED",
				"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.out_of_gas", "CHAIN_OUT_OF_GAS", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED", "CHAIN_TX_REJECTED",
				"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "NODE_LIMIT_EXCEEDED", "NODE_RESOURCE_NOT_FOUND",
				"NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR", "USER_INVALID_PARAMS",
			}},
			{"evm.out_of_order_tx_from_delegated", "class C3/limit", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_OUT_OF_GAS", "CHAIN_STATE_PRUNED",
				"CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.priority_fee_below_minimum", "CHAIN_TX_UNDERPRICED", []string{"CHAIN_TX_REJECTED"}},
			{"evm.transaction_type_not_supported", "class C3/version", []string{"CHAIN_TX_REJECTED"}},
			{"evm.txpool_full", "CHAIN_MEMPOOL_FULL", []string{"CHAIN_TX_REJECTED"}},
		},
	},
	{ // lava-specs #355: 92 keys
		chains: []string{"PLASMA", "PLASMAT"}, apiInterface: "jsonrpc", family: "EVM",
		reason: plasmaMeetsETH1RowsDifference,
		rows: []specUpdateRow{
			{"erigon.beyond_latest_executed", "NODE_SYNCING", []string{"CHAIN_OUT_OF_GAS"}},
			{"erigon.blob_sidecar_conversion_failed", "class C3/version", []string{"CHAIN_OUT_OF_GAS"}},
			{"erigon.call_timeout", "class C3/limit", []string{"CHAIN_OUT_OF_GAS"}},
			{"erigon.header_not_found", "CHAIN_BLOCK_NOT_FOUND", []string{"CHAIN_OUT_OF_GAS"}},
			{"erigon.not_executed", "NODE_SYNCING", []string{"CHAIN_OUT_OF_GAS"}},
			{"erigon.state_pruned", "CHAIN_STATE_PRUNED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.account_limit_exceeded", "class C3/limit", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.address_already_reserved", "class C3/limit", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.blob_commitment_count", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.blob_fee_cap_below_minimum", "CHAIN_TX_UNDERPRICED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.blob_hash_mismatch", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.blob_limit_exceeded", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.blob_proof_count", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.blob_sidecar_conversion_failed", "class C3/version", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.blobless_blob_transaction", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.call_timeout", "class C3/limit", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.conversion_queue_overloaded", "class C3/limit", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.empty_auth_list", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.floor_data_gas", "CHAIN_GAS_TOO_LOW", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.floor_data_gas_minimum_needed", "CHAIN_GAS_TOO_LOW", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.gas_limit_too_high", "CHAIN_GAS_LIMIT_EXCEEDED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.gas_tip_below_minimum", "CHAIN_TX_UNDERPRICED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.header_not_found", "CHAIN_BLOCK_NOT_FOUND", []string{
				"CHAIN_OUT_OF_GAS", "CHAIN_TX_REJECTED", "NODE_RESOURCE_NOT_FOUND",
			}},
			{"geth.kzg_verification_error", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.max_fee_too_high", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.max_initcode_size_exceeded", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.max_priority_fee_too_high", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.missing_sidecar", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.nonce_max", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.rlp_transaction", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.set_code_tx_without_authorization", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.signature_value_too_large", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.state_pruned", "CHAIN_STATE_PRUNED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.tip_above_fee_cap", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.transaction_type_not_supported", "class C3/version", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.tx_fee_cap", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.tx_indexing", "class C3/behind", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.typed_transaction_too_short", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.unexpected_sidecar_version", "class C3/version", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.unprotected_transaction", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.unsupported_blob_tx_version", "class C3/version", []string{"CHAIN_OUT_OF_GAS"}},
			{"nethermind.call_timeout", "class C3/limit", []string{"CHAIN_OUT_OF_GAS"}},
			{"nethermind.header_not_found", "CHAIN_BLOCK_NOT_FOUND", []string{"CHAIN_OUT_OF_GAS"}},
			{"nethermind.pruned_history", "CHAIN_STATE_PRUNED", []string{"CHAIN_OUT_OF_GAS"}},
		},
	},
	{ // lava-specs #356: 126 keys
		chains: []string{"JUN1", "JUNT1"}, apiInterface: "grpc", family: "CosmosSDK",
		reason: junoRowsDifference,
		rows: []specUpdateRow{
			{"cosmossdk.feemarket_no_fee_coins", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.feemarket_too_many_fee_coins", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.tokenfactory_denom_exists", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.tokenfactory_denom_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.tokenfactory_subdenom_too_long", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_create_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_execute_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_instantiate_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_migrate_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_no_such_code", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_no_such_contract", "CHAIN_ACCOUNT_NOT_FOUND", []string{
				"CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_query_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_vm_error", "NODE_INTERNAL_ERROR", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "UNKNOWN_ERROR",
			}},
		},
	},
	{ // lava-specs #356: 126 keys
		chains: []string{"JUN1", "JUNT1"}, apiInterface: "rest", family: "CosmosSDK",
		reason: junoRowsDifference,
		rows: []specUpdateRow{
			{"cosmossdk.feemarket_no_fee_coins", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.feemarket_too_many_fee_coins", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.tokenfactory_denom_exists", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.tokenfactory_denom_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.tokenfactory_subdenom_too_long", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_create_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_execute_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_instantiate_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_migrate_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_no_such_code", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_no_such_contract", "CHAIN_ACCOUNT_NOT_FOUND", []string{
				"CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_query_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_vm_error", "NODE_INTERNAL_ERROR", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"USER_INVALID_REQUEST",
			}},
		},
	},
	{ // lava-specs #356: 126 keys
		chains: []string{"JUN1", "JUNT1"}, apiInterface: "tendermintrpc", family: "CosmosSDK",
		reason: junoRowsDifference,
		rows: []specUpdateRow{
			{"cosmossdk.feemarket_no_fee_coins", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.feemarket_too_many_fee_coins", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.tokenfactory_denom_exists", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.tokenfactory_denom_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.tokenfactory_subdenom_too_long", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_create_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_execute_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_instantiate_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_migrate_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_no_such_code", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_no_such_contract", "CHAIN_ACCOUNT_NOT_FOUND", []string{
				"CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_query_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_vm_error", "NODE_INTERNAL_ERROR", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "UNKNOWN_ERROR",
			}},
		},
	},
	{ // lava-specs #357: 243 keys
		chains: []string{"ARBITRUM", "ARBITRUMN", "ARBITRUMS"}, apiInterface: "jsonrpc", family: "EVM",
		reason: arbitrumRowsDifference,
		rows: []specUpdateRow{
			{"evm.chain_policy_rejected", "class C3/limit", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_STATE_PRUNED", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.no_sequencer", "class C5/", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_STATE_PRUNED", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_LIMIT_EXCEEDED", "NODE_RESOURCE_UNAVAILABLE",
				"UNKNOWN_ERROR", "USER_INVALID_PARAMS",
			}},
			{"evm.sequencer_queue_full", "CHAIN_MEMPOOL_FULL", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED", "CHAIN_TX_REPLACEMENT_UNDERPRICED",
				"CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.too_many_pending_conditional_txs", "class C3/limit", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED",
				"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.tx_sync_timeout", "NODE_GATEWAY_TIMEOUT", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED",
				"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
		},
	},
	{ // lava-specs #358: 315 keys
		chains: []string{"ALFAJORES", "CELO", "CELOS"}, apiInterface: "jsonrpc", family: "EVM",
		reason: celoRowsDifference,
		rows: []specUpdateRow{
			{"evm.fee_currency_debit_simulation_failed", "class C2/invalid", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_STATE_PRUNED", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.fee_currency_gas_fee_cap_below_floor", "class C2/invalid", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_STATE_PRUNED", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.fee_currency_insufficient_balance", "CHAIN_INSUFFICIENT_FUNDS", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED", "CHAIN_TX_REJECTED",
				"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.fee_currency_insufficient_balance_cumulative", "CHAIN_INSUFFICIENT_FUNDS", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED", "CHAIN_TX_REJECTED",
				"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.fee_currency_intrinsic_gas_too_low", "CHAIN_GAS_TOO_LOW", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW",
			}},
			{"evm.fee_currency_not_registered", "class C2/invalid", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_STATE_PRUNED", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.fee_currency_not_registered_simulation", "class C2/invalid", []string{"NODE_INTERNAL_ERROR"}},
			{"evm.fee_currency_priority_fee_below_minimum", "class C2/invalid", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_STATE_PRUNED", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
		},
	},
	{ // lava-specs #360: 644 keys
		chains: []string{"0G", "0GT"}, apiInterface: "jsonrpc", family: "EVM",
		reason: zeroGravityRowsDifference,
		rows: []specUpdateRow{
			{"evm.reth_auth_list_invalid_fields", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED", "CHAIN_TX_REPLACEMENT_UNDERPRICED",
				"CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_LIMIT_EXCEEDED",
				"NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR", "USER_INVALID_PARAMS",
			}},
			{"evm.reth_auth_list_not_supported", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED", "CHAIN_TX_REPLACEMENT_UNDERPRICED",
				"CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_LIMIT_EXCEEDED",
				"NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR", "USER_INVALID_PARAMS",
			}},
			{"evm.reth_authority_already_reserved", "class C3/limit", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED", "CHAIN_TX_REJECTED",
				"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "NODE_LIMIT_EXCEEDED", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
				"USER_INVALID_PARAMS",
			}},
			{"evm.reth_blob_hash_version_mismatch", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED", "CHAIN_TX_REPLACEMENT_UNDERPRICED",
				"CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_LIMIT_EXCEEDED",
				"NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR", "USER_INVALID_PARAMS",
			}},
			{"evm.reth_blob_sidecar_not_found", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED", "CHAIN_TX_REPLACEMENT_UNDERPRICED",
				"CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_LIMIT_EXCEEDED",
				"NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR", "USER_INVALID_PARAMS",
			}},
			{"evm.reth_block_not_found", "CHAIN_BLOCK_NOT_FOUND", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW",
				"CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED",
				"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_LIMIT_EXCEEDED", "NODE_RESOURCE_UNAVAILABLE", "USER_INVALID_PARAMS",
			}},
			{"evm.reth_inflight_limit_delegated", "class C3/limit", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED", "CHAIN_TX_REJECTED",
				"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "NODE_LIMIT_EXCEEDED", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
				"USER_INVALID_PARAMS",
			}},
			{"evm.reth_insufficient_funds", "CHAIN_INSUFFICIENT_FUNDS", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "NODE_LIMIT_EXCEEDED",
				"NODE_RESOURCE_UNAVAILABLE", "USER_INVALID_PARAMS",
			}},
			{"evm.reth_invalid_sender", "CHAIN_INVALID_SIGNATURE", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED", "CHAIN_TX_REJECTED",
				"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "NODE_LIMIT_EXCEEDED", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
				"USER_INVALID_PARAMS",
			}},
			{"evm.reth_log_range_limit", "class C3/limit", []string{"USER_INVALID_PARAMS"}},
			{"evm.reth_log_result_limit", "CHAIN_LOG_RESPONSE_TOO_LARGE", []string{"USER_INVALID_PARAMS"}},
			{"evm.reth_max_initcode_size_exceeded", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_STATE_PRUNED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_LIMIT_EXCEEDED", "NODE_RESOURCE_UNAVAILABLE",
				"UNKNOWN_ERROR", "USER_INVALID_PARAMS",
			}},
			{"evm.reth_nonce_max", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_STATE_PRUNED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_LIMIT_EXCEEDED", "NODE_RESOURCE_UNAVAILABLE",
				"UNKNOWN_ERROR", "USER_INVALID_PARAMS",
			}},
			{"evm.reth_priority_fee_below_minimum", "CHAIN_TX_UNDERPRICED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED", "CHAIN_TX_REJECTED",
				"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "NODE_INTERNAL_ERROR",
				"NODE_LIMIT_EXCEEDED", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR", "USER_INVALID_PARAMS",
			}},
			{"evm.reth_state_pruned", "CHAIN_STATE_PRUNED", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW",
				"CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE",
				"CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REJECTED",
				"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "NODE_LIMIT_EXCEEDED", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
				"USER_INVALID_PARAMS",
			}},
			{"evm.reth_tip_above_fee_cap", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_STATE_PRUNED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_LIMIT_EXCEEDED", "NODE_RESOURCE_UNAVAILABLE",
				"UNKNOWN_ERROR", "USER_INVALID_PARAMS",
			}},
			{"evm.reth_tip_very_high", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_STATE_PRUNED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_LIMIT_EXCEEDED", "NODE_RESOURCE_UNAVAILABLE",
				"UNKNOWN_ERROR", "USER_INVALID_PARAMS",
			}},
			{"evm.reth_too_many_blobs", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED", "CHAIN_TX_REPLACEMENT_UNDERPRICED",
				"CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_LIMIT_EXCEEDED",
				"NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR", "USER_INVALID_PARAMS",
			}},
			{"evm.reth_tx_gas_limit_exceeded", "CHAIN_GAS_LIMIT_EXCEEDED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_TOO_LOW",
				"CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED", "CHAIN_TX_REJECTED",
				"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "NODE_LIMIT_EXCEEDED", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
				"USER_INVALID_PARAMS",
			}},
			{"evm.reth_tx_type_not_supported", "class C3/version", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_STATE_PRUNED", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_LIMIT_EXCEEDED", "NODE_RESOURCE_UNAVAILABLE",
				"UNKNOWN_ERROR", "USER_INVALID_PARAMS",
			}},
			{"evm.reth_txpool_full", "CHAIN_MEMPOOL_FULL", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW",
				"CHAIN_INSUFFICIENT_FUNDS", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_UNDERPRICED", "NODE_LIMIT_EXCEEDED",
				"NODE_RESOURCE_UNAVAILABLE", "USER_INVALID_PARAMS",
			}},
		},
	},
	{ // lava-specs #361: 459 keys
		chains: []string{"SONIC", "SONICB", "SONICT"}, apiInterface: "jsonrpc", family: "EVM",
		reason: sonicRowsDifference,
		rows: []specUpdateRow{
			{"sonic.bundle_range_too_large", "class C2/over_limit", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_STATE_PRUNED", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"sonic.dag_event_not_found", "NODE_RESOURCE_NOT_FOUND", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"sonic.debug_chaindb_compact_disabled", "NODE_METHOD_NOT_SUPPORTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_STATE_PRUNED", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"sonic.debug_chaindb_property_disabled", "NODE_METHOD_NOT_SUPPORTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_STATE_PRUNED", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"sonic.debug_sethead_disabled", "NODE_METHOD_NOT_SUPPORTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_STATE_PRUNED", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"sonic.empty_authorizations", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_STATE_PRUNED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"sonic.epoch_stats_unsupported_epoch", "USER_INVALID_PARAMS", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_STATE_PRUNED", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"sonic.gas_limit_too_high", "CHAIN_GAS_LIMIT_EXCEEDED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_TOO_LOW",
				"CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE",
				"CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED",
				"CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"sonic.invalid_sender", "CHAIN_INVALID_SIGNATURE", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"sonic.non_empty_authorizations", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_STATE_PRUNED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"sonic.non_empty_blob_tx", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_STATE_PRUNED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
		},
	},
	{ // lava-specs #362: 216 keys
		chains: []string{"FETCHAI", "FETCHAIT"}, apiInterface: "grpc", family: "CosmosSDK",
		reason: fetchaiRowsDifference,
		rows: []specUpdateRow{
			{"cosmossdk.account_already_blacklisted", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.account_blacklisted", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.account_not_blacklisted", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.account_protected_address", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.ibc_denom_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.ibc_transfer_receive_disabled", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.ibc_transfer_send_disabled", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.mempool_full", "CHAIN_MEMPOOL_FULL", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.tx_too_large", "CHAIN_TX_TOO_LARGE", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_code_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_contract_address_exists", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_contract_already_exists", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_contract_not_found", "CHAIN_ACCOUNT_NOT_FOUND", []string{
				"CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_execute_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_instantiate_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_max_call_depth", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_max_query_stack", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_max_transfer_channels", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_migrate_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_query_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_query_out_of_gas", "CHAIN_OUT_OF_GAS", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_vm_error", "NODE_INTERNAL_ERROR", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "UNKNOWN_ERROR",
			}},
		},
	},
	{ // lava-specs #362: 216 keys
		chains: []string{"FETCHAI", "FETCHAIT"}, apiInterface: "rest", family: "CosmosSDK",
		reason: fetchaiRowsDifference,
		rows: []specUpdateRow{
			{"cosmossdk.account_already_blacklisted", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.account_blacklisted", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.account_not_blacklisted", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.account_protected_address", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.ibc_denom_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.ibc_transfer_receive_disabled", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.ibc_transfer_send_disabled", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.mempool_full", "CHAIN_MEMPOOL_FULL", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.tx_too_large", "CHAIN_TX_TOO_LARGE", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_code_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_contract_address_exists", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_contract_already_exists", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_contract_not_found", "CHAIN_ACCOUNT_NOT_FOUND", []string{
				"CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_execute_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_instantiate_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_max_call_depth", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_max_query_stack", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_max_transfer_channels", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_migrate_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_query_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_query_out_of_gas", "CHAIN_OUT_OF_GAS", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_vm_error", "NODE_INTERNAL_ERROR", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"USER_INVALID_REQUEST",
			}},
		},
	},
	{ // lava-specs #362: 282 keys
		chains: []string{"FETCHAI", "FETCHAIT"}, apiInterface: "tendermintrpc", family: "CosmosSDK",
		reason: fetchaiRowsDifference,
		rows: []specUpdateRow{
			{"cosmossdk.account_already_blacklisted", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "CHAIN_OUT_OF_GAS",
				"CHAIN_TX_TOO_LARGE", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.account_blacklisted", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "CHAIN_OUT_OF_GAS",
				"CHAIN_TX_TOO_LARGE", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.account_not_blacklisted", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "CHAIN_OUT_OF_GAS",
				"CHAIN_TX_TOO_LARGE", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.account_protected_address", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "CHAIN_OUT_OF_GAS",
				"CHAIN_TX_TOO_LARGE", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.ibc_denom_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "CHAIN_TX_TOO_LARGE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.ibc_transfer_receive_disabled", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "CHAIN_TX_TOO_LARGE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.ibc_transfer_send_disabled", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "CHAIN_TX_TOO_LARGE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.mempool_full", "CHAIN_MEMPOOL_FULL", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "CHAIN_TX_TOO_LARGE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.tx_too_large", "CHAIN_TX_TOO_LARGE", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
			}},
			{"cosmossdk.wasm_code_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "CHAIN_OUT_OF_GAS",
				"CHAIN_TX_TOO_LARGE", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_contract_address_exists", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "CHAIN_OUT_OF_GAS",
				"CHAIN_TX_TOO_LARGE", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_contract_already_exists", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "CHAIN_OUT_OF_GAS",
				"CHAIN_TX_TOO_LARGE", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_contract_not_found", "CHAIN_ACCOUNT_NOT_FOUND", []string{
				"CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "CHAIN_OUT_OF_GAS", "CHAIN_TX_TOO_LARGE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_execute_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "CHAIN_OUT_OF_GAS",
				"CHAIN_TX_TOO_LARGE", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_instantiate_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "CHAIN_OUT_OF_GAS",
				"CHAIN_TX_TOO_LARGE", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_max_call_depth", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "CHAIN_OUT_OF_GAS",
				"CHAIN_TX_TOO_LARGE", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_max_query_stack", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "CHAIN_OUT_OF_GAS",
				"CHAIN_TX_TOO_LARGE", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_max_transfer_channels", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "CHAIN_OUT_OF_GAS",
				"CHAIN_TX_TOO_LARGE", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_migrate_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "CHAIN_OUT_OF_GAS",
				"CHAIN_TX_TOO_LARGE", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_query_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "CHAIN_OUT_OF_GAS",
				"CHAIN_TX_TOO_LARGE", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_query_out_of_gas", "CHAIN_OUT_OF_GAS", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "CHAIN_TX_TOO_LARGE",
			}},
			{"cosmossdk.wasm_vm_error", "NODE_INTERNAL_ERROR", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "CHAIN_OUT_OF_GAS",
				"CHAIN_TX_TOO_LARGE", "UNKNOWN_ERROR",
			}},
		},
	},
	{ // lava-specs #363: 322 keys
		chains: []string{"NEUTRON", "NEUTRONT"}, apiInterface: "grpc", family: "CosmosSDK",
		reason: neutronRowsDifference,
		rows: []specUpdateRow{
			{"cosmossdk.denom_already_exists", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.denom_does_not_exist", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.dex_all_routes_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.dex_fok_not_filled", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.dex_hops_per_route_exceeded", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.dex_jit_limit_reached", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.dex_limit_price_not_satisfied", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.dex_no_liquidity", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.dex_paused", "class C3/method_off", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.dex_pool_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.dex_routes_per_request_exceeded", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.dex_tranche_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.dex_withdraw_only", "class C3/method_off", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.globalfee_bypass_gas_exceeded", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.globalfee_fee_not_subset", "CHAIN_INSUFFICIENT_FEE", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INVALID_SEQUENCE", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.ibc_rate_limit_exceeded", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
			}},
			{"cosmossdk.icq_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.icq_result_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.insufficient_funds_spendable", "CHAIN_INSUFFICIENT_FUNDS", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.interchain_account_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.mempool_is_full", "CHAIN_MEMPOOL_FULL", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.out_of_gas", "CHAIN_OUT_OF_GAS", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.pagination_limit_exceeded", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.tx_timeout_height", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.tx_too_large", "CHAIN_TX_TOO_LARGE", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_call_depth_exceeded", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_code_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_contract_not_found", "CHAIN_ACCOUNT_NOT_FOUND", []string{
				"CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_execute_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_instantiate_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_migrate_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_query_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_query_stack_exceeded", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
		},
	},
	{ // lava-specs #363: 66 keys
		chains: []string{"NEUTRON", "NEUTRONT"}, apiInterface: "grpc", family: "CosmosSDK",
		reason: neutronRateLimitWordsDifference,
		rows: []specUpdateRow{
			{"cosmossdk.denom_already_exists", "class C2/invalid", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.denom_does_not_exist", "class C3/not_found", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.dex_all_routes_failed", "class C2/invalid", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.dex_fok_not_filled", "class C2/invalid", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.dex_hops_per_route_exceeded", "class C2/over_limit", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.dex_jit_limit_reached", "class C2/over_limit", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.dex_limit_price_not_satisfied", "class C2/invalid", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.dex_no_liquidity", "class C2/invalid", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.dex_paused", "class C3/method_off", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.dex_pool_not_found", "class C3/not_found", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.dex_routes_per_request_exceeded", "class C2/over_limit", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.dex_tranche_not_found", "class C3/not_found", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.dex_withdraw_only", "class C3/method_off", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.globalfee_bypass_gas_exceeded", "class C2/over_limit", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.globalfee_fee_not_subset", "CHAIN_INSUFFICIENT_FEE", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.ibc_rate_limit_exceeded", "class C2/over_limit", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.icq_not_found", "class C3/not_found", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.icq_result_not_found", "class C3/not_found", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.insufficient_funds_spendable", "CHAIN_INSUFFICIENT_FUNDS", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.interchain_account_not_found", "class C3/not_found", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.mempool_is_full", "CHAIN_MEMPOOL_FULL", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.out_of_gas", "CHAIN_OUT_OF_GAS", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.pagination_limit_exceeded", "class C2/over_limit", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.tx_timeout_height", "class C2/invalid", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.tx_too_large", "CHAIN_TX_TOO_LARGE", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.wasm_call_depth_exceeded", "class C2/over_limit", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.wasm_code_not_found", "class C3/not_found", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.wasm_contract_not_found", "CHAIN_ACCOUNT_NOT_FOUND", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.wasm_execute_failed", "class C2/invalid", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.wasm_instantiate_failed", "class C2/invalid", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.wasm_migrate_failed", "class C2/invalid", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.wasm_query_failed", "class C2/invalid", []string{"NODE_RATE_LIMITED"}},
			{"cosmossdk.wasm_query_stack_exceeded", "class C2/over_limit", []string{"NODE_RATE_LIMITED"}},
		},
	},
	{ // lava-specs #363: 326 keys
		chains: []string{"NEUTRON", "NEUTRONT"}, apiInterface: "rest", family: "CosmosSDK",
		reason: neutronRowsDifference,
		rows: []specUpdateRow{
			{"cosmossdk.denom_already_exists", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.denom_does_not_exist", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.dex_all_routes_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.dex_fok_not_filled", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.dex_hops_per_route_exceeded", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.dex_jit_limit_reached", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.dex_limit_price_not_satisfied", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.dex_no_liquidity", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.dex_paused", "class C3/method_off", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.dex_pool_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.dex_routes_per_request_exceeded", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.dex_tranche_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.dex_withdraw_only", "class C3/method_off", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.globalfee_bypass_gas_exceeded", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.globalfee_fee_not_subset", "CHAIN_INSUFFICIENT_FEE", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INVALID_SEQUENCE", "NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.ibc_rate_limit_exceeded", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.icq_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.icq_result_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.insufficient_funds_spendable", "CHAIN_INSUFFICIENT_FUNDS", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.interchain_account_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.mempool_is_full", "CHAIN_MEMPOOL_FULL", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.out_of_gas", "CHAIN_OUT_OF_GAS", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.pagination_limit_exceeded", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.tx_timeout_height", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.tx_too_large", "CHAIN_TX_TOO_LARGE", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_call_depth_exceeded", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_code_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_contract_not_found", "CHAIN_ACCOUNT_NOT_FOUND", []string{
				"CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_execute_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_instantiate_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_migrate_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_query_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"cosmossdk.wasm_query_stack_exceeded", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
		},
	},
	{ // lava-specs #363: 432 keys
		chains: []string{"NEUTRON", "NEUTRONT"}, apiInterface: "tendermintrpc", family: "CosmosSDK",
		reason: neutronRowsDifference,
		rows: []specUpdateRow{
			{"cosmossdk.block_indexing_disabled", "NODE_UNIMPLEMENTED", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.blockchain_range_invalid", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.broadcast_confirmation_timeout", "NODE_SERVICE_UNAVAILABLE", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.commit_wait_timeout", "NODE_SERVICE_UNAVAILABLE", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.denom_already_exists", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.denom_does_not_exist", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.dex_all_routes_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.dex_fok_not_filled", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.dex_hops_per_route_exceeded", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.dex_jit_limit_reached", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.dex_limit_price_not_satisfied", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.dex_no_liquidity", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.dex_paused", "class C3/method_off", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.dex_pool_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.dex_routes_per_request_exceeded", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.dex_tranche_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.dex_withdraw_only", "class C3/method_off", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.globalfee_bypass_gas_exceeded", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.globalfee_fee_not_subset", "CHAIN_INSUFFICIENT_FEE", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INVALID_SEQUENCE", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.height_ahead_of_chain", "CHAIN_BLOCK_NOT_FOUND", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.height_not_positive", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.height_pruned", "CHAIN_STATE_PRUNED", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.ibc_rate_limit_exceeded", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.icq_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.icq_result_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.insufficient_funds_spendable", "CHAIN_INSUFFICIENT_FUNDS", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.interchain_account_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.invalid_order_by", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.max_subscription_clients", "NODE_SUBSCRIPTION_LIMIT", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.max_subscriptions_per_client", "NODE_SUBSCRIPTION_LIMIT", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.mempool_is_full", "CHAIN_MEMPOOL_FULL", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "CHAIN_OUT_OF_GAS",
				"CHAIN_TX_TOO_LARGE", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.out_of_gas", "CHAIN_OUT_OF_GAS", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
			}},
			{"cosmossdk.tx_indexing_disabled", "NODE_UNIMPLEMENTED", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.tx_not_found", "CHAIN_TX_NOT_FOUND", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.tx_search_query_too_long", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.tx_timeout_height", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.tx_too_large", "CHAIN_TX_TOO_LARGE", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
			}},
			{"cosmossdk.wasm_call_depth_exceeded", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_code_not_found", "class C3/not_found", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_contract_not_found", "CHAIN_ACCOUNT_NOT_FOUND", []string{
				"CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_execute_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_instantiate_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_migrate_failed", "class C2/invalid", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"cosmossdk.wasm_query_stack_exceeded", "class C2/over_limit", []string{
				"CHAIN_ACCOUNT_NOT_FOUND", "CHAIN_INSUFFICIENT_FEE", "CHAIN_INVALID_SEQUENCE",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
		},
	},
	{ // lava-specs #364: 64 keys
		chains: []string{"MONERO", "MONEROT"}, apiInterface: "jsonrpc", family: "Monero",
		reason: moneroRowsDifference,
		rows: []specUpdateRow{
			{"monero.block_missing", "CHAIN_BLOCK_NOT_FOUND", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"monero.busy_in_band", "NODE_SYNCING", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"monero.core_busy_error", "NODE_SYNCING", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"monero.height_beyond_tip", "CHAIN_BLOCK_NOT_FOUND", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"monero.histogram_cutoff_too_old", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"monero.histogram_failed", "NODE_INTERNAL_ERROR", []string{"UNKNOWN_ERROR"}},
			{"monero.histogram_restricted_whole_chain", "class C3/limit", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"monero.internal_error", "NODE_INTERNAL_ERROR", []string{"UNKNOWN_ERROR"}},
			{"monero.payment_required_in_band", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"monero.payment_required_wrapped", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"monero.reserve_too_large", "USER_REQUEST_TOO_LARGE", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"monero.restricted", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"monero.wrong_blockblob", "USER_INVALID_HEX", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"monero.wrong_blockblob_size", "USER_REQUEST_TOO_LARGE", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"monero.wrong_param", "USER_INVALID_PARAMS", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"monero.wrong_param_hex", "USER_INVALID_HEX", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"monero.wrong_wallet_address", "USER_INVALID_ADDRESS", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
		},
	},
	{ // lava-specs #365: 94 keys
		chains: []string{"XDC", "XDCT"}, apiInterface: "jsonrpc", family: "EVM",
		reason: xdcRowsDifference,
		rows: []specUpdateRow{
			{"evm.invalid_sender", "CHAIN_INVALID_SIGNATURE", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED", "CHAIN_TX_REJECTED",
				"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.negative_value", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_STATE_PRUNED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.sender_not_eoa", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED",
				"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
		},
	},
}
