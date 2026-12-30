package common

import "slices"

// The differences lava-specs #326, #336, #337, #340, #342, #344, #345, #349 to #352, #354, #359, #369 and
// #371 to #374 make in the family check (TestLavaSpecRowsMatchTheRouterFamilies). Each change gives a spec
// rows for its node software's own errors, researched at a pinned release, and the chains that import the
// spec read them. A row differs from its family in the ways family_spec_rows_spec_updates_test.go
// describes: no family row reads the reply, a family row reads it by its code or status alone and the spec
// row reads its words first, or the check joins two rows' words in one message and the row read first
// decides. Two rows give a verdict of their own where a router row reads the same words:
// substrate.sidecar_block_too_large (polkadotAssetHubRowsDifference) and substrate.bitswap_not_found
// (substrateStateAndBitswapRowsDifference, aventusRowsDifference). Keys are built and declared as
// specUpdates' are.

const eth1ReadPathRowsDifference = "lava-specs #336: ETH1's rows for the read-path errors geth, Erigon and Nethermind answer " +
	"reach every chain that imports ETH1, read ahead of the router's EVM rows. A message that joins a " +
	"row's words to the words a router row reads (\"block not found\", \"missing trie node\", \"execution " +
	"reverted\") gets the row's verdict; a reply a router row reads by its code alone (-32602, -32005, " +
	"-32002) gets the row's verdict by its words; a reply no router row reads is unknown under a 200 " +
	"on main and takes its status's verdict under a 500. The clients' null block, transaction and " +
	"receipt lookups are answers"

const eth1WordsMeetChainRowsDifference = "lava-specs #336: the check joins ETH1's words to the words of a chain's own rows in one " +
	"message, and builds the chain's replies under the codes ETH1's rows read (-32602, -32005). The " +
	"row read first, the chain's own ahead of ETH1's (PRD §2.5), decides, where the EVM family reads the " +
	"other words or the code alone"

// substrateRowsReason is the reason for a polkadot-sdk and substrate-api-sidecar change: change names
// the lava-specs change and the spec, and the chains that import it.
func substrateRowsReason(change string) string {
	return "lava-specs " + change + " polkadot-sdk's JSON-RPC errors and substrate-api-sidecar's REST errors " +
		"get a verdict by their code and words. The Substrate family has no row for most of them, and " +
		"reads -32601, -32602 and a REST 400 by the code alone; where the check joins two rows' words, " +
		"the row read first decides. Null block, header and body lookups are answers. Sidecar's " +
		"\"Specified block number is larger than the current largest block\" is class C3/not_found, where " +
		"the router's Sidecar REST row gives CHAIN_BLOCK_NOT_FOUND. Both are data_scope, retried, and " +
		"leave the endpoint not at fault, but a not_found row is an answer: from the reads stage on the " +
		"router asks one more provider and then gives the client the node's reply, where " +
		"CHAIN_BLOCK_NOT_FOUND keeps failing over"
}

var (
	polkadotAssetHubRowsDifference = substrateRowsReason("#337: POLKADOTASSETHUB's rows, which POLKADOTASSETHUBT and POLKADOTASSETHUBP import, read")
	polkadotRowsDifference         = substrateRowsReason("#345: POLKADOT's rows, which POLKADOTT imports, read")
	kusamaAssetHubRowsDifference   = substrateRowsReason("#342: KUSAMAASSETHUB's rows read")
	polymeshRowsDifference         = substrateRowsReason("#349: POLYMESH's rows, which POLYMESHT imports, read")
)

// substrateJSONRPCRowsReason is substrateRowsReason for a change whose rows read no Sidecar error.
func substrateJSONRPCRowsReason(change string) string {
	return "lava-specs " + change + " polkadot-sdk's JSON-RPC errors get a verdict by their code and words. " +
		"The Substrate family has no row for most of them, and reads -32601 and -32602 by the code alone. " +
		"Null block, header and body lookups are answers"
}

var (
	acalaRowsDifference     = substrateJSONRPCRowsReason("#350: ACA's rows read")
	kusamaRowsDifference    = substrateJSONRPCRowsReason("#351: KUSAMA's rows read")
	hydrationRowsDifference = substrateJSONRPCRowsReason("#352: HYDRATION's rows, which HYDRATIONT imports, read")

	enjinRelaychainRowsDifference  = substrateJSONRPCRowsReason("#371: ENJ's rows, which ENJT imports, read")
	enjinMatrixchainRowsDifference = substrateJSONRPCRowsReason("#372: ENJIN's rows, which ENJINT imports, read")
	heimaRowsDifference            = substrateJSONRPCRowsReason("#373: LIT's rows, which LITT imports, read")
	aventusRowsDifference          = substrateJSONRPCRowsReason("#374: AVT's rows, which AVTT imports, read") +
		". bitswap's \"Transaction not found\" (-32810) is NODE_DATA_NOT_HELD, where the router's own row for those " +
		"words gives CHAIN_TX_NOT_FOUND, as in #354; the check puts those words beside every other row's, so most " +
		"of the chains' other rows give their verdict in place of CHAIN_TX_NOT_FOUND there"
)

const substrateStateAndBitswapRowsDifference = "lava-specs #354: the state module's denial of an unsafe call (4003), " +
	"state_callRecorded's refusals (4004, 4005) and bitswap's get errors (-32810, -32812) get a verdict by " +
	"their code and words from POLKADOT's, POLKADOTASSETHUB's and KUSAMAASSETHUB's rows. bitswap's " +
	"\"Transaction not found\" is NODE_DATA_NOT_HELD, where the router's own row for those words gives " +
	"CHAIN_TX_NOT_FOUND. Both are data_scope, leave the endpoint not at fault and keep failing over. The " +
	"check puts those words under every code the chains' rows read and beside every other row's words, so " +
	"each of the chains' other rows gives its verdict in place of CHAIN_TX_NOT_FOUND there"

const avalanchePRowsDifference = "lava-specs #340: avalanchego's PlatformVM errors, every one under -32000, get a verdict by their " +
	"words from AVALANCHEP's rows, which AVALANCHEPT imports. The AvalancheP family has no row for " +
	"them, so on main each is unknown under a 200 and takes its status's verdict under a 500; where the " +
	"check joins a row's words to \"insufficient funds\", the row is read first"

const nearCauseRowsDifference = "lava-specs #326: nearcore's errors get a verdict by their cause name from NEAR's rows, which " +
	"NEART imports; no NEAR family row reads those names, so on main each is unknown under a 200 and " +
	"takes its status's verdict under a 500"

const aptosRESTRowsDifference = "lava-specs #344: aptos-core's REST errors get a verdict by the aptos.rest_error shape's code " +
	"and their words from APT1's rows, which APTOST, MOVEMENT and MOVEMENTT import. The Aptos family " +
	"reads a 400 and an unlisted 5xx by the status alone, and has no row for the rest, which take their " +
	"status's verdict on main; where the check joins two rows' words, the row read first decides"

// tronBroadcastRowsDifference is about replies the check builds, not about the verdict of a real refusal.
// In production the router reads a refused broadcast's code itself and hands the Tron family
// TronTxRefusalMessage's message, which tronTxRefusalRows reads. The check gives the family the reply's
// status and text alone, so no family row sees the code. On a real refusal the rows and
// tronTxRefusalRows agree on every code the rows name except BLOCK_UNSOLIDIFIED, a refusal by the node's
// own setting that says nothing about the transaction (MAG-6912).
const tronBroadcastRowsDifference = "lava-specs #359: java-tron's broadcast refusals get a verdict by the " +
	"tron.broadcast_result shape's code from TRX's rows, which TRXT and TRXN import. The check gives the Tron family " +
	"the reply's status and text without that code, so the family reads the status alone, or the servlet error " +
	"whose words the check puts in the message. The rows are write rows: the router acts on them from stage all on"

const tronJSONRPCRowsDifference = "lava-specs #359: java-tron's JSON-RPC filter limits, eth_getLogs block range limit and " +
	"method that is off on the port asked get a verdict by their code and words from TRX's rows, which TRXT and TRXN " +
	"import. The Tron family reads -32005, -32601 and -32602 by the code alone; where the check joins a row's words to " +
	"a servlet error's, the row is read first"

const multiversxBlockAndSendRowsDifference = "lava-specs #369: the MultiversX gateway's block not found under a 500, and its 400 " +
	"refusals of a send for its nonce or its balance, get a verdict by their words from MULTIVERSX's rows, which " +
	"MULTIVERSXT imports. The MultiversX family reads the 500 and the 400 by the status alone; where the check joins " +
	"the block row's words to \"transaction not found\", the row is read first. The router acts on the send rows " +
	"from stage all on"

// chainsExcept is chains without the chains named.
func chainsExcept(chains []string, except ...string) []string {
	return slices.DeleteFunc(slices.Clone(chains), func(chain string) bool { return slices.Contains(except, chain) })
}

// researchedRowUpdates are the differences init declares, a change at a time.
var researchedRowUpdates = []specUpdate{
	{ // lava-specs #336: 17892 keys
		chains: eth1EVMChains, apiInterface: "jsonrpc", family: "EVM",
		reason:     eth1ReadPathRowsDifference,
		answerRows: []string{"geth.block_not_found", "geth.receipt_not_found", "geth.tx_not_found"},
		rows: []specUpdateRow{
			{"erigon.beyond_latest_executed", "NODE_SYNCING", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"erigon.blob_sidecar_conversion_failed", "class C3/version", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"erigon.call_timeout", "class C3/limit", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"erigon.getlogs_range_limit", "class C3/limit", []string{"USER_INVALID_PARAMS"}},
			{"erigon.getlogs_result_limit", "CHAIN_LOG_RESPONSE_TOO_LARGE", []string{"USER_INVALID_PARAMS"}},
			{"erigon.not_executed", "NODE_SYNCING", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"erigon.state_pruned", "CHAIN_STATE_PRUNED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"geth.account_limit_exceeded", "class C3/limit", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.address_already_reserved", "class C3/limit", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.blob_commitment_count", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.blob_fee_cap_below_minimum", "CHAIN_TX_UNDERPRICED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.blob_hash_mismatch", "CHAIN_TX_REJECTED", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.blob_limit_exceeded", "CHAIN_TX_REJECTED", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.blob_proof_count", "CHAIN_TX_REJECTED", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.blob_sidecar_conversion_failed", "class C3/version", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.blobless_blob_transaction", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.call_timeout", "class C3/limit", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"geth.conversion_queue_overloaded", "class C3/limit", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.empty_auth_list", "CHAIN_TX_REJECTED", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.floor_data_gas", "CHAIN_GAS_TOO_LOW", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.floor_data_gas_minimum_needed", "CHAIN_GAS_TOO_LOW", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.gas_limit_too_high", "CHAIN_GAS_LIMIT_EXCEEDED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.gas_tip_below_minimum", "CHAIN_TX_UNDERPRICED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.getlogs_range_limit", "class C3/limit", []string{"USER_INVALID_PARAMS"}},
			{"geth.header_not_found", "CHAIN_BLOCK_NOT_FOUND", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW",
				"CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED",
				"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "NODE_LIMIT_EXCEEDED", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
				"USER_INVALID_PARAMS",
			}},
			{"geth.kzg_verification_error", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.max_fee_too_high", "CHAIN_TX_REJECTED", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.max_initcode_size_exceeded", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.max_priority_fee_too_high", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.missing_sidecar", "CHAIN_TX_REJECTED", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.nonce_max", "CHAIN_TX_REJECTED", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.rlp_transaction", "CHAIN_TX_REJECTED", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.set_code_tx_without_authorization", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.signature_value_too_large", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.tip_above_fee_cap", "CHAIN_TX_REJECTED", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.transaction_type_not_supported", "class C3/version", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.tx_fee_cap", "CHAIN_TX_REJECTED", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.tx_indexing", "class C3/behind", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"geth.typed_transaction_too_short", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.unexpected_sidecar_version", "class C3/version", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.unprotected_transaction", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.unsupported_blob_tx_version", "class C3/version", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"nethermind.call_timeout", "class C3/limit", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED",
				"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"nethermind.getlogs_result_limit", "CHAIN_LOG_RESPONSE_TOO_LARGE", []string{"NODE_LIMIT_EXCEEDED"}},
			{"nethermind.header_not_found", "CHAIN_BLOCK_NOT_FOUND", []string{
				"CHAIN_STATE_PRUNED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"nethermind.pruned_history", "CHAIN_STATE_PRUNED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REPLACEMENT_UNDERPRICED",
				"CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"nethermind.state_unavailable", "CHAIN_STATE_PRUNED", []string{"NODE_RESOURCE_UNAVAILABLE"}},
		},
	},
	// A chain whose own rows read these words decides them itself: PLASMA (lava-specs #355), XDC (#365)
	// and 0G's block not found (#360).
	{ // lava-specs #336: 248 keys
		chains: chainsExcept(eth1EVMChains, "PLASMA", "PLASMAT"), apiInterface: "jsonrpc", family: "EVM",
		reason: eth1ReadPathRowsDifference,
		rows: []specUpdateRow{
			{"erigon.invalid_chain_id", "CHAIN_INVALID_SIGNATURE", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
		},
	},
	{ // lava-specs #336: 244 keys
		chains:       chainsExcept(eth1EVMChains, "PLASMA", "PLASMAT", "XDC", "XDCT"),
		apiInterface: "jsonrpc", family: "EVM",
		reason: eth1ReadPathRowsDifference,
		rows: []specUpdateRow{
			{"geth.invalid_sender", "CHAIN_INVALID_SIGNATURE", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
		},
	},
	{ // lava-specs #336: 244 keys
		chains:       chainsExcept(eth1EVMChains, "BERA", "BERAB", "PLASMA", "PLASMAT"),
		apiInterface: "jsonrpc", family: "EVM",
		reason: eth1ReadPathRowsDifference,
		rows: []specUpdateRow{
			{"geth.gas_cap_exceeded", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
		},
	},
	{ // lava-specs #336: 120 keys
		chains:       chainsExcept(eth1EVMChains, "0G", "0GT", "BERA", "BERAB", "PLASMA", "PLASMAT"),
		apiInterface: "jsonrpc", family: "EVM",
		reason: eth1ReadPathRowsDifference,
		rows: []specUpdateRow{
			{"geth.gas_cap_exceeded", "class C3/limit", []string{"CHAIN_BLOCK_NOT_FOUND"}},
		},
	},
	{ // lava-specs #336: 1192 keys
		chains: eth1CosmosSDKChains, apiInterface: "jsonrpc", family: "CosmosSDK",
		reason:     eth1ReadPathRowsDifference,
		answerRows: []string{"geth.block_not_found", "geth.receipt_not_found", "geth.tx_not_found"},
		rows: []specUpdateRow{
			{"erigon.beyond_latest_executed", "NODE_SYNCING", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"erigon.blob_sidecar_conversion_failed", "class C3/version", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"erigon.call_timeout", "class C3/limit", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"erigon.getlogs_range_limit", "class C3/limit", []string{"USER_INVALID_PARAMS"}},
			{"erigon.getlogs_result_limit", "CHAIN_LOG_RESPONSE_TOO_LARGE", []string{"USER_INVALID_PARAMS"}},
			{"erigon.invalid_chain_id", "CHAIN_INVALID_SIGNATURE", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"erigon.not_executed", "NODE_SYNCING", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"erigon.state_pruned", "CHAIN_STATE_PRUNED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"geth.account_limit_exceeded", "class C3/limit", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.address_already_reserved", "class C3/limit", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.blob_commitment_count", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.blob_fee_cap_below_minimum", "CHAIN_TX_UNDERPRICED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.blob_hash_mismatch", "CHAIN_TX_REJECTED", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.blob_limit_exceeded", "CHAIN_TX_REJECTED", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.blob_proof_count", "CHAIN_TX_REJECTED", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.blob_sidecar_conversion_failed", "class C3/version", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.blobless_blob_transaction", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.call_timeout", "class C3/limit", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"geth.conversion_queue_overloaded", "class C3/limit", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.empty_auth_list", "CHAIN_TX_REJECTED", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.floor_data_gas", "CHAIN_GAS_TOO_LOW", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.floor_data_gas_minimum_needed", "CHAIN_GAS_TOO_LOW", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.gas_cap_exceeded", "class C3/limit", []string{
				"CHAIN_BLOCK_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"geth.gas_limit_too_high", "CHAIN_GAS_LIMIT_EXCEEDED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.gas_tip_below_minimum", "CHAIN_TX_UNDERPRICED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.getlogs_range_limit", "class C3/limit", []string{"USER_INVALID_PARAMS"}},
			{"geth.header_not_found", "CHAIN_BLOCK_NOT_FOUND", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW",
				"CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED",
				"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "NODE_LIMIT_EXCEEDED", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
				"USER_INVALID_PARAMS",
			}},
			{"geth.invalid_sender", "CHAIN_INVALID_SIGNATURE", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.kzg_verification_error", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.max_fee_too_high", "CHAIN_TX_REJECTED", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.max_initcode_size_exceeded", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.max_priority_fee_too_high", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.missing_sidecar", "CHAIN_TX_REJECTED", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.nonce_max", "CHAIN_TX_REJECTED", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.rlp_transaction", "CHAIN_TX_REJECTED", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.set_code_tx_without_authorization", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.signature_value_too_large", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.tip_above_fee_cap", "CHAIN_TX_REJECTED", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.transaction_type_not_supported", "class C3/version", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.tx_fee_cap", "CHAIN_TX_REJECTED", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.tx_indexing", "class C3/behind", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"geth.typed_transaction_too_short", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.unexpected_sidecar_version", "class C3/version", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.unprotected_transaction", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"geth.unsupported_blob_tx_version", "class C3/version", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"nethermind.call_timeout", "class C3/limit", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_STATE_PRUNED",
				"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"nethermind.getlogs_result_limit", "CHAIN_LOG_RESPONSE_TOO_LARGE", []string{"NODE_LIMIT_EXCEEDED"}},
			{"nethermind.header_not_found", "CHAIN_BLOCK_NOT_FOUND", []string{
				"CHAIN_STATE_PRUNED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"nethermind.pruned_history", "CHAIN_STATE_PRUNED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED",
				"CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
				"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REPLACEMENT_UNDERPRICED",
				"CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"nethermind.state_unavailable", "CHAIN_STATE_PRUNED", []string{"NODE_RESOURCE_UNAVAILABLE"}},
		},
	},
	{ // lava-specs #336: 16 keys
		chains: []string{"FLOW", "FLOWT", "FVM", "FVMT"}, apiInterface: "jsonrpc", family: "EVM",
		reason: eth1WordsMeetChainRowsDifference,
		rows: []specUpdateRow{
			{"evm.insufficient_funds", "CHAIN_INSUFFICIENT_FUNDS", []string{
				"NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
			{"evm.nonce_too_low", "CHAIN_NONCE_TOO_LOW", []string{"NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS"}},
		},
	},
	{ // lava-specs #336: 18 keys
		chains: []string{"BERA", "BERAB"}, apiInterface: "jsonrpc", family: "EVM",
		reason: eth1WordsMeetChainRowsDifference,
		rows: []specUpdateRow{
			{"evm.exceeds_max_transaction_gas_limit", "CHAIN_GAS_LIMIT_EXCEEDED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"evm.gas_required_exceeds_allowance", "CHAIN_INSUFFICIENT_FUNDS", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"evm.intrinsic_gas_too_high", "CHAIN_GAS_LIMIT_EXCEEDED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"evm.negative_value", "CHAIN_TX_REJECTED", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"geth.header_not_found", "CHAIN_BLOCK_NOT_FOUND", []string{"CHAIN_TX_REJECTED"}},
		},
	},
	{ // lava-specs #336: 28 keys
		chains: []string{"BSC", "BSCT"}, apiInterface: "jsonrpc", family: "EVM",
		reason: eth1WordsMeetChainRowsDifference,
		rows: []specUpdateRow{
			{"bsc.blacklisted_address_execution", "class C2/invalid", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"bsc.blacklisted_sender_or_recipient", "class C2/invalid", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"bsc.blob_proof_count_mismatch", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"bsc.block_override_prevrandao_remainder", "class C2/over_limit", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"bsc.cas20_batch_limit_exceeded", "class C2/over_limit", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"bsc.cas20_not_initialized_token", "class C2/invalid", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"bsc.finality_validator_num_out_of_range", "class C2/invalid", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
		},
	},
	{ // lava-specs #336: 56 keys
		chains: []string{"FLOW", "FLOWT"}, apiInterface: "jsonrpc", family: "EVM",
		reason: eth1WordsMeetChainRowsDifference,
		rows: []specUpdateRow{
			{"evm.execution_reverted", "CHAIN_EXECUTION_REVERTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"evm.index_only_mode", "NODE_METHOD_NOT_SUPPORTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
			{"evm.log_query_limit_exceeded", "class C2/over_limit", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
			{"evm.mempool_full", "CHAIN_MEMPOOL_FULL", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
			{"evm.method_not_implemented", "NODE_METHOD_NOT_SUPPORTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
			{"evm.nonce_pending", "class C2/invalid", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
			{"evm.nonce_too_high", "CHAIN_NONCE_TOO_HIGH", []string{"NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS"}},
			{"evm.request_rate_limited", "class C4/", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
		},
	},
	{ // lava-specs #336: 60 keys
		chains: []string{"FVM", "FVMT"}, apiInterface: "jsonrpc", family: "EVM",
		reason: eth1WordsMeetChainRowsDifference,
		rows: []specUpdateRow{
			{"evm.account_not_found", "CHAIN_ACCOUNT_NOT_FOUND", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"evm.event_index_incomplete", "CHAIN_DATA_NOT_AVAILABLE", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
			{"evm.gas_fee_cap_too_low", "CHAIN_MAX_FEE_BELOW_BASE", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
			{"evm.insufficient_funds", "CHAIN_INSUFFICIENT_FUNDS", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED",
			}},
			{"evm.message_too_big", "CHAIN_TX_TOO_LARGE", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
			{"evm.module_disabled", "NODE_METHOD_NOT_SUPPORTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
			{"evm.nonce_gap", "CHAIN_NONCE_TOO_HIGH", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
			{"evm.null_round", "class C2/invalid", []string{"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED"}},
			{"evm.value_exceeds_supply", "class C2/invalid", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
		},
	},
	{ // lava-specs #336: 16 keys
		chains: []string{"LINEA", "LINEAT"}, apiInterface: "jsonrpc", family: "EVM",
		reason: eth1WordsMeetChainRowsDifference,
		rows: []specUpdateRow{
			{"evm.module_line_count_overflow", "CHAIN_ZKEVM_OUT_OF_COUNTERS", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
			{"evm.tx_not_profitable", "class C3/limit", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
		},
	},
	{ // lava-specs #336: 74 keys
		chains: []string{"OKB", "OKBT"}, apiInterface: "jsonrpc", family: "EVM",
		reason: eth1WordsMeetChainRowsDifference,
		rows: []specUpdateRow{
			{"erigon.beyond_latest_executed", "NODE_SYNCING", []string{"CHAIN_OUT_OF_GAS"}},
			{"erigon.call_timeout", "class C3/limit", []string{"CHAIN_OUT_OF_GAS"}},
			{"erigon.header_not_found", "CHAIN_BLOCK_NOT_FOUND", []string{"CHAIN_OUT_OF_GAS"}},
			{"erigon.not_executed", "NODE_SYNCING", []string{"CHAIN_OUT_OF_GAS"}},
			{"erigon.state_pruned", "CHAIN_STATE_PRUNED", []string{"CHAIN_OUT_OF_GAS"}},
			{"evm.chain_id_mismatch", "CHAIN_INVALID_SIGNATURE", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
			{"evm.gas_limit_too_high", "CHAIN_GAS_LIMIT_EXCEEDED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
			{"evm.max_tx_gas_limit_exceeded", "CHAIN_GAS_LIMIT_EXCEEDED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
			{"evm.out_of_gas", "CHAIN_OUT_OF_GAS", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
			{"evm.priority_fee_below_minimum", "CHAIN_TX_UNDERPRICED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
			{"evm.sender_not_eoa", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
			{"geth.call_timeout", "class C3/limit", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.gas_cap_exceeded", "class C3/limit", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.header_not_found", "CHAIN_BLOCK_NOT_FOUND", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.state_pruned", "CHAIN_STATE_PRUNED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.tx_indexing", "class C3/behind", []string{"CHAIN_OUT_OF_GAS"}},
			{"nethermind.call_timeout", "class C3/limit", []string{"CHAIN_OUT_OF_GAS"}},
			{"nethermind.header_not_found", "CHAIN_BLOCK_NOT_FOUND", []string{"CHAIN_OUT_OF_GAS"}},
			{"nethermind.pruned_history", "CHAIN_STATE_PRUNED", []string{"CHAIN_OUT_OF_GAS"}},
		},
	},
	{ // lava-specs #336: 40 keys
		chains: []string{"WEMIX", "WEMIXT"}, apiInterface: "jsonrpc", family: "EVM",
		reason: eth1WordsMeetChainRowsDifference,
		rows: []specUpdateRow{
			{"wemix.fee_delegation_not_active", "class C2/invalid", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
			{"wemix.fee_payer_insufficient_funds", "CHAIN_INSUFFICIENT_FUNDS", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
			{"wemix.fee_payer_not_set", "class C2/invalid", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
			{"wemix.invalid_fee_payer", "CHAIN_INVALID_SIGNATURE", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
			{"wemix.sender_insufficient_funds", "CHAIN_INSUFFICIENT_FUNDS", []string{
				"CHAIN_BLOCK_NOT_FOUND", "CHAIN_STATE_PRUNED", "NODE_LIMIT_EXCEEDED", "USER_INVALID_PARAMS",
			}},
		},
	},
	{ // lava-specs #337: 72 keys
		chains: []string{"POLKADOTASSETHUB", "POLKADOTASSETHUBP", "POLKADOTASSETHUBT"}, apiInterface: "jsonrpc", family: "Substrate",
		reason:     polkadotAssetHubRowsDifference,
		answerRows: []string{"substrate.archive_body_not_found", "substrate.archive_header_not_found", "substrate.chain_block_hash_not_found", "substrate.chain_block_not_found", "substrate.chain_header_not_found"},
		rows: []specUpdateRow{
			{"substrate.chain_block_num_overflow", "class C2/over_limit", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chain_unknown_block", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chainhead_duplicate_hashes", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_invalid_block", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chainhead_invalid_continue", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_invalid_runtime_call", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_reached_limits", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_pruned", "CHAIN_STATE_PRUNED", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_unknown_block", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.unsafe_rpc_denied", "class C3/method_off", []string{"NODE_METHOD_NOT_FOUND"}},
		},
	},
	{ // lava-specs #337: 33 keys
		chains: []string{"POLKADOTASSETHUB", "POLKADOTASSETHUBP", "POLKADOTASSETHUBT"}, apiInterface: "rest", family: "Substrate",
		reason: polkadotAssetHubRowsDifference,
		rows: []specUpdateRow{
			{"substrate.sidecar_block_id_malformed", "class C2/invalid", []string{
				"CHAIN_BLOCK_NOT_FOUND", "USER_INVALID_REQUEST",
			}},
			{"substrate.sidecar_block_query_error", "class C3/not_found", []string{
				"CHAIN_BLOCK_NOT_FOUND", "NODE_INTERNAL_ERROR",
			}},
			{"substrate.sidecar_block_too_large", "class C3/not_found", []string{
				"CHAIN_BLOCK_NOT_FOUND", "USER_INVALID_REQUEST",
			}},
			{"substrate.sidecar_extrinsic_index_not_found", "class C2/invalid", []string{"USER_INVALID_REQUEST"}},
			{"substrate.sidecar_pallet_metadata_empty", "class C2/invalid", []string{"USER_INVALID_REQUEST"}},
			{"substrate.sidecar_pallet_not_found", "class C2/invalid", []string{"USER_INVALID_REQUEST"}},
			{"substrate.sidecar_parse_failed", "class C2/invalid", []string{"CHAIN_BLOCK_NOT_FOUND"}},
			{"substrate.sidecar_submit_refused", "CHAIN_TX_REJECTED", []string{"CHAIN_BLOCK_NOT_FOUND"}},
		},
	},
	{ // lava-specs #340: 58 keys
		chains: []string{"AVALANCHEP", "AVALANCHEPT"}, apiInterface: "jsonrpc", family: "AvalancheP",
		reason: avalanchePRowsDifference,
		rows: []specUpdateRow{
			{"avalanchep.block_height_not_found", "CHAIN_BLOCK_NOT_FOUND", []string{
				"CHAIN_INSUFFICIENT_FUNDS", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"avalanchep.block_not_found", "CHAIN_BLOCK_NOT_FOUND", []string{
				"CHAIN_INSUFFICIENT_FUNDS", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"avalanchep.chain_not_synced", "NODE_SYNCING", []string{
				"CHAIN_INSUFFICIENT_FUNDS", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"avalanchep.invalid_params", "USER_INVALID_PARAMS", []string{
				"CHAIN_INSUFFICIENT_FUNDS", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"avalanchep.mempool_conflict", "CHAIN_DOUBLE_SPEND", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"avalanchep.mempool_full", "CHAIN_MEMPOOL_FULL", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"avalanchep.mempool_not_enough_gas", "CHAIN_MEMPOOL_FULL", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"avalanchep.not_a_subnet", "class C2/invalid", []string{
				"CHAIN_INSUFFICIENT_FUNDS", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"avalanchep.partial_sync_import_refused", "class C3/limit", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"avalanchep.subnet_not_found", "class C3/not_found", []string{
				"CHAIN_INSUFFICIENT_FUNDS", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"avalanchep.tx_not_found", "CHAIN_TX_NOT_FOUND", []string{
				"CHAIN_INSUFFICIENT_FUNDS", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
		},
	},
	{ // lava-specs #345: 174 keys
		chains: []string{"POLKADOT", "POLKADOTT"}, apiInterface: "jsonrpc", family: "Substrate",
		reason:     polkadotRowsDifference,
		answerRows: []string{"substrate.archive_body_not_found", "substrate.archive_header_not_found", "substrate.chain_block_hash_not_found", "substrate.chain_block_not_found", "substrate.chain_header_not_found"},
		rows: []specUpdateRow{
			{"substrate.beefy_endpoint_not_ready", "class C3/behind", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chain_block_num_overflow", "class C2/over_limit", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chain_unknown_block", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chainhead_duplicate_hashes", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_invalid_block", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chainhead_invalid_continue", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_invalid_runtime_call", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_reached_limits", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.grandpa_block_not_finalized", "class C3/behind", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.grandpa_block_not_in_authority_changes", "class C3/pruned", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.grandpa_block_unknown", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.grandpa_endpoint_not_ready", "class C3/behind", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.mmr_invalid_best_known_block", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.mmr_invalid_leaf_index", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.mmr_invalid_numeric_op", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.mmr_invalid_proof", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.mmr_leaf_not_found", "class C3/pruned", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.mmr_runtime_trapped", "class C5/", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_pruned", "CHAIN_STATE_PRUNED", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_unknown_block", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_ancient_birth_block", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_format", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_proof", "CHAIN_INVALID_SIGNATURE", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_signer", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_call_not_expected", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_cycle_detected", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_exhausts_resources", "class C2/over_limit", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_future", "CHAIN_NONCE_TOO_HIGH", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_future_rejected", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_immediately_dropped", "CHAIN_MEMPOOL_FULL", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_invalid", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_invalid_block_id", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_no_tags", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_payment", "CHAIN_INSUFFICIENT_FUNDS", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_priority_too_low", "CHAIN_TX_REPLACEMENT_UNDERPRICED", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_stale", "CHAIN_NONCE_TOO_LOW", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_stop_invalid_operation_id", "class C2/invalid", []string{"USER_INVALID_PARAMS"}},
			{"substrate.tx_temporarily_banned", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_unactionable", "class C3/method_off", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_undecodable", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_unknown_validity", "class C5/", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.unsafe_rpc_denied", "class C3/method_off", []string{"NODE_METHOD_NOT_FOUND"}},
		},
	},
	{ // lava-specs #345: 34 keys
		chains: []string{"POLKADOT", "POLKADOTT"}, apiInterface: "rest", family: "Substrate",
		reason: polkadotRowsDifference,
		rows: []specUpdateRow{
			{"substrate.sidecar_block_id_malformed", "class C2/invalid", []string{
				"CHAIN_BLOCK_NOT_FOUND", "USER_INVALID_REQUEST",
			}},
			{"substrate.sidecar_block_query_error", "class C3/not_found", []string{
				"CHAIN_BLOCK_NOT_FOUND", "NODE_INTERNAL_ERROR",
			}},
			{"substrate.sidecar_block_too_large", "class C3/not_found", []string{
				"CHAIN_BLOCK_NOT_FOUND", "USER_INVALID_REQUEST",
			}},
			{"substrate.sidecar_extrinsic_index_not_found", "class C2/invalid", []string{"USER_INVALID_REQUEST"}},
			{"substrate.sidecar_pallet_metadata_empty", "class C2/invalid", []string{"USER_INVALID_REQUEST"}},
			{"substrate.sidecar_pallet_not_found", "class C2/invalid", []string{"USER_INVALID_REQUEST"}},
			{"substrate.sidecar_paras_module_unavailable", "class C2/invalid", []string{
				"CHAIN_BLOCK_NOT_FOUND", "NODE_INTERNAL_ERROR",
			}},
			{"substrate.sidecar_parse_failed", "class C2/invalid", []string{
				"CHAIN_BLOCK_NOT_FOUND", "NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"substrate.sidecar_submit_refused", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
		},
	},
	{ // lava-specs #326: 70 keys
		chains: []string{"NEAR", "NEART"}, apiInterface: "jsonrpc", family: "NEAR",
		reason: nearCauseRowsDifference,
		rows: []specUpdateRow{
			{"near.access_key_not_found", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"near.epoch_unavailable", "class C3/pruned", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"near.garbage_collected_block", "CHAIN_NEAR_UNKNOWN_BLOCK", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"near.internal_error", "NODE_INTERNAL_ERROR", []string{"UNKNOWN_ERROR"}},
			{"near.invalid_account", "USER_INVALID_PARAMS", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"near.invalid_transaction", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"near.no_contract_code", "class C3/pruned", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"near.node_syncing", "NODE_SYNCING", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"near.request_routed", "class C3/behind", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"near.shard_unavailable", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"near.timeout_error", "class C5/", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"near.too_large_contract_state", "class C2/over_limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"near.too_many_access_keys", "class C2/over_limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"near.uninitialized_account", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"near.unknown_account", "CHAIN_ACCOUNT_NOT_FOUND", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"near.unknown_receipt", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"near.unknown_transaction", "CHAIN_TX_NOT_FOUND", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"near.validator_info_unavailable", "class C5/", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
		},
	},
	{ // lava-specs #342: 64 keys
		chains: []string{"KUSAMAASSETHUB"}, apiInterface: "jsonrpc", family: "Substrate",
		reason:     kusamaAssetHubRowsDifference,
		answerRows: []string{"substrate.archive_body_not_found", "substrate.archive_header_not_found", "substrate.chain_block_hash_not_found", "substrate.chain_block_not_found", "substrate.chain_header_not_found"},
		rows: []specUpdateRow{
			{"substrate.chain_block_num_overflow", "class C2/over_limit", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chain_unknown_block", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chainhead_duplicate_hashes", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_invalid_block", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chainhead_invalid_continue", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_invalid_runtime_call", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_reached_limits", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_pruned", "CHAIN_STATE_PRUNED", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_unknown_block", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_ancient_birth_block", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_format", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_proof", "CHAIN_INVALID_SIGNATURE", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_signer", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_call_not_expected", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_cycle_detected", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_exhausts_resources", "class C2/over_limit", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_future", "CHAIN_NONCE_TOO_HIGH", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_future_rejected", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_immediately_dropped", "CHAIN_MEMPOOL_FULL", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_invalid", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_invalid_block_id", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_no_tags", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_payment", "CHAIN_INSUFFICIENT_FUNDS", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_priority_too_low", "CHAIN_TX_REPLACEMENT_UNDERPRICED", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_stale", "CHAIN_NONCE_TOO_LOW", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_temporarily_banned", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_unactionable", "class C3/method_off", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_undecodable", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_unknown_validity", "class C5/", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.unsafe_rpc_denied", "class C3/method_off", []string{"NODE_METHOD_NOT_FOUND"}},
		},
	},
	{ // lava-specs #342: 15 keys
		chains: []string{"KUSAMAASSETHUB"}, apiInterface: "rest", family: "Substrate",
		reason: kusamaAssetHubRowsDifference,
		rows: []specUpdateRow{
			{"substrate.sidecar_block_id_malformed", "class C2/invalid", []string{
				"CHAIN_BLOCK_NOT_FOUND", "USER_INVALID_REQUEST",
			}},
			{"substrate.sidecar_block_query_error", "class C3/not_found", []string{
				"CHAIN_BLOCK_NOT_FOUND", "NODE_INTERNAL_ERROR",
			}},
			{"substrate.sidecar_block_too_large", "class C3/not_found", []string{
				"CHAIN_BLOCK_NOT_FOUND", "USER_INVALID_REQUEST",
			}},
			{"substrate.sidecar_extrinsic_index_not_found", "class C2/invalid", []string{"USER_INVALID_REQUEST"}},
			{"substrate.sidecar_pallet_metadata_empty", "class C2/invalid", []string{"USER_INVALID_REQUEST"}},
			{"substrate.sidecar_pallet_not_found", "class C2/invalid", []string{"USER_INVALID_REQUEST"}},
			{"substrate.sidecar_parse_failed", "class C2/invalid", []string{
				"CHAIN_BLOCK_NOT_FOUND", "NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"substrate.sidecar_submit_refused", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
		},
	},
	{ // lava-specs #344: 244 keys
		chains: []string{"APT1", "APTOST", "MOVEMENT", "MOVEMENTT"}, apiInterface: "rest", family: "Aptos",
		reason: aptosRESTRowsDifference,
		rows: []specUpdateRow{
			{"aptos.account_not_found", "CHAIN_ACCOUNT_NOT_FOUND", []string{
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"aptos.batch_too_large", "class C2/over_limit", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aptos.bcs_not_supported", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aptos.block_not_found", "CHAIN_BLOCK_NOT_FOUND", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aptos.block_pruned", "CHAIN_STATE_PRUNED", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aptos.health_check_failed", "NODE_SYNCING", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aptos.internal_error", "NODE_INTERNAL_ERROR", []string{
				"CHAIN_MEMPOOL_FULL", "NODE_UNLISTED_SERVER_ERROR", "USER_INVALID_REQUEST",
			}},
			{"aptos.invalid_input", "USER_INVALID_PARAMS", []string{
				"CHAIN_MEMPOOL_FULL", "NODE_INTERNAL_ERROR", "NODE_UNLISTED_SERVER_ERROR", "USER_INVALID_REQUEST",
			}},
			{"aptos.invalid_transaction_update", "CHAIN_TX_REPLACEMENT_UNDERPRICED", []string{
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"aptos.mempool_is_full", "CHAIN_MEMPOOL_FULL", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aptos.module_not_found", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aptos.node_not_bootstrapped", "NODE_SYNCING", []string{
				"CHAIN_MEMPOOL_FULL", "NODE_INTERNAL_ERROR", "NODE_UNLISTED_SERVER_ERROR", "USER_INVALID_REQUEST",
			}},
			{"aptos.rejected_by_filter", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aptos.resource_not_found", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aptos.sequence_number_too_old", "CHAIN_NONCE_TOO_LOW", []string{
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"aptos.state_value_not_found", "class C3/not_found", []string{
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"aptos.struct_field_not_found", "class C3/not_found", []string{
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"aptos.submit_disabled", "class C3/method_off", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aptos.table_item_not_found", "class C3/not_found", []string{
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"aptos.transaction_not_found", "CHAIN_TX_NOT_FOUND", []string{
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"aptos.version_not_found", "class C3/behind", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aptos.version_pruned", "CHAIN_STATE_PRUNED", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aptos.vm_error", "CHAIN_TX_REJECTED", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aptos.vm_error_insufficient_balance", "CHAIN_INSUFFICIENT_FUNDS", []string{
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"aptos.vm_error_invalid_signature", "CHAIN_INVALID_SIGNATURE", []string{
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"aptos.vm_error_sequence_number_too_new", "CHAIN_NONCE_TOO_HIGH", []string{
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"aptos.vm_error_sequence_number_too_old", "CHAIN_NONCE_TOO_LOW", []string{
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"aptos.vm_error_transaction_expired", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
		},
	},
	{ // lava-specs #349: 174 keys
		chains: []string{"POLYMESH", "POLYMESHT"}, apiInterface: "jsonrpc", family: "Substrate",
		reason: polymeshRowsDifference,
		answerRows: []string{
			"substrate.archive_body_not_found", "substrate.archive_header_not_found",
			"substrate.chain_block_hash_not_found", "substrate.chain_block_not_found",
			"substrate.chain_header_not_found",
		},
		rows: []specUpdateRow{
			{"substrate.beefy_endpoint_not_ready", "class C3/behind", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chain_block_num_overflow", "class C2/over_limit", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chain_unknown_block", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chainhead_duplicate_hashes", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_invalid_block", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chainhead_invalid_continue", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_invalid_runtime_call", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_reached_limits", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.grandpa_block_not_finalized", "class C3/behind", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.grandpa_block_not_in_authority_changes", "class C3/pruned", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.grandpa_block_unknown", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.grandpa_endpoint_not_ready", "class C3/behind", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.mmr_invalid_best_known_block", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.mmr_invalid_leaf_index", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.mmr_invalid_numeric_op", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.mmr_invalid_proof", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.mmr_leaf_not_found", "class C3/pruned", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.mmr_runtime_trapped", "class C5/", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_pruned", "CHAIN_STATE_PRUNED", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_unknown_block", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_ancient_birth_block", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_format", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_proof", "CHAIN_INVALID_SIGNATURE", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_signer", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_call_not_expected", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_cycle_detected", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_exhausts_resources", "class C2/over_limit", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_future", "CHAIN_NONCE_TOO_HIGH", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_future_rejected", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_immediately_dropped", "CHAIN_MEMPOOL_FULL", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_invalid", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_invalid_block_id", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_no_tags", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_payment", "CHAIN_INSUFFICIENT_FUNDS", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_priority_too_low", "CHAIN_TX_REPLACEMENT_UNDERPRICED", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_stale", "CHAIN_NONCE_TOO_LOW", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_stop_invalid_operation_id", "class C2/invalid", []string{"USER_INVALID_PARAMS"}},
			{"substrate.tx_temporarily_banned", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_unactionable", "class C3/method_off", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_undecodable", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_unknown_validity", "class C5/", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.unsafe_rpc_denied", "class C3/method_off", []string{"NODE_METHOD_NOT_FOUND"}},
		},
	},
	{ // lava-specs #349: 30 keys
		chains: []string{"POLYMESH", "POLYMESHT"}, apiInterface: "rest", family: "Substrate",
		reason: polymeshRowsDifference,
		rows: []specUpdateRow{
			{"substrate.sidecar_block_id_malformed", "class C2/invalid", []string{
				"CHAIN_BLOCK_NOT_FOUND", "USER_INVALID_REQUEST",
			}},
			{"substrate.sidecar_block_query_error", "class C3/not_found", []string{
				"CHAIN_BLOCK_NOT_FOUND", "NODE_INTERNAL_ERROR",
			}},
			{"substrate.sidecar_block_too_large", "class C3/not_found", []string{
				"CHAIN_BLOCK_NOT_FOUND", "USER_INVALID_REQUEST",
			}},
			{"substrate.sidecar_extrinsic_index_not_found", "class C2/invalid", []string{"USER_INVALID_REQUEST"}},
			{"substrate.sidecar_pallet_metadata_empty", "class C2/invalid", []string{"USER_INVALID_REQUEST"}},
			{"substrate.sidecar_pallet_not_found", "class C2/invalid", []string{"USER_INVALID_REQUEST"}},
			{"substrate.sidecar_parse_failed", "class C2/invalid", []string{
				"CHAIN_BLOCK_NOT_FOUND", "NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
			{"substrate.sidecar_submit_refused", "CHAIN_TX_REJECTED", []string{
				"CHAIN_BLOCK_NOT_FOUND", "NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST",
			}},
		},
	},
	{ // lava-specs #350: 52 keys
		chains: []string{"ACA"}, apiInterface: "jsonrpc", family: "Substrate",
		reason: acalaRowsDifference,
		answerRows: []string{
			"substrate.chain_block_hash_not_found", "substrate.chain_block_not_found",
			"substrate.chain_header_not_found",
		},
		rows: []specUpdateRow{
			{"substrate.chain_block_num_overflow", "class C2/over_limit", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chain_unknown_block", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_pruned", "CHAIN_STATE_PRUNED", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_unknown_block", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_ancient_birth_block", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_format", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_proof", "CHAIN_INVALID_SIGNATURE", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_signer", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_call_not_expected", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_cycle_detected", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_exhausts_resources", "class C2/over_limit", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_future", "CHAIN_NONCE_TOO_HIGH", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_future_rejected", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_immediately_dropped", "CHAIN_MEMPOOL_FULL", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_invalid", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_invalid_block_id", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_no_tags", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_payment", "CHAIN_INSUFFICIENT_FUNDS", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_priority_too_low", "CHAIN_TX_REPLACEMENT_UNDERPRICED", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_stale", "CHAIN_NONCE_TOO_LOW", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_temporarily_banned", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_unactionable", "class C3/method_off", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_undecodable", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_unknown_validity", "class C5/", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.unsafe_rpc_denied", "class C3/method_off", []string{"NODE_METHOD_NOT_FOUND"}},
		},
	},
	{ // lava-specs #351: 89 keys
		chains: []string{"KUSAMA"}, apiInterface: "jsonrpc", family: "Substrate",
		reason: kusamaRowsDifference,
		answerRows: []string{
			"substrate.archive_body_not_found", "substrate.archive_header_not_found",
			"substrate.chain_block_hash_not_found", "substrate.chain_block_not_found",
			"substrate.chain_header_not_found",
		},
		rows: []specUpdateRow{
			{"substrate.beefy_endpoint_not_ready", "class C3/behind", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chain_block_num_overflow", "class C2/over_limit", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chain_unknown_block", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chainhead_duplicate_hashes", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_invalid_block", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chainhead_invalid_continue", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_invalid_runtime_call", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_reached_limits", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.childstate_invalid_key", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.grandpa_block_not_finalized", "class C3/behind", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.grandpa_block_not_in_authority_changes", "class C3/pruned", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.grandpa_block_unknown", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.grandpa_endpoint_not_ready", "class C3/behind", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.mmr_invalid_best_known_block", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.mmr_invalid_leaf_index", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.mmr_invalid_numeric_op", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.mmr_invalid_proof", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.mmr_leaf_not_found", "class C3/pruned", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.mmr_runtime_trapped", "class C5/", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_pruned", "CHAIN_STATE_PRUNED", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_unknown_block", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_ancient_birth_block", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_format", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_proof", "CHAIN_INVALID_SIGNATURE", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_signer", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_call_not_expected", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_cycle_detected", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_exhausts_resources", "class C2/over_limit", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_future", "CHAIN_NONCE_TOO_HIGH", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_future_rejected", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_immediately_dropped", "CHAIN_MEMPOOL_FULL", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_invalid", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_invalid_block_id", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_no_tags", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_payment", "CHAIN_INSUFFICIENT_FUNDS", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_priority_too_low", "CHAIN_TX_REPLACEMENT_UNDERPRICED", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_stale", "CHAIN_NONCE_TOO_LOW", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_stop_invalid_operation_id", "class C2/invalid", []string{"USER_INVALID_PARAMS"}},
			{"substrate.tx_temporarily_banned", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_unactionable", "class C3/method_off", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_undecodable", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_unknown_validity", "class C5/", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.unsafe_rpc_denied", "class C3/method_off", []string{"NODE_METHOD_NOT_FOUND"}},
		},
	},
	{ // lava-specs #352: 130 keys
		chains: []string{"HYDRATION", "HYDRATIONT"}, apiInterface: "jsonrpc", family: "Substrate",
		reason: hydrationRowsDifference,
		answerRows: []string{
			"substrate.archive_body_not_found", "substrate.archive_header_not_found",
			"substrate.chain_block_hash_not_found", "substrate.chain_block_not_found",
			"substrate.chain_header_not_found",
		},
		rows: []specUpdateRow{
			{"substrate.chain_block_num_overflow", "class C2/over_limit", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chain_unknown_block", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chainhead_duplicate_hashes", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_invalid_block", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chainhead_invalid_continue", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_invalid_runtime_call", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_reached_limits", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_pruned", "CHAIN_STATE_PRUNED", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_unknown_block", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_ancient_birth_block", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_format", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_proof", "CHAIN_INVALID_SIGNATURE", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_signer", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_call_not_expected", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_cycle_detected", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_exhausts_resources", "class C2/over_limit", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_future", "CHAIN_NONCE_TOO_HIGH", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_future_rejected", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_immediately_dropped", "CHAIN_MEMPOOL_FULL", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_invalid", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_invalid_block_id", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_no_tags", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_payment", "CHAIN_INSUFFICIENT_FUNDS", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_priority_too_low", "CHAIN_TX_REPLACEMENT_UNDERPRICED", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_stale", "CHAIN_NONCE_TOO_LOW", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_stop_invalid_operation_id", "class C2/invalid", []string{"USER_INVALID_PARAMS"}},
			{"substrate.tx_temporarily_banned", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_unactionable", "class C3/method_off", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_undecodable", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_unknown_validity", "class C5/", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.unsafe_rpc_denied", "class C3/method_off", []string{"NODE_METHOD_NOT_FOUND"}},
		},
	},
	{ // lava-specs #354: 34 keys
		chains: []string{"KUSAMAASSETHUB"}, apiInterface: "jsonrpc", family: "Substrate",
		reason: substrateStateAndBitswapRowsDifference,
		rows: []specUpdateRow{
			{"substrate.bitswap_major_syncing", "NODE_SYNCING", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.bitswap_not_found", "NODE_DATA_NOT_HELD", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.chain_block_num_overflow", "class C2/over_limit", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.chain_unknown_block", "class C3/not_found", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.chainhead_duplicate_hashes", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.chainhead_invalid_block", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.chainhead_invalid_continue", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.chainhead_invalid_runtime_call", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.chainhead_reached_limits", "class C3/limit", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.state_call_recorded_denied", "class C3/method_off", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.state_call_recorded_unsupported", "NODE_METHOD_NOT_SUPPORTED", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.state_pruned", "CHAIN_STATE_PRUNED", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.state_unknown_block", "class C3/not_found", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.state_unsafe_rpc_denied", "class C3/method_off", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_bad_format", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_cycle_detected", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_future_rejected", "class C3/limit", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_immediately_dropped", "CHAIN_MEMPOOL_FULL", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_invalid", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_invalid_block_id", "class C3/not_found", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_no_tags", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_priority_too_low", "CHAIN_TX_REPLACEMENT_UNDERPRICED", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_temporarily_banned", "class C3/limit", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_unactionable", "class C3/method_off", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_undecodable", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_unknown_validity", "class C5/", []string{"CHAIN_TX_NOT_FOUND"}},
		},
	},
	{ // lava-specs #354: 90 keys
		chains: []string{"POLKADOT", "POLKADOTT"}, apiInterface: "jsonrpc", family: "Substrate",
		reason: substrateStateAndBitswapRowsDifference,
		rows: []specUpdateRow{
			{"substrate.beefy_endpoint_not_ready", "class C3/behind", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.bitswap_major_syncing", "NODE_SYNCING", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.bitswap_not_found", "NODE_DATA_NOT_HELD", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.chain_block_num_overflow", "class C2/over_limit", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.chain_unknown_block", "class C3/not_found", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.chainhead_duplicate_hashes", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.chainhead_invalid_block", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.chainhead_invalid_continue", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.chainhead_invalid_runtime_call", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.chainhead_reached_limits", "class C3/limit", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.grandpa_block_not_finalized", "class C3/behind", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.grandpa_block_not_in_authority_changes", "class C3/pruned", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.grandpa_block_unknown", "class C3/not_found", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.grandpa_endpoint_not_ready", "class C3/behind", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.mmr_invalid_best_known_block", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.mmr_invalid_leaf_index", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.mmr_invalid_numeric_op", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.mmr_invalid_proof", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.mmr_leaf_not_found", "class C3/pruned", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.mmr_runtime_trapped", "class C5/", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.state_call_recorded_denied", "class C3/method_off", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.state_call_recorded_unsupported", "NODE_METHOD_NOT_SUPPORTED", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.state_pruned", "CHAIN_STATE_PRUNED", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.state_unknown_block", "class C3/not_found", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.state_unsafe_rpc_denied", "class C3/method_off", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_bad_format", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_cycle_detected", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_future_rejected", "class C3/limit", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_immediately_dropped", "CHAIN_MEMPOOL_FULL", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_invalid", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_invalid_block_id", "class C3/not_found", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_no_tags", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_priority_too_low", "CHAIN_TX_REPLACEMENT_UNDERPRICED", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_temporarily_banned", "class C3/limit", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_unactionable", "class C3/method_off", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_undecodable", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_unknown_validity", "class C5/", []string{"CHAIN_TX_NOT_FOUND"}},
		},
	},
	{ // lava-specs #354: 84 keys
		chains: []string{"POLKADOTASSETHUB", "POLKADOTASSETHUBP", "POLKADOTASSETHUBT"}, apiInterface: "jsonrpc", family: "Substrate",
		reason: substrateStateAndBitswapRowsDifference,
		rows: []specUpdateRow{
			{"substrate.bitswap_major_syncing", "NODE_SYNCING", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.bitswap_not_found", "NODE_DATA_NOT_HELD", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.chain_block_num_overflow", "class C2/over_limit", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.chain_unknown_block", "class C3/not_found", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.chainhead_duplicate_hashes", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.chainhead_invalid_block", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.chainhead_invalid_continue", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.chainhead_invalid_runtime_call", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.chainhead_reached_limits", "class C3/limit", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.state_pruned", "CHAIN_STATE_PRUNED", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.state_unknown_block", "class C3/not_found", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.state_unsafe_rpc_denied", "class C3/method_off", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_bad_format", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_cycle_detected", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_future_rejected", "class C3/limit", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_immediately_dropped", "CHAIN_MEMPOOL_FULL", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_invalid", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_invalid_block_id", "class C3/not_found", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_no_tags", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_priority_too_low", "CHAIN_TX_REPLACEMENT_UNDERPRICED", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_temporarily_banned", "class C3/limit", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_unactionable", "class C3/method_off", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_undecodable", "class C2/invalid", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.tx_unknown_validity", "class C5/", []string{"CHAIN_TX_NOT_FOUND"}},
		},
	},
	{ // lava-specs #359: 222 keys
		chains: []string{"TRX", "TRXN", "TRXT"}, apiInterface: "rest", family: "Tron",
		reason: tronBroadcastRowsDifference,
		rows: []specUpdateRow{
			{"tron.broadcast_bandwidth_error", "CHAIN_INSUFFICIENT_FUNDS", []string{
				"CHAIN_TRON_BLOCK_HASH_NOT_HELD", "CHAIN_TX_REJECTED", "NODE_INTERNAL_ERROR", "NODE_RATE_LIMITED",
				"NODE_UNRECOGNIZED_ERROR", "USER_INVALID_PARAMS", "USER_INVALID_REQUEST", "USER_PARSE_ERROR",
			}},
			{"tron.broadcast_block_unsolidified", "NODE_SERVICE_UNAVAILABLE", []string{
				"CHAIN_TRON_BLOCK_HASH_NOT_HELD", "CHAIN_TX_REJECTED", "NODE_INTERNAL_ERROR", "NODE_RATE_LIMITED",
				"NODE_UNRECOGNIZED_ERROR", "USER_INVALID_PARAMS", "USER_INVALID_REQUEST", "USER_PARSE_ERROR",
			}},
			{"tron.broadcast_contract_exe_error", "CHAIN_TX_REJECTED", []string{
				"CHAIN_TRON_BLOCK_HASH_NOT_HELD", "NODE_INTERNAL_ERROR", "NODE_RATE_LIMITED",
				"NODE_UNRECOGNIZED_ERROR", "USER_INVALID_PARAMS", "USER_INVALID_REQUEST", "USER_PARSE_ERROR",
			}},
			{"tron.broadcast_contract_validate_error", "CHAIN_TX_REJECTED", []string{
				"CHAIN_TRON_BLOCK_HASH_NOT_HELD", "NODE_INTERNAL_ERROR", "NODE_RATE_LIMITED",
				"NODE_UNRECOGNIZED_ERROR", "USER_INVALID_PARAMS", "USER_INVALID_REQUEST", "USER_PARSE_ERROR",
			}},
			{"tron.broadcast_expired", "CHAIN_TX_REJECTED", []string{
				"CHAIN_TRON_BLOCK_HASH_NOT_HELD", "NODE_INTERNAL_ERROR", "NODE_RATE_LIMITED",
				"NODE_UNRECOGNIZED_ERROR", "USER_INVALID_PARAMS", "USER_INVALID_REQUEST", "USER_PARSE_ERROR",
			}},
			{"tron.broadcast_no_connection", "NODE_SERVICE_UNAVAILABLE", []string{
				"CHAIN_TRON_BLOCK_HASH_NOT_HELD", "CHAIN_TX_REJECTED", "NODE_INTERNAL_ERROR", "NODE_RATE_LIMITED",
				"NODE_UNRECOGNIZED_ERROR", "USER_INVALID_PARAMS", "USER_INVALID_REQUEST", "USER_PARSE_ERROR",
			}},
			{"tron.broadcast_not_enough_connection", "NODE_SERVICE_UNAVAILABLE", []string{
				"CHAIN_TX_REJECTED", "NODE_INTERNAL_ERROR", "NODE_UNRECOGNIZED_ERROR", "USER_INVALID_PARAMS",
				"USER_INVALID_REQUEST", "USER_PARSE_ERROR",
			}},
			{"tron.broadcast_sigerror", "CHAIN_INVALID_SIGNATURE", []string{
				"CHAIN_TRON_BLOCK_HASH_NOT_HELD", "CHAIN_TX_REJECTED", "NODE_INTERNAL_ERROR", "NODE_RATE_LIMITED",
				"NODE_UNRECOGNIZED_ERROR", "USER_INVALID_PARAMS", "USER_INVALID_REQUEST", "USER_PARSE_ERROR",
			}},
			{"tron.broadcast_tapos_error", "CHAIN_TX_REJECTED", []string{
				"CHAIN_TRON_BLOCK_HASH_NOT_HELD", "NODE_INTERNAL_ERROR", "NODE_RATE_LIMITED",
				"NODE_UNRECOGNIZED_ERROR", "USER_INVALID_PARAMS", "USER_INVALID_REQUEST", "USER_PARSE_ERROR",
			}},
			{"tron.broadcast_too_big", "CHAIN_TX_TOO_LARGE", []string{
				"CHAIN_TRON_BLOCK_HASH_NOT_HELD", "CHAIN_TX_REJECTED", "NODE_INTERNAL_ERROR", "NODE_RATE_LIMITED",
				"NODE_UNRECOGNIZED_ERROR", "USER_INVALID_PARAMS", "USER_INVALID_REQUEST", "USER_PARSE_ERROR",
			}},
		},
	},
	{ // lava-specs #359: 57 keys
		chains: []string{"TRX", "TRXN", "TRXT"}, apiInterface: "jsonrpc", family: "Tron",
		reason: tronJSONRPCRowsDifference,
		rows: []specUpdateRow{
			{"tron.jsonrpc_block_filter_limit", "NODE_SUBSCRIPTION_LIMIT", []string{
				"CHAIN_TX_REJECTED", "NODE_LIMIT_EXCEEDED", "NODE_UNRECOGNIZED_ERROR", "USER_INVALID_PARAMS",
				"USER_PARSE_ERROR",
			}},
			{"tron.jsonrpc_block_range_limit", "class C3/limit", []string{
				"CHAIN_TX_REJECTED", "NODE_UNRECOGNIZED_ERROR", "USER_INVALID_PARAMS", "USER_PARSE_ERROR",
			}},
			{"tron.jsonrpc_log_filter_limit", "NODE_SUBSCRIPTION_LIMIT", []string{
				"CHAIN_TX_REJECTED", "NODE_LIMIT_EXCEEDED", "NODE_UNRECOGNIZED_ERROR", "USER_INVALID_PARAMS",
				"USER_PARSE_ERROR",
			}},
			{"tron.jsonrpc_method_not_available", "NODE_UNIMPLEMENTED", []string{
				"CHAIN_TX_REJECTED", "NODE_METHOD_NOT_FOUND", "NODE_UNRECOGNIZED_ERROR", "USER_INVALID_PARAMS",
				"USER_PARSE_ERROR",
			}},
		},
	},
	{ // lava-specs #369: 10 keys
		chains: []string{"MULTIVERSX", "MULTIVERSXT"}, apiInterface: "rest", family: "MultiversX",
		reason: multiversxBlockAndSendRowsDifference,
		rows: []specUpdateRow{
			{"multiversx.block_not_found", "CHAIN_BLOCK_NOT_FOUND", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR",
			}},
			{"multiversx.tx_insufficient_funds", "CHAIN_INSUFFICIENT_FUNDS", []string{"USER_INVALID_REQUEST"}},
			{"multiversx.tx_nonce_gap_too_large", "CHAIN_NONCE_TOO_HIGH", []string{"USER_INVALID_REQUEST"}},
			{"multiversx.tx_nonce_too_low", "CHAIN_NONCE_TOO_LOW", []string{"USER_INVALID_REQUEST"}},
		},
	},
	{ // lava-specs #371: 182 keys
		chains: []string{"ENJ", "ENJT"}, apiInterface: "jsonrpc", family: "Substrate",
		reason: enjinRelaychainRowsDifference,
		answerRows: []string{
			"substrate.archive_body_not_found",
			"substrate.archive_header_not_found",
			"substrate.chain_block_hash_not_found",
			"substrate.chain_block_not_found",
			"substrate.chain_header_not_found",
		},
		rows: []specUpdateRow{
			{"substrate.beefy_endpoint_not_ready", "class C3/behind", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chain_block_num_overflow", "class C2/over_limit", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chain_unknown_block", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chainhead_duplicate_hashes", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_invalid_block", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chainhead_invalid_continue", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_invalid_runtime_call", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_reached_limits", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.childstate_invalid_key", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.grandpa_block_not_finalized", "class C3/behind", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.grandpa_block_not_in_authority_changes", "class C3/pruned", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.grandpa_block_unknown", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.grandpa_endpoint_not_ready", "class C3/behind", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.mmr_invalid_best_known_block", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.mmr_invalid_leaf_index", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.mmr_invalid_numeric_op", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.mmr_invalid_proof", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.mmr_leaf_not_found", "class C3/pruned", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.mmr_runtime_trapped", "class C5/", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_pruned", "CHAIN_STATE_PRUNED", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_unknown_block", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_unsafe_rpc_denied", "class C3/method_off", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_ancient_birth_block", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_format", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_proof", "CHAIN_INVALID_SIGNATURE", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_signer", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_call_not_expected", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_cycle_detected", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_exhausts_resources", "class C2/over_limit", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_future", "CHAIN_NONCE_TOO_HIGH", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_future_rejected", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_immediately_dropped", "CHAIN_MEMPOOL_FULL", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_invalid", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_invalid_block_id", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_no_tags", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_payment", "CHAIN_INSUFFICIENT_FUNDS", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_priority_too_low", "CHAIN_TX_REPLACEMENT_UNDERPRICED", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_stale", "CHAIN_NONCE_TOO_LOW", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_stop_invalid_operation_id", "class C2/invalid", []string{"USER_INVALID_PARAMS"}},
			{"substrate.tx_temporarily_banned", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_unactionable", "class C3/method_off", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_undecodable", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_unknown_validity", "class C5/", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.unsafe_rpc_denied", "class C3/method_off", []string{"NODE_METHOD_NOT_FOUND"}},
		},
	},
	{ // lava-specs #372: 132 keys
		chains: []string{"ENJIN", "ENJINT"}, apiInterface: "jsonrpc", family: "Substrate",
		reason: enjinMatrixchainRowsDifference,
		answerRows: []string{
			"substrate.chain_block_hash_not_found",
			"substrate.chain_block_not_found",
			"substrate.chain_header_not_found",
		},
		rows: []specUpdateRow{
			{"substrate.chain_block_num_overflow", "class C2/over_limit", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chain_unknown_block", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chainhead_duplicate_hashes", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_invalid_block", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chainhead_invalid_continue", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_invalid_runtime_call", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_reached_limits", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.childstate_invalid_key", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_pruned", "CHAIN_STATE_PRUNED", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_unknown_block", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_unsafe_rpc_denied", "class C3/method_off", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_ancient_birth_block", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_format", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_proof", "CHAIN_INVALID_SIGNATURE", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_signer", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_call_not_expected", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_cycle_detected", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_exhausts_resources", "class C2/over_limit", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_future", "CHAIN_NONCE_TOO_HIGH", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_future_rejected", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_immediately_dropped", "CHAIN_MEMPOOL_FULL", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_invalid", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_invalid_block_id", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_no_tags", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_payment", "CHAIN_INSUFFICIENT_FUNDS", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_priority_too_low", "CHAIN_TX_REPLACEMENT_UNDERPRICED", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_stale", "CHAIN_NONCE_TOO_LOW", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_temporarily_banned", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_unactionable", "class C3/method_off", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_undecodable", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_unknown_validity", "class C5/", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.unsafe_rpc_denied", "class C3/method_off", []string{"NODE_METHOD_NOT_FOUND"}},
		},
	},
	{ // lava-specs #373: 132 keys
		chains: []string{"LIT", "LITT"}, apiInterface: "jsonrpc", family: "Substrate",
		reason: heimaRowsDifference,
		answerRows: []string{
			"substrate.chain_block_hash_not_found",
			"substrate.chain_block_not_found",
			"substrate.chain_header_not_found",
		},
		rows: []specUpdateRow{
			{"substrate.chain_block_num_overflow", "class C2/over_limit", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chain_unknown_block", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chainhead_duplicate_hashes", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_invalid_block", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chainhead_invalid_continue", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_invalid_runtime_call", "class C2/invalid", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_reached_limits", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.childstate_invalid_key", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_pruned", "CHAIN_STATE_PRUNED", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_unknown_block", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_unsafe_rpc_denied", "class C3/method_off", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_ancient_birth_block", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_format", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_proof", "CHAIN_INVALID_SIGNATURE", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_signer", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_call_not_expected", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_cycle_detected", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_exhausts_resources", "class C2/over_limit", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_future", "CHAIN_NONCE_TOO_HIGH", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_future_rejected", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_immediately_dropped", "CHAIN_MEMPOOL_FULL", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_invalid", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_invalid_block_id", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_no_tags", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_payment", "CHAIN_INSUFFICIENT_FUNDS", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_priority_too_low", "CHAIN_TX_REPLACEMENT_UNDERPRICED", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_stale", "CHAIN_NONCE_TOO_LOW", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_temporarily_banned", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_unactionable", "class C3/method_off", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_undecodable", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_unknown_validity", "class C5/", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.unsafe_rpc_denied", "class C3/method_off", []string{"NODE_METHOD_NOT_FOUND"}},
		},
	},
	{ // lava-specs #374: 190 keys
		chains: []string{"AVT", "AVTT"}, apiInterface: "jsonrpc", family: "Substrate",
		reason: aventusRowsDifference,
		answerRows: []string{
			"substrate.archive_body_not_found",
			"substrate.archive_header_not_found",
			"substrate.chain_block_hash_not_found",
			"substrate.chain_block_not_found",
			"substrate.chain_header_not_found",
		},
		rows: []specUpdateRow{
			{"substrate.bitswap_major_syncing", "NODE_SYNCING", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.bitswap_not_found", "NODE_DATA_NOT_HELD", []string{"CHAIN_TX_NOT_FOUND"}},
			{"substrate.chain_block_num_overflow", "class C2/over_limit", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chain_unknown_block", "class C3/not_found", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_duplicate_hashes", "class C2/invalid", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_invalid_block", "class C2/invalid", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_invalid_continue", "class C2/invalid", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_invalid_runtime_call", "class C2/invalid", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.chainhead_reached_limits", "class C3/limit", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.childstate_invalid_key", "class C2/invalid", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.state_pruned", "CHAIN_STATE_PRUNED", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.state_unknown_block", "class C3/not_found", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.state_unsafe_rpc_denied", "class C3/method_off", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_ancient_birth_block", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_format", "class C2/invalid", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_bad_proof", "CHAIN_INVALID_SIGNATURE", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_bad_signer", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_call_not_expected", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_cycle_detected", "class C2/invalid", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_exhausts_resources", "class C2/over_limit", []string{
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_future", "CHAIN_NONCE_TOO_HIGH", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_future_rejected", "class C3/limit", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_immediately_dropped", "CHAIN_MEMPOOL_FULL", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_invalid", "class C2/invalid", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_invalid_block_id", "class C3/not_found", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_no_tags", "class C2/invalid", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_payment", "CHAIN_INSUFFICIENT_FUNDS", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_priority_too_low", "CHAIN_TX_REPLACEMENT_UNDERPRICED", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_stale", "CHAIN_NONCE_TOO_LOW", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.tx_temporarily_banned", "class C3/limit", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_unactionable", "class C3/method_off", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_undecodable", "class C2/invalid", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.tx_unknown_validity", "class C5/", []string{
				"CHAIN_TX_NOT_FOUND", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"substrate.unsafe_rpc_denied", "class C3/method_off", []string{"NODE_METHOD_NOT_FOUND"}},
		},
	},
}

func init() {
	declareSpecUpdates(researchedRowUpdates)
}
