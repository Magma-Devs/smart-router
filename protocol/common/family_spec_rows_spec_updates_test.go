package common

import "fmt"

// The differences lava-specs #302 to #328 make in the family check
// (TestLavaSpecRowsMatchTheRouterFamilies): eleven specs carry rows for their node software's own
// errors, and each row gives a reply a verdict its family's rows on main do not. A testnet imports
// its mainnet's section, so it gets its mainnet's lines.
//
// A row differs from the family in three ways. No family row reads the reply, so on main it is
// unknown under a 200 (UNKNOWN_ERROR) and takes its status's verdict under a 500
// (NODE_INTERNAL_ERROR). A family row reads the reply by its code or status alone (REST 400 and 404,
// -32002, -32003, -32601, -32602), and the spec row reads its words first. Or the check joins the
// row's words to another row's in one message (probeInputs): the chain's own row is read ahead of
// the rows it imports (PRD §2.5), where the family reads the other row's words.
//
// Each entry is a row with the verdict it gives and the family verdicts it gives it in place of. A
// key is built as the check writes the line, so a chain that starts to read the rows fails until it
// is listed, and a row or a chain that stops making a difference goes stale, as with any
// declaredDifferences key.

// specUpdateRow is a spec row, the verdict it gives as the check writes it, and the family verdicts
// the check finds in its place.
type specUpdateRow struct {
	id, gives string
	where     []string
}

// specUpdate is one lava-specs change: the chains that read its rows, the interface they serve it
// on, their family as the check names it, the rows, and the reason every key carries.
type specUpdate struct {
	chains       []string
	apiInterface string
	family       string
	reason       string
	answerRows   []string
	rows         []specUpdateRow
}

const xrpNewTokenRowsDifference = "lava-specs #302: rippled's transactionNotFound, its ledger_entry field errors and its API " +
	"version and command errors get the verdict of their error token; no XRP family row reads those " +
	"tokens"

const flowEVMGatewayRowsDifference = "lava-specs #303: FLOW's rows, read ahead of the rows it imports from ETH1, read the Flow EVM " +
	"Gateway's words ahead of -32002 and its code 3 ahead of any words, the other way round from the " +
	"EVM family, which has no row for the gateway's own refusals; the gateway's null block and " +
	"transaction lookups are answers"

const aleoSnarkOSRowsDifference = "lava-specs #304: snarkOS's REST errors get a verdict by their words or their code; the Aleo " +
	"family has no row for them, so on main each takes its status's verdict"

const lineaSequencerRowsDifference = "lava-specs #311: the Linea sequencer's line-count overflow and its unprofitable-transaction " +
	"refusal get their verdict from LINEA's rows, read ahead of the rows it imports from ETH1, and an " +
	"unknown transaction exclusion status is an answer; no EVM family row reads those words"

const bittensorSubstrateRowsDifference = "lava-specs #312: polkadot-sdk's transaction pool, chainHead, chain and state errors get a " +
	"verdict by their code, and its null block and header lookups are answers; the Substrate family " +
	"has no row for those codes, and reads the -32601 of an unsafe call as a method the node lacks"

const wemixFeeDelegationRowsDifference = "lava-specs #316: go-wemix's fee delegation refusals get their verdict from WEMIX's rows, read " +
	"ahead of the rows it imports from ETH1; no EVM family row reads \"fee delegation\", so on main the " +
	"reply takes its code's verdict or that of a family row whose words it also carries"

const stacksNodeRowsDifference = "lava-specs #317: stacks-core's REST errors get a verdict by their status and words, or their " +
	"code; the Stacks family has no row for them, so on main each takes its status's verdict"

const flareInvalidSenderDifference = "lava-specs #324: go-flare's -32000 \"invalid sender\", the whole message, is a signature the node " +
	"rejects; no EVM family row reads it"

const okbRethRowsDifference = "lava-specs #325: reth's six refusals in words of its own get their verdict from OKB's rows, read " +
	"ahead of the rows it imports from ETH1; no EVM family row reads their words. The router's " +
	"generic row reads \"out of gas\" anywhere in a message, where OKB's row reads it only where it " +
	"opens one, so ETH1's rows decide a message that carries it after their words"

const beraRethRowsDifference = "lava-specs #327: bera-reth's transaction refusals get a verdict by their code and words from " +
	"BERA's rows, read ahead of the rows it imports from ETH1; on main the EVM family reads them by " +
	"code alone, or by another row's words"

const bscNodeRowsDifference = "lava-specs #328: bsc's blacklist, finality, block override, CAS20 and blob proof errors under " +
	"-32000 get their verdict from BSC's rows, read ahead of the rows it imports from ETH1; no EVM " +
	"family row reads those words"

// specUpdates are the differences init declares, a change at a time.
var specUpdates = []specUpdate{
	{ // lava-specs #302: 12 keys
		chains: []string{"XRP", "XRPT"}, apiInterface: "jsonrpc", family: "XRP",
		reason: xrpNewTokenRowsDifference,
		rows: []specUpdateRow{
			{"xrp.invalid_api_version", "USER_INVALID_PARAMS", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"xrp.ledger_entry_invalid_field", "USER_INVALID_PARAMS", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"xrp.transaction_entry_not_found", "CHAIN_TX_NOT_FOUND", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
		},
	},
	{ // lava-specs #303: 236 keys
		chains: []string{"FLOW", "FLOWT"}, apiInterface: "jsonrpc", family: "EVM",
		reason:     flowEVMGatewayRowsDifference,
		answerRows: []string{"evm.block_not_found", "evm.tx_not_found"},
		rows: []specUpdateRow{
			{"evm.execution_reverted", "CHAIN_EXECUTION_REVERTED", []string{
				"CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE",
				"CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REPLACEMENT_UNDERPRICED",
				"CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.index_only_mode", "NODE_METHOD_NOT_SUPPORTED", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS",
				"CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
			}},
			{"evm.insufficient_funds", "CHAIN_INSUFFICIENT_FUNDS", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "NODE_RESOURCE_UNAVAILABLE",
			}},
			{"evm.log_query_limit_exceeded", "class C2/over_limit", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS",
				"CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
			}},
			{"evm.mempool_full", "CHAIN_MEMPOOL_FULL", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS",
				"CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
			}},
			{"evm.method_not_implemented", "NODE_METHOD_NOT_SUPPORTED", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS",
				"CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
			}},
			{"evm.nonce_pending", "class C2/invalid", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS",
				"CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
			}},
			{"evm.nonce_too_high", "CHAIN_NONCE_TOO_HIGH", []string{"CHAIN_EXECUTION_REVERTED", "CHAIN_NONCE_TOO_LOW", "NODE_RESOURCE_UNAVAILABLE"}},
			{"evm.nonce_too_low", "CHAIN_NONCE_TOO_LOW", []string{"CHAIN_EXECUTION_REVERTED", "NODE_RESOURCE_UNAVAILABLE"}},
			{"evm.request_rate_limited", "class C4/", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS",
				"CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
			}},
		},
	},
	{ // lava-specs #304: 76 keys
		chains: []string{"ALEO", "ALEOT"}, apiInterface: "rest", family: "Aleo",
		reason: aleoSnarkOSRowsDifference,
		rows: []specUpdateRow{
			{"aleo.block_not_found", "CHAIN_BLOCK_NOT_FOUND", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aleo.block_pruned", "CHAIN_STATE_PRUNED", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aleo.block_range_too_large", "class C2/over_limit", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aleo.deployment_frozen", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aleo.invalid_block_identifier", "USER_INVALID_PARAMS", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aleo.invalid_block_range", "USER_INVALID_PARAMS", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aleo.malformed_body", "USER_PARSE_ERROR", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aleo.mempool_full", "CHAIN_MEMPOOL_FULL", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aleo.no_peers", "NODE_SERVICE_UNAVAILABLE", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aleo.program_not_found", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aleo.solution_invalid", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aleo.solution_limit_reached", "class C2/over_limit", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aleo.solution_node_syncing", "NODE_SYNCING", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aleo.transaction_already_aborted", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aleo.transaction_already_rejected", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aleo.transaction_invalid", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aleo.transaction_node_syncing", "NODE_SYNCING", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aleo.transaction_not_found", "CHAIN_TX_NOT_FOUND", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
			{"aleo.transaction_too_large", "CHAIN_TX_TOO_LARGE", []string{"NODE_INTERNAL_ERROR", "USER_INVALID_REQUEST"}},
		},
	},
	{ // lava-specs #311: 66 keys
		chains: []string{"LINEA", "LINEAT"}, apiInterface: "jsonrpc", family: "EVM",
		reason:     lineaSequencerRowsDifference,
		answerRows: []string{"evm.tx_exclusion_status_not_found"},
		rows: []specUpdateRow{
			{"evm.module_line_count_overflow", "CHAIN_ZKEVM_OUT_OF_COUNTERS", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS",
				"CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
			}},
			{"evm.tx_not_profitable", "class C3/limit", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS",
				"CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
			}},
		},
	},
	{ // lava-specs #312: 84 keys
		chains: []string{"BITTENSOR", "BITTENSORT"}, apiInterface: "jsonrpc", family: "Substrate",
		reason:     bittensorSubstrateRowsDifference,
		answerRows: []string{"substrate.chain_block_hash_not_found", "substrate.chain_block_not_found", "substrate.chain_header_not_found"},
		rows: []specUpdateRow{
			{"substrate.chain_block_num_overflow", "class C2/over_limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chain_unknown_block", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chainhead_duplicate_hashes", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chainhead_invalid_block", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chainhead_invalid_continue", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chainhead_invalid_runtime_call", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.chainhead_reached_limits", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.pool_tx_future", "CHAIN_NONCE_TOO_HIGH", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.pool_tx_future_rejected", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.pool_tx_immediately_dropped", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.pool_tx_invalid", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.pool_tx_invalid_block_id", "class C3/behind", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.pool_tx_payment", "class C2/invalid", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.pool_tx_stale", "CHAIN_NONCE_TOO_LOW", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.pool_tx_temporarily_banned", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.pool_tx_too_low_priority", "class C3/limit", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.pool_tx_unknown_validity", "class C3/behind", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_pruned", "class C3/pruned", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.state_unknown_block", "class C3/not_found", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
			{"substrate.unsafe_rpc_denied", "class C3/method_off", []string{"NODE_METHOD_NOT_FOUND"}},
		},
	},
	{ // lava-specs #316: 154 keys
		chains: []string{"WEMIX", "WEMIXT"}, apiInterface: "jsonrpc", family: "EVM",
		reason: wemixFeeDelegationRowsDifference,
		rows: []specUpdateRow{
			{"wemix.fee_delegation_not_active", "class C2/invalid", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS",
				"CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
			}},
			{"wemix.fee_payer_insufficient_funds", "CHAIN_INSUFFICIENT_FUNDS", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
			}},
			{"wemix.fee_payer_not_set", "class C2/invalid", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS",
				"CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
			}},
			{"wemix.invalid_fee_payer", "CHAIN_INVALID_SIGNATURE", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
			}},
			{"wemix.sender_insufficient_funds", "CHAIN_INSUFFICIENT_FUNDS", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
			}},
		},
	},
	{ // lava-specs #317: 52 keys
		chains: []string{"STACKS", "STACKST"}, apiInterface: "rest", family: "Stacks",
		reason: stacksNodeRowsDifference,
		rows: []specUpdateRow{
			{"stacks.block_height_out_of_range", "CHAIN_BLOCK_NOT_FOUND", []string{"USER_INVALID_REQUEST"}},
			{"stacks.block_not_found", "CHAIN_BLOCK_NOT_FOUND", []string{"NODE_DATA_NOT_HELD"}},
			{"stacks.call_read_not_read_only", "class C2/invalid", []string{"NODE_UNRECOGNIZED_ERROR", "UNKNOWN_ERROR"}},
			{"stacks.chain_tip_not_found", "CHAIN_BLOCK_NOT_FOUND", []string{"NODE_DATA_NOT_HELD"}},
			{"stacks.contract_interface_not_found", "CHAIN_ACCOUNT_NOT_FOUND", []string{"NODE_DATA_NOT_HELD"}},
			{"stacks.contract_source_not_found", "CHAIN_ACCOUNT_NOT_FOUND", []string{"NODE_DATA_NOT_HELD"}},
			{"stacks.data_var_not_found", "class C2/invalid", []string{"NODE_DATA_NOT_HELD"}},
			{"stacks.no_blocks_in_tenure", "CHAIN_BLOCK_NOT_FOUND", []string{"NODE_DATA_NOT_HELD"}},
			{"stacks.transaction_not_found", "CHAIN_TX_NOT_FOUND", []string{"NODE_DATA_NOT_HELD"}},
			{"stacks.tx_bad_function_argument", "class C2/invalid", []string{"USER_INVALID_REQUEST"}},
			{"stacks.tx_bad_nonce", "CHAIN_INVALID_SEQUENCE", []string{"USER_INVALID_REQUEST"}},
			{"stacks.tx_bad_version", "class C2/invalid", []string{"USER_INVALID_REQUEST"}},
			{"stacks.tx_conflicting_nonce", "CHAIN_TX_REJECTED", []string{"USER_INVALID_REQUEST"}},
			{"stacks.tx_contract_already_exists", "class C2/invalid", []string{"USER_INVALID_REQUEST"}},
			{"stacks.tx_decode_failed", "class C2/invalid", []string{"USER_INVALID_REQUEST"}},
			{"stacks.tx_fee_too_low", "CHAIN_INSUFFICIENT_FEE", []string{"USER_INVALID_REQUEST"}},
			{"stacks.tx_malformed", "class C2/invalid", []string{"USER_INVALID_REQUEST"}},
			{"stacks.tx_no_such_contract", "CHAIN_ACCOUNT_NOT_FOUND", []string{"USER_INVALID_REQUEST"}},
			{"stacks.tx_no_such_public_function", "class C2/invalid", []string{"USER_INVALID_REQUEST"}},
			{"stacks.tx_not_enough_funds", "CHAIN_INSUFFICIENT_FUNDS", []string{"USER_INVALID_REQUEST"}},
			{"stacks.tx_server_failure", "NODE_INTERNAL_ERROR", []string{"USER_INVALID_REQUEST"}},
			{"stacks.tx_signature_validation", "CHAIN_INVALID_SIGNATURE", []string{"USER_INVALID_REQUEST"}},
			{"stacks.tx_temporarily_blacklisted", "class C3/limit", []string{"USER_INVALID_REQUEST"}},
			{"stacks.tx_too_much_chaining", "class C3/limit", []string{"USER_INVALID_REQUEST"}},
			{"stacks.unconfirmed_transaction_not_found", "CHAIN_TX_NOT_FOUND", []string{"NODE_DATA_NOT_HELD"}},
		},
	},
	{ // lava-specs #324: 8 keys
		chains: []string{"FLARE", "FLARET", "SONGBIRD", "SONGBIRDT"}, apiInterface: "jsonrpc", family: "EVM",
		reason: flareInvalidSenderDifference,
		rows: []specUpdateRow{
			{"evm.invalid_sender", "CHAIN_INVALID_SIGNATURE", []string{"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR"}},
		},
	},
	{ // lava-specs #325: 258 keys
		chains: []string{"OKB", "OKBT"}, apiInterface: "jsonrpc", family: "EVM",
		reason: okbRethRowsDifference,
		rows: []specUpdateRow{
			{"erigon.blob_sidecar_conversion_failed", "class C3/version", []string{"CHAIN_OUT_OF_GAS"}},
			{"erigon.invalid_chain_id", "CHAIN_INVALID_SIGNATURE", []string{"CHAIN_OUT_OF_GAS"}},
			{"evm.chain_id_mismatch", "CHAIN_INVALID_SIGNATURE", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_OUT_OF_GAS", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
			}},
			{"evm.gas_limit_too_high", "CHAIN_GAS_LIMIT_EXCEEDED", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_OUT_OF_GAS", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
			}},
			{"evm.max_tx_gas_limit_exceeded", "CHAIN_GAS_LIMIT_EXCEEDED", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_OUT_OF_GAS", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
			}},
			{"evm.out_of_gas", "CHAIN_OUT_OF_GAS", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
			}},
			{"evm.priority_fee_below_minimum", "CHAIN_TX_UNDERPRICED", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS",
				"CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_OUT_OF_GAS", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED",
				"CHAIN_TX_TOO_LARGE", "NODE_INTERNAL_ERROR", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
			}},
			{"evm.sender_not_eoa", "CHAIN_TX_REJECTED", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS",
				"CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_OUT_OF_GAS", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "NODE_RESOURCE_UNAVAILABLE", "UNKNOWN_ERROR",
			}},
			{"geth.account_limit_exceeded", "class C3/limit", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.address_already_reserved", "class C3/limit", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.blob_commitment_count", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.blob_fee_cap_below_minimum", "CHAIN_TX_UNDERPRICED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.blob_hash_mismatch", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.blob_limit_exceeded", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.blob_proof_count", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.blob_sidecar_conversion_failed", "class C3/version", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.blobless_blob_transaction", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.conversion_queue_overloaded", "class C3/limit", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.empty_auth_list", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.floor_data_gas", "CHAIN_GAS_TOO_LOW", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.floor_data_gas_minimum_needed", "CHAIN_GAS_TOO_LOW", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.gas_limit_too_high", "CHAIN_GAS_LIMIT_EXCEEDED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.gas_tip_below_minimum", "CHAIN_TX_UNDERPRICED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.invalid_sender", "CHAIN_INVALID_SIGNATURE", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.kzg_verification_error", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.max_fee_too_high", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.max_initcode_size_exceeded", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.max_priority_fee_too_high", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.missing_sidecar", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.nonce_max", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.rlp_transaction", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.set_code_tx_without_authorization", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.signature_value_too_large", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.tip_above_fee_cap", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.transaction_type_not_supported", "class C3/version", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.tx_fee_cap", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.typed_transaction_too_short", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.unexpected_sidecar_version", "class C3/version", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.unprotected_transaction", "CHAIN_TX_REJECTED", []string{"CHAIN_OUT_OF_GAS"}},
			{"geth.unsupported_blob_tx_version", "class C3/version", []string{"CHAIN_OUT_OF_GAS"}},
		},
	},
	{ // lava-specs #327: 126 keys
		chains: []string{"BERA", "BERAB"}, apiInterface: "jsonrpc", family: "EVM",
		reason: beraRethRowsDifference,
		rows: []specUpdateRow{
			{"evm.authorization_list_not_supported", "class C3/version", []string{"CHAIN_TX_REJECTED"}},
			{"evm.empty_raw_transaction_data", "CHAIN_TX_REJECTED", []string{"USER_INVALID_PARAMS"}},
			{"evm.exceeds_max_transaction_gas_limit", "CHAIN_GAS_LIMIT_EXCEEDED", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.failed_to_decode_signed_transaction", "CHAIN_TX_REJECTED", []string{"USER_INVALID_PARAMS"}},
			{"evm.gas_limit_too_high", "CHAIN_GAS_LIMIT_EXCEEDED", []string{"CHAIN_TX_REJECTED"}},
			{"evm.gas_required_exceeds_allowance", "CHAIN_INSUFFICIENT_FUNDS", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.insufficient_funds", "CHAIN_INSUFFICIENT_FUNDS", []string{"CHAIN_TX_REJECTED"}},
			{"evm.intrinsic_gas_too_high", "CHAIN_GAS_LIMIT_EXCEEDED", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.invalid_transaction_signature", "CHAIN_INVALID_SIGNATURE", []string{"USER_INVALID_PARAMS"}},
			{"evm.negative_value", "CHAIN_TX_REJECTED", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS",
				"CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
				"NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"evm.txpool_full", "CHAIN_MEMPOOL_FULL", []string{"CHAIN_TX_REJECTED"}},
		},
	},
	{ // lava-specs #328: 206 keys
		chains: []string{"BSC", "BSCT"}, apiInterface: "jsonrpc", family: "EVM",
		reason: bscNodeRowsDifference,
		rows: []specUpdateRow{
			{"bsc.blacklisted_address_execution", "class C2/invalid", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS",
				"CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"bsc.blacklisted_sender_or_recipient", "class C2/invalid", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS",
				"CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"bsc.blob_proof_count_mismatch", "CHAIN_TX_REJECTED", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS",
				"CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW",
				"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR",
				"UNKNOWN_ERROR",
			}},
			{"bsc.block_override_prevrandao_remainder", "class C2/over_limit", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS",
				"CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"bsc.cas20_batch_limit_exceeded", "class C2/over_limit", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS",
				"CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"bsc.cas20_not_initialized_token", "class C2/invalid", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS",
				"CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
			{"bsc.finality_validator_num_out_of_range", "class C2/invalid", []string{
				"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW", "CHAIN_INSUFFICIENT_FUNDS",
				"CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH",
				"CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REJECTED", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
				"CHAIN_TX_UNDERPRICED", "NODE_INTERNAL_ERROR", "UNKNOWN_ERROR",
			}},
		},
	},
}

func init() {
	declareSpecUpdates(specUpdates)
}

// declareSpecUpdates joins updates into declaredDifferences. A key declared twice panics, so an entry
// never replaces a reason unseen.
func declareSpecUpdates(updates []specUpdate) {
	declare := func(key, reason string) {
		if _, twice := declaredDifferences[key]; twice {
			panic("the family check declares " + key + " twice")
		}
		declaredDifferences[key] = reason
	}
	for _, update := range updates {
		for _, chain := range update.chains {
			for _, id := range update.answerRows {
				declare(fmt.Sprintf("%s: answer row %s has no counterpart in the %s family's rows on main", chain, id, update.family), update.reason)
			}
			for _, row := range update.rows {
				for _, verdict := range row.where {
					declare(fmt.Sprintf("%s %s: spec row %s gives %s where the %s family gives %s (for example",
						chain, update.apiInterface, row.id, row.gives, update.family, verdict), update.reason)
				}
			}
		}
	}
}
