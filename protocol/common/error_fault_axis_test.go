package common

import (
	"sort"
	"testing"

	"github.com/stretchr/testify/require"
)

// The fault axis answers "was the endpoint at fault", and it is deliberately NOT the same question
// as Retryable ("would asking someone else help"). FAILOVER-TASKS section 2 decision 4 separates
// them: an endpoint that truthfully reports it does not hold the data, or does not offer the
// method, is healthy and must keep its availability score — while the request still travels on to
// a node that can serve it.
//
// This table is the contract. It exists to be a tripwire in two directions:
//
//   - Every Retryable value here is what it was BEFORE the fault axis was introduced, except the
//     MAG-2771 rows and Solana's -32009 (MAG-5279), which moved routing on purpose. The subcategory re-labelling must not have
//     moved routing, and a diff in this column is how you find out that it did.
//   - A new code added without a deliberate fault-axis decision fails
//     TestFaultAxis_EveryRegisteredCodeIsAccountedFor below, rather than silently defaulting to
//     "the endpoint's fault".
type faultAxisCase struct {
	code      uint32
	name      string
	sub       ErrorSubCategory
	retryable bool
	why       string
}

var faultAxisTable = []faultAxisCase{
	// Not the endpoint's fault, and retrying DOES help — the capability may exist elsewhere.
	// MAG-2771 moved 2001, 2008, 2009 and 2010 here from SubCategoryUnsupportedMethod +
	// non-retryable, deliberately changing routing: each is a claim the node makes about itself
	// (its method set, its implementation, its routes, its front end's verbs), which on the wire
	// cannot be told apart from a provider-local gap, so the request goes to a peer before the
	// caller is failed. Retryable alone would have made them at fault; the subcategory keeps them
	// as unblamed as they were.
	{2001, "NODE_METHOD_NOT_FOUND", SubCategoryNodeCapability, true, "not on THIS node's surface; a peer may serve it (MAG-2771)"},
	{2002, "NODE_METHOD_NOT_SUPPORTED", SubCategoryNodeCapability, true, "disabled on THIS node; another tier serves it"},
	{2008, "NODE_UNIMPLEMENTED", SubCategoryNodeCapability, true, "not implemented by THIS gateway (MAG-2771)"},
	{2009, "NODE_ENDPOINT_NOT_FOUND", SubCategoryNodeCapability, true, "route sets differ per provider (MAG-2771)"},
	{2010, "NODE_METHOD_NOT_ALLOWED", SubCategoryNodeCapability, true, "THIS front end's 405 (MAG-2771)"},

	// Not the endpoint's fault — healthy, just busy. Layer 6 owns these.
	{2005, "NODE_RATE_LIMITED", SubCategoryRateLimit, true, "retryable AND rate limited"},
	{2011, "NODE_LIMIT_EXCEEDED", SubCategoryRateLimit, false, "non-retryable AND rate limited"},
	{2025, "NODE_HTTP2_RATE_LIMITED", SubCategoryRateLimit, true, "HTTP/2 ENHANCE_YOUR_CALM: held off, and a write cut off by it may have run (MAG-5487)"},

	// Not the endpoint's fault — it answered truthfully about what it holds.
	{2012, "NODE_RESOURCE_NOT_FOUND", SubCategoryDataScope, true, ""},
	{2013, "NODE_RESOURCE_UNAVAILABLE", SubCategoryDataScope, true, ""},
	{2017, "NODE_DATA_NOT_HELD", SubCategoryDataScope, true, ""},
	{3201, "CHAIN_BLOCK_NOT_FOUND", SubCategoryDataScope, true, ""},
	{3202, "CHAIN_TX_NOT_FOUND", SubCategoryDataScope, true, "the pending-transaction poll: every node says no"},
	{3203, "CHAIN_RECEIPT_NOT_FOUND", SubCategoryDataScope, true, ""},
	{3204, "CHAIN_STATE_PRUNED", SubCategoryDataScope, true, ""},
	{3205, "CHAIN_DATA_NOT_AVAILABLE", SubCategoryDataScope, true, ""},
	{3206, "CHAIN_BLOCK_TOO_OLD", SubCategoryDataScope, true, ""},

	{3303, "CHAIN_SOLANA_LEDGER_JUMP", SubCategoryDataScope, true, "missing due to ledger jump/snapshot"},
	{3309, "CHAIN_SOLANA_BLOCK_STATUS_UNAVAILABLE", SubCategoryDataScope, true, ""},
	{3311, "CHAIN_SOLANA_MIN_CONTEXT_SLOT_NOT_REACHED", SubCategoryDataScope, true, "this node's ledger does not reach that slot"},
	{3348, "CHAIN_BITCOIN_TYPE_ERROR", SubCategoryDataScope, true, "bitcoind -3: versions disagree on some parameter types (MAG-5674)"},
	{3331, "CHAIN_STARKNET_BLOCK_NOT_FOUND", SubCategoryDataScope, true, ""},
	{3332, "CHAIN_STARKNET_TX_HASH_NOT_FOUND", SubCategoryDataScope, true, ""},
	{3360, "CHAIN_NEAR_UNKNOWN_BLOCK", SubCategoryDataScope, true, "not found or garbage-collected"},
	{3361, "CHAIN_NEAR_UNKNOWN_CHUNK", SubCategoryDataScope, true, ""},
	{3345, "CHAIN_BITCOIN_INVALID_PARAMETER", SubCategoryDataScope, true, "bitcoind -8: the caller's parameter or this node's own state (MAG-4448)"},
	{3346, "CHAIN_BITCOIN_INVALID_ADDRESS_OR_KEY", SubCategoryDataScope, true, "bitcoind -5: the caller's key or an object this node does not hold (MAG-4448)"},
	{3302, "CHAIN_SOLANA_MISSING_LONG_TERM", SubCategoryDataScope, true, "Solana -32009: a not-found row, asked of one more provider (MAG-5279; was non-retryable)"},

	// The endpoint's fault — it is telling us it is broken or not ready.
	{2003, "NODE_INTERNAL_ERROR", SubCategoryNone, true, ""},
	{2004, "NODE_SERVER_ERROR", SubCategoryNone, true, ""},
	{2006, "NODE_SERVICE_UNAVAILABLE", SubCategoryNone, true, ""},
	{2007, "NODE_SYNCING", SubCategoryNone, true, "cannot serve yet, which is a health fact"},
	{2014, "NODE_GATEWAY_TIMEOUT", SubCategoryNone, true, ""},
	{2015, "NODE_BAD_GATEWAY", SubCategoryNone, true, ""},
	{2101, "NODE_BITCOIN_WARMUP", SubCategoryNone, true, ""},
	{2102, "NODE_BITCOIN_INITIAL_DOWNLOAD", SubCategoryNone, true, ""},
	{2103, "NODE_BITCOIN_NOT_CONNECTED", SubCategoryNone, true, ""},
	{2150, "NODE_SOLANA_UNHEALTHY", SubCategoryNone, true, ""},
	{3335, "CHAIN_STARKNET_UNEXPECTED_ERROR", SubCategoryNone, true, "unexpected server error — the node broke"},
	{3363, "CHAIN_NEAR_NOT_SYNCED_YET", SubCategoryNone, true, "same shape as NODE_SYNCING (2007)"},

	// The endpoint refused the router's credentials (JSON-RPC and gRPC 401). MAG-2771 moved it from
	// non-retryable + no label, deliberately changing routing: credentials are configured per node
	// url, so another provider's may be fine. Node-capability keeps it as unblamed as it was —
	// retryable with no label would have made it at fault.
	{2016, "NODE_UNAUTHORIZED", SubCategoryNodeCapability, true, "credentials for THIS node rejected (MAG-2771)"},
	// The endpoint refused the router (REST 401/402/403/407/426/451). Each provider has its own
	// credentials and rules, so another provider can serve the request: retryable. NOT at fault —
	// node-capability, the same axis as NODE_METHOD_NOT_SUPPORTED: the endpoint answered truthfully
	// about what its configuration will serve, which is not evidence that it is broken. Blaming it
	// walked the refusal counter and disabled the URL for every path.
	{2018, "NODE_ACCESS_DENIED", SubCategoryNodeCapability, true, "endpoint configuration: credentials, plan, WAF, region"},
	// The validators' answer to a Sui transaction, relayed by the fullnode the router sent it to.
	// Not evidence against that endpoint. Sui's own message calls it retriable with another
	// submission, and that is the client's call: ExecuteTransaction is stateful, so the router
	// never re-sends a write. Non-retryable here keeps the answer out of the endpoint's score.
	{2019, "NODE_ABORTED", SubCategoryNone, false, "validators' verdict on a Sui write; resubmitting is the client's call"},
	{2020, "NODE_UNRECOGNIZED_ERROR", SubCategoryNodeCapability, true, "GraphQL: an error no row reads; when unsure, retry without blame (MAG-5121)"},
	{2021, "NODE_URL_REFUSED", SubCategoryNone, true, "GraphQL: 404/405/redirect on the one url; the config is wrong (MAG-5121)"},
	{2022, "NODE_UNLISTED_SERVER_ERROR", SubCategoryNone, true, "REST: a 5xx no status row names; a provider fault (MAG-5490)"},
	{2023, "NODE_SUBSCRIPTION_LIMIT", SubCategoryNodeCapability, true, "CometBFT subscribe: the connection's cap, or already subscribed; the node's truthful limit"},
	{2024, "NODE_SUBSCRIPTION_CAPACITY", SubCategoryNodeCapability, true, "CometBFT subscribe: the node serves as many subscribing clients as it allows; held off for subscriptions only"},
	{2026, "NODE_REFUSED_REQUEST", SubCategoryNodeCapability, true, "JSON-RPC: a node's -32600 or bare 413 to a well-formed request; cannot serve here, never blamed (MAG-5248)"},
	{2027, "NODE_PARSE_ERROR", SubCategoryNodeCapability, true, "JSON-RPC: a node's -32700 to valid JSON; parsers differ, so another may read it: cannot serve here, never blamed (MAG-5248)"},
	{2028, "NODE_MALFORMED_REPLY", SubCategoryNone, true, "JSON-RPC: a 2xx with no JSON-RPC reply, or a batch reply that does not match the batch; no answer came (MAG-5248)"},
	// Tron's "id must be legal block hash.": an id no block has, or a node behind the others. It had
	// NODE_UNRECOGNIZED_ERROR's flags before it had its own verdict, and keeps them (MAG-5250).
	{3380, "CHAIN_TRON_BLOCK_HASH_NOT_HELD", SubCategoryNodeCapability, true, "Tron: no block with this id here, or behind; another provider is asked without blame"},
	{3001, "CHAIN_NONCE_TOO_LOW", SubCategoryNone, false, ""},
	{3002, "CHAIN_NONCE_TOO_HIGH", SubCategoryNone, false, ""},
	{3003, "CHAIN_INSUFFICIENT_FUNDS", SubCategoryNone, false, ""},
	{3004, "CHAIN_GAS_TOO_LOW", SubCategoryNone, false, ""},
	{3207, "CHAIN_LOG_RESPONSE_TOO_LARGE", SubCategoryNone, false, "describes the query, not the node"},
	{3208, "CHAIN_RESPONSE_TOO_LARGE", SubCategoryNone, false, "every node of the chain refuses the answer's size alike (CometBFT's chunked genesis)"},
	{3005, "CHAIN_GAS_LIMIT_EXCEEDED", SubCategoryNone, false, ""},
	{3006, "CHAIN_TX_UNDERPRICED", SubCategoryNone, false, ""},
	{3007, "CHAIN_TX_ALREADY_KNOWN", SubCategoryNone, false, ""},
	{3008, "CHAIN_TX_REPLACEMENT_UNDERPRICED", SubCategoryNone, false, ""},
	{3009, "CHAIN_MEMPOOL_FULL", SubCategoryNone, false, ""},
	{3010, "CHAIN_TX_TOO_LARGE", SubCategoryNone, false, ""},
	{3011, "CHAIN_MAX_FEE_BELOW_BASE", SubCategoryNone, false, ""},
	{3012, "CHAIN_INVALID_SEQUENCE", SubCategoryNone, false, ""},
	{3013, "CHAIN_INSUFFICIENT_FEE", SubCategoryNone, false, ""},
	{3014, "CHAIN_TX_REJECTED", SubCategoryNone, false, ""},
	{3015, "CHAIN_DOUBLE_SPEND", SubCategoryNone, false, ""},
	{3016, "CHAIN_INVALID_SIGNATURE", SubCategoryNone, false, ""},
	{3101, "CHAIN_EXECUTION_REVERTED", SubCategoryNone, false, ""},
	{3102, "CHAIN_OUT_OF_GAS", SubCategoryNone, false, ""},
	{3103, "CHAIN_STACK_OVERFLOW", SubCategoryNone, false, ""},
	{3104, "CHAIN_INVALID_OPCODE", SubCategoryNone, false, ""},
	{3105, "CHAIN_WRITE_PROTECTION", SubCategoryNone, false, ""},
	{3106, "CHAIN_CONTRACT_SIZE_EXCEEDED", SubCategoryNone, false, ""},
	{3107, "CHAIN_ACCOUNT_NOT_FOUND", SubCategoryNone, false, "non-retryable: the account exists nowhere"},
	{3108, "CHAIN_ZKEVM_OUT_OF_COUNTERS", SubCategoryNone, false, ""},
	{3304, "CHAIN_SOLANA_BLOCKHASH_NOT_FOUND", SubCategoryNone, false, ""},
	{3305, "CHAIN_SOLANA_SIMULATION_FAILED", SubCategoryNone, false, ""},
	{3306, "CHAIN_SOLANA_SIGNATURE_VERIFY_FAILED", SubCategoryNone, false, ""},
	{3307, "CHAIN_SOLANA_EXCLUDED_FROM_INDEX", SubCategoryDataScope, true, "Solana -32010: this node leaves the key out of its indexes; one that indexes it answers (MAG-6298)"},
	{3308, "CHAIN_SOLANA_SIGNATURE_LENGTH_MISMATCH", SubCategoryNone, false, ""},
	{3310, "CHAIN_SOLANA_TX_VERSION_UNSUPPORTED", SubCategoryNone, false, ""},
	{3320, "CHAIN_STARKNET_FAILED_TO_RECEIVE_TX", SubCategoryNone, false, ""},
	{3321, "CHAIN_STARKNET_CLASS_NOT_FOUND", SubCategoryNone, false, ""},
	{3322, "CHAIN_STARKNET_COMPILATION_FAILED", SubCategoryNone, false, ""},
	{3323, "CHAIN_STARKNET_CLASS_ALREADY_DECLARED", SubCategoryNone, false, ""},
	{3324, "CHAIN_STARKNET_CONTRACT_ERROR", SubCategoryNone, false, ""},
	{3325, "CHAIN_STARKNET_TX_EXEC_ERROR", SubCategoryNone, false, ""},
	{3326, "CHAIN_STARKNET_INVALID_NONCE", SubCategoryNone, false, ""},
	{3327, "CHAIN_STARKNET_INSUFFICIENT_FEE", SubCategoryNone, false, ""},
	{3328, "CHAIN_STARKNET_INSUFFICIENT_BALANCE", SubCategoryNone, false, ""},
	{3329, "CHAIN_STARKNET_VALIDATION_FAILURE", SubCategoryNone, false, ""},
	{3330, "CHAIN_STARKNET_CONTRACT_NOT_FOUND", SubCategoryNone, false, ""},
	{3333, "CHAIN_STARKNET_DUPLICATE_TX", SubCategoryNone, false, ""},
	{3334, "CHAIN_STARKNET_TX_VERSION_UNSUPPORTED", SubCategoryNone, false, ""},
	{3341, "CHAIN_BITCOIN_VERIFY_ERROR", SubCategoryNone, false, ""},
	{3342, "CHAIN_BITCOIN_VERIFY_REJECTED", SubCategoryNone, false, ""},
	{3343, "CHAIN_BITCOIN_ALREADY_IN_CHAIN", SubCategoryNone, false, ""},
	{3344, "CHAIN_BITCOIN_WALLET_INSUFFICIENT_FUNDS", SubCategoryNone, false, ""},
	{3347, "CHAIN_BITCOIN_DESERIALIZATION_ERROR", SubCategoryNone, false, "bitcoind -22: every node decodes the same bytes the same way (MAG-5674)"},
	{3362, "CHAIN_NEAR_INVALID_SHARD_ID", SubCategoryNone, false, ""},
}

func TestFaultAxis_RegistryContract(t *testing.T) {
	for _, tc := range faultAxisTable {
		t.Run(tc.name, func(t *testing.T) {
			le := getRouterError(tc.code)
			require.NotEqual(t, RouterErrorUnknown, le, "code %d is not registered", tc.code)
			require.Equal(t, tc.name, le.Name, "code %d changed name — this is an operator contract", tc.code)
			require.Equal(t, tc.sub, le.SubCategory,
				"%s fault axis moved. If deliberate, update this table and say why in the commit. %s", tc.name, tc.why)
			require.Equal(t, tc.retryable, le.Retryable,
				"%s retryability moved. The fault-axis work must NOT change routing — if this fails, "+
					"a subcategory change leaked into the retry decision", tc.name)
		})
	}
}

// The capability label must not stop the retry. That is the entire reason it exists rather than
// reusing SubCategoryUnsupportedMethod, which ShouldRetryErrorWithContext hard-stops on regardless
// of the Retryable flag — and stopping the retry would break the full-node-primary /
// archive-backup routing that 2002 is the trigger for.
func TestFaultAxis_CapabilityStillRetries(t *testing.T) {
	le := getRouterError(RouterErrorNodeMethodNotSupported.Code)
	require.True(t, le.Retryable, "2002 must stay retryable")
	require.True(t, le.SubCategory.IsNodeCapability(), "and must carry the capability label")
	require.False(t, le.SubCategory.IsUnsupportedMethod(),
		"but must NOT carry the unsupported-method label, which would hard-stop the retry")
}

// The four fault-axis predicates must stay mutually exclusive. Each answers "not the endpoint's
// fault" for a different reason, and callers branch on them individually — an error matching two
// would take whichever arm is written first, which is not a decision anyone made.
func TestFaultAxis_LabelsAreMutuallyExclusive(t *testing.T) {
	for _, sub := range []ErrorSubCategory{
		SubCategoryNone, SubCategoryUnsupportedMethod, SubCategoryRateLimit,
		SubCategoryDataScope, SubCategoryNodeCapability,
	} {
		matches := 0
		for _, hit := range []bool{
			sub.IsUnsupportedMethod(), sub.IsRateLimit(), sub.IsDataScope(), sub.IsNodeCapability(),
		} {
			if hit {
				matches++
			}
		}
		require.LessOrEqual(t, matches, 1, "%s matches %d fault-axis predicates", sub, matches)
	}
}

// Every registered node-level code (2xxx/3xxx) must appear in the contract table above.
//
// Without this, adding a code is a silent fault-axis decision: an unlabelled retryable external
// error lands in classifyEndpointHealth's blame arm, so a new "the node does not have that"
// variant would start demoting healthy endpoints with nobody having chosen it.
func TestFaultAxis_EveryRegisteredCodeIsAccountedFor(t *testing.T) {
	covered := map[uint32]struct{}{}
	for _, tc := range faultAxisTable {
		covered[tc.code] = struct{}{}
	}

	var missing []int
	for code, le := range errorRegistry {
		if code < 2000 || code >= 4000 {
			continue // node/chain layers only; transport and user layers are a different question
		}
		if _, ok := covered[code]; !ok {
			missing = append(missing, int(code))
			t.Logf("uncovered: %d %s (retryable=%v sub=%s)", code, le.Name, le.Retryable, le.SubCategory)
		}
	}
	sort.Ints(missing)
	require.Empty(t, missing,
		"these codes have no fault-axis decision recorded in TestFaultAxis_RegistryContract. "+
			"Add each one with a deliberate label — the default is 'the endpoint's fault', which is "+
			"rarely what a new not-found or capability variant should mean: %v", missing)
}
