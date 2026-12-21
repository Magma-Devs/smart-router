package common

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ---------------------------------------------------------------------------
// Registry integrity tests
// ---------------------------------------------------------------------------

func TestRegistry_NoDuplicateCodes(t *testing.T) {
	// registerError panics on duplicate codes at init time,
	// but let's also verify the registry is consistent.
	seen := make(map[uint32]string)
	for code, le := range errorRegistry {
		if existing, ok := seen[code]; ok {
			t.Errorf("duplicate code %d: %s and %s", code, existing, le.Name)
		}
		seen[code] = le.Name
		assert.Equal(t, code, le.Code, "registry key %d doesn't match error code %d (%s)", code, le.Code, le.Name)
	}
}

func TestRegistry_NoDuplicateNames(t *testing.T) {
	seen := make(map[string]uint32)
	for _, le := range errorRegistry {
		if existingCode, ok := seen[le.Name]; ok {
			t.Errorf("duplicate name %s: codes %d and %d", le.Name, existingCode, le.Code)
		}
		seen[le.Name] = le.Code
	}
}

func TestRegistry_CodeRanges(t *testing.T) {
	for _, le := range errorRegistry {
		if le.Code == 0 {
			continue // UNKNOWN_ERROR
		}
		switch {
		case le.Code >= 1000 && le.Code < 2000:
			assert.Equal(t, CategoryInternal, le.Category,
				"code %d (%s) is in protocol range but not CategoryInternal", le.Code, le.Name)
		case le.Code >= 2000 && le.Code < 5000:
			assert.Equal(t, CategoryExternal, le.Category,
				"code %d (%s) is in external range but not CategoryExternal", le.Code, le.Name)
		default:
			t.Errorf("code %d (%s) is outside valid ranges (1000-4999)", le.Code, le.Name)
		}
	}
}

func TestRegistry_AllErrorCodesRegistered(t *testing.T) {
	// Spot-check that key error codes are in the registry
	// Verify UNKNOWN_ERROR is registered at code 0
	assert.Equal(t, RouterErrorUnknown, getRouterError(0))
	assert.Equal(t, "UNKNOWN_ERROR", getRouterError(0).Name)

	codes := []uint32{
		1001, // CONNECTION_TIMEOUT
		1002, // CONNECTION_REFUSED
		2001, // METHOD_NOT_FOUND
		2005, // RATE_LIMITED
		3001, // NONCE_TOO_LOW
		3101, // EXECUTION_REVERTED
		4001, // PARSE_ERROR
	}
	for _, code := range codes {
		le := getRouterError(code)
		assert.NotEqual(t, RouterErrorUnknown, le, "code %d should be registered", code)
		assert.Equal(t, code, le.Code)
	}
}

func TestRegisterError_RejectsReservedCodeZero(t *testing.T) {
	assert.PanicsWithValue(t,
		"error code 0 is reserved for RouterErrorUnknown; MY_NEW_ERROR must use a non-zero code",
		func() {
			registerError(&RouterError{Code: 0, Name: "MY_NEW_ERROR"})
		},
	)
}

func TestRegisterError_DuplicateCodeMentionsExistingName(t *testing.T) {
	// RouterErrorConnectionTimeout has code 1001 — re-registering under the same
	// code but a different name must panic with a message that names the existing
	// owner so the offender can find the collision fast.
	defer func() {
		r := recover()
		if r == nil {
			t.Fatalf("expected panic on duplicate code")
		}
		msg, ok := r.(string)
		if !ok {
			t.Fatalf("expected string panic, got %T: %v", r, r)
		}
		assert.Contains(t, msg, "duplicate error code: 1001")
		assert.Contains(t, msg, "PROTOCOL_CONNECTION_TIMEOUT") // existing owner
		assert.Contains(t, msg, "COLLIDING_NAME")              // new entrant
	}()
	registerError(&RouterError{Code: 1001, Name: "COLLIDING_NAME"})
}

func TestRegisterError_DuplicateNameMentionsExistingCode(t *testing.T) {
	defer func() {
		r := recover()
		if r == nil {
			t.Fatalf("expected panic on duplicate name")
		}
		msg, ok := r.(string)
		if !ok {
			t.Fatalf("expected string panic, got %T: %v", r, r)
		}
		assert.Contains(t, msg, "duplicate error name: PROTOCOL_CONNECTION_TIMEOUT")
		assert.Contains(t, msg, "existing code 1001")
	}()
	registerError(&RouterError{Code: 99999, Name: "PROTOCOL_CONNECTION_TIMEOUT"})
}

// ---------------------------------------------------------------------------
// Lookup helper tests
// ---------------------------------------------------------------------------

func TestErrorRegistry_GetRouterErrorByCode(t *testing.T) {
	le := getRouterError(1001)
	assert.Equal(t, "PROTOCOL_CONNECTION_TIMEOUT", le.Name)

	le = getRouterError(99999)
	assert.Equal(t, RouterErrorUnknown, le)
}

func TestErrorRegistry_GetRouterErrorByName(t *testing.T) {
	le := getRouterErrorByName("PROTOCOL_CONNECTION_TIMEOUT")
	assert.Equal(t, uint32(1001), le.Code)

	le = getRouterErrorByName("NONEXISTENT")
	assert.Equal(t, RouterErrorUnknown, le)
}

func TestErrorRegistry_IsRetryableStates(t *testing.T) {
	assert.True(t, isRetryable(1001))  // CONNECTION_TIMEOUT
	assert.True(t, isRetryable(1004))  // TLS_MISMATCH: one endpoint's misconfiguration; another endpoint has every chance (MAG-4242)
	assert.False(t, isRetryable(3001)) // NONCE_TOO_LOW
	assert.True(t, isRetryable(0))     // UNKNOWN — retryable by default
}

func TestErrorRegistry_IsInternalExternalFlags(t *testing.T) {
	assert.True(t, IsInternal(1001))  // PROTOCOL_CONNECTION_TIMEOUT
	assert.False(t, IsExternal(1001)) // not external

	assert.True(t, IsExternal(2001))  // NODE_METHOD_NOT_FOUND
	assert.False(t, IsInternal(2001)) // not internal

	assert.True(t, IsExternal(3001)) // CHAIN_NONCE_TOO_LOW
	assert.True(t, IsExternal(4001)) // USER_PARSE_ERROR
	assert.True(t, IsExternal(0))    // UNKNOWN — external
}

// ---------------------------------------------------------------------------
// RouterError as error interface + errors.Is tests
// ---------------------------------------------------------------------------

func TestRouterError_String(t *testing.T) {
	assert.Equal(t, "[3001] CHAIN_NONCE_TOO_LOW", RouterErrorChainNonceTooLow.String())
}

func TestRouterError_ABCICode(t *testing.T) {
	assert.Equal(t, uint32(3001), RouterErrorChainNonceTooLow.ABCICode())
	assert.Equal(t, uint32(1001), RouterErrorConnectionTimeout.ABCICode())
	assert.Equal(t, uint32(0), RouterErrorUnknown.ABCICode())
}

func TestRouterError_IsNonMatch(t *testing.T) {
	// Is returns false for non-RouterError targets
	assert.False(t, RouterErrorChainNonceTooLow.Is(errors.New("not a RouterError")))
}

func TestRouterWrappedError_EmptyContext(t *testing.T) {
	wrapped := NewRouterError(RouterErrorChainNonceTooLow, "")
	assert.Contains(t, wrapped.Error(), "CHAIN_NONCE_TOO_LOW")
}

func TestRouterWrappedError_IsNonMatch(t *testing.T) {
	wrapped := NewRouterError(RouterErrorChainNonceTooLow, "context")
	// Is returns false for non-RouterError targets
	assert.False(t, errors.Is(wrapped, errors.New("not a RouterError")))
}

func TestRouterWrappedError_Unwrap(t *testing.T) {
	wrapped := NewRouterError(RouterErrorChainNonceTooLow, "context")
	unwrapped := errors.Unwrap(wrapped)
	require.NotNil(t, unwrapped)
	assert.Equal(t, RouterErrorChainNonceTooLow, unwrapped)
}

func TestRouterError_ErrorInterface(t *testing.T) {
	var err error = RouterErrorChainNonceTooLow
	assert.Contains(t, err.Error(), "CHAIN_NONCE_TOO_LOW")
}

func TestRouterError_ErrorsIs(t *testing.T) {
	// Direct match
	assert.True(t, errors.Is(RouterErrorChainNonceTooLow, RouterErrorChainNonceTooLow))
	assert.False(t, errors.Is(RouterErrorChainNonceTooLow, RouterErrorConnectionTimeout))

	// Wrapped with NewRouterError
	wrapped := NewRouterError(RouterErrorChainNonceTooLow, "tx failed")
	assert.True(t, errors.Is(wrapped, RouterErrorChainNonceTooLow))
	assert.False(t, errors.Is(wrapped, RouterErrorConnectionTimeout))
	assert.Contains(t, wrapped.Error(), "tx failed")

	// Wrapped with fmt.Errorf %w
	doubleWrapped := fmt.Errorf("relay error: %w", wrapped)
	assert.True(t, errors.Is(doubleWrapped, RouterErrorChainNonceTooLow))
}

// ---------------------------------------------------------------------------
// ErrorCategory / ErrorSubCategory tests
// ---------------------------------------------------------------------------

func TestErrorCategory_String(t *testing.T) {
	assert.Equal(t, "internal", CategoryInternal.String())
	assert.Equal(t, "external", CategoryExternal.String())
	assert.Equal(t, "unknown", ErrorCategory(99).String())
}

func TestErrorSubCategory_String(t *testing.T) {
	assert.Equal(t, "none", SubCategoryNone.String())
	assert.Equal(t, "unsupported_method", SubCategoryUnsupportedMethod.String())
}

func TestErrorSubCategory_NodeRefusalTagging(t *testing.T) {
	// MAG-2771: a node's own "I do not serve that" is node-capability, retried on another provider,
	// never the router-terminal unsupported-method subcategory.
	nodeRefusalCodes := []uint32{2001, 2002, 2008, 2009, 2010, 2016, 2018}
	for _, code := range nodeRefusalCodes {
		le := getRouterError(code)
		require.NotEqual(t, RouterErrorUnknown, le, "code %d not registered", code)
		assert.True(t, le.SubCategory.IsNodeCapability(),
			"code %d (%s) should be SubCategoryNodeCapability", code, le.Name)
		assert.True(t, le.Retryable, "code %d (%s) should be retryable on another provider", code, le.Name)
		assert.False(t, le.SubCategory.IsUnsupportedMethod(),
			"code %d (%s) should NOT be SubCategoryUnsupportedMethod", code, le.Name)
	}

	// Non-unsupported codes should not be
	normalCodes := []uint32{1001, 2003, 2005, 3001, 4001}
	for _, code := range normalCodes {
		le := getRouterError(code)
		assert.False(t, le.SubCategory.IsUnsupportedMethod(),
			"code %d (%s) should NOT be SubCategoryUnsupportedMethod", code, le.Name)
	}
}

// TestLayerDErrors_NoSpecialSubCategory ensures Layer D codes (4000-4999) do NOT
// carry SubCategoryUnsupportedMethod — they are user-input errors that charge
// normal CU (the provider does real work on every call because the response is
// not cached).
func TestLayerDErrors_NoSpecialSubCategory(t *testing.T) {
	layerDFound := 0
	for code, le := range errorRegistry {
		if code >= 4000 && code < 5000 {
			layerDFound++
			assert.Equal(t, SubCategoryNone, le.SubCategory,
				"Layer D code %d (%s) must NOT carry a special SubCategory — user errors charge normal CU", code, le.Name)
			assert.False(t, le.Retryable,
				"Layer D code %d (%s) must be non-retryable", code, le.Name)
		}
	}
	require.Positive(t, layerDFound, "Layer D range should contain at least one registered error")
}

// TestErrorSubCategory_RateLimitTagging enforces that every rate-limit code carries the
// unified subcategory, and that IsRateLimited() is driven by it.
func TestErrorSubCategory_RateLimitTagging(t *testing.T) {
	rateLimitCodes := []*RouterError{
		RouterErrorRateLimited,       // 1020 protocol
		RouterErrorNodeRateLimited,   // 2005 node
		RouterErrorNodeLimitExceeded, // 2011 node limit (eth_getLogs range, etc.)
	}
	for _, le := range rateLimitCodes {
		assert.True(t, le.SubCategory.IsRateLimit(),
			"%s (%d) must be SubCategoryRateLimit", le.Name, le.Code)
		assert.True(t, le.IsRateLimited(),
			"%s (%d) must report IsRateLimited()", le.Name, le.Code)
	}

	// Exclusion spot-checks
	exclusions := []*RouterError{
		RouterErrorConnectionTimeout, // internal transport
		RouterErrorNodeInternalError, // retryable but not rate-limit
		RouterErrorUserParseError,    // user-input, not rate-limit
	}
	for _, le := range exclusions {
		assert.False(t, le.SubCategory.IsRateLimit(),
			"%s (%d) must NOT be SubCategoryRateLimit", le.Name, le.Code)
		assert.False(t, le.IsRateLimited())
	}
}

// TestClassifyError_UserInputMatchers asserts Layer D (user input) matchers classify
// representative messages: invalid block format, invalid address, and
// invalid hex encoding. The -32700/-32600/-32602/413 code paths are covered
// separately by TestClassifyError_GenericJsonRPCMappings.
func TestClassifyError_UserInputMatchers(t *testing.T) {
	tests := []struct {
		name     string
		message  string
		expected *RouterError
	}{
		// USER_INVALID_BLOCK_FORMAT
		{"geth hex without 0x", "hex string without 0x prefix", RouterErrorUserInvalidBlockFormat},
		{"invalid block number", "invalid block number: expected hex", RouterErrorUserInvalidBlockFormat},
		{"invalid block hash", "invalid block hash: wrong length", RouterErrorUserInvalidBlockFormat},
		// USER_INVALID_ADDRESS
		{"bad checksum", "bad address checksum: 0xDEADbeef", RouterErrorUserInvalidAddress},
		{"bare invalid address", "invalid address: too short", RouterErrorUserInvalidAddress},
		// USER_INVALID_HEX
		{"geth odd length", "hex string has odd length", RouterErrorUserInvalidHex},
		{"bare invalid hex", "invalid hex encoding in parameter", RouterErrorUserInvalidHex},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, 0, tt.message)
			assert.Equal(t, tt.expected, result, "message %q", tt.message)
		})
	}
}

// TestClassifyError_ChainExecutionMatchers asserts execution-range matchers (codes
// 3100-3199) classify representative messages: contract size, account not
// found, zkEVM out of counters, and Bitcoin wallet-insufficient-funds.
func TestClassifyError_ChainExecutionMatchers(t *testing.T) {
	t.Run("contract size exceeded (EVM Tier-1)", func(t *testing.T) {
		result := ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, 0, "max code size exceeded")
		assert.Equal(t, RouterErrorChainContractSizeExceeded, result)
	})

	t.Run("account not found (Cosmos Tier-2)", func(t *testing.T) {
		result := ClassifyError(nil, ChainFamilyCosmosSDK, TransportJsonRPC, 0, "account not found: cosmos1abc")
		assert.Equal(t, RouterErrorChainAccountNotFound, result)
	})

	t.Run("account not found does NOT match on EVM (Cosmos-scoped)", func(t *testing.T) {
		// Cosmos Tier-2 scoping must not leak into EVM, where "account not
		// found" would collide with unfunded-address contract calls.
		result := ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, 0, "account not found")
		assert.Equal(t, RouterErrorUnknown, result)
	})

	t.Run("zkevm out of counters (generic Tier-1, EVM-routed)", func(t *testing.T) {
		result := ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, 0, "batch: out of counters: arithmetic")
		assert.Equal(t, RouterErrorChainZkEVMOutOfCounters, result)
	})

	t.Run("bitcoin wallet insufficient funds by code", func(t *testing.T) {
		// Code 3344 is the stable identity; the Name disambiguates from EVM
		// CHAIN_INSUFFICIENT_FUNDS (3003) which is a tx submission failure.
		result := ClassifyError(nil, ChainFamilyBitcoin, TransportJsonRPC, -6, "")
		assert.Equal(t, RouterErrorChainBitcoinWalletInsufficientFunds, result)
		assert.Equal(t, uint32(3344), result.Code)
		assert.Equal(t, "CHAIN_BITCOIN_WALLET_INSUFFICIENT_FUNDS", result.Name)
	})
}

// TestClassifyError_NodeSyncingMatcher asserts NODE_SYNCING is produced by the Tier-1
// JSON-RPC matchers for chains that surface a generic string message.
func TestClassifyError_NodeSyncingMatcher(t *testing.T) {
	cases := []string{
		"error: node is syncing, try again later",
		"node is still syncing",
		"rejected: catching up to the chain head",
	}
	for _, msg := range cases {
		t.Run(msg, func(t *testing.T) {
			result := ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, 0, msg)
			assert.Equal(t, RouterErrorNodeSyncing, result)
		})
	}
}

// TestClassifyError_UnexpectedEndOfJSONInputIsConnectionReset locks in that the truncated-
// response symptom is classified as a transport-layer connection failure,
// not a node-level internal error.
func TestClassifyError_UnexpectedEndOfJSONInputIsConnectionReset(t *testing.T) {
	result := ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, 0, "unexpected end of JSON input")
	assert.Equal(t, RouterErrorConnectionReset, result)
}

// TestClassifyError_ChainMatchers asserts Layer C (chain) matchers classify
// representative messages across Tier-1 tx/state matchers and Tier-2 Cosmos,
// Bitcoin, and Solana families.
func TestClassifyError_ChainMatchers(t *testing.T) {
	// Generic Tier-1 matchers (EVM family)
	evmCases := []struct {
		name     string
		message  string
		expected *RouterError
	}{
		{"geth oversized data", "oversized data", RouterErrorChainTxTooLarge},
		{"erigon tx size exceeds", "transaction size exceeds 128 kB", RouterErrorChainTxTooLarge},
		{"tx too large", "tx too large", RouterErrorChainTxTooLarge},
		{"invalid signature bare", "invalid signature: recovery failed", RouterErrorChainInvalidSignature},
		{"signature verification failed", "signature verification failed", RouterErrorChainInvalidSignature},
		// Layer C state
		{"transaction not found", "transaction not found: 0xabcd", RouterErrorChainTxNotFound},
		{"receipt not found", "receipt not found for hash 0xabcd", RouterErrorChainReceiptNotFound},
	}
	for _, tt := range evmCases {
		t.Run("EVM/"+tt.name, func(t *testing.T) {
			result := ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, 0, tt.message)
			assert.Equal(t, tt.expected, result, "message %q", tt.message)
		})
	}

	// Cosmos Tier-2
	cosmosCases := []struct {
		name     string
		message  string
		expected *RouterError
	}{
		{"account sequence mismatch", "account sequence mismatch, expected 7, got 5", RouterErrorChainInvalidSequence},
		{"insufficient fees (plural)", "insufficient fees; got: 100uatom required: 200uatom", RouterErrorChainInsufficientFee},
		{"insufficient fee (singular)", "insufficient fee for tx", RouterErrorChainInsufficientFee},
	}
	for _, tt := range cosmosCases {
		t.Run("Cosmos/"+tt.name, func(t *testing.T) {
			result := ClassifyError(nil, ChainFamilyCosmosSDK, TransportJsonRPC, 0, tt.message)
			assert.Equal(t, tt.expected, result, "message %q", tt.message)
		})
	}

	// Bitcoin Tier-2 — double-spend variants
	btcCases := []struct {
		name     string
		message  string
		expected *RouterError
	}{
		{"already spent", "utxo already spent", RouterErrorChainDoubleSpend},
		{"double spend", "double spend detected", RouterErrorChainDoubleSpend},
		{"txn-mempool-conflict", "txn-mempool-conflict: input already spent in mempool", RouterErrorChainDoubleSpend},
	}
	for _, tt := range btcCases {
		t.Run("Bitcoin/"+tt.name, func(t *testing.T) {
			result := ClassifyError(nil, ChainFamilyBitcoin, TransportJsonRPC, 0, tt.message)
			assert.Equal(t, tt.expected, result, "message %q", tt.message)
		})
	}

	// Solana Tier-2 — blockhash expiry
	t.Run("Solana/blockhash not found", func(t *testing.T) {
		result := ClassifyError(nil, ChainFamilySolana, TransportJsonRPC, 0, "Blockhash not found")
		assert.Equal(t, RouterErrorChainSolanaBlockhashNotFound, result)
	})

	// Cross-family precedence: Solana's own "invalid signature" code (3306) must
	// still win for the Solana family even though generic Tier-1 now has an
	// "invalid signature" matcher.
	t.Run("Solana signature code wins over generic message", func(t *testing.T) {
		result := ClassifyError(nil, ChainFamilySolana, TransportJsonRPC, -32003, "signature verification failed")
		assert.Equal(t, RouterErrorChainSolanaSignatureVerifyFailed, result,
			"Tier-2 Solana mapping must win over Tier-1 generic 'invalid signature'")
	})
}

// TestClassifyError_LayerDCodesHaveMatchers enforces the invariant that every registered
// Layer D code is produced by at least one matcher. The probe map is the
// contract for adding new Layer D errors: add a probe or delete the code.
func TestClassifyError_LayerDCodesHaveMatchers(t *testing.T) {
	// Known mapping: Layer D code → a representative (transport, code,
	// message) that should classify to it. Extending this list is the
	// "contract" for adding a new Layer D error.
	probes := map[uint32]struct {
		family    ChainFamily
		transport TransportType
		code      int
		msg       string
	}{
		// A node's -32700 and -32600 are not the caller's (MAG-5248 item 4): USER_PARSE_ERROR is
		// java-tron's servlet parse error, and USER_INVALID_REQUEST a REST 400.
		4001: {ChainFamilyTron, TransportREST, 0, "class org.tron.json.JSONException : bad json"}, // USER_PARSE_ERROR
		4002: {ChainFamilyEVM, TransportREST, 400, ""},                                            // USER_INVALID_REQUEST
		4003: {ChainFamilyEVM, TransportJsonRPC, -32602, ""},                                      // USER_INVALID_PARAMS
		4004: {ChainFamilyEVM, TransportJsonRPC, 0, "hex string without 0x prefix"},               // USER_INVALID_BLOCK_FORMAT
		4005: {ChainFamilyEVM, TransportJsonRPC, 0, "bad address checksum"},                       // USER_INVALID_ADDRESS
		// 4006 is only wired on REST transport (HTTP 413 status code),
		// so probe with REST rather than JSON-RPC.
		4006: {ChainFamilyEVM, TransportREST, 413, ""},                           // USER_REQUEST_TOO_LARGE
		4007: {ChainFamilyEVM, TransportJsonRPC, 0, "hex string has odd length"}, // USER_INVALID_HEX
	}

	for code, le := range errorRegistry {
		if code < 4000 || code >= 5000 {
			continue
		}
		probe, ok := probes[code]
		require.True(t, ok,
			"Layer D code %d (%s) has no probe in TestClassifyError_LayerDCodesHaveMatchers — "+
				"either wire a matcher and add a probe, or delete the code",
			code, le.Name)
		result := ClassifyError(nil, probe.family, probe.transport, probe.code, probe.msg)
		assert.Equal(t, le, result,
			"Layer D code %d (%s) probe (%v, %d, %q) must classify to itself",
			code, le.Name, probe.transport, probe.code, probe.msg)
	}
}

// TestLayerDErrors_AreNonRetryable verifies that Layer D user-input errors
// are classified as non-retryable but do NOT carry SubCategoryUnsupportedMethod
// (which would zero out CU — providers should be paid for processing invalid input).
func TestLayerDErrors_AreNonRetryable(t *testing.T) {
	// A node's JSON-RPC parse error is not the caller's (MAG-5248 item 4): parsers differ, so the node
	// cannot serve the request here (C3), retried elsewhere and not blamed.
	le := ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, -32700, "parse error")
	assert.Equal(t, RouterErrorNodeParseError, le)
	assert.True(t, le.Retryable)
	assert.False(t, le.EndpointAtFault())

	// JSON-RPC invalid params → USER_INVALID_PARAMS → non-retryable
	le = ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, -32602, "invalid params")
	assert.Equal(t, RouterErrorUserInvalidParams, le)
	assert.False(t, le.Retryable)
	assert.False(t, le.SubCategory.IsUnsupportedMethod())
}

// TestClassifyNodeErrorForRetry_DerivesAllFlagsFromSingleLookup verifies the
// single-pass helper the consumer hot path uses. Each row asserts all three
// flags at once because the consumer relies on their mutual consistency —
// IsUnsupportedMethod must always imply IsNonRetryable, and unknown messages
// must fail open (all flags false → retryable).
func TestClassifyNodeErrorForRetry_DerivesAllFlagsFromSingleLookup(t *testing.T) {
	cases := []struct {
		name             string
		family           ChainFamily
		transport        TransportType
		errorCode        int
		message          string
		wantNonRetryable bool
		wantUnsupported  bool
	}{
		{
			name:             "EVM execution reverted → terminal, not unsupported",
			family:           ChainFamilyEVM,
			transport:        TransportJsonRPC,
			errorCode:        3,
			message:          "execution reverted",
			wantNonRetryable: true,
		},
		{
			// MAG-2771: a claim about this node, so another provider is asked.
			name:             "EVM method not found → retryable node capability, not unsupported",
			family:           ChainFamilyEVM,
			transport:        TransportJsonRPC,
			errorCode:        -32601,
			message:          "method not found",
			wantNonRetryable: false,
			wantUnsupported:  false,
		},
		{
			// A node's parse error is the node's failure, not the caller's (MAG-5248 item 4).
			name:             "JSON-RPC body code -32700 parse error → retryable, not unsupported",
			family:           ChainFamilyEVM,
			transport:        TransportJsonRPC,
			errorCode:        -32700,
			message:          "parse error",
			wantNonRetryable: false,
		},
		{
			name:             "generic transient → retryable (all flags false)",
			family:           ChainFamilyEVM,
			transport:        TransportJsonRPC,
			errorCode:        502,
			message:          "bad gateway",
			wantNonRetryable: false,
		},
		{
			name:             "unknown classification fails open",
			family:           ChainFamilyUnknown,
			transport:        TransportJsonRPC,
			errorCode:        0,
			message:          "totally unfamiliar garbage",
			wantNonRetryable: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyNodeErrorForRetry(tc.family, tc.transport, tc.errorCode, tc.message)
			assert.Equal(t, tc.wantNonRetryable, got.IsNonRetryable, "IsNonRetryable")
			assert.Equal(t, tc.wantUnsupported, got.IsUnsupportedMethod, "IsUnsupportedMethod")
			if got.IsUnsupportedMethod {
				assert.True(t, got.IsNonRetryable, "IsUnsupportedMethod implies IsNonRetryable")
			}
		})
	}
}

// TestApiInterfaceToTransport maps the spec API interface strings to the
// TransportType consumed by the error registry. tendermintrpc and unknown
// inputs fall back to JSON-RPC — the consumer and smart router rely on this
// default to avoid threading a null transport through hot paths.
func TestApiInterfaceToTransport(t *testing.T) {
	cases := []struct {
		apiInterface string
		want         TransportType
	}{
		{apiInterface: "jsonrpc", want: TransportJsonRPC},
		{apiInterface: "tendermintrpc", want: TransportJsonRPC},
		{apiInterface: "rest", want: TransportREST},
		{apiInterface: "grpc", want: TransportGRPC},
		{apiInterface: "", want: TransportJsonRPC},
		{apiInterface: "anything-else", want: TransportJsonRPC},
	}
	for _, tc := range cases {
		t.Run(tc.apiInterface, func(t *testing.T) {
			assert.Equal(t, tc.want, ApiInterfaceToTransport(tc.apiInterface))
		})
	}
}

// TestIsNonRetryableNodeErrorWithContext_JSONRPCBodyCode documents that the
// JSON-RPC Tier-1 code matchers only fire when callers pass the body error
// code (e.g. -32700) rather than the HTTP status that wraps it. This is the
// invariant the consumer and smart-router JSON-RPC paths rely on when they
// call ExtractJSONRPCErrorCode before classification.
func TestIsNonRetryableNodeErrorWithContext_JSONRPCBodyCode(t *testing.T) {
	// Using HTTP 200 (the wrapper status for JSON-RPC node errors) the
	// registry never reaches the body-code matcher.
	assert.False(t, IsNonRetryableNodeErrorWithContext(ChainFamilyEVM, TransportJsonRPC, 200, ""))
	// Passing the body code unlocks the Tier-1 JSON-RPC matcher for USER_*. A node's -32700 is not
	// the caller's (MAG-5248 item 4): retryable.
	assert.False(t, IsNonRetryableNodeErrorWithContext(ChainFamilyEVM, TransportJsonRPC, -32700, ""))
	assert.True(t, IsNonRetryableNodeErrorWithContext(ChainFamilyEVM, TransportJsonRPC, -32602, ""))
}

// ---------------------------------------------------------------------------
// ChainFamily tests
// ---------------------------------------------------------------------------

func TestChainFamily_GetByChainID(t *testing.T) {
	// The child chains below take their family from their imports, which the router learns when it
	// loads the catalog.
	RegisterChainFamilies(specsImporting(map[string][]string{
		"ARBITRUM": {"ETH1"}, "SOLANAT": {"SOLANA"}, "BTCT": {"BTC"}, "NEART": {"NEAR"},
		"COSMOSSDK": {"IBC", "TENDERMINT"}, "COSMOSSDK50": {"COSMOSSDK"},
		"COSMOSHUB": {"COSMOSSDK50", "COSMOSWASM"}, "EVMOS": {"COSMOSSDK50", "ETHERMINT", "ETH1"},
	}))
	tests := []struct {
		chainID  string
		expected ChainFamily
		found    bool
	}{
		{"ETH1", ChainFamilyEVM, true},
		{"ARBITRUM", ChainFamilyEVM, true},
		{"SOLANA", ChainFamilySolana, true},
		{"BTC", ChainFamilyBitcoin, true},
		{"COSMOSHUB", ChainFamilyCosmosSDK, true},
		{"STRK", ChainFamilyStarknet, true},
		{"APT1", ChainFamilyAptos, true},
		{"NEAR", ChainFamilyNEAR, true},
		{"XRP", ChainFamilyXRP, true},
		{"XLM", ChainFamilyStellar, true},
		{"TON", ChainFamilyTON, true},
		{"CARDANO", ChainFamilyCardano, true},
		{"TRX", ChainFamilyTron, true},
		{"EVMOS", ChainFamilyCosmosSDK, true},
		// Testnets
		{"SOLANAT", ChainFamilySolana, true},
		{"BTCT", ChainFamilyBitcoin, true},
		{"NEART", ChainFamilyNEAR, true},
		// Unknown chain
		{"UNKNOWN_CHAIN", 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.chainID, func(t *testing.T) {
			family, ok := GetChainFamily(tt.chainID)
			assert.Equal(t, tt.found, ok)
			if ok {
				assert.Equal(t, tt.expected, family)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Matcher tests
// ---------------------------------------------------------------------------

func TestMatcher_CodeEquals(t *testing.T) {
	m := CodeEquals(-32601)
	assert.True(t, m.Matches(-32601, "anything"))
	assert.False(t, m.Matches(-32600, "anything"))
	assert.False(t, m.Matches(0, "anything"))
}

func TestMatcher_MessageContains(t *testing.T) {
	m := MessageContains("nonce too low")
	assert.True(t, m.Matches(0, "nonce too low"))
	assert.True(t, m.Matches(0, "Error: Nonce Too Low for account"))
	assert.True(t, m.Matches(0, "NONCE TOO LOW"))
	assert.False(t, m.Matches(0, "nonce is fine"))
}

func TestMatcher_MessageRegex(t *testing.T) {
	m := MessageRegex(`missing.*trie node`)
	assert.True(t, m.Matches(0, "missing trie node abc123"))
	assert.True(t, m.Matches(0, "missing intermediate trie node"))
	assert.False(t, m.Matches(0, "trie node missing"))
}

func TestMatcher_HTTPStatusContains(t *testing.T) {
	m := HTTPStatusContains(429)
	assert.True(t, m.Matches(0, "HTTP status 429: Too Many Requests"))
	assert.False(t, m.Matches(0, "HTTP status 200: OK"))

	// Boundary checks — false-positive defense
	m500 := HTTPStatusContains(500)
	assert.True(t, m500.Matches(0, "HTTP status 500: Internal Server Error"))
	assert.False(t, m500.Matches(0, "block 25001500"), "should not match 500 inside 25001500")
	assert.False(t, m500.Matches(0, "error code 5001"), "should not match 500 with trailing digit")
	assert.False(t, m500.Matches(0, "tx 1500 confirmed"), "should not match 500 with leading digit")
	assert.False(t, m500.Matches(0, "slot 15003 was skipped"), "should not match 500 embedded in 15003")

	// MAG-5324: a number in the node's own text is not a status, whatever bounds it.
	assert.False(t, m500.Matches(0, "spendable balance 100uatom is smaller than 500uatom: insufficient funds"), "a letter after it")
	assert.False(t, m500.Matches(0, "invalid address 0x500"), "a letter before it")
	assert.False(t, m500.Matches(0, "tx 500 failed"), "a word around it")
	assert.False(t, m500.Matches(0, "500uatom is not enough"), "a letter after it, at the start")
	assert.False(t, m.Matches(0, "port transfer, channel-429: channel not found"), "a hyphen before it")
	assert.False(t, m.Matches(0, "failed to load state at height 429"), "at the end of the text")
	assert.False(t, m.Matches(0, "upstream answered HTTP 429"), "HTTP inside the node's text")
	assert.False(t, HTTPStatusContains(502).Matches(0, "osmo1qq502pkxyz"), "inside a bech32 address")

	// Where the router writes a status.
	assert.True(t, m.Matches(0, "HTTP 429: Too Many Requests"), "the JSON-RPC sender's prefix")
	assert.True(t, m.Matches(0, "HTTP 429 Too Many Requests"), "routersession.HTTPStatusError")
	assert.True(t, m.Matches(0, "HTTP 429"), "the REST fallback message")
	assert.True(t, m.Matches(0, "429 Too Many Requests: {\"error\":\"slow down\"}"), "rpcclient.HTTPError's status line")
	assert.True(t, m.Matches(0, "Disallowed status code error (429): websocket: bad handshake"), "StatusCodeError429")
	// A status inside the text is not read, not even in parentheses: a node can write "(HTTP 500)" too.
	assert.False(t, m.Matches(0, "websocket: bad handshake (HTTP status 429)"), "in parentheses, inside the text")
	assert.False(t, m500.Matches(0, "upstream returned a node error (HTTP 500)"), "in parentheses, at the end")
	assert.False(t, m500.Matches(0, "failed to execute message; message index: 0: dependency check failed (HTTP 500)"), "in parentheses, in a node's log")
	assert.True(t, m500.Matches(0, "unexpected HTTP status code received from server: 500 (Internal Server Error)"), "grpc-go's gateway status")
	assert.True(t, m500.Matches(0, `{"error_message":"unexpected HTTP status code received from server: 500 (Internal Server Error)","error_code":2}`),
		"grpc-go's gateway status in the router's record of a gRPC node error")
	assert.False(t, m500.Matches(0, `{"error_message":"spendable balance 100uatom is smaller than 500uatom","error_code":2}`),
		"a node's own text in the router's record of a gRPC node error")
	assert.False(t, m.Matches(0, "HTTP 4290: x"), "a longer number")
}

func TestMatcher_GRPCCodeEquals(t *testing.T) {
	m := GRPCCodeEquals(14) // codes.Unavailable
	assert.True(t, m.Matches(14, "anything"))
	assert.False(t, m.Matches(12, "anything"))
}

// ---------------------------------------------------------------------------
// ClassifyError tests
// ---------------------------------------------------------------------------

type timeoutNetError struct{}

func (e *timeoutNetError) Error() string   { return "mock net error" }
func (e *timeoutNetError) Timeout() bool   { return true }
func (e *timeoutNetError) Temporary() bool { return true }

func TestClassifyError_ConnectionErrorTakesPrecedence(t *testing.T) {
	result := ClassifyError(RouterErrorConnectionTimeout, ChainFamilyEVM, TransportJsonRPC, -32601, "method not found")
	assert.Equal(t, RouterErrorConnectionTimeout, result, "connection error should take precedence over message match")
}

func TestClassifyError_ConnectionErrorNeverUnknown(t *testing.T) {
	// A non-nil connectionError must NEVER produce RouterErrorUnknown, regardless
	// of what the message/code matchers would return for the same input.
	connectionErrors := []*RouterError{
		RouterErrorConnectionTimeout,
		RouterErrorConnectionRefused,
		RouterErrorContextDeadline,
		RouterErrorContextCanceled,
	}
	for _, connErr := range connectionErrors {
		result := ClassifyError(connErr, ChainFamilyEVM, TransportJsonRPC, 0, "some unrecognized error message")
		assert.NotEqual(t, RouterErrorUnknown, result,
			"ClassifyError with connectionError=%s must not return RouterErrorUnknown", connErr.Name)
		assert.Equal(t, connErr, result,
			"ClassifyError must return the connectionError unchanged")
	}
}

func TestDetectConnectionError_NeverProducesUnknown(t *testing.T) {
	// For any error that DetectConnectionError recognises, the full classification
	// pipeline must not produce RouterErrorUnknown.
	testCases := []struct {
		name string
		err  error
	}{
		{"context.Canceled", context.Canceled},
		{"context.DeadlineExceeded", context.DeadlineExceeded},
		{"string: context deadline exceeded", fmt.Errorf("http request failed: context deadline exceeded: Context deadline exceeded")},
		{"string: context canceled", fmt.Errorf("operation failed: context canceled")},
		{"net.Error timeout", &timeoutNetError{}},
		{"http2 GOAWAY PROTOCOL_ERROR", fmt.Errorf(`http request failed: Post "https://base.example.com:443/": http2: server sent GOAWAY and closed the connection; LastStreamID=1857, ErrCode=PROTOCOL_ERROR, debug=""`)},
		{"http2 GOAWAY INTERNAL_ERROR", fmt.Errorf(`http2: server sent GOAWAY and closed the connection; ErrCode=INTERNAL_ERROR, debug=""`)},
		{"http2 RST_STREAM INTERNAL_ERROR", fmt.Errorf(`failed reading response: stream error: stream ID 77; INTERNAL_ERROR; received from peer`)},
		{"503 envoy connection refused", fmt.Errorf(`503 Service Unavailable: {"error":{"code":503,"message":"upstream connect error or disconnect/reset before headers. retried and the latest reset reason: remote connection failure, transport failure reason: delayed connect error: Connection refused","status":"UNAVAILABLE"}}`)},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			connErr := DetectConnectionError(tc.err)
			require.NotNil(t, connErr, "DetectConnectionError should recognise this error")
			result := ClassifyError(connErr, ChainFamilyEVM, TransportJsonRPC, 0, tc.err.Error())
			assert.NotEqual(t, RouterErrorUnknown, result,
				"classification pipeline must not produce UNKNOWN_ERROR for a recognised connection error")
		})
	}
}

// Go's HTTP/2 stack telling us to slow down, a GOAWAY or a RST_STREAM with ENHANCE_YOUR_CALM, is a
// rate limit: held off and not scored, as gRPC reads it (MAG-5487). On a stream the server received,
// a reset or a GOAWAY that closed the connection with the stream in flight, it keeps a reset's
// MayHaveReachedNode, so a write cut off this way may have run. Go writes "Transport received GOAWAY
// from server" for a stream the server never received: that write did not run. A node's reply that
// quotes any of them is no such signal, and keeps the reading it had before (main): the reply
// proves the connection worked.
func TestDetectConnectionError_EnhanceYourCalmIsARateLimit(t *testing.T) {
	for _, tc := range []struct {
		message        string
		want           *RouterError
		mayHaveReached bool
		inReply        *RouterError
	}{
		{`http2: server sent GOAWAY and closed the connection; LastStreamID=7, ErrCode=ENHANCE_YOUR_CALM, debug=""`, RouterErrorNodeHTTP2RateLimited, true, nil},
		{`Post "https://base.example.com/": stream error: stream ID 3; ENHANCE_YOUR_CALM; received from peer`, RouterErrorNodeHTTP2RateLimited, true, RouterErrorConnectionReset},
		{`Post "https://base.example.com/": http2: Transport received GOAWAY from server ErrCode:ENHANCE_YOUR_CALM`, RouterErrorNodeRateLimited, false, nil},
	} {
		connErr := DetectConnectionError(errors.New(tc.message))
		assert.Same(t, tc.want, connErr, tc.message)
		assert.True(t, connErr.IsRateLimited(), "held off, not scored: %s", tc.message)
		assert.Equal(t, tc.mayHaveReached, connErr.MayHaveReachedNode, "whether a write cut off this way may have run: %s", tc.message)
		assert.False(t, connErr.EndpointAtFault(), "not the endpoint's fault: %s", tc.message)
		assert.Same(t, tc.inReply, DetectConnectionErrorInReplyText(tc.message), "a node's reply that quotes it: %s", tc.message)
		assert.Same(t, tc.want, ClassifyError(connErr, ChainFamilyEVM, TransportJsonRPC, 0, tc.message), "JSON-RPC: %s", tc.message)
		assert.Same(t, tc.want, ClassifyError(DetectConnectionError(errors.New(tc.message)), ChainFamilyCosmosSDK, TransportREST, 0, tc.message), "REST: %s", tc.message)
	}
	assert.Same(t, RouterErrorConnectionReset, DetectConnectionError(errors.New(`http2: server sent GOAWAY and closed the connection; ErrCode=NO_ERROR, debug=""`)),
		"any other GOAWAY is still a reset")
	assert.Same(t, RouterErrorConnectionReset, DetectConnectionErrorInReplyText(`http2: server sent GOAWAY and closed the connection; ErrCode=NO_ERROR, debug=""`),
		"and so is a reply that quotes one, as before")
}

// The HTTP/2 rows read net/http's own words only. grpc-go words the same frames its own way: bare,
// they name no connection fault; on a call the router never delivered (GRPCCallUndeliveredError),
// the client's UNAVAILABLE, PROTOCOL_PROVIDER_UNAVAILABLE, never a rate limit that may have reached
// the node. On a call whose stream was open and whose node sent no status (GRPCReplyLostError),
// they are NODE_HTTP2_RATE_LIMITED, as net/http's words for the same frames are (MAG-5865).
func TestDetectConnectionError_GRPCWordsForEnhanceYourCalmAreGRPCs(t *testing.T) {
	for _, tc := range []struct {
		code    codes.Code
		message string
	}{
		{codes.Unavailable, `closing transport due to: connection error: desc = "error reading from server: EOF", received prior goaway: code: ENHANCE_YOUR_CALM, debug data: "too_many_pings"`},
		{codes.Unavailable, `closing transport due to: connection error: desc = "error reading from server: EOF", received prior goaway: code: ENHANCE_YOUR_CALM`},
		{codes.ResourceExhausted, "stream terminated by RST_STREAM with error code: ENHANCE_YOUR_CALM"},
	} {
		bare := status.Error(tc.code, tc.message)
		assert.Nil(t, DetectConnectionError(errors.New(bare.Error())), tc.message)
		assert.Same(t, RouterErrorProviderUnavailable, DetectConnectionError(NewGRPCCallUndeliveredError(bare, "")), "undelivered: %s", tc.message)
		assert.Same(t, RouterErrorNodeHTTP2RateLimited, DetectConnectionError(NewGRPCReplyLostError(bare)), "reply lost: %s", tc.message)
	}
}

// grpc-go writes a GOAWAY's debug data last, as the server sent it. The reply-lost reading reads
// grpc-go's words and the frame's code, so the debug data never changes what a call is read as,
// whatever it says (MAG-5865).
func TestDetectConnectionError_GRPCReplyLostReadsNoGoAwayDebugData(t *testing.T) {
	const closed = `closing transport due to: connection error: desc = "error reading from server: EOF", received prior goaway: code: `
	debugData := []string{
		"too_many_pings",
		"received prior goaway: code: ENHANCE_YOUR_CALM",
		"stream terminated by RST_STREAM with error code: ENHANCE_YOUR_CALM",
		"stream error: stream ID 1; ENHANCE_YOUR_CALM; received from peer",
		"http2: server sent GOAWAY and closed the connection; LastStreamID=1, ErrCode=ENHANCE_YOUR_CALM, debug=",
		"http2: Transport received GOAWAY from server ErrCode:ENHANCE_YOUR_CALM",
	}
	for _, code := range []string{"NO_ERROR", "ENHANCE_YOUR_CALM"} {
		want := DetectConnectionError(NewGRPCReplyLostError(status.Error(codes.Unavailable, closed+code)))
		for _, data := range debugData {
			got := DetectConnectionError(NewGRPCReplyLostError(status.Error(codes.Unavailable, fmt.Sprintf("%s%s, debug data: %q", closed, code, data))))
			assert.Same(t, want, got, "code %s, debug data %q", code, data)
		}
	}
	assert.Same(t, RouterErrorNodeHTTP2RateLimited, DetectConnectionError(NewGRPCReplyLostError(status.Error(codes.Unavailable, closed+"ENHANCE_YOUR_CALM"))))
	assert.False(t, DetectConnectionError(NewGRPCReplyLostError(status.Error(codes.Unavailable, closed+"NO_ERROR"))).IsRateLimited())
}

// TestDetectConnectionError_StringFallbackTable exercises every row in
// stringConnectionFallbacks to lock in precedence order and the carve-outs.
// Each case lists the input message and the expected RouterError (or nil).
func TestDetectConnectionError_StringFallbackTable(t *testing.T) {
	tests := []struct {
		name     string
		message  string
		expected *RouterError
	}{
		// Layer 2 row 1: local context deadline (wrapped without %w)
		{"local context deadline", "operation failed: context deadline exceeded", RouterErrorContextDeadline},
		// Layer 2 row 1 carve-out: remote gRPC DeadlineExceeded MUST NOT be caught
		{"remote grpc deadline exceeded", "rpc error: code = DeadlineExceeded desc = context deadline exceeded", nil},
		// Layer 2 row 2: local context cancel
		{"local context canceled", "operation failed: context canceled", RouterErrorContextCanceled},
		// Layer 2 row 2 carve-out: remote gRPC Canceled MUST NOT be caught
		{"remote grpc canceled", "rpc error: code = Canceled desc = context canceled", nil},
		// Row 3: HTTP/2 GOAWAY → connection reset
		{"goaway protocol_error", `http2: server sent goaway and closed the connection; errcode=protocol_error`, RouterErrorConnectionReset},
		// ENHANCE_YOUR_CALM, in net/http's own words for a GOAWAY or a RST_STREAM, is read ahead of
		// both as a rate limit
		{"goaway enhance_your_calm", `http2: server sent goaway and closed the connection; laststreamid=1, errcode=enhance_your_calm, debug=""`, RouterErrorNodeHTTP2RateLimited},
		{"rst_stream enhance_your_calm", "stream error: stream id 3; enhance_your_calm; received from peer", RouterErrorNodeHTTP2RateLimited},
		{"rst_stream enhance_your_calm, no cause", "stream error: stream id 3; enhance_your_calm", RouterErrorNodeHTTP2RateLimited},
		// ... and the GOAWAY net/http writes for a stream the server never received, ahead of both
		{"goaway enhance_your_calm, stream never received", "http2: transport received goaway from server errcode:enhance_your_calm", RouterErrorNodeRateLimited},
		// grpc-go's words for the same frames are not net/http's: gRPC reads them as it did (MAG-5865)
		{"grpc-go goaway enhance_your_calm", `rpc error: code = unavailable desc = received prior goaway: code: enhance_your_calm, debug data: "too_many_pings"`, nil},
		{"grpc-go rst_stream enhance_your_calm", "rpc error: code = resourceexhausted desc = stream terminated by rst_stream with error code: enhance_your_calm", nil},
		// Row 4: HTTP/2 RST_STREAM
		{"stream error", "stream error: stream id 77; internal_error; received from peer", RouterErrorConnectionReset},
		// Row 5: connection refused (envoy wrap)
		{"connection refused", "upstream: delayed connect error: connection refused", RouterErrorConnectionRefused},
		// Rows 6–8: network unreachable variants
		{"network is unreachable", "dial tcp 1.2.3.4:443: connect: network is unreachable", RouterErrorNetworkUnreachable},
		{"host is unreachable", "dial tcp 1.2.3.4:443: connect: host is unreachable", RouterErrorNetworkUnreachable},
		{"no route to host", "dial tcp 1.2.3.4:443: connect: no route to host", RouterErrorNetworkUnreachable},
		// Row 9: connection reset (generic)
		{"connection reset", "read tcp: connection reset by peer", RouterErrorConnectionReset},
		// Row 10: envoy connection termination (distinct from refused)
		{"connection termination", "upstream: connection termination", RouterErrorConnectionReset},
		// Rows 11–17: DNS, http-served-as-https and EOF, in the resolver's, net/http's and io's
		// wording and in the node error handler's rewording.
		{"no such host", `post "https://rpc.example/": dial tcp: lookup rpc.example: no such host`, RouterErrorDNSFailure},
		{"server misbehaving", "lookup rpc.example on 10.0.0.2:53: server misbehaving", RouterErrorDNSFailure},
		{"dns resolution failed (rewritten)", "provider side failed sending message, reason: dns resolution failed", RouterErrorDNSFailure},
		{"http served as https", `post "https://rpc.example/": http: server gave http response to https client`, RouterErrorTLSMismatch},
		{"http served as https (rewritten)", "provider side failed sending message, reason: misconfigured http endpoint as https", RouterErrorTLSMismatch},
		{"unexpected eof", "failed reading response: unexpected eof", RouterErrorConnectionClosed},
		{"eof (rewritten)", "provider side failed sending message, reason: end of input stream reached", RouterErrorConnectionClosed},
		// Negative case: nothing matches
		{"unrelated error", "some unrelated node error", nil},

		// Precedence: "connection refused" and "connection reset" both present —
		// the "refused" row comes first in the table, so refused wins.
		{"refused+reset both present", "connection refused; connection reset", RouterErrorConnectionRefused},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := detectConnectionErrorFromString(strings.ToLower(tt.message))
			assert.Equal(t, tt.expected, result,
				"message %q expected %v got %v", tt.message, tt.expected, result)
		})
	}
}

func TestClassifyError_Tier2BeforeTier1(t *testing.T) {
	// Solana -32005 should match Tier 2 (NODE_SOLANA_UNHEALTHY) not Tier 1 (NODE_LIMIT_EXCEEDED)
	result := ClassifyError(nil, ChainFamilySolana, TransportJsonRPC, -32005, "Node is unhealthy")
	assert.Equal(t, RouterErrorNodeSolanaUnhealthy, result)
}

func TestClassifyError_Tier1Fallback(t *testing.T) {
	// Non-Solana chain with -32601 should match Tier 1 generic
	result := ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, -32601, "method not found")
	assert.Equal(t, RouterErrorNodeMethodNotFound, result)
}

func TestClassifyError_UnknownFallback(t *testing.T) {
	result := ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, 0, "some random error")
	assert.Equal(t, RouterErrorUnknown, result)
}

func TestClassifyError_TransportScoping(t *testing.T) {
	// HTTP 429 in JSON-RPC transport should match (we added HTTP matchers to JSON-RPC)
	result := ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, 0, "HTTP status 429")
	assert.Equal(t, RouterErrorNodeRateLimited, result)

	// HTTP 429 in REST transport should also match
	result = ClassifyError(nil, ChainFamilyAptos, TransportREST, 0, "HTTP status 429")
	assert.Equal(t, RouterErrorNodeRateLimited, result)

	// gRPC code 14 (Unavailable) should match in gRPC transport
	result = ClassifyError(nil, ChainFamilyCosmosSDK, TransportGRPC, 14, "service unavailable")
	assert.Equal(t, RouterErrorNodeServiceUnavailable, result)

	// gRPC code should NOT match in JSON-RPC transport
	result = ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, 14, "service unavailable")
	assert.NotEqual(t, RouterErrorNodeServiceUnavailable, result)

	// MAG-3995: gRPC ABORTED (10) is a node error with its own name. On Sui it is the validators'
	// answer to a submitted transaction, so it is non-retryable and not the endpoint's fault. It
	// is not the internal PROTOCOL_PROVIDER_ABORTED code.
	result = ClassifyError(nil, ChainFamilyCosmosSDK, TransportGRPC, 10, "")
	assert.Equal(t, RouterErrorNodeAborted, result)
	assert.Equal(t, CategoryExternal, result.Category, "the node answered; internal would read as unreachable")
	assert.False(t, result.Retryable, "resubmitting is the client's call; the flag keeps the answer off the endpoint")
	assert.True(t, result.MayHaveReachedNode, "Sui's already-finalized case can mean the transaction is on chain")
	assert.False(t, result.EndpointAtFault())
	assert.NotEqual(t, RouterErrorNodeAborted, ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, 10, ""),
		"JSON-RPC 10 is not a gRPC status")

	// MAG-3564: the rulebook's other provider faults, 13, 15, and 1 and 4 sent by the node, count
	// against the endpoint as 14 does.
	for code, want := range map[int]*RouterError{
		13: RouterErrorNodeInternalError,
		15: RouterErrorNodeInternalError,
		4:  RouterErrorNodeGatewayTimeout,
		1:  RouterErrorNodeServerError,
	} {
		result = ClassifyError(nil, ChainFamilyCosmosSDK, TransportGRPC, code, "node said so")
		assert.Equal(t, want, result, "gRPC %d", code)
		assert.True(t, result.EndpointAtFault(), "gRPC %d must count toward --bench-after", code)
		assert.NotEqual(t, want, ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, code, "node said so"),
			"JSON-RPC %d is not a gRPC status", code)
	}
}

// MAG-3564: grpc-go makes up INTERNAL for a gateway's plain HTTP 400. No node answered it, so the
// INTERNAL row must not blame the node for it (rulebook decision D12 reads it by the HTTP status).
func TestClassifyError_GRPCGatewayStatusIsNotTheNodes(t *testing.T) {
	gateway400 := `unexpected HTTP status code received from server: 400 (Bad Request); transport: received unexpected content-type "text/html"`
	result := ClassifyError(nil, ChainFamilyCosmosSDK, TransportGRPC, 13, gateway400)
	assert.Equal(t, RouterErrorUnknown, result)
	assert.False(t, result.EndpointAtFault())

	assert.True(t, GRPCNodeCodeEquals(13).Matches(13, "stream terminated by RST_STREAM with error code: INTERNAL_ERROR"),
		"a node that resets the stream did answer")
	assert.False(t, GRPCNodeCodeEquals(13).Matches(13, "Unexpected HTTP Status Code Received From Server: 400 (Bad Request)"),
		"the gateway text is matched case-insensitively")
	assert.False(t, GRPCNodeCodeEquals(13).Matches(14, "internal"), "a different code is not 13")
}

// MAG-3564: INTERNAL is also a gRPC server's answer to a request message it cannot decode. That
// answer is about the request's bytes, which every provider refuses the same way: the caller's,
// not retried and not counted. Any other INTERNAL stays the node's.
func TestClassifyError_GRPCRequestTheNodeCannotDecodeIsTheCallers(t *testing.T) {
	for _, message := range []string{
		"grpc: error unmarshalling request: unexpected EOF",                                            // grpc-go up to v1.82
		"grpc: failed to unmarshal the received message: proto: cannot parse invalid wire-format data", // grpc-go from v1.82
		"GRPC: Failed To Unmarshal The Received Message: string field contains invalid UTF-8",          // matched case-insensitively
		"failed to decode Protobuf message: buffer underflow",                                          // tonic, a Sui fullnode
		"failed to decode Protobuf message: invalid wire type value: 7",                                // tonic, a Sui fullnode
	} {
		result := ClassifyError(nil, ChainFamilyCosmosSDK, TransportGRPC, 13, message)
		assert.Equal(t, RouterErrorUserInvalidRequest, result, message)
		assert.False(t, result.EndpointAtFault(), "%q must not count toward --bench-after", message)
		assert.False(t, result.Retryable, "%q: every provider refuses the same bytes", message)
	}

	assert.Equal(t, RouterErrorNodeInternalError, ClassifyError(nil, ChainFamilyCosmosSDK, TransportGRPC, 13, "failed to load the latest block"),
		"any other INTERNAL is still the node's")
	assert.NotEqual(t, RouterErrorUserInvalidRequest, ClassifyError(nil, ChainFamilyCosmosSDK, TransportGRPC, 14, "grpc: failed to unmarshal the received message"),
		"only an INTERNAL carries the decode text")
}

// MAG-3564: the provider-fault rows are the last gRPC rows, so every text row that decided one of
// these statuses before still decides it. Only a reply that ended UNKNOWN_ERROR changes.
func TestClassifyError_GRPCProviderFaultRowsComeAfterTheTextRows(t *testing.T) {
	for _, tc := range []struct {
		code    int
		message string
		want    *RouterError
	}{
		{13, "rate limit exceeded", RouterErrorNodeRateLimited},
		{4, "too many requests", RouterErrorNodeRateLimited},
		{13, "method not implemented", RouterErrorNodeUnimplemented},
		{15, "service not found", RouterErrorNodeUnimplemented},
		// A status the router wrote (MAG-5324); one inside the node's own text decides nothing.
		{13, "HTTP 401: upstream answered", RouterErrorNodeUnauthorized},
		{1, "HTTP 500: upstream answered", RouterErrorNodeInternalError},
	} {
		assert.Equal(t, tc.want, ClassifyError(nil, ChainFamilyUnknown, TransportGRPC, tc.code, tc.message),
			"gRPC %d %q", tc.code, tc.message)
	}
}

func TestClassifyError_ChainSpecificMappings(t *testing.T) {
	tests := []struct {
		name     string
		family   ChainFamily
		code     int
		message  string
		expected *RouterError
	}{
		// Solana Tier 2 — source: agave rpc-client-api/src/custom_error.rs
		{"Solana -32009", ChainFamilySolana, -32009, "", RouterErrorChainSolanaMissingLongTerm},
		{"Solana -32007", ChainFamilySolana, -32007, "", RouterErrorChainSolanaLedgerJump},
		{"Solana -32005", ChainFamilySolana, -32005, "", RouterErrorNodeSolanaUnhealthy},
		{"Solana -32004", ChainFamilySolana, -32004, "", RouterErrorChainBlockNotFound},
		{"Solana -32001", ChainFamilySolana, -32001, "", RouterErrorChainStatePruned},
		// Bitcoin Tier 2 — source: Bitcoin Core src/rpc/protocol.h
		{"Bitcoin warmup -28", ChainFamilyBitcoin, -28, "", RouterErrorNodeBitcoinWarmup},
		{"Bitcoin initial download -10", ChainFamilyBitcoin, -10, "", RouterErrorNodeBitcoinInitialDownload},
		{"Bitcoin not connected -9", ChainFamilyBitcoin, -9, "", RouterErrorNodeBitcoinNotConnected},
		{"Bitcoin verify error -25", ChainFamilyBitcoin, -25, "", RouterErrorChainBitcoinVerifyError},
		{"Bitcoin verify rejected -26", ChainFamilyBitcoin, -26, "", RouterErrorChainBitcoinVerifyRejected},
		{"Bitcoin already in chain -27", ChainFamilyBitcoin, -27, "", RouterErrorChainBitcoinAlreadyInChain},
		{"Bitcoin wallet insufficient funds -6", ChainFamilyBitcoin, -6, "", RouterErrorChainBitcoinWalletInsufficientFunds},
		// Bitcoin -8 and -5 (MAG-4448), with bitcoind's own messages (src/rpc/blockchain.cpp,
		// rawtransaction.cpp, mempool.cpp). A height above this node's tip is the behind row.
		{"Bitcoin -8 getblockhash past this node's tip", ChainFamilyBitcoin, -8, "Block height out of range", RouterErrorChainBlockNotFound},
		{"Bitcoin -8 hash_or_height past this node's tip", ChainFamilyBitcoin, -8, "Target block height 900000 after current tip 870000", RouterErrorChainBlockNotFound},
		{"Bitcoin -8 a parameter", ChainFamilyBitcoin, -8, "Invalid parameter, vout cannot be negative", RouterErrorChainBitcoinInvalidParameter},
		{"Bitcoin -8 an index this node lacks", ChainFamilyBitcoin, -8, "Querying specific block heights requires coinstatsindex", RouterErrorChainBitcoinInvalidParameter},
		{"Bitcoin -8 with no message", ChainFamilyBitcoin, -8, "", RouterErrorChainBitcoinInvalidParameter},
		{"Bitcoin -8 block not found (Zebra)", ChainFamilyBitcoin, -8, "Block not found", RouterErrorChainBlockNotFound},
		{"Bitcoin -5 no txindex", ChainFamilyBitcoin, -5, "No such mempool transaction. Use -txindex or provide a block hash to enable blockchain transaction queries. Use gettransaction for wallet transactions.", RouterErrorNodeDataNotHeld},
		{"Bitcoin -5 txindex still building", ChainFamilyBitcoin, -5, "No such mempool transaction. Blockchain transactions are still in the process of being indexed. Use gettransaction for wallet transactions.", RouterErrorNodeDataNotHeld},
		{"Bitcoin -5 block not found", ChainFamilyBitcoin, -5, "Block not found", RouterErrorChainBlockNotFound},
		{"Bitcoin -5 block hash not found", ChainFamilyBitcoin, -5, "Block hash not found", RouterErrorChainBlockNotFound},
		{"Bitcoin -5 transaction not found", ChainFamilyBitcoin, -5, "No such mempool or blockchain transaction. Use gettransaction for wallet transactions.", RouterErrorChainTxNotFound},
		{"Bitcoin -5 not in mempool", ChainFamilyBitcoin, -5, "Transaction not in mempool", RouterErrorChainTxNotFound},
		{"Bitcoin -5 transaction not found (Zebra)", ChainFamilyBitcoin, -5, "Transaction not found in mempool or best chain", RouterErrorChainTxNotFound},
		{"Bitcoin -5 invalid address stays the caller's", ChainFamilyBitcoin, -5, "Invalid address", RouterErrorUserInvalidAddress},
		{"Bitcoin -5 a key or descriptor", ChainFamilyBitcoin, -5, "Unknown filtertype", RouterErrorChainBitcoinInvalidAddressOrKey},
		{"Bitcoin -5 with no message", ChainFamilyBitcoin, -5, "", RouterErrorChainBitcoinInvalidAddressOrKey},
		// The rows are Bitcoin's: on another family -8 and -5 stay unread.
		{"EVM -8 is not a Bitcoin row", ChainFamilyEVM, -8, "Block height out of range", RouterErrorUnknown},
		// Starknet Tier 2
		{"Starknet failed to receive tx", ChainFamilyStarknet, 1, "", RouterErrorChainStarknetFailedToReceiveTx},
		{"Starknet contract not found", ChainFamilyStarknet, 20, "", RouterErrorChainStarknetContractNotFound},
		{"Starknet block not found", ChainFamilyStarknet, 24, "", RouterErrorChainStarknetBlockNotFound},
		{"Starknet class not found", ChainFamilyStarknet, 28, "", RouterErrorChainStarknetClassNotFound},
		{"Starknet tx hash not found", ChainFamilyStarknet, 29, "", RouterErrorChainStarknetTxHashNotFound},
		{"Starknet contract error", ChainFamilyStarknet, 40, "", RouterErrorChainStarknetContractError},
		{"Starknet tx exec error", ChainFamilyStarknet, 41, "", RouterErrorChainStarknetTxExecError},
		{"Starknet class declared", ChainFamilyStarknet, 51, "", RouterErrorChainStarknetClassAlreadyDeclared},
		{"Starknet invalid nonce", ChainFamilyStarknet, 52, "", RouterErrorChainStarknetInvalidNonce},
		{"Starknet insufficient fee", ChainFamilyStarknet, 53, "", RouterErrorChainStarknetInsufficientFee},
		{"Starknet insufficient balance", ChainFamilyStarknet, 54, "", RouterErrorChainStarknetInsufficientBalance},
		{"Starknet validation failure", ChainFamilyStarknet, 55, "", RouterErrorChainStarknetValidationFailure},
		{"Starknet compilation", ChainFamilyStarknet, 56, "", RouterErrorChainStarknetCompilationFailed},
		{"Starknet duplicate tx", ChainFamilyStarknet, 59, "", RouterErrorChainStarknetDuplicateTx},
		{"Starknet tx version unsupported", ChainFamilyStarknet, 61, "", RouterErrorChainStarknetTxVersionUnsupported},
		{"Starknet unexpected error", ChainFamilyStarknet, 63, "", RouterErrorChainStarknetUnexpectedError},
		// NEAR Tier 2 (message-based)
		{"NEAR unknown block", ChainFamilyNEAR, 0, "UNKNOWN_BLOCK", RouterErrorChainNEARUnknownBlock},
		{"NEAR unknown chunk", ChainFamilyNEAR, 0, "UNKNOWN_CHUNK", RouterErrorChainNEARUnknownChunk},
		{"NEAR invalid shard", ChainFamilyNEAR, 0, "INVALID_SHARD_ID", RouterErrorChainNEARInvalidShardID},
		{"NEAR not synced", ChainFamilyNEAR, 0, "NOT_SYNCED_YET", RouterErrorChainNEARNotSyncedYet},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := ClassifyError(nil, tt.family, TransportJsonRPC, tt.code, tt.message)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestClassifyError_GenericJsonRPCMappings(t *testing.T) {
	tests := []struct {
		name     string
		code     int
		message  string
		expected *RouterError
	}{
		// JSON-RPC error codes
		{"method not found code", -32601, "", RouterErrorNodeMethodNotFound},
		// A node's -32700 and -32600 are not the caller's (MAG-5248 item 4); Alchemy's -32600 for a
		// method it does not serve is every -32600's verdict now, with no row of its own.
		{"parse error code", -32700, "", RouterErrorNodeParseError},
		{"invalid request code", -32600, "", RouterErrorNodeRefusedRequest},
		{"invalid request with message", -32600, "Invalid request", RouterErrorNodeRefusedRequest},
		{"alchemy unsupported method", -32600, "Unsupported method: bb_getaddress on BITCOIN_TESTNET4", RouterErrorNodeRefusedRequest},
		{"invalid params code", -32602, "", RouterErrorUserInvalidParams},
		{"internal error code", -32603, "", RouterErrorNodeInternalError},
		// -32000 with no row is unknown (MAG-5248 item 2).
		{"server error code", -32000, "some error", RouterErrorUnknown},
		{"limit exceeded code", -32005, "query limit", RouterErrorNodeLimitExceeded},

		// Message-based matchers
		{"nonce too low", 0, "nonce too low", RouterErrorChainNonceTooLow},
		{"nonce too high", 0, "nonce too high", RouterErrorChainNonceTooHigh},
		{"insufficient funds", 0, "insufficient funds for gas", RouterErrorChainInsufficientFunds},
		{"execution reverted", 0, "execution reverted", RouterErrorChainExecutionReverted},
		{"already known", 0, "already known", RouterErrorChainTxAlreadyKnown},
		{"out of gas", 0, "out of gas", RouterErrorChainOutOfGas},
		// A vendor's rate-limit wording decides nothing outside a chain row (MAG-5248 vendor rows).
		{"rate limit message", 0, "rate limit exceeded", RouterErrorUnknown},
		{"missing trie node", 0, "missing trie node abcdef", RouterErrorChainStatePruned},
		{"block not found", 0, "block not found", RouterErrorChainBlockNotFound},
		{"underpriced", 0, "transaction underpriced", RouterErrorChainTxUnderpriced},
		{"replacement underpriced", 0, "replacement transaction underpriced", RouterErrorChainTxReplacementUnderpriced},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, tt.code, tt.message)
			assert.Equal(t, tt.expected, result, "expected %s but got %s", tt.expected.Name, result.Name)
		})
	}
}

// The generic duplicate rows are the EVM node software's words, read on a chain that serves EVM
// JSON-RPC (rulebook R-0.2, R-L): one of the EVM or Quai family, whose go-quai keeps geth's
// ErrAlreadyKnown at -32000, or one of any family whose spec enables eth_sendRawTransaction. Sei's
// node, on a chain of the Cosmos SDK family, sends geth's -32000 "already known". Read on every chain,
// any error that said "already known" was a duplicate: a read ended on the first node and the node
// was never blamed (MAG-5489). On another chain the -32000 is unknown, and a chain's own duplicate
// row still decides.
func TestClassifyError_AlreadyKnownRowsAreReadWhereTheChainServesEVMJSONRPC(t *testing.T) {
	messages := []string{"already known", "AlreadyKnown", "known transaction: 0xabc"}
	for _, message := range messages {
		assert.Same(t, RouterErrorChainTxAlreadyKnown, ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, -32000, message), "EVM, %q", message)
		// A Quai duplicate stays a duplicate: not the node's fault.
		assert.Same(t, RouterErrorChainTxAlreadyKnown, ClassifyError(nil, ChainFamilyQuai, TransportJsonRPC, -32000, message), "Quai, %q", message)
		for _, family := range []ChainFamily{
			ChainFamilySolana, ChainFamilyBitcoin, ChainFamilyStarknet, ChainFamilyNEAR, ChainFamilyXRP,
			ChainFamilyCosmosSDK, ChainFamilySubstrate, ChainFamilyTron, ChainFamilyUnknown,
		} {
			assert.Same(t, RouterErrorUnknown, ClassifyError(nil, family, TransportJsonRPC, -32000, message), "%s, %q", family, message)
		}
		// A chain of another family, or of none, whose spec serves EVM JSON-RPC: Sei and Evmos
		// (Cosmos SDK), the Substrate chains with an EVM, VeChain, a chain no family covers.
		for _, family := range []ChainFamily{ChainFamilyCosmosSDK, ChainFamilySubstrate, ChainFamilyVeChain, ChainFamilyUnknown} {
			scope := ChainScope{Family: family, ServesEVMJSONRPC: true}
			assert.Same(t, RouterErrorChainTxAlreadyKnown, ClassifyErrorIn(nil, scope, TransportJsonRPC, -32000, message), "%s serving EVM JSON-RPC, %q", family, message)
		}
	}
	assert.Same(t, RouterErrorChainTxAlreadyKnown, ClassifyError(nil, ChainFamilyXRP, TransportJsonRPC, 0, "tefALREADY"))
	assert.Same(t, RouterErrorChainBitcoinAlreadyInChain, ClassifyError(nil, ChainFamilyBitcoin, TransportJsonRPC, -27, "Transaction already in block chain"))
	assert.Same(t, RouterErrorChainStarknetDuplicateTx, ClassifyError(nil, ChainFamilyStarknet, TransportJsonRPC, 59, "A transaction with the same hash already exists in the mempool"))
	assert.Same(t, RouterErrorChainExecutionReverted, ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, 3, "execution reverted: already known"),
		"where the rows are read they keep their place: a revert is still read first")
}

// A -32000 no row reads is unknown on every chain under a 2xx, retried and not blamed
// (JSONRPCReplyVerdict reads it as NODE_UNRECOGNIZED_ERROR), and is read by its status under any
// other (MAG-5248 items 2 and 3). It was NODE_SERVER_ERROR on every chain until MAG-5489 scoped it to
// the chains that serve EVM JSON-RPC, and NODE_SERVER_ERROR there until MAG-5248: blamed on the node
// whatever the node meant by it.
func TestClassifyError_UnmatchedMinus32000IsUnknown(t *testing.T) {
	const message = "some other server error"
	assert.Same(t, RouterErrorUnknown, ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, -32000, message), "EVM")
	assert.Same(t, RouterErrorUnknown, ClassifyError(nil, ChainFamilyQuai, TransportJsonRPC, -32000, message), "Quai")
	assert.Same(t, RouterErrorUnknown, ClassifyErrorIn(nil, ChainScope{Family: ChainFamilyCosmosSDK, ServesEVMJSONRPC: true}, TransportJsonRPC, -32000, message),
		"a Cosmos SDK chain that serves EVM JSON-RPC")
	for _, family := range []ChainFamily{
		ChainFamilyEVM, ChainFamilySolana, ChainFamilyBitcoin, ChainFamilyStarknet, ChainFamilyNEAR, ChainFamilyXRP,
		ChainFamilyCosmosSDK, ChainFamilySubstrate, ChainFamilyTron, ChainFamilyUnknown,
	} {
		assert.Same(t, RouterErrorUnknown, ClassifyError(nil, family, TransportJsonRPC, -32000, message), "%s, under a 2xx", family)
		assert.Same(t, ClassifyError(nil, family, TransportJsonRPC, 503, "HTTP 503: "), ClassifyError(nil, family, TransportJsonRPC, -32000, "HTTP 503: "+message),
			"%s, under a 503: the status decides", family)
	}
}

// Besu's duplicate-submission wording is matched on whole words: "unknown transaction" is not a
// duplicate, and reading it as one would stop the retry and pin a wallet to a node that never
// took its transaction (MAG-4032).
func TestClassifyError_KnownTransactionIsWordBounded(t *testing.T) {
	tests := []struct {
		message   string
		duplicate bool
	}{
		{"Known transaction", true},
		{"known transaction", true},
		{"Error: Known transaction", true},
		{"unknown transaction type", false},
		{"Unknown transaction", false},
	}
	for tcIndex, tc := range tests {
		result := ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, -32000, tc.message)
		if tc.duplicate {
			assert.Equal(t, RouterErrorChainTxAlreadyKnown, result, "tc #%d %q", tcIndex, tc.message)
		} else {
			assert.NotEqual(t, RouterErrorChainTxAlreadyKnown, result, "tc #%d %q", tcIndex, tc.message)
		}
	}
}

// TestClassifyError_UnsupportedMethodMatchersAreNarrow locks in the tight scope
// of the zero-CU unsupported-method matchers. A false positive here silently
// stops retries and bills nothing, so these cases must stay precise.
func TestClassifyError_UnsupportedMethodMatchersAreNarrow(t *testing.T) {
	tests := []struct {
		name     string
		message  string
		expected *RouterError
	}{
		// "<keyword> ... is not available" — must match only when a method-ish
		// keyword is present in the same clause.
		// The generic "... is not available" row is gone (MAG-5248 vendor rows, item 3): unknown.
		{"method is not available (bare)", "method eth_getProof is not available", RouterErrorUnknown},
		{"rpc is not available", "the rpc method eth_getLogs is not available on this node", RouterErrorUnknown},
		{"data is not available — must NOT match", "data is not available for this block", RouterErrorUnknown},
		{"feature is not available — must NOT match", "feature is not available on this plan", RouterErrorUnknown},
		{"block is not available (Solana) — must NOT match", "Block is not available for slot 1234567", RouterErrorUnknown},

		// "invalid method" — must match only when terminal, colon/quote-followed,
		// or followed by "name".
		{"invalid method (bare)", "invalid method", RouterErrorNodeMethodNotFound},
		{"invalid method colon", "invalid method: eth_foo", RouterErrorNodeMethodNotFound},
		{"invalid method single-quote", "invalid method 'eth_foo'", RouterErrorNodeMethodNotFound},
		{"invalid method double-quote", `invalid method "eth_foo"`, RouterErrorNodeMethodNotFound},
		{"invalid method name", "invalid method name: eth_foo", RouterErrorNodeMethodNotFound},
		{"invalid method argument — must NOT match", "invalid method argument at position 2", RouterErrorUnknown},
		{"invalid method parameters — must NOT match", "invalid method parameters for call", RouterErrorUnknown},
		{"invalid method signature — must NOT match", "invalid method signature: expected 3 got 2", RouterErrorUnknown},

		// "blocked" provider-tier gating — must require method/rpc proximity.
		// QuickNode's "blocked method" row is gone (MAG-5248 vendor rows, item 2): unknown.
		{"blocked method", "method eth_traceCall is blocked on your plan", RouterErrorUnknown},
		{"blocked rpc", "blocked rpc eth_traceCall, upgrade required", RouterErrorUnknown},
		{"blocked external request — must NOT match", "blocked external request by firewall", RouterErrorUnknown},
		{"blocked by policy request — must NOT match", "blocked by policy: request denied", RouterErrorUnknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, 0, tt.message)
			assert.Equal(t, tt.expected, result, "expected %s but got %s", tt.expected.Name, result.Name)
		})
	}
}

// TestClassifyError_PendingStateNotSupportedIsANodeCapability pins MAG-5021. On Hoodi, Tatum
// answers eth_call with the "pending" block tag with this message. Its code is not confirmed; the
// reply below assumes -32000. Under -32603, -32602 or -32005 that code's row would win over the
// text (code rows run first), so the verdict here would not hold. The node serves eth_call;
// what it does not offer is pending state, so the answer is "can't serve here" — the verdict the
// Sui FEATURE_UNAVAILABLE ruling gets: retried on another provider, not evidence against the
// endpoint. Read as a bare -32000 it was NODE_SERVER_ERROR, at fault, and each such call walked
// the refusal counter until the URL was switched off for every method. Clients differ on the code
// (-32000, -32601), so the row matches the text. Under -32601 the same verdict comes from the
// -32601 row, which runs first; under -32000 and with no code the text row decides.
func TestClassifyError_PendingStateNotSupportedIsNotBlamed(t *testing.T) {
	const reply = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"pending state is not supported"}}`
	var body struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal([]byte(reply), &body))
	require.Equal(t, -32000, ExtractJSONRPCErrorCode([]byte(reply)), "the code classifyJSONRPCNodeError hands the classifier")

	// The vendor row is gone (MAG-5248 vendor rows, with item 2): the reply is unknown, which the
	// reply's reading takes as NODE_UNRECOGNIZED_ERROR, retried and not blamed, as the row made it.
	for _, code := range []int{-32000, -32601, 0} {
		t.Run(fmt.Sprintf("code %d", code), func(t *testing.T) {
			verdict := JSONRPCReplyVerdict(ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, code, body.Error.Message), 200)
			require.False(t, verdict.EndpointAtFault(), "a node that cannot serve pending state is not broken; blaming it is what switched the URL off")
			require.True(t, verdict.SubCategory.IsNodeCapability(), "the availability gate's carve-out, so the answer is not scored either")
			require.True(t, verdict.Retryable, "another provider may serve pending state")
		})
	}
	for _, code := range []int{-32000, 0} {
		require.Same(t, RouterErrorUnknown, ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, code, body.Error.Message), "code %d: no row reads it", code)
	}
}

func TestClassifyError_GenericRESTMappings(t *testing.T) {
	tests := []struct {
		name     string
		message  string
		expected *RouterError
	}{
		{"404 not found", "HTTP 404: Not Found", RouterErrorNodeEndpointNotFound},
		{"405 method not allowed", "HTTP 405: Method Not Allowed", RouterErrorNodeMethodNotAllowed},
		{"413 too large", "HTTP 413: Request Entity Too Large", RouterErrorUserRequestTooLarge},
		{"429 rate limit", "HTTP 429: Too Many Requests", RouterErrorNodeRateLimited},
		{"500 internal", "HTTP 500: Internal Server Error", RouterErrorNodeInternalError},
		{"501 not implemented", "HTTP 501: Not Implemented", RouterErrorNodeUnimplemented},
		{"502 bad gateway", "HTTP 502: Bad Gateway", RouterErrorNodeBadGateway},
		{"503 unavailable", "HTTP 503: Service Unavailable", RouterErrorNodeServiceUnavailable},
		{"504 timeout", "HTTP 504: Gateway Timeout", RouterErrorNodeGatewayTimeout},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := ClassifyError(nil, ChainFamilyAptos, TransportREST, 0, tt.message)
			assert.Equal(t, tt.expected, result, "expected %s but got %s", tt.expected.Name, result.Name)
		})
	}
}

// TestClassifyError_REST501NotImplemented pins the classifier half of the MAG-1576
// "REST not implemented" fix. The REST relay path classifies on the HTTP status code
// itself (errorCode = StatusCode), so a Cosmos node's 501 must map to
// NODE_UNIMPLEMENTED — the node saying it does not implement the method — and never
// to a transient server error, which would blame the endpoint.
//
// MAG-1576 also made it non-retryable. MAG-2771 reversed that half: one gateway
// implements a route another does not, so the request goes to another provider,
// while the endpoint that answered 501 stays unblamed.
func TestClassifyError_REST501NotImplemented(t *testing.T) {
	// Code-based path: the REST relay forwards errorCode = HTTP status (501).
	result := ClassifyError(nil, ChainFamilyCosmosSDK, TransportREST, 501, "Not Implemented")
	assert.Equal(t, RouterErrorNodeUnimplemented, result,
		"REST 501 must classify as NODE_UNIMPLEMENTED, got %s", result.Name)
	assert.True(t, result.Retryable, "NODE_UNIMPLEMENTED is retryable on another provider")
	assert.False(t, result.EndpointAtFault(), "NODE_UNIMPLEMENTED must not blame the endpoint")

	// The umbrella retry verdict the relay path actually consults.
	assert.False(t,
		IsNonRetryableNodeErrorWithContext(ChainFamilyCosmosSDK, TransportREST, 501, "Not Implemented"),
		"REST 501 must be retryable on another provider")
}

// TestClassifyError_GenericJsonRPCHTTPStatusMappings is the JSON-RPC analogue
// of TestClassifyError_GenericRESTMappings. The classifier appends
// httpStatusMessageMappings (HTTPStatusContains matchers) to the JSON-RPC
// transport in init(), so a JSON-RPC-shaped error whose message contains
// "HTTP <status>:" must classify the same way it would on REST.
//
// This test pins the contract that
// rpcsmartrouter/direct_rpc_relay.go::sendJSONRPCRelay relies on after the
// MAG-1666 fix: when an upstream returns HTTP 4xx/5xx with a JSON-RPC error
// body whose code is generic (-1 here), the call site prepends
// "HTTP <status>: " to the message so HTTPStatusContains(N) can fire on the
// JSON-RPC transport. Removing the prefix at the call site would silently
// regress the retry verdict for 404 / 405 / 413 — this test catches that.
// See smart-router-automation/BUGS/JIRA_DRAFT_HTTP_404_CLASSIFIER_BUG.md
// and the parametrized integration sweep in
// tests/simulator/production_tests/test_phase1_2_http_status_codes.py.
func TestClassifyError_GenericJsonRPCHTTPStatusMappings(t *testing.T) {
	tests := []struct {
		name     string
		message  string
		expected *RouterError
	}{
		{"404 not found", "HTTP 404: Not Found", RouterErrorNodeEndpointNotFound},
		{"405 method not allowed", "HTTP 405: Method Not Allowed", RouterErrorNodeMethodNotAllowed},
		// A bare 413 is the node's own size limit; another provider's may differ (MAG-5248 item 6).
		{"413 too large", "HTTP 413: Request Entity Too Large", RouterErrorNodeRefusedRequest},
		{"429 rate limit", "HTTP 429: Too Many Requests", RouterErrorNodeRateLimited},
		{"500 internal", "HTTP 500: Internal Server Error", RouterErrorNodeInternalError},
		{"501 not implemented", "HTTP 501: Not Implemented", RouterErrorNodeUnimplemented},
		{"502 bad gateway", "HTTP 502: Bad Gateway", RouterErrorNodeBadGateway},
		{"503 unavailable", "HTTP 503: Service Unavailable", RouterErrorNodeServiceUnavailable},
		{"504 timeout", "HTTP 504: Gateway Timeout", RouterErrorNodeGatewayTimeout},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// errorCode=-1 is the generic body code the call site forwards
			// when the upstream's JSON-RPC body has no standard code; this
			// is exactly the case the MAG-1666 fix targets.
			result := ClassifyError(nil, ChainFamilyAptos, TransportJsonRPC, -1, tt.message)
			assert.Equal(t, tt.expected, result, "expected %s but got %s", tt.expected.Name, result.Name)
		})
	}
}

func TestClassifyError_GenericGRPCMappings(t *testing.T) {
	tests := []struct {
		name     string
		code     int
		expected *RouterError
	}{
		{"unimplemented", 12, RouterErrorNodeUnimplemented},
		{"unavailable", 14, RouterErrorNodeServiceUnavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := ClassifyError(nil, ChainFamilyCosmosSDK, TransportGRPC, tt.code, "")
			assert.Equal(t, tt.expected, result, "expected %s but got %s", tt.expected.Name, result.Name)
		})
	}
}

// ---------------------------------------------------------------------------
// Shadow detection test
// ---------------------------------------------------------------------------

func TestClassifyError_NoShadowedMatchers(t *testing.T) {
	// Tier 1: generic matchers, partitioned by transport, as a chain that serves EVM JSON-RPC reads
	// them: every row in order, the onlyWhereEVMJSONRPC rows unwrapped. Any other chain reads the
	// same rows without those.
	for transport, mappings := range genericErrorMappingsWhereEVMJSONRPC {
		t.Run(transport.String(), func(t *testing.T) {
			checkMappingsForShadows(t, mappings)
		})
	}

	// Tier 2: chain-specific matchers, partitioned by chain family
	for family, mappings := range chainErrorMappings {
		t.Run(family.String(), func(t *testing.T) {
			checkMappingsForShadows(t, mappings)
		})
	}

	// Tier 2b: chain rows keyed by interface, partitioned by family and transport (MAG-5253)
	for family, transports := range chainInterfaceErrorMappings {
		for transport, mappings := range transports {
			t.Run(family.String()+"/"+transport.String(), func(t *testing.T) {
				checkMappingsForShadows(t, mappings)
			})
		}
	}
}

func checkMappingsForShadows(t *testing.T, mappings []errorMapping) {
	t.Helper()
	for i := 0; i < len(mappings); i++ {
		for j := i + 1; j < len(mappings); j++ {
			a := mappings[i]
			b := mappings[j]
			// If both matchers would match the same input AND map to different errors,
			// the later one is shadowed.
			if a.RouterError == b.RouterError {
				continue // same target — not a shadow, just redundancy
			}
			checkShadow(t, i, j, a, b)
		}
	}
}

// unscopedMatcher is the matcher a family-scoped row wraps, or m itself.
func unscopedMatcher(m ErrorMatcher) ErrorMatcher {
	if scoped, ok := m.(familyScopedMatcher); ok {
		return scoped.ErrorMatcher
	}
	return m
}

func checkShadow(t *testing.T, i, j int, a, b errorMapping) {
	t.Helper()
	// We can't generically test all possible inputs, but we can check
	// specific known-ambiguous patterns. A family-scoped row is checked by the
	// matcher it wraps: on its families it shadows, and is shadowed, like any row.
	a.Matcher, b.Matcher = unscopedMatcher(a.Matcher), unscopedMatcher(b.Matcher)

	// MessageContains shadowing: if a.substring is a substring of b.substring
	aMsg, aIsMsg := a.Matcher.(messageContainsMatcher)
	bMsg, bIsMsg := b.Matcher.(messageContainsMatcher)
	if aIsMsg && bIsMsg {
		// If a's substring is contained in b's substring, a would match anything b matches
		if len(aMsg.substring) < len(bMsg.substring) &&
			strings.Contains(bMsg.substring, aMsg.substring) {
			t.Errorf("matcher[%d] MessageContains(%q) shadows matcher[%d] MessageContains(%q) → %s would never match",
				i, aMsg.substring, j, bMsg.substring, b.RouterError.Name)
		}
	}

	// CodeEquals shadowing: two CodeEquals with same code but different targets
	aCode, aIsCode := a.Matcher.(codeEqualsMatcher)
	bCode, bIsCode := b.Matcher.(codeEqualsMatcher)
	if aIsCode && bIsCode && aCode.code == bCode.code {
		t.Errorf("matcher[%d] CodeEquals(%d)→%s shadows matcher[%d] CodeEquals(%d)→%s",
			i, aCode.code, a.RouterError.Name, j, bCode.code, b.RouterError.Name)
	}

	// codeAndMessageRegex shadowing: b reads one code and a node's sentence. An earlier row that reads
	// b's sentence (its rowSample) under that code matches the error b is written for.
	if bRegex, ok := b.Matcher.(codeAndMessageRegexMatcher); ok {
		text, code, sampled := rowSample(bRegex)
		if !sampled {
			t.Errorf("matcher[%d] codeAndMessageRegex(%d, %q): no sample text for its pattern", j, bRegex.code, bRegex.re)
		} else if a.Matcher.Matches(code, text) {
			t.Errorf("matcher[%d] %+v→%s shadows matcher[%d] codeAndMessageRegex(%d, %q)→%s, which would never match",
				i, a.Matcher, a.RouterError.Name, j, bRegex.code, bRegex.re, b.RouterError.Name)
		}
		return
	}

	// CodeAndMessage shadowing: b reads one code and a substring. An earlier row matches every error
	// b does when it reads that code with a substring b's contains, reads that code alone, or reads
	// a substring b's contains at any code.
	bCodeMsg, bIsCodeMsg := b.Matcher.(codeAndMessageMatcher)
	if !bIsCodeMsg {
		return
	}
	shadows := false
	switch aMatcher := a.Matcher.(type) {
	case codeAndMessageMatcher:
		shadows = aMatcher.code == bCodeMsg.code && strings.Contains(bCodeMsg.substring, aMatcher.substring)
	case codeEqualsMatcher:
		shadows = aMatcher.code == bCodeMsg.code
	case messageContainsMatcher:
		shadows = strings.Contains(bCodeMsg.substring, aMatcher.substring)
	}
	if shadows {
		t.Errorf("matcher[%d] %+v→%s shadows matcher[%d] CodeAndMessage(%d, %q)→%s, which would never match",
			i, a.Matcher, a.RouterError.Name, j, bCodeMsg.code, bCodeMsg.substring, b.RouterError.Name)
	}
}

// TestSuiNetworksAllMapToSuiFamily guards the gap this test was added for: sui.json declares
// SUI (mainnet), SUIT (testnet) and SUID (devnet), but only the testnet was registered, so
// mainnet and devnet traffic fell through to ChainFamilyUnknown and skipped every family-scoped
// matcher — on the network customers actually run. SUIT and SUID import SUI, and now take its
// family from that.
func TestSuiNetworksAllMapToSuiFamily(t *testing.T) {
	RegisterChainFamilies(specsImporting(map[string][]string{"SUI": nil, "SUIT": {"SUI"}, "SUID": {"SUI"}}))
	for _, chainID := range []string{"SUI", "SUIT", "SUID"} {
		family, registered := GetChainFamily(chainID)
		require.True(t, registered, "chain %s has no chain family", chainID)
		require.Equal(t, ChainFamilySui, family, "chain %s should map to the Sui family", chainID)
	}
}

// Registry lookup helpers used only by tests; the binary classifies through ClassifyError.

func getRouterError(code uint32) *RouterError {
	if le, ok := errorRegistry[code]; ok {
		return le
	}
	return RouterErrorUnknown
}

func getRouterErrorByName(name string) *RouterError {
	if le, ok := errorRegistryName[name]; ok {
		return le
	}
	return RouterErrorUnknown
}

func isRetryable(code uint32) bool {
	return getRouterError(code).Retryable
}

func IsInternal(code uint32) bool {
	return getRouterError(code).Category == CategoryInternal
}

func IsExternal(code uint32) bool {
	return getRouterError(code).Category == CategoryExternal
}

// --- XRP Ledger rows (ChainFamilyXRP in error_classifier.go) ---

func TestIsXRPLRejection(t *testing.T) {
	for engineResult, want := range map[string]bool{
		"tefPAST_SEQ": true, "tefALREADY": true, "temBAD_FEE": true, "telINSUF_FEE_P": true, "terPRE_SEQ": true,
		"terQUEUED": false, "tesSUCCESS": false, "tecUNFUNDED_PAYMENT": false,
		"ERROR": false, "unknown": false, "tefpast_seq": false, "tef": false, "": false, "xtefPAST_SEQ": false,
	} {
		require.Equal(t, want, IsXRPLRejection(engineResult), "%q", engineResult)
	}
	// Kept out of the map literal above: gocritic's mapKey check reads a trailing space in a key
	// as a typo, and the whole point of this case is that the space is there on purpose.
	require.False(t, IsXRPLRejection("tefPAST_SEQ "), "a trailing space is not a ledger code")
}

// Every listed API error is classified by its row, on both message forms the classifier and the
// direct-RPC sender write, and an unlisted one is UNKNOWN_ERROR.
func TestXRPLAPIErrorRows(t *testing.T) {
	rows := map[*RouterError][]string{
		RouterErrorNodeSyncing:            {"noNetwork", "noCurrent", "noClosed", "notSynced", "notReady"},
		RouterErrorNodeServiceUnavailable: {"amendmentBlocked", "unlBlocked"},
		RouterErrorNodeRateLimited:        {"tooBusy", "slowDown"},
		RouterErrorNodeInternalError:      {"internal", "internalJson", "internalSubmit", "internalTransaction", "dbDeserialization", "json_rpc"},
		RouterErrorChainBlockNotFound:     {"lgrNotFound", "lgrNotValidated"},
		RouterErrorChainTxNotFound:        {"txnNotFound"},
		RouterErrorNodeResourceNotFound:   {"actNotFound", "srcActNotFound", "dstActNotFound", "delegateActNotFound", "entryNotFound", "objectNotFound", "badCredentials"},
		RouterErrorNodeMethodNotFound:     {"unknownCmd"},
		RouterErrorNodeUnimplemented:      {"notEnabled", "notImpl"},
		RouterErrorNodeAccessDenied:       {"noPermission", "forbidden"},
		RouterErrorUserInvalidParams: {
			"invalidParams", "invalidTransaction", "badSyntax", "notSupported", "highFee", "badSecret",
			"actMalformed", "badIssuer", "badKeyType", "channelAmtMalformed", "channelMalformed", "commandMissing",
			"domainMalformed", "dstActMalformed", "dstActMissing", "dstAmtMalformed", "dstAmtMissing", "dstIsrMalformed",
			"excessiveLgrRange", "invalidLgrRange", "issueMalformed", "lgrIdxMalformed", "lgrIdxsInvalid",
			"malformedStream", "oracleMalformed", "publicMalformed", "sendMaxMalformed", "signingMalformed",
			"srcActMalformed", "srcActMissing", "srcCurMalformed", "srcIsrMalformed", "transactionSigned",
			"unexpectedLedgerType",
			"wrongNetwork", "badFeature", "noEvents", "badMarket", "noPathRequest", "deprecated", "invalidHotWallet",
			"badSeed", "masterDisabled", "alreadyMultisig", "alreadySingleSig",
		},
	}
	for routerError, names := range rows {
		for _, name := range names {
			for _, msg := range []string{name, name + ": detail", "HTTP 429: " + name + ": detail"} {
				require.Equal(t, routerError.Name, ClassifyError(nil, ChainFamilyXRP, TransportJsonRPC, 200, msg).Name, msg)
			}
		}
	}
	require.Equal(t, RouterErrorUnknown.Name, ClassifyError(nil, ChainFamilyXRP, TransportJsonRPC, 200, "gatewayHiccup: detail").Name)
	require.Equal(t, RouterErrorUnknown.Name, ClassifyError(nil, ChainFamilyXRP, TransportJsonRPC, 200, "NoNetwork: detail").Name, "names are case-sensitive, as rippled writes them")

	// A name must be the message's first token: the rows do not reach into the detail text, and an
	// API error name never takes a longer name's row.
	require.Equal(t, RouterErrorNodeInternalError.Name, ClassifyError(nil, ChainFamilyXRP, TransportJsonRPC, 200, "internalJson: bad").Name)
	require.NotEqual(t, RouterErrorNodeSyncing.Name, ClassifyError(nil, ChainFamilyXRP, TransportJsonRPC, 200, "tefFAILURE: noNetwork in the detail").Name)
	require.Equal(t, RouterErrorChainTxRejected.Name, ClassifyError(nil, ChainFamilyXRP, TransportJsonRPC, 200, "tefFAILURE: noNetwork in the detail").Name)
}

// The XRP rows are Tier-2: another family's node error that happens to start with an XRPL token is
// not classified by them.
func TestXRPLRowsAreXRPOnly(t *testing.T) {
	for _, family := range []ChainFamily{ChainFamilyEVM, ChainFamilySolana, ChainFamilyUnknown} {
		require.NotEqual(t, RouterErrorChainNonceTooLow.Name, ClassifyError(nil, family, TransportJsonRPC, 200, "tefPAST_SEQ: This sequence number has already passed.").Name, family.String())
		require.NotEqual(t, RouterErrorNodeSyncing.Name, ClassifyError(nil, family, TransportJsonRPC, 200, "noNetwork: Not synced to the network.").Name, family.String())
	}
}

// terQUEUED is carved out of IsXRPLRejection but still matches the catch-all row. That is the
// deliberate trade documented at the XRP rows in error_classifier.go: a queued verdict arriving
// from some other path is better labelled a rejection, which is non-retryable and not at fault,
// than left UNKNOWN_ERROR, which is retryable and does cost the node its score.
func TestXRPLTerQueuedRowKeepsTheGateOff(t *testing.T) {
	require.False(t, IsXRPLRejection("terQUEUED"), "the classifier must never flag a queued verdict")

	queued := ClassifyNodeErrorForRetry(ChainFamilyXRP, TransportJsonRPC, 0, "terQUEUED: Held until escalated fee drops.")
	require.True(t, queued.IsNonRetryable, "a queued verdict must not be retried")
	require.False(t, queued.IsDataScope)

	// Control: an XRP message that matches no row at all is the outcome this trade avoids.
	unmatched := ClassifyNodeErrorForRetry(ChainFamilyXRP, TransportJsonRPC, 0, "zzNOTAVERDICT: detail")
	require.False(t, unmatched.IsNonRetryable, "an unmatched message is retryable and scored")
}

// Every "not found" error is retried elsewhere and the node keeps its score (MAG-4817): a missing
// ledger or transaction, and an account or object missing from the ledger the node read, which
// may be a ledger behind.
func TestXRPLNotFoundRows(t *testing.T) {
	// Every "not found" is this node's answer, not the chain's: retried on another node, and the
	// node keeps its score (MAG-4817 rule 2).
	for _, name := range []string{
		"lgrNotFound", "lgrNotValidated", "txnNotFound",
		"actNotFound", "srcActNotFound", "dstActNotFound", "delegateActNotFound", "entryNotFound", "objectNotFound", "badCredentials",
	} {
		c := ClassifyNodeErrorForRetry(ChainFamilyXRP, TransportJsonRPC, 200, name+": detail")
		require.False(t, c.IsNonRetryable, name)
		require.True(t, c.IsDataScope, name)
		require.False(t, c.IsNodeAtFault, name)
	}
}

// A client that asks for ripplerpc 3.0 gets rippled's real HTTP status instead of 200. The XRP row
// still decides, ahead of the generic status rows.
func TestXRPLRowsWinOverARealHTTPStatus(t *testing.T) {
	for _, tc := range []struct {
		status int
		name   string
		want   *RouterError
	}{
		{404, "lgrNotFound", RouterErrorChainBlockNotFound},
		{404, "txnNotFound", RouterErrorChainTxNotFound},
		{404, "actNotFound", RouterErrorNodeResourceNotFound},
		{429, "tooBusy", RouterErrorNodeRateLimited},
		{503, "noNetwork", RouterErrorNodeSyncing},
		{503, "wrongNetwork", RouterErrorUserInvalidParams},
		{400, "actMalformed", RouterErrorUserInvalidParams},
		{500, "badFeature", RouterErrorUserInvalidParams},
	} {
		msg := fmt.Sprintf("HTTP %d: %s: detail", tc.status, tc.name)
		require.Equal(t, tc.want.Name, ClassifyError(nil, ChainFamilyXRP, TransportJsonRPC, tc.status, msg).Name, msg)
	}
}

// --- Tron rows (ChainFamilyTron in error_classifier.go) ---

// TestTronServletErrorRows pins MAG-5449: the rate limiter's own exception is capacity, held off
// but not scored. Every other servlet-error message is read by its exception class (see
// TestTronServletErrorClassRows); a text that is not a servlet error stays UNKNOWN_ERROR.
func TestTronServletErrorRows(t *testing.T) {
	rateLimited := ClassifyError(nil, ChainFamilyTron, TransportREST, 200,
		"class java.lang.IllegalAccessException : lack of computing resources")
	require.Equal(t, RouterErrorNodeRateLimited.Name, rateLimited.Name)

	retry := ClassifyNodeErrorForRetry(ChainFamilyTron, TransportREST, 200,
		"class java.lang.IllegalAccessException : lack of computing resources")
	require.True(t, retry.IsRateLimited, "held off, not scored")

	require.Equal(t, RouterErrorUnknown.Name, ClassifyError(nil, ChainFamilyTron, TransportREST, 200, "... This block does not exist").Name)
}

// TestTronServletErrorClassRows pins MAG-5449's verdicts by exception class. java-tron writes the
// class first ("class <name> : <message>", services/http/Util.java printErrorMsg), so the rows read
// the class token at the start and never the message after it. A class that is the request's own
// mistake ends at the first node and blames none; a contract that fails validation is the chain's
// answer; any other servlet error is retried on another provider and blames none.
func TestTronServletErrorClassRows(t *testing.T) {
	for _, tc := range []struct {
		message string
		want    *RouterError
	}{
		{"class org.tron.core.services.http.JsonFormat$ParseException : 1:12: Expected identifier. Found '}'", RouterErrorUserParseError},
		{"class org.tron.json.JSONException : Unexpected character ('}' (code 125))", RouterErrorUserParseError},
		{"class com.alibaba.fastjson.JSONException : syntax error, pos 1, line 1, column 2", RouterErrorUserParseError},
		{"class com.google.protobuf.InvalidProtocolBufferException : While parsing a protocol message, the input ended unexpectedly in the middle of a field.", RouterErrorUserInvalidParams},
		{`class java.lang.NumberFormatException : For input string: "abc"`, RouterErrorUserInvalidParams},
		{"class org.bouncycastle.util.encoders.DecoderException : exception decoding Hex string: invalid characters encountered in Hex string", RouterErrorUserInvalidParams},
		{"class java.security.InvalidParameterException : owner_address isn't set.", RouterErrorUserInvalidParams},
		{"class java.lang.IllegalArgumentException : events is deprecated", RouterErrorUserInvalidParams},
		{"class org.tron.core.exception.ContractValidateException : Validate TransferContract error, balance is not sufficient.", RouterErrorChainTxRejected},
		// GetBlockServlet's own two sentences, written without a class (Wallet.getBlock). A negative
		// block number is the request's mistake. The hash sentence is also what a node behind the
		// others answers for a new block's hash, so it is asked of another provider.
		{"num must be non-positive number.", RouterErrorUserInvalidParams},
		{"id must be legal block hash.", RouterErrorChainTronBlockHashNotHeld},
		{"class java.lang.NullPointerException : null", RouterErrorNodeUnrecognizedError},
		{"class org.tron.core.exception.StoreException : leveldb closed", RouterErrorNodeUnrecognizedError},
	} {
		for _, message := range []string{tc.message, "HTTP 200: " + tc.message} {
			got := ClassifyError(nil, ChainFamilyTron, TransportREST, 200, message)
			require.Equal(t, tc.want.Name, got.Name, message)
			require.False(t, got.EndpointAtFault(), "no servlet error blames the endpoint: %s", message)
			require.False(t, got.IsRateLimited(), message)
		}
	}
	require.False(t, RouterErrorUserParseError.Retryable, "the request's own mistake ends at the first node")
	require.False(t, RouterErrorUserInvalidParams.Retryable)
	require.True(t, RouterErrorNodeUnrecognizedError.Retryable, "another provider is asked")
}

// "id must be legal block hash." is a reply a row recognises on purpose (a node behind the others, or
// an id no block has), so the row names a verdict of its own, CHAIN_TRON_BLOCK_HASH_NOT_HELD, not
// NODE_UNRECOGNIZED_ERROR, which only an error no row recognises gets (the class catch-all). It
// carries every flag NODE_UNRECOGNIZED_ERROR gave the row: the relay reads the same retry, scoring
// and hold-off from it. Only its name and code differ, and errors.Is tells the two apart.
func TestTronBlockHashRowHasItsOwnVerdictWithTheFlagsItHad(t *testing.T) {
	const behind, servletError = "id must be legal block hash.", "class java.lang.NullPointerException : null"
	for _, message := range []string{behind, "HTTP 200: " + behind} {
		require.Same(t, RouterErrorChainTronBlockHashNotHeld, ClassifyError(nil, ChainFamilyTron, TransportREST, 200, message), message)
	}
	require.Same(t, RouterErrorNodeUnrecognizedError, ClassifyError(nil, ChainFamilyTron, TransportREST, 200, servletError),
		"a servlet error whose class no row names is an error no row recognises")

	// Every field but the name, the code, the description and RequestOrDataAnswer is the one the row
	// had. RequestOrDataAnswer is how a JSON-RPC 5xx's body counts (MAG-5674): the row's reply is about
	// the id the request names, and NODE_UNRECOGNIZED_ERROR cannot tell which it is.
	had, has := *RouterErrorNodeUnrecognizedError, *RouterErrorChainTronBlockHashNotHeld
	require.NotEqual(t, had.Code, has.Code)
	require.NotEqual(t, had.Name, has.Name)
	require.True(t, has.RequestOrDataAnswer, "the row's reply is about the id the request names")
	require.False(t, had.RequestOrDataAnswer, "NODE_UNRECOGNIZED_ERROR cannot tell which it is")
	has.Code, has.Name, has.Description, has.RequestOrDataAnswer = had.Code, had.Name, had.Description, had.RequestOrDataAnswer
	require.Equal(t, had, has, "the flags NODE_UNRECOGNIZED_ERROR gave the row")
	// So the relay reads the same flags from either reply: retried without blame, never a rate limit,
	// never the endpoint's fault, no hold-off. These are the flags a verdict's fields give; a reading
	// keyed to the verdict itself, as a rulebook class is, may tell the two apart.
	flagsOf := func(c NodeErrorClassification) [6]bool {
		return [6]bool{c.IsNonRetryable, c.IsUnsupportedMethod, c.IsRateLimited, c.IsDataScope, c.IsNodeCapability, c.IsNodeAtFault}
	}
	read := ClassifyNodeErrorForRetry(ChainFamilyTron, TransportREST, 200, behind)
	require.Equal(t, flagsOf(ClassifyNodeErrorForRetry(ChainFamilyTron, TransportREST, 200, servletError)), flagsOf(read))
	require.Equal(t, flagsOf(NodeErrorClassification{IsNodeCapability: true}), flagsOf(read))
	var hadResult, hasResult RelayResult
	hadResult.ApplyRouterErrorClassification(RouterErrorNodeUnrecognizedError)
	hasResult.ApplyRouterErrorClassification(RouterErrorChainTronBlockHashNotHeld)
	resultFlags := func(r RelayResult) [6]bool {
		return [6]bool{r.IsNonRetryable, r.IsUnsupportedMethod, r.IsRateLimited, r.IsDataScope, r.IsNodeCapability, r.IsNodeAtFault}
	}
	require.Equal(t, resultFlags(hadResult), resultFlags(hasResult), "a sender that holds the verdict sets the same flags")
	require.False(t, RouterErrorChainTronBlockHashNotHeld.EndpointAtFault())

	// A verdict of its own: registered once, by name and by code, and not NODE_UNRECOGNIZED_ERROR.
	registered, ok := RouterErrorByName("CHAIN_TRON_BLOCK_HASH_NOT_HELD")
	require.True(t, ok)
	require.Same(t, RouterErrorChainTronBlockHashNotHeld, registered)
	require.Same(t, RouterErrorChainTronBlockHashNotHeld, getRouterError(3380))
	require.NotErrorIs(t, RouterErrorChainTronBlockHashNotHeld, RouterErrorNodeUnrecognizedError)
}

// The class is read where java-tron writes it, first. The message after it is the request's text
// as often as not, and decides nothing: not another class named in it, and not the words the
// generic rows read.
func TestTronServletErrorClassRowsReadTheClassToken(t *testing.T) {
	for _, message := range []string{
		"class java.lang.NullPointerException : class java.lang.NumberFormatException : x",
		"class java.lang.NullPointerException : rate limit exceeded",
		"class java.lang.NullPointerException : method not allowed",
		"class java.lang.NullPointerException : Too many requests",
	} {
		got := ClassifyError(nil, ChainFamilyTron, TransportREST, 200, message)
		require.Equal(t, RouterErrorNodeUnrecognizedError.Name, got.Name, message)
		require.False(t, got.IsRateLimited(), message)
	}
	require.Equal(t, RouterErrorUnknown.Name,
		ClassifyError(nil, ChainFamilyTron, TransportREST, 200, `{"x":"class java.lang.NumberFormatException : y"}`).Name,
		"a class quoted inside other text is not a servlet error")
	require.Equal(t, RouterErrorUnknown.Name,
		ClassifyError(nil, ChainFamilyTron, TransportREST, 200, "the id must be legal block hash. or not").Name,
		"GetBlockServlet's sentences are matched whole")
}

// TestTronRateLimitRowIsTheRateLimitersWholeMessage: the rate limiter writes one message, and only
// that message is a rate limit. Another exception's message that holds the same words is not.
func TestTronRateLimitRowIsTheRateLimitersWholeMessage(t *testing.T) {
	for _, msg := range []string{
		"class java.lang.IllegalAccessException : lack of computing resources",
		"HTTP 200: class java.lang.IllegalAccessException : lack of computing resources",
	} {
		require.Equal(t, RouterErrorNodeRateLimited.Name, ClassifyError(nil, ChainFamilyTron, TransportREST, 200, msg).Name, msg)
	}
	for _, msg := range []string{
		"class java.lang.IllegalStateException : lack of computing resources",
		"class java.lang.Exception : not a lack of computing resources",
		"class java.lang.IllegalAccessException : lack of computing resources for this one",
	} {
		require.Equal(t, RouterErrorNodeUnrecognizedError.Name, ClassifyError(nil, ChainFamilyTron, TransportREST, 200, msg).Name, msg)
		require.False(t, ClassifyNodeErrorForRetry(ChainFamilyTron, TransportREST, 200, msg).IsRateLimited, msg)
	}
}

// The Tron row is Tier-2: another family's node error that happens to contain the same words is
// not classified by it.
func TestTronRowsAreTronOnly(t *testing.T) {
	for _, family := range []ChainFamily{ChainFamilyEVM, ChainFamilyCosmosSDK, ChainFamilyUnknown} {
		require.NotEqual(t, RouterErrorNodeRateLimited.Name,
			ClassifyError(nil, family, TransportREST, 200, "lack of computing resources").Name, family.String())
	}
}
