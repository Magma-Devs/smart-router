package common

import (
	"testing"

	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// MAG-5279: a not-found row is a verdict that declares C3 not_found, a registered one of a single
// family or a chain's own; every other verdict keeps failing over, the router's own CHAIN_*_NOT_FOUND
// included, since their rows also read a node that is behind or pruned.
func TestIsNotFoundRow(t *testing.T) {
	for _, tc := range []struct {
		name    string
		verdict *RouterError
		want    bool
	}{
		{"Solana -32009", RouterErrorChainSolanaMissingLongTerm, true},
		{"a chain's own not-found row", chainOwnVerdict("CHAIN_X_NOT_THERE", spectypes.ErrorClassC3, spectypes.ErrorReasonNotFound), true},

		{"Solana -32007, pruned", RouterErrorChainSolanaLedgerJump, false},
		// R&D ruling 12-09 (MAG-5279): not produced yet, garbage-collected, or not seen yet by this node.
		{"Starknet block not found (24), behind", RouterErrorChainStarknetBlockNotFound, false},
		{"Starknet transaction hash not found (29), behind", RouterErrorChainStarknetTxHashNotFound, false},
		{"NEAR UNKNOWN_BLOCK, pruned", RouterErrorChainNEARUnknownBlock, false},
		{"NEAR UNKNOWN_CHUNK, pruned", RouterErrorChainNEARUnknownChunk, false},
		{"Solana -32014, behind", RouterErrorChainSolanaBlockStatusUnavailable, false},
		{"bitcoind -8, method_off", RouterErrorChainBitcoinInvalidParameter, false},
		// MAG-5279: kept failing over until the product question on it is answered.
		{"bitcoind's other -5, pruned", RouterErrorChainBitcoinInvalidAddressOrKey, false},
		{"a chain's own behind row", chainOwnVerdict("CHAIN_X_BEHIND", spectypes.ErrorClassC3, spectypes.ErrorReasonBehind), false},
		{"the router's own block not found: also a height past the tip", RouterErrorChainBlockNotFound, false},
		{"the router's own transaction not found", RouterErrorChainTxNotFound, false},
		{"the router's own receipt not found", RouterErrorChainReceiptNotFound, false},
		{"a node that does not hold the data", RouterErrorNodeDataNotHeld, false},
		{"a caller's mistake", RouterErrorUserInvalidParams, false},
		{"no verdict", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, IsNotFoundRow(tc.verdict))
		})
	}
}

// MAG-6332: no verdict the not-found rule treats as the answer blames the endpoint. The relay
// processor settles every strike held for a read when it counts such a not-found (relaycore.
// WithNotFoundAnswerHook), and the sender holds a strike only for a verdict that blames the endpoint,
// which reads the same reply by the same rows: so the provider that gave the not-found is never
// struck for it. A spec row that names a registered verdict takes that verdict's class, and lava-specs
// validation holds a registered class to the router's flags (specvalidate, rule 4.1).
func TestNotFoundVerdictsNeverBlameTheEndpoint(t *testing.T) {
	var counted []string
	for _, routerError := range errorRegistry {
		if IsNotFoundRow(routerError) || IsNotFoundAnswer(ChainFamilyBitcoin, bitcoinRPCInvalidAddressOrKey, routerError) {
			counted = append(counted, routerError.Name)
			require.False(t, routerError.EndpointAtFault(), "%s blames the endpoint", routerError.Name)
		}
	}
	for _, name := range []string{"CHAIN_SOLANA_MISSING_LONG_TERM", "CHAIN_TX_NOT_FOUND", "CHAIN_BLOCK_NOT_FOUND"} {
		require.Contains(t, counted, name)
	}
	own := chainOwnVerdict("CHAIN_X_NOT_THERE", spectypes.ErrorClassC3, spectypes.ErrorReasonNotFound)
	require.True(t, IsNotFoundRow(own))
	require.False(t, own.EndpointAtFault(), "a chain's own not-found row")
	require.False(t, RouterErrorNodeDataNotHeld.EndpointAtFault(), "the verdict its sender files a flagged not-found under")
}

// Solana's -32009 reads as the not-found row by its code and by its text, and no longer as the
// caller's mistake: another provider is asked, and the endpoint is not blamed.
func TestSolanaMinus32009IsANotFoundRow(t *testing.T) {
	const message = "Slot 397535724 was skipped, or missing in long-term storage"
	for _, code := range []int{-32009, -32000} {
		verdict := ClassifyError(nil, ChainFamilySolana, TransportJsonRPC, code, message)
		require.Same(t, RouterErrorChainSolanaMissingLongTerm, verdict, "code %d", code)
		require.True(t, IsNotFoundRow(verdict))
		require.True(t, verdict.Retryable, "another provider is asked")
		require.False(t, verdict.EndpointAtFault(), "the endpoint is not blamed")
		class, ok := ClassOfFlags(verdict)
		require.True(t, ok)
		require.Equal(t, spectypes.ErrorClassC3, class, "not C2, the caller's")
	}
}
