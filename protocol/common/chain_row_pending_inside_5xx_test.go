package common

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestChainRowPendingInsideA5xx_SolanasMinus32010Only_MAG5248: only Solana's -32010 row waits for a
// ruling inside a 5xx. The same code is Nethermind's "AlreadyKnown" on EVM, which is no Solana row,
// and Solana's -32009 is not held (MAG-5279 makes it a retryable not-found row).
func TestChainRowPendingInsideA5xx_SolanasMinus32010Only_MAG5248(t *testing.T) {
	require.True(t, ChainRowPendingInsideA5xx(FamilyScope(ChainFamilySolana), -32010, "excluded from account secondary indexes; this RPC method unavailable for key"))
	require.False(t, ChainRowPendingInsideA5xx(FamilyScope(ChainFamilySolana), -32009, "Slot 1 was skipped, or missing in long-term storage"))
	require.False(t, ChainRowPendingInsideA5xx(FamilyScope(ChainFamilyEVM), -32010, "AlreadyKnown"))
	require.False(t, ChainRowPendingInsideA5xx(FamilyScope(ChainFamilyUnknown), -32010, "excluded from account secondary indexes"))
}
