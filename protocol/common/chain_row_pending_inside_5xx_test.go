package common

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestChainRowPendingInsideA5xx_SolanasHeldRowsOnly_MAG5248: Solana's -32010 row waits for a ruling
// inside a 5xx. Solana's -32009 rows (by code and by message) are no longer held: MAG-5279 made them
// retryable not-found rows. The same -32010 is Nethermind's "AlreadyKnown" on EVM, which is no Solana row, and
// another Solana row is not held.
func TestChainRowPendingInsideA5xx_SolanasHeldRowsOnly_MAG5248(t *testing.T) {
	solana := FamilyScope(ChainFamilySolana)
	require.True(t, ChainRowPendingInsideA5xx(solana, -32010, "excluded from account secondary indexes; this RPC method unavailable for key"))
	require.False(t, ChainRowPendingInsideA5xx(solana, -32009, "Slot 1 was skipped, or missing in long-term storage"), "a not-found row since MAG-5279")
	require.False(t, ChainRowPendingInsideA5xx(solana, -32000, "Slot 1 was skipped, or missing in long-term storage"), "-32009's message row, a not-found row since MAG-5279")
	require.False(t, ChainRowPendingInsideA5xx(solana, -32016, "Minimum context slot has not been reached"))
	require.False(t, ChainRowPendingInsideA5xx(solana, -32002, "Transaction simulation failed: slot missing in long-term storage"),
		"the simulation row reads it first: the held message row does not hold it")
	require.False(t, ChainRowPendingInsideA5xx(FamilyScope(ChainFamilyEVM), -32010, "AlreadyKnown"))
	require.False(t, ChainRowPendingInsideA5xx(FamilyScope(ChainFamilyEVM), -32009, "missing in long-term storage"))
	require.False(t, ChainRowPendingInsideA5xx(FamilyScope(ChainFamilyUnknown), -32010, "excluded from account secondary indexes"))
}

// TestRowsPendingInsideA5xx_EachIsARowOfItsFamily_MAG5248: every held entry is a row of its family's
// table, named by that row's own matcher (the same code, or the same text), and holds a reply that
// row reads. An entry no row has would hold nothing, and the router would read the reply by its row
// inside a 5xx without anyone noticing.
func TestRowsPendingInsideA5xx_EachIsARowOfItsFamily_MAG5248(t *testing.T) {
	require.NotEmpty(t, rowsPendingInsideA5xx)
	for family, held := range rowsPendingInsideA5xx {
		scope := FamilyScope(family)
		for _, matcher := range held {
			row := slices.IndexFunc(chainErrorMappings[family], func(mapping errorMapping) bool { return sameErrorMatcher(matcher)(mapping.Matcher) })
			require.GreaterOrEqual(t, row, 0, "%s: %#v is no row of the family's table", family, matcher)

			var code int
			var message string
			switch m := matcher.(type) {
			case codeEqualsMatcher:
				code = m.code
			case messageContainsMatcher:
				message = m.substring
			default:
				t.Fatalf("%s: %#v: a held row is named by its code or its text", family, matcher)
			}
			require.Same(t, chainErrorMappings[family][row].RouterError, ChainRowVerdictIn(scope, code, message),
				"%s: %#v: the family's table reads such a reply by this row", family, matcher)
			require.True(t, ChainRowPendingInsideA5xx(scope, code, message), "%s: %#v: and the row holds it", family, matcher)
		}
	}
}
