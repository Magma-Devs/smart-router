package common

import (
	"testing"

	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// An entry is a verdict that declares a class, with the lava-specs change that gives its rows the
// class: one that declares none takes no class-less allowance, since its rows give none already.
func TestRowClassesPendingInLavaSpecsDeclareAClass(t *testing.T) {
	for name, reason := range RowClassesPendingInLavaSpecs {
		routerError, registered := RouterErrorByName(name)
		require.True(t, registered, "%s is a registered verdict", name)
		require.NotEmpty(t, routerError.Class, "%s declares no class", name)
		require.NotEmpty(t, reason, "%s needs the lava-specs change that gives its rows the class", name)
	}
}

// The lava-specs check reports an entry once no class-less row naming it is left, and only then. It
// reads its own list, so the test holds when RowClassesPendingInLavaSpecs is empty.
func TestStaleRowClassesPending(t *testing.T) {
	const name = "CHAIN_SOLANA_MISSING_LONG_TERM"
	pending := map[string]string{name: "a lava-specs change"}
	pendingCatalog := func(rows ...*spectypes.ErrorRow) map[string]spectypes.Spec {
		return map[string]spectypes.Spec{"SOLANA": {Index: "SOLANA", Errors: &spectypes.ErrorsSection{SchemaVersion: 1, Rows: rows}}}
	}

	require.Empty(t, staleRowClassesPending(pendingCatalog(
		&spectypes.ErrorRow{ID: "solana.a", Error: name},
		&spectypes.ErrorRow{ID: "solana.b", Error: name, Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonNotFound},
	), pending), "one class-less row is left: the entry still covers it")
	require.Equal(t, []string{name}, staleRowClassesPending(pendingCatalog(
		&spectypes.ErrorRow{ID: "solana.a", Error: name, Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonNotFound},
	), pending), "every row gives the class: the entry goes")
	require.Equal(t, []string{name}, staleRowClassesPending(pendingCatalog(), pending), "no row names it")
	require.Empty(t, staleRowClassesPending(pendingCatalog(), nil), "an empty list has nothing to report")
}
