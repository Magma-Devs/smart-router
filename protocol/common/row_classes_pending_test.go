package common

import (
	"testing"

	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// An entry is a verdict that declares a class, with the lava-specs change that gives its rows the
// class: one that declares none takes no class-less allowance, since its rows give none already.
func TestRowClassesPendingInLavaSpecsDeclareAClass(t *testing.T) {
	require.NotEmpty(t, RowClassesPendingInLavaSpecs)
	for routerError, reason := range RowClassesPendingInLavaSpecs {
		require.NotEmpty(t, routerError.Class, "%s declares no class", routerError.Name)
		registered, ok := RouterErrorByName(routerError.Name)
		require.True(t, ok)
		require.Same(t, registered, routerError, "%s is the registry's own definition", routerError.Name)
		require.NotEmpty(t, reason, "%s needs the lava-specs change that gives its rows the class", routerError.Name)
	}
}

// The lava-specs check reports an entry once no class-less row naming it is left, and only then.
func TestStaleRowClassesPending(t *testing.T) {
	name := RouterErrorChainSolanaMissingLongTerm.Name
	catalog := func(rows ...*spectypes.ErrorRow) map[string]spectypes.Spec {
		return map[string]spectypes.Spec{"SOLANA": {Index: "SOLANA", Errors: &spectypes.ErrorsSection{SchemaVersion: 1, Rows: rows}}}
	}

	require.Empty(t, staleRowClassesPending(catalog(
		&spectypes.ErrorRow{ID: "solana.a", Error: name},
		&spectypes.ErrorRow{ID: "solana.b", Error: name, Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonNotFound},
	)), "one class-less row is left: the entry still covers it")
	require.Equal(t, []string{name}, staleRowClassesPending(catalog(
		&spectypes.ErrorRow{ID: "solana.a", Error: name, Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonNotFound},
	)), "every row gives the class: the entry goes")
	require.Equal(t, []string{name}, staleRowClassesPending(catalog()), "no row names it")
}
