package common

import (
	"testing"

	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// An entry is a registered verdict that declares a class, whose rows in lava-specs main give another
// class or reason, with the lava-specs change that gives them the registered one.
func TestRowClassesPendingInLavaSpecsDeclareAClass(t *testing.T) {
	for name, pending := range RowClassesPendingInLavaSpecs {
		routerError, registered := RouterErrorByName(name)
		require.True(t, registered, "%s is a registered verdict", name)
		require.NotEmpty(t, routerError.Class, "%s declares no class", name)
		require.False(t, pending.Class == routerError.Class && pending.Reason == routerError.Reason,
			"%s: what lava-specs main's rows give is what the router declares, so nothing is pending", name)
		require.NotEmpty(t, pending.Change, "%s needs the lava-specs change that gives its rows the class", name)
	}
}

// The lava-specs check reports an entry once no row giving what it says is left, and only then. It
// reads its own list, so the test holds when RowClassesPendingInLavaSpecs is empty.
func TestStaleRowClassesPending(t *testing.T) {
	const classLess, oldReason = "CHAIN_X_CLASS_LESS", "CHAIN_X_OLD_REASON"
	pending := map[string]RowClassPending{
		classLess: {Change: "a lava-specs change"},
		oldReason: {Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonNotFound, Change: "a lava-specs change"},
	}
	pendingCatalog := func(rows ...*spectypes.ErrorRow) map[string]spectypes.Spec {
		return map[string]spectypes.Spec{"X": {Index: "X", Errors: &spectypes.ErrorsSection{SchemaVersion: 1, Rows: rows}}}
	}

	require.Empty(t, staleRowClassesPending(pendingCatalog(
		&spectypes.ErrorRow{ID: "x.a", Error: classLess},
		&spectypes.ErrorRow{ID: "x.b", Error: classLess, Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonNotFound},
		&spectypes.ErrorRow{ID: "x.c", Error: oldReason, Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonNotFound},
		&spectypes.ErrorRow{ID: "x.d", Error: oldReason, Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonPruned},
	), pending), "a row giving what each entry says is left: both still cover it")
	require.Equal(t, []string{classLess, oldReason}, staleRowClassesPending(pendingCatalog(
		&spectypes.ErrorRow{ID: "x.a", Error: classLess, Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonNotFound},
		&spectypes.ErrorRow{ID: "x.c", Error: oldReason, Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonPruned},
	), pending), "every row gives the registered class: both entries go")
	require.Equal(t, []string{classLess, oldReason}, staleRowClassesPending(pendingCatalog(), pending), "no row names them")
	require.Empty(t, staleRowClassesPending(pendingCatalog(), nil), "an empty list has nothing to report")
}
