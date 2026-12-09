package metrics

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// A name the caller made up that is longer than every api name its spec lists is no listed method and
// no near miss of one: its label is Default-other, before admission, on an interface that names the
// method in the request and on REST alike. The budget bounds how many unmatched names a spec keeps;
// this bounds how long one is. A name no longer than the longest listed one keeps its row, and a
// collapsed name spends no budget.
func TestAnUnmatchedNameLongerThanEveryListedNameIsOther(t *testing.T) {
	m := newTestMetricsManager(t)
	grpc, rest := spectypes.APIInterfaceGrpc, spectypes.APIInterfaceRest
	const listed = "routertest.undescribed.v1.Query/Get" // GRPCTEST's longest listed name
	m.RegisterLongestListedMethod("GRPCTEST", len(listed))
	m.RegisterLongestListedMethod("GRPCTEST", len("Query/Get")) // registering again keeps the longest
	m.RegisterLongestListedMethod("GRPCTEST", 0)                // a spec that lists nothing lowers nothing

	for _, madeUp := range []string{listed + strings.Repeat("x", 60*1024), listed + "x"} {
		require.Equal(t, DefaultMethodOther, m.normalizeMethodLabelFor("GRPCTEST", grpc, defaultName(madeUp)), "%d bytes", len(madeUp))
	}
	sameLength := "routertest.undescribed.v1.Query/Got"
	require.Equal(t, defaultName(sameLength), m.normalizeMethodLabelFor("GRPCTEST", grpc, defaultName(sameLength)), "a typo as long as a listed name keeps its row")
	for i := range MaxDefaultMethodsPerSpec - 1 {
		name := fmt.Sprintf("Query/T%d", i)
		require.Equal(t, defaultName(name), m.normalizeMethodLabelFor("GRPCTEST", grpc, defaultName(name)), "the collapsed names spent no budget")
	}

	// On REST the path's label shape is measured: a value segment replaced by {} does not count
	// against it, a path of short segments does.
	m.RegisterLongestListedMethod("COSMOSHUB", len("/cosmos/bank/v1beta1/balances/{address}"))
	require.Equal(t, defaultName("/cosmos/bank/v1beta1/balances/{}"),
		m.normalizeMethodLabelFor("COSMOSHUB", rest, defaultName("/cosmos/bank/v1beta1/balances/cosmos1vqpjljwsynsn58dugz0w8ut7kun7t8ls2qkmsq")))
	require.Equal(t, DefaultMethodOther, m.normalizeMethodLabelFor("COSMOSHUB", rest, defaultName(strings.Repeat("/a", 30*1024))))
}
