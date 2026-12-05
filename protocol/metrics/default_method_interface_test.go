package metrics

import (
	"testing"

	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// MAG-5258's 16-character rule is the REST chapter's, so it reads REST labels only. A chain that
// serves REST and gRPC (COSMOSHUB) registers REST route words, and an unmatched gRPC method is
// labelled by its own path ("Default-/pkg.Service/Method"); that label keeps the rule every
// interface but REST has: a segment is a value when it is digits, 0x hex, or 43 or more of an
// identifier's characters with a digit. Tendermint URI and GraphQL names are never a path (the
// URI's leading slash is dropped, a GraphQL root field is a name), so neither rule touches them.
func TestOnlyRESTLabelsReplaceSegmentsOf16OrMoreCharacters(t *testing.T) {
	m := newTestMetricsManager(t)
	// COSMOSHUB's REST endpoint registered its route words, as it does at boot.
	m.RegisterRouteWords("COSMOSHUB", []string{"cosmos", "bank", "v1beta1", "balances", "withdraw_address"})

	for _, tc := range []struct{ apiInterface, raw, label string }{
		// gRPC: service names of 16 to 42 characters stay, as on main.
		{spectypes.APIInterfaceGrpc, "/cosmos.bank.v1beta1.Query/AllBalancesX", "/cosmos.bank.v1beta1.Query/AllBalancesX"},
		{spectypes.APIInterfaceGrpc, "/pkg.v1.LongServiceNameHere/Method", "/pkg.v1.LongServiceNameHere/Method"},
		{spectypes.APIInterfaceGrpc, "/cosmos.staking.v1beta1.Query/ValidatorDelegationsByAddressX", "/cosmos.staking.v1beta1.Query/ValidatorDelegationsByAddressX"},
		// gRPC: what main replaced it still replaces.
		{spectypes.APIInterfaceGrpc, "/pkg.v1.Svc/BKiHLREqU3JkXfzEDYAkmmfX48gBDtYqbugTxCcv9YrK1H1EAy", "/pkg.v1.Svc/{}"},
		{spectypes.APIInterfaceGrpc, "/pkg.v1.Svc/12345", "/pkg.v1.Svc/{}"},
		// JSON-RPC: a method name a caller wrote as a path keeps main's rule too.
		{spectypes.APIInterfaceJsonRPC, "/v1/accounts/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t/transactions", "/v1/accounts/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t/transactions"},
		// Tendermint URI and GraphQL names are not paths: untouched, however long.
		{spectypes.APIInterfaceTendermintRPC, "block_resultsTR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t", "block_resultsTR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"},
		{spectypes.APIInterfaceGraphQL, "someVeryLongRootFieldNameNoSpecHas", "someVeryLongRootFieldNameNoSpecHas"},
		// REST on the same chain: the 16-character rule, the route words kept.
		{spectypes.APIInterfaceRest, "/cosmos.bank.v1beta1.Query/AllBalancesX", "/{}/AllBalancesX"},
		{spectypes.APIInterfaceRest, "/cosmos/distribution/v1beta1/delegators/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t/withdraw_address", "/cosmos/distribution/v1beta1/delegators/{}/withdraw_address"},
	} {
		require.Equal(t, defaultName(tc.label), m.normalizeMethodLabel("COSMOSHUB", tc.apiInterface, defaultName(tc.raw)), "%s %s", tc.apiInterface, tc.raw)
	}
}
