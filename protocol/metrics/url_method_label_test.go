package metrics

import (
	"testing"

	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// MAG-5258: the 16-character rule reads the names a request gives by URL, as relay_end's method
// does (requestNamedByURL): REST paths, and Tendermint RPC names. A Tendermint URI GET's unmatched
// name has its leading slash dropped (unlisted_method/<value>/x), so the rule splits on "/" either
// way; a Tendermint JSON-RPC body's name cannot be told apart from it where the label is written, so
// every unmatched Tendermint RPC name is read as a path. JSON-RPC, GraphQL and gRPC name methods, not
// paths, and keep the rule they had (defaultMethodShape): a segment is a value only when it is
// digits, 0x hex, or 43 or more of an identifier's characters with a digit.
func TestOnlyNamesGivenByURLReplaceSegmentsOf16OrMoreCharacters(t *testing.T) {
	m := newTestMetricsManager(t)
	// COSMOSHUB's REST and Tendermint RPC endpoints registered their route words, as they do at boot.
	m.RegisterRouteWords("COSMOSHUB", spectypes.APIInterfaceRest, []string{"cosmos", "distribution", "v1beta1", "delegators", "withdraw_address"})
	m.RegisterRouteWords("COSMOSHUB", spectypes.APIInterfaceTendermintRPC, []string{"consensus_params", "broadcast_tx_commit"})

	for _, tc := range []struct{ apiInterface, raw, label string }{
		// REST: the 16-character rule, the route words kept.
		{spectypes.APIInterfaceRest, "/cosmos/distribution/v1beta1/delegators/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t/withdraw_address", "/cosmos/distribution/v1beta1/delegators/{}/withdraw_address"},
		{spectypes.APIInterfaceRest, "/cosmos.bank.v1beta1.Query/AllBalancesX", "/{}/AllBalancesX"},
		// REST is never a batch: a path that holds "&" is a path, and its long segment is a value.
		{spectypes.APIInterfaceRest, "/v1/accounts/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t&x/transactions", "/v1/accounts/{}/transactions"},
		// Tendermint RPC: a URI's name has no leading slash, and is split all the same.
		{spectypes.APIInterfaceTendermintRPC, "unlisted_method/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t/x", "unlisted_method/{}/x"},
		{spectypes.APIInterfaceTendermintRPC, "unlisted_method_of_twenty_six", "{}"},
		{spectypes.APIInterfaceTendermintRPC, "consensus_params/x", "consensus_params/x"},
		{spectypes.APIInterfaceTendermintRPC, "broadcast_tx_commit/12345", "broadcast_tx_commit/{}"},
		{spectypes.APIInterfaceTendermintRPC, "status_v2", "status_v2"},
		// gRPC: service names of 16 to 42 characters stay, as on main; what main replaced it still does.
		{spectypes.APIInterfaceGrpc, "/cosmos.bank.v1beta1.Query/AllBalancesX", "/cosmos.bank.v1beta1.Query/AllBalancesX"},
		{spectypes.APIInterfaceGrpc, "/pkg.v1.LongServiceNameHere/Method", "/pkg.v1.LongServiceNameHere/Method"},
		{spectypes.APIInterfaceGrpc, "/pkg.v1.Svc/BKiHLREqU3JkXfzEDYAkmmfX48gBDtYqbugTxCcv9YrK1H1EAy", "/pkg.v1.Svc/{}"},
		{spectypes.APIInterfaceGrpc, "/pkg.v1.Svc/12345", "/pkg.v1.Svc/{}"},
		// JSON-RPC: a method a caller wrote as a path keeps main's rule; GraphQL names are names.
		{spectypes.APIInterfaceJsonRPC, "/v1/accounts/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t/transactions", "/v1/accounts/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t/transactions"},
		{spectypes.APIInterfaceJsonRPC, "eth_notAMethodOfTwentySix", "eth_notAMethodOfTwentySix"},
		{spectypes.APIInterfaceGraphQL, "someVeryLongRootFieldNameNoSpecHas", "someVeryLongRootFieldNameNoSpecHas"},
	} {
		require.Equal(t, defaultName(tc.label), m.normalizeMethodLabelFor("COSMOSHUB", tc.apiInterface, defaultName(tc.raw)), "%s %s", tc.apiInterface, tc.raw)
	}
}

// A Tendermint RPC batch is JSON-RPC in a body, so its name keeps its batch signature.
func TestATendermintBatchKeepsItsSignature(t *testing.T) {
	m := newTestMetricsManager(t)
	name := "status" + batchMethodSeparator + defaultName("not_a_method_of_twenty_two")
	require.Equal(t, m.normalizeMethodLabel("COSMOSHUB", name), m.normalizeMethodLabelFor("COSMOSHUB", spectypes.APIInterfaceTendermintRPC, name))
	require.Contains(t, m.normalizeMethodLabelFor("COSMOSHUB", spectypes.APIInterfaceTendermintRPC, name), BatchMethodPrefix)
}

// The shape is idempotent, so recorders that delegate to one another may each normalize it, and a
// name already collapsed passes through.
func TestURLMethodLabelIsIdempotent(t *testing.T) {
	m := newTestMetricsManager(t)
	m.RegisterRouteWords("COSMOSHUB", spectypes.APIInterfaceRest, []string{"withdraw_address"})
	for _, apiInterface := range []string{spectypes.APIInterfaceRest, spectypes.APIInterfaceTendermintRPC} {
		for _, raw := range []string{
			"/cosmos/distribution/v1beta1/delegators/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t/withdraw_address",
			"unlisted_method/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t/x",
		} {
			once := m.normalizeMethodLabelFor("COSMOSHUB", apiInterface, defaultName(raw))
			require.Equal(t, once, m.normalizeMethodLabelFor("COSMOSHUB", apiInterface, once), "%s %s", apiInterface, raw)
		}
		require.Equal(t, DefaultMethodOther, m.normalizeMethodLabelFor("COSMOSHUB", apiInterface, DefaultMethodOther))
	}
}

// normalizeMethodLabel keeps its signature and its rule, the one names not given by URL follow:
// an open change that calls it with a spec and a name builds and reads labels as before.
func TestNormalizeMethodLabelKeepsTheRuleOfNamesNotGivenByURL(t *testing.T) {
	m := newTestMetricsManager(t)
	raw := defaultName("/v1/accounts/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t/transactions")
	require.Equal(t, raw, m.normalizeMethodLabel("COSMOSHUB", raw))
}
