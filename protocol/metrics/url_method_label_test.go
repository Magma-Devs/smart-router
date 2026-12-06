package metrics

import (
	"fmt"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// MAG-5258: the 16-character rule reads the names a request gives by URL, as relay_end's method
// does (requestNamedByURL): every REST name, and a Tendermint URI GET's, which the parser names
// with the path's leading slash ("Default-/unlisted_method/x"). Such a name is one path, never a
// batch, whatever it holds. A name from a body keeps the rule it had (defaultMethodShape): a
// Tendermint JSON-RPC method, a JSON-RPC or GraphQL one, a gRPC method.
func TestOnlyNamesGivenByURLReplaceSegmentsOf16OrMoreCharacters(t *testing.T) {
	m := newTestMetricsManager(t)
	// COSMOSHUB's REST and Tendermint RPC endpoints registered their route words, as they do at boot.
	m.RegisterRouteWords("COSMOSHUB", spectypes.APIInterfaceRest, []string{"cosmos", "distribution", "v1beta1", "delegators", "withdraw_address"})
	m.RegisterRouteWords("COSMOSHUB", spectypes.APIInterfaceTendermintRPC, []string{"consensus_params", "broadcast_tx_commit"})

	const address = "cosmos1vqpjljwsynsn58dugz0w8ut7kun7t8ls2qkmsq"
	for _, tc := range []struct{ apiInterface, raw, label string }{
		// REST: the 16-character rule, the route words kept.
		{spectypes.APIInterfaceRest, "/cosmos/distribution/v1beta1/delegators/" + address + "/withdraw_address", "/cosmos/distribution/v1beta1/delegators/{}/withdraw_address"},
		{spectypes.APIInterfaceRest, "/cosmos.bank.v1beta1.Query/AllBalancesX", "/{}/AllBalancesX"},
		// REST is never a batch: a path that holds "&" is a path, and its long segment is a value.
		{spectypes.APIInterfaceRest, "/v1/accounts/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t&x/transactions", "/v1/accounts/{}/transactions"},
		// A Tendermint URI GET: its name has the path's leading slash, and "&" in it is part of the path.
		{spectypes.APIInterfaceTendermintRPC, "/unlisted_method/" + address + "/x", "/unlisted_method/{}/x"},
		{spectypes.APIInterfaceTendermintRPC, "/unlisted&" + address, "/{}"},
		{spectypes.APIInterfaceTendermintRPC, "/unlisted_method/" + address + "&x/y", "/unlisted_method/{}/y"},
		{spectypes.APIInterfaceTendermintRPC, "/consensus_params/x", "/consensus_params/x"},
		{spectypes.APIInterfaceTendermintRPC, "/broadcast_tx_commit/12345", "/broadcast_tx_commit/{}"},
		// A Tendermint JSON-RPC body's method: a name, kept as main keeps it, however long.
		{spectypes.APIInterfaceTendermintRPC, "dump_consensus_state_v2", "dump_consensus_state_v2"},
		{spectypes.APIInterfaceTendermintRPC, "unlisted_method_of_twenty_nine", "unlisted_method_of_twenty_nine"},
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
		label := m.normalizeMethodLabelFor("COSMOSHUB", tc.apiInterface, defaultName(tc.raw))
		require.Equal(t, defaultName(tc.label), label, "%s %s", tc.apiInterface, tc.raw)
		require.NotContains(t, label, address, "%s %s: no address in a label", tc.apiInterface, tc.raw)
		require.False(t, strings.HasPrefix(label, BatchMethodPrefix), "%s %s: one request, not a batch", tc.apiInterface, tc.raw)
	}
}

// A Tendermint batch is JSON-RPC in a body: its name keeps its batch signature, as on main.
func TestATendermintBatchKeepsItsSignature(t *testing.T) {
	m := newTestMetricsManager(t)
	for _, name := range []string{
		"status" + batchMethodSeparator + defaultName("not_a_method_of_twenty_two"),
		defaultName("not_a_method") + batchMethodSeparator + "status",
	} {
		label := m.normalizeMethodLabelFor("COSMOSHUB", spectypes.APIInterfaceTendermintRPC, name)
		require.Equal(t, m.normalizeMethodLabel("COSMOSHUB", name), label, name)
		require.True(t, strings.HasPrefix(label, BatchMethodPrefix), "%s is labelled %s", name, label)
	}
}

// REST route elements are kept: a short one by its length, a longer one because the chain's spec
// names it. A value beside them is replaced, digits whatever their length.
func TestAnUnmatchedRESTPathKeepsItsRouteElements(t *testing.T) {
	m := newTestMetricsManager(t)
	rest := spectypes.APIInterfaceRest
	m.RegisterRouteWords("APT1", rest, []string{"estimate_gas_price", "encode_submission"})
	m.RegisterRouteWords("TRX", rest, []string{"gettriggerinputforshieldedtrc20contract"})
	for _, tc := range []struct{ spec, raw, label string }{
		{"TEZOS", "/v1", "/v1"},
		{"TEZOS", "/v1beta1/blocks", "/v1beta1/blocks"},
		{"TEZOS", "/chains/main/blocks/head/header/", "/chains/main/blocks/head/header/"},
		{"TEZOS", "/chains/main/blocks/9427283/header/", "/chains/main/blocks/{}/header/"},
		{"APT1", "/v1/ledger_info", "/v1/ledger_info"},
		{"APT1", "/estimate_gas_price", "/estimate_gas_price"},
		{"APT1", "/transactions/encode_submission", "/transactions/encode_submission"},
		{"APT1", "/accounts/0x1/resources", "/accounts/{}/resources"},
		{"TRX", "/wallet/getnowblock", "/wallet/getnowblock"},
		{"TRX", "/wallet/gettriggerinputforshieldedtrc20contract", "/wallet/gettriggerinputforshieldedtrc20contract"},
		{"TRX", "/robots.txt", "/robots.txt"},
		{"TRX", "/", "/"},
	} {
		require.Equal(t, defaultName(tc.label), m.normalizeMethodLabelFor(tc.spec, rest, defaultName(tc.raw)), "%s %s", tc.spec, tc.raw)
	}
}

// The flood the budget exists for: every block number of one REST path folds into one shape, so
// the cap never binds.
func TestARESTFloodOfValuesIsOneShape(t *testing.T) {
	m := newTestMetricsManager(t)
	distinct := map[string]struct{}{}
	for i := range maxDefaultMethodsPerSpec * 10 {
		distinct[m.normalizeMethodLabelFor("TEZOS", spectypes.APIInterfaceRest, defaultName(fmt.Sprintf("/chains/main/blocks/%d/header/", i)))] = struct{}{}
	}
	require.Equal(t, map[string]struct{}{defaultName("/chains/main/blocks/{}/header/"): {}}, distinct)
}

// The shape is idempotent, so recorders that delegate to one another may each normalize it, and a
// name already collapsed passes through.
func TestURLMethodLabelIsIdempotent(t *testing.T) {
	m := newTestMetricsManager(t)
	m.RegisterRouteWords("COSMOSHUB", spectypes.APIInterfaceRest, []string{"withdraw_address"})
	for _, apiInterface := range []string{spectypes.APIInterfaceRest, spectypes.APIInterfaceTendermintRPC} {
		for _, raw := range []string{
			"/cosmos/distribution/v1beta1/delegators/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t/withdraw_address",
			"/unlisted_method/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t&x/y",
			"/a&b",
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

// smartrouter_batch_size counts a batch's elements, and a name given by URL is never a batch: a
// REST path or a Tendermint URI that holds "&" is not observed, on a relay's end or on a cache
// hit. A Tendermint JSON-RPC batch is.
func TestANameGivenByURLNeverFeedsTheBatchSizeHistogram(t *testing.T) {
	batchSizeSamples := func(t *testing.T, registry *prometheus.Registry, apiInterface string) uint64 {
		t.Helper()
		families, err := registry.Gather()
		require.NoError(t, err)
		var count uint64
		for _, family := range families {
			if family.GetName() != "smartrouter_batch_size" {
				continue
			}
			for _, metric := range family.GetMetric() {
				for _, pair := range metric.GetLabel() {
					if pair.GetName() == "apiInterface" && pair.GetValue() == apiInterface {
						count += metric.GetHistogram().GetSampleCount()
					}
				}
			}
		}
		return count
	}

	for _, tc := range []struct {
		apiInterface, name string
		observed           uint64
	}{
		{spectypes.APIInterfaceRest, defaultName("/v1/accounts/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t&x/transactions"), 0},
		{spectypes.APIInterfaceTendermintRPC, defaultName("/unlisted&cosmos1vqpjljwsynsn58dugz0w8ut7kun7t8ls2qkmsq"), 0},
		{spectypes.APIInterfaceTendermintRPC, "status" + batchMethodSeparator + defaultName("not_a_method"), 2},
	} {
		t.Run(tc.apiInterface+" "+tc.name, func(t *testing.T) {
			registry := prometheus.NewRegistry()
			m := NewSmartRouterMetricsManager(SmartRouterMetricsManagerOptions{Registry: registry})
			m.RecordDirectRelayEnd("COSMOSHUB", tc.apiInterface, "node-1", tc.name, 1, RelayOutcomeSuccess, &RelayMetrics{})
			m.RecordCacheHitRequest("COSMOSHUB", tc.apiInterface, tc.name, &RelayMetrics{})
			require.Equal(t, tc.observed, batchSizeSamples(t, registry, tc.apiInterface))
		})
	}
}

// The method label written beside function (AliasMethod) copies function's value as it is scraped,
// so an unmatched name given by URL reads its shape under both names, and its address under neither.
func TestTheMethodLabelBesideFunctionReadsTheSameShape(t *testing.T) {
	registry := prometheus.NewRegistry()
	m := NewSmartRouterMetricsManager(SmartRouterMetricsManagerOptions{Registry: registry})
	const address = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
	const shape = "Default-/v1/accounts/{}/transactions"
	m.RecordDirectRelayStart("TRX", spectypes.APIInterfaceRest, "node-1", defaultName("/v1/accounts/"+address+"/transactions"))
	m.RecordDirectRelayEnd("TRX", spectypes.APIInterfaceRest, "node-1", defaultName("/v1/accounts/"+address+"/transactions"), 1, RelayOutcomeSuccess, &RelayMetrics{})
	m.RecordRouterEndToEndLatency("TRX", spectypes.APIInterfaceRest, defaultName("/v1/accounts/"+address+"/transactions"), 1)

	families, err := registry.Gather()
	require.NoError(t, err)
	aliased := 0
	for _, family := range families {
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, pair := range metric.GetLabel() {
				labels[pair.GetName()] = pair.GetValue()
				require.NotContains(t, pair.GetValue(), address, "%s{%s}", family.GetName(), pair.GetName())
			}
			if function, ok := labels["function"]; ok && labels["spec"] == "TRX" {
				require.Equal(t, shape, function, family.GetName())
				require.Equal(t, function, labels["method"], "%s writes method beside function", family.GetName())
				aliased++
			}
		}
	}
	require.Positive(t, aliased, "a family with function and method recorded the request")
}
