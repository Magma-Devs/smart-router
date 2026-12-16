package metrics

import (
	"fmt"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// MAG-5258: the 16-character rule reads the names a request gives by URL, as relay_end's method
// does (requestNamedByURL): every REST name. Such a name is one path, never a batch, whatever it
// holds. Every other name keeps the rule it had (defaultMethodShape): a JSON-RPC or GraphQL
// method, a gRPC method, and every Tendermint RPC method, a URI GET's included, whose name the
// parser gives as it gives a JSON-RPC body's.
func TestOnlyRESTNamesReplaceSegmentsOf16OrMoreCharacters(t *testing.T) {
	m := newTestMetricsManager(t)
	// COSMOSHUB's REST endpoint registered its route words, as it does at boot.
	m.RegisterRouteWords("COSMOSHUB", spectypes.APIInterfaceRest, []string{"cosmos", "distribution", "v1beta1", "delegators", "withdraw_address"})

	const address = "cosmos1vqpjljwsynsn58dugz0w8ut7kun7t8ls2qkmsq"
	for _, tc := range []struct{ apiInterface, raw, label string }{
		// REST: the 16-character rule, the route words kept.
		{spectypes.APIInterfaceRest, "/cosmos/distribution/v1beta1/delegators/" + address + "/withdraw_address", "/cosmos/distribution/v1beta1/delegators/{}/withdraw_address"},
		{spectypes.APIInterfaceRest, "/cosmos.bank.v1beta1.Query/AllBalancesX", "/{}/AllBalancesX"},
		// REST is never a batch: a path that holds "&" is a path, and its long segment is a value.
		{spectypes.APIInterfaceRest, "/v1/accounts/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t&x/transactions", "/v1/accounts/{}/transactions"},
		// gRPC: service names of 16 to 42 characters stay, as on main; what main replaced it still does.
		{spectypes.APIInterfaceGrpc, "/cosmos.bank.v1beta1.Query/AllBalancesX", "/cosmos.bank.v1beta1.Query/AllBalancesX"},
		{spectypes.APIInterfaceGrpc, "/pkg.v1.LongServiceNameHere/Method", "/pkg.v1.LongServiceNameHere/Method"},
		{spectypes.APIInterfaceGrpc, "/pkg.v1.Svc/BKiHLREqU3JkXfzEDYAkmmfX48gBDtYqbugTxCcv9YrK1H1EAy", "/pkg.v1.Svc/{}"},
		{spectypes.APIInterfaceGrpc, "/pkg.v1.Svc/12345", "/pkg.v1.Svc/{}"},
		// JSON-RPC: a method a caller wrote as a path keeps main's rule, cut to 64 bytes as every
		// unlisted name off REST and Tendermint RPC is; GraphQL names are names.
		{spectypes.APIInterfaceJsonRPC, "/v1/accounts/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t/transactions", "/v1/accounts/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t/transact"},
		{spectypes.APIInterfaceJsonRPC, "eth_notAMethodOfTwentySix", "eth_notAMethodOfTwentySix"},
		{spectypes.APIInterfaceGraphQL, "someVeryLongRootFieldNameNoSpecHas", "someVeryLongRootFieldNameNoSpecHas"},
	} {
		label := m.normalizeMethodLabelFor("COSMOSHUB", tc.apiInterface, defaultName(tc.raw))
		require.Equal(t, defaultName(tc.label), label, "%s %s", tc.apiInterface, tc.raw)
		if tc.apiInterface == spectypes.APIInterfaceRest {
			require.NotContains(t, label, address, "%s %s: no address in a REST label", tc.apiInterface, tc.raw)
		}
		require.False(t, strings.HasPrefix(label, BatchMethodPrefix), "%s %s: one request, not a batch", tc.apiInterface, tc.raw)
	}
}

// Tendermint RPC keeps main's shape for every name, whichever way the request named its method: a
// URI GET's unlisted name ("Default-unlisted_method/x") is the one a JSON-RPC body gives, and a
// "Default-/" name is a body's too (a batch whose first method is written as a path), so nothing
// in a Tendermint name says it came by URL. Its rule is a body-named name's, the 64-byte cut
// included: Part I line 904 exempts only the Tendermint URI, whose unlisted name
// smartrouter_requests_outcome_total writes Default-REDACTED before the normaliser
// (RelayMetrics.MethodWithheld).
func TestATendermintNameKeepsMainsRule(t *testing.T) {
	m := newTestMetricsManager(t)
	// A registration for Tendermint RPC changes nothing: no Tendermint name is read as a path.
	m.RegisterRouteWords("COSMOSHUB", spectypes.APIInterfaceTendermintRPC, []string{"consensus_params"})
	for _, name := range []string{
		defaultName("unlisted_method/cosmos1vqpjljwsynsn58dugz0w8ut7kun7t8ls2qkmsq/x"),
		defaultName("consensus_params/cosmos1vqpjljwsynsn58dugz0w8ut7kun7t8ls2qkmsq"),
		defaultName("dump_consensus_state_v2"),
		defaultName("/broadcast_tx_commit/12345"),
		defaultName("/x") + batchMethodSeparator + "status" + batchMethodSeparator + "abci_info",
		"status" + batchMethodSeparator + defaultName("not_a_method_of_twenty_two"),
	} {
		require.Equal(t, m.normalizeBodyNamedMethodLabel("COSMOSHUB", name),
			m.normalizeMethodLabelFor("COSMOSHUB", spectypes.APIInterfaceTendermintRPC, name), name)
	}
}

// A Tendermint batch is JSON-RPC in a body: its name keeps its batch signature, as on main, a batch
// whose first method is written as a path included.
func TestATendermintBatchKeepsItsSignature(t *testing.T) {
	m := newTestMetricsManager(t)
	for name, signature := range map[string]string{
		"status" + batchMethodSeparator + defaultName("not_a_method_of_twenty_two"):              "batch:Default-not_a_method_of_twenty_two+status",
		defaultName("not_a_method") + batchMethodSeparator + "status":                            "batch:Default-not_a_method+status",
		defaultName("/x") + batchMethodSeparator + "status" + batchMethodSeparator + "abci_info": "batch:Default-/x+abci_info+status",
	} {
		require.Equal(t, signature, m.normalizeMethodLabelFor("COSMOSHUB", spectypes.APIInterfaceTendermintRPC, name), name)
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
	rest := spectypes.APIInterfaceRest
	for _, raw := range []string{
		"/cosmos/distribution/v1beta1/delegators/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t/withdraw_address",
		"/unlisted_method/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t&x/y",
		"/a&b",
	} {
		once := m.normalizeMethodLabelFor("COSMOSHUB", rest, defaultName(raw))
		require.Equal(t, once, m.normalizeMethodLabelFor("COSMOSHUB", rest, once), raw)
	}
	require.Equal(t, DefaultMethodOther, m.normalizeMethodLabelFor("COSMOSHUB", rest, DefaultMethodOther))
}

// smartrouter_batch_size counts a batch's elements, and a REST name is never a batch: a REST path
// that holds "&" is not observed, on a relay's end or on a cache hit. A Tendermint JSON-RPC batch
// is, one whose first method is written as a path ("Default-/x&…") included: one sample on the
// relay's end and one on the cache hit.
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
		{spectypes.APIInterfaceTendermintRPC, defaultName("/x") + batchMethodSeparator + "status" + batchMethodSeparator + "abci_info", 2},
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

// A REST name that is not valid UTF-8 cannot be a label value. A client sends one with a
// percent-encoded byte such as %FF, which the parser decodes into the name. It is still one path,
// never a batch, whatever it holds, so it reads Default-other and counts on the unmatched names'
// overflow counter, an "&" in it included: never batch:other, never the batch overflow counter.
func TestARESTNameThatIsNotUTF8IsDefaultOtherNeverABatch(t *testing.T) {
	registry := prometheus.NewRegistry()
	m := NewSmartRouterMetricsManager(SmartRouterMetricsManagerOptions{Registry: registry})
	rest := spectypes.APIInterfaceRest
	for _, raw := range []string{"/unlisted/\xff/x", "/unlisted/\xff&y/x"} {
		require.Equal(t, DefaultMethodOther, m.normalizeMethodLabelFor("COSMOSHUB", rest, defaultName(raw)), "%q", raw)
		m.RecordDirectRelayEnd("COSMOSHUB", rest, "node-1", defaultName(raw), 1, RelayOutcomeSuccess, &RelayMetrics{})
	}
	require.Positive(t, testutil.ToFloat64(m.defaultMethodOverflow.WithLabelValues("COSMOSHUB")))
	require.Zero(t, testutil.CollectAndCount(m.batchSignatureOverflow), "a REST name is never counted as a batch")

	families, err := registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		for _, metric := range family.GetMetric() {
			for _, pair := range metric.GetLabel() {
				if pair.GetName() == "method" || pair.GetName() == "function" {
					require.False(t, strings.HasPrefix(pair.GetValue(), BatchMethodPrefix), "%s{%s=%q}", family.GetName(), pair.GetName(), pair.GetValue())
				}
			}
		}
	}
}

// The rule's threshold from both sides, in characters: in an unmatched REST name, an unregistered
// segment of 15 characters stays, one of 16 or 17 is replaced, and a segment of multibyte
// characters, which a percent-encoded path decodes into the name, is measured by its characters,
// not its bytes: 15 "é" (30 bytes) stay, 16 are replaced.
func TestTheRESTRuleCountsSixteenCharacters(t *testing.T) {
	m := newTestMetricsManager(t)
	rest := spectypes.APIInterfaceRest
	for _, tc := range []struct{ raw, label string }{
		{"/unlisted/abcdefghijklmno/x", "/unlisted/abcdefghijklmno/x"},
		{"/unlisted/abcdefghijklmnop/x", "/unlisted/{}/x"},
		{"/unlisted/abcdefghijklmnopq/x", "/unlisted/{}/x"},
		{"/unlisted/" + strings.Repeat("é", 15) + "/x", "/unlisted/" + strings.Repeat("é", 15) + "/x"},
		{"/unlisted/" + strings.Repeat("é", 16) + "/x", "/unlisted/{}/x"},
	} {
		require.Equal(t, defaultName(tc.label), m.normalizeMethodLabelFor("COSMOSHUB", rest, defaultName(tc.raw)), "%q", tc.raw)
	}
}

// The per-chain budget is what bounds an unmatched REST name's values: a segment of 15 characters
// or fewer is kept, so short values the caller makes up are shapes of their own, and past
// maxDefaultMethodsPerSpec of them every later one reads Default-other and is counted on the
// overflow counter, however many requests come.
func TestAFloodOfShortRESTValuesStopsAtTheBudget(t *testing.T) {
	m := newTestMetricsManager(t)
	distinct := map[string]struct{}{}
	for i := range maxDefaultMethodsPerSpec * 10 {
		distinct[m.normalizeMethodLabelFor("COSMOSHUB", spectypes.APIInterfaceRest, defaultName(fmt.Sprintf("/unlisted/v%d/x", i)))] = struct{}{}
	}
	require.Len(t, distinct, maxDefaultMethodsPerSpec+1, "the budget's shapes and Default-other")
	require.Contains(t, distinct, DefaultMethodOther)
	require.Equal(t, float64(maxDefaultMethodsPerSpec*9), testutil.ToFloat64(m.defaultMethodOverflow.WithLabelValues("COSMOSHUB")))
}
