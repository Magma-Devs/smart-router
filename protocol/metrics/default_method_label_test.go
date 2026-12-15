package metrics

import (
	"fmt"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// defaultName builds a raw unmatched-API method the way chainlib's spec-miss
// fallthrough does: the Default- prefix glued onto the raw request name.
func defaultName(raw string) string {
	return defaultMethodPrefix + raw
}

// exhaustDefaultBudget fills a spec's budget with distinct ROUTES. Concrete ids fold
// into one shape before admission, so distinct routes are the only way to reach the
// cap — which is the whole point of the reshaping step.
func exhaustDefaultBudget(m *SmartRouterMetricsManager, spec string) {
	for i := range maxDefaultMethodsPerSpec * 2 {
		m.normalizeBodyNamedMethodLabel(spec, defaultName(fmt.Sprintf("/route_%d/state", i)))
	}
}

func TestNormalizeMethodLabelLeavesMatchedMethodsAlone(t *testing.T) {
	m := newTestMetricsManager(t)

	// Matched apis — jsonrpc names and templated REST paths — carry no Default-
	// prefix and must pass through byte-identical.
	for _, method := range []string{"eth_call", "/blocks/{blockId}/header", "getAccountInfo"} {
		require.Equal(t, method, m.normalizeBodyNamedMethodLabel("ETH1", method))
	}
}

func TestNormalizeMethodLabelAdmitsStableDefaultNames(t *testing.T) {
	m := newTestMetricsManager(t)

	// A genuinely-missing spec API produces one stable name. That is the spec-gap
	// signal the cap exists to preserve, so it must survive normalization.
	raw := defaultName("eth_newFilter")
	require.Equal(t, raw, m.normalizeBodyNamedMethodLabel("ETH1", raw))
	require.Equal(t, raw, m.normalizeBodyNamedMethodLabel("ETH1", raw), "repeat calls must stay stable")
}

func TestNormalizeMethodLabelCapsDefaultNamesPerSpec(t *testing.T) {
	m := newTestMetricsManager(t)

	// Distinct routes, not a concrete-ID flood: reshaping folds ids into one shape,
	// so only genuinely different paths can still exhaust a spec's budget.
	distinct := make(map[string]struct{})
	for i := range maxDefaultMethodsPerSpec * 4 {
		raw := defaultName(fmt.Sprintf("/route_%d/state", i))
		distinct[m.normalizeBodyNamedMethodLabel("TEZOS", raw)] = struct{}{}
	}

	require.LessOrEqual(t, len(distinct), maxDefaultMethodsPerSpec+1,
		"admitted names plus the overflow bucket must not exceed the cap")
	require.Contains(t, distinct, DefaultMethodOther, "past the cap everything must land in the overflow bucket")
	require.Positive(t,
		testutil.ToFloat64(m.defaultMethodOverflow.WithLabelValues("TEZOS")),
		"hitting the cap must be reported so the spec gap is detectable")
}

func TestNormalizeMethodLabelDefaultBudgetIsPerSpec(t *testing.T) {
	m := newTestMetricsManager(t)

	exhaustDefaultBudget(m, "TEZOS")

	// A different spec starts with a full budget despite TEZOS having exhausted its own.
	raw := defaultName("eth_newFilter")
	require.Equal(t, raw, m.normalizeBodyNamedMethodLabel("ETH1", raw))
}

// TestNormalizeMethodLabelDefaultIsStablePerName covers the in-flight gauge pairing
// hazard: relay start and relay end normalize independently, so an unstable mapping
// would Add one series and Sub another, leaving a gauge stuck above zero forever.
func TestNormalizeMethodLabelDefaultIsStablePerName(t *testing.T) {
	m := newTestMetricsManager(t)
	raw := defaultName("cosmos_missing_query")

	first := m.normalizeBodyNamedMethodLabel("OSMOSIS", raw)

	// Exhaust the budget between the two calls — the already-admitted name must
	// survive, because admission never evicts.
	exhaustDefaultBudget(m, "OSMOSIS")

	require.Equal(t, first, m.normalizeBodyNamedMethodLabel("OSMOSIS", raw))
}

func TestNormalizeMethodLabelDefaultOtherIsIdempotent(t *testing.T) {
	m := newTestMetricsManager(t)

	// The collapsed value must pass through without consuming budget or counting
	// overflow — the public recorders delegate to one another and each normalizes
	// at its own boundary, so a collapsed value gets normalized again.
	require.Equal(t, DefaultMethodOther, m.normalizeBodyNamedMethodLabel("TEZOS", DefaultMethodOther))
	require.Zero(t, testutil.ToFloat64(m.defaultMethodOverflow.WithLabelValues("TEZOS")))

	raw := defaultName("/blocks/head")
	require.Equal(t,
		m.normalizeBodyNamedMethodLabel("TEZOS", raw),
		m.normalizeBodyNamedMethodLabel("TEZOS", m.normalizeBodyNamedMethodLabel("TEZOS", raw)))
}

// TestDefaultMethodShapeCollapsesConcreteIDs covers the reshaping step for a name a request
// did not give by URL, written as a path: an unmatched gRPC method, or a JSON-RPC method a
// caller wrote as one. Its values become the shape the per-spec budget is spent on. Names
// given by URL (REST, a Tendermint URI) follow urlMethodShape (url_method_label_test.go).
func TestDefaultMethodShapeCollapsesConcreteIDs(t *testing.T) {
	t.Parallel()

	for raw, expected := range map[string]string{
		// Numbers, whatever their length.
		"/pkg.v1.Svc/9427283": "/pkg.v1.Svc/{}",
		"/pkg.v1.Svc/1":       "/pkg.v1.Svc/{}",
		// Hex values, whatever their length.
		"/pkg.v1.Svc/0x1": "/pkg.v1.Svc/{}",
		"/pkg.v1.Svc/0xd85fd8b6d0f1b1a1c6c6e0d6b6f6a6d6e6f6a6b6/Events": "/pkg.v1.Svc/{}/Events",
		// Opaque hashes of 43 or more characters: Tezos block hash (50), cosmos bech32 address (45).
		"/pkg.v1.Svc/BKiHLREqU3JkXfzEDYAkmmfX48gBDtYqbugTxCcv9YrK1H1EAy":              "/pkg.v1.Svc/{}",
		"/cosmos.staking.v1beta1.Query/cosmos17ym998u666u8w2qgjd5m7w7ydjqmu3mlgl7ua2": "/cosmos.staking.v1beta1.Query/{}",
		// An opaque id with an "@" separator.
		"/pkg.v1.Svc/acct@17ym998u666u8w2qgjd5m7w7ydjqmu3mlgl7ua2": "/pkg.v1.Svc/{}",
		// Several values in one name all collapse.
		"/pkg.v1.Svc/123/0/4": "/pkg.v1.Svc/{}/{}/{}",
	} {
		require.Equal(t, defaultMethodPrefix+expected, defaultMethodShape(defaultName(raw)), "raw: %s", raw)
	}
}

// TestDefaultMethodShapeKeepsRouteElements is the safety half: reshaping a name a request did
// not give by URL must not eat the elements that identify the method. gRPC services are 16 to
// 42 characters and carry digits, and none of them is a value. The REST route elements this
// test once held are urlMethodShape's now (url_method_label_test.go).
func TestDefaultMethodShapeKeepsRouteElements(t *testing.T) {
	t.Parallel()

	for _, raw := range []string{
		"/v1", // an api version is not an id, despite the digit
		"/cosmos.bank.v1beta1.Query/AllBalances",
		"/sui.rpc.v2.LedgerService/GetServiceInfo",
		"/pkg.v1.LongServiceNameHere/Method",
		// A 40-character service with digits. It pins minOpaqueIDLen from below: a threshold
		// at or under 40 reads it as an id.
		"/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo",
		"/",
	} {
		require.Equal(t, defaultName(raw), defaultMethodShape(defaultName(raw)), "raw: %s", raw)
	}
}

// TestDefaultMethodShapeLeavesNonPathsAlone guards the JSON-RPC side: several real
// method names carry digits that are part of the name, and reshaping them would
// destroy the very signal the Default- name exists to give.
func TestDefaultMethodShapeLeavesNonPathsAlone(t *testing.T) {
	t.Parallel()

	for _, raw := range []string{
		"eth_getBlockByNumber",
		"web3_clientVersion",
		"web3_sha3",
		"starknet_getBlockWithReceipts",
		"sui.rpc.v2.LedgerService/GetServiceInfo",
		"getBlockTransactionCountByNumber",
	} {
		require.Equal(t, defaultName(raw), defaultMethodShape(defaultName(raw)), "raw: %s", raw)
	}
}

func TestDefaultMethodShapeIsIdempotent(t *testing.T) {
	t.Parallel()

	for _, raw := range []string{
		"/chains/main/blocks/9427283/header/",
		"/accounts/0x1/resources",
		"/v1/ledger_info",
		"eth_getBlockByNumber",
	} {
		once := defaultMethodShape(defaultName(raw))
		require.Equal(t, once, defaultMethodShape(once), "raw: %s", raw)
	}
}

// TestNormalizeMethodLabelShapesBeforeAdmitting is the point of the whole layer: the
// flood that used to exhaust the budget in 32 requests now costs ONE entry, so the cap
// never binds and the breakdown stays lossless.
func TestNormalizeMethodLabelShapesBeforeAdmitting(t *testing.T) {
	t.Parallel()
	m := newTestMetricsManager(t)

	distinct := make(map[string]struct{})
	for i := range maxDefaultMethodsPerSpec * 100 {
		raw := defaultName(fmt.Sprintf("/chains/main/blocks/%d/header/", i))
		distinct[m.normalizeBodyNamedMethodLabel("TEZOS", raw)] = struct{}{}
	}

	require.Len(t, distinct, 1, "every concrete block number must fold into one shape")
	require.Contains(t, distinct, defaultName("/chains/main/blocks/{}/header/"))
	require.NotContains(t, distinct, DefaultMethodOther, "the cap must not bind for a single shape")
	require.Zero(t,
		testutil.ToFloat64(m.defaultMethodOverflow.WithLabelValues("TEZOS")),
		"no overflow should be reported when the flood collapses to one shape")
}

// A label value must be valid UTF-8. A name that is not collapses into the overflow bucket
// of its kind before admission.
func TestNormalizeMethodLabelCollapsesNamesThatAreNotUTF8(t *testing.T) {
	m := newTestMetricsManager(t)

	single := defaultName("/x/\xff")
	require.Equal(t, DefaultMethodOther, m.normalizeBodyNamedMethodLabel("COSMOSHUB", single))
	require.Equal(t, 1.0, testutil.ToFloat64(m.defaultMethodOverflow.WithLabelValues("COSMOSHUB")))
	require.NotContains(t, m.defaultMethods.admitted["COSMOSHUB"], single, "must not spend the budget")

	batch := defaultName("/a\xff") + batchMethodSeparator + "eth_call"
	require.Equal(t, BatchMethodOther, m.normalizeBodyNamedMethodLabel("COSMOSHUB", batch))
	require.Equal(t, 1.0, testutil.ToFloat64(m.batchSignatureOverflow.WithLabelValues("COSMOSHUB", batchOverflowReasonInvalid)))

	matched := "\xffeth_call"
	require.Equal(t, DefaultMethodOther, m.normalizeBodyNamedMethodLabel("COSMOSHUB", matched), "any name, not only Default-*")
}

// Every recorder that takes a method label goes through normalizeMethodLabelFor, so a name
// that is not UTF-8 reaches no WithLabelValues call.
func TestMethodRecordersTakeANameThatIsNotUTF8(t *testing.T) {
	m := newTestMetricsManager(t)
	name := defaultName("/x/\xff")
	require.NotPanics(t, func() {
		m.RecordDirectRelayStart("COSMOSHUB", "rest", "ep-utf8", name)
		m.recordRelayOutcome("COSMOSHUB", "rest", "ep-utf8", name, true, 12)
		m.recordRelayOutcome("COSMOSHUB", "rest", "ep-utf8", name, false, 0)
		m.RecordRouterEndToEndLatency("COSMOSHUB", "rest", name, 12)
		m.SetEndpointEndToEndLatency("COSMOSHUB", "rest", "ep-utf8", name, 12)
		m.RecordCacheResult("COSMOSHUB", "rest", name, "hot", "hit", 1)
		m.RecordIncidentRetry("COSMOSHUB", "rest", name, 2, true)
		m.SetRelayMetrics(&RelayMetrics{ChainID: "COSMOSHUB", APIType: "rest", ApiMethod: name, ProjectHash: "acme", Success: true}, nil)
	})
}
