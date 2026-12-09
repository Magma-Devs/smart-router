package rpcsmartrouter

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// An unlisted method on a chain whose listed names are all short keeps its own label when it is
// within the 64-byte cut (Part I line 904): BTC lists nothing longer than 23 bytes, and
// signrawtransactionwithkey, a bitcoind method the spec does not list, is 25. A longer unlisted name,
// through the same real parser, is cut to its first 64 bytes.
func TestAnUnlistedMethodWithinTheCutKeepsItsLabelOnAShortNamedChain(t *testing.T) {
	parser := relayEndSpecParser(t, "BTC", spectypes.APIInterfaceJsonRPC)
	nameOf := func(method string) string {
		t.Helper()
		body := `{"jsonrpc":"2.0","id":1,"method":"` + method + `","params":[]}`
		message, err := parser.ParseMsg("", []byte(body), http.MethodPost, nil, extensionslib.ExtensionInfo{})
		require.NoError(t, err)
		return message.GetApi().GetName()
	}
	near := nameOf("signrawtransactionwithkey")
	require.Equal(t, chainlib.DefaultApiName+"signrawtransactionwithkey", near, "precondition: BTC does not list it")
	long := nameOf("signrawtransactionwithkey" + strings.Repeat("k", 100))

	registry := prometheus.NewRegistry()
	manager := metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{Registry: registry})
	for _, name := range []string{near, long} {
		manager.RecordDirectRelayEnd("BTC", spectypes.APIInterfaceJsonRPC, "node-1", name, 1, metrics.RelayOutcomeSuccess, &metrics.RelayMetrics{})
	}
	labels := methodLabels(t, registry, "BTC", spectypes.APIInterfaceJsonRPC)
	require.True(t, labels[near], "the 25-byte name keeps its own label; labels written: %v", labels)
	require.True(t, labels[long[:64]], "the longer name is cut to 64 bytes; labels written: %v", labels)
	require.Len(t, labels, 2, "labels written: %v", labels)
}

// Part I line 904 exempts REST and Tendermint URI from the 64-byte cut, not Tendermint RPC. Through
// the real Tendermint RPC listener on COSMOSHUB:
//   - A JSON-RPC body naming a 60 KiB method the spec does not list, with a control character, is
//     the "elsewhere" line 904 cuts. Its label is the name's first 64 bytes, the character escaped,
//     on smartrouter_requests_outcome_total and smartrouter_customer_requests_total alike.
//   - A URI GET naming an unlisted method is Default-REDACTED on smartrouter_requests_outcome_total
//     (line 687), as relay_end.method withholds it. On smartrouter_customer_requests_total it keeps
//     main's name, cut to 64 bytes: main labelled it by the whole path.
//
// In both cases no family's method or function label is longer than 64 bytes or holds a control
// character.
func TestCustomerOutcome_AnUnlistedTendermintMethodIsCutInABodyAndWithheldInAURI(t *testing.T) {
	rand.InitRandomSeed()
	const cosmoshub, tendermint = "COSMOSHUB", spectypes.APIInterfaceTendermintRPC
	start := func(t *testing.T) (*outcomeCounters, string) {
		t.Helper()
		node := relayEndReply(http.StatusOK, `{"jsonrpc":"2.0","id":1,"result":{}}`, 0)
		counters := newOutcomeCounters(t)
		server := counters.on(newRelayEndServer(t, cosmoshub, tendermint, tendermintWriteParser(t),
			relayEndNode{"node-a", node}, relayEndNode{"node-b", node}))
		return counters, startOutcomeHTTPListener(t, server, counters)
	}
	requireBounded := func(t *testing.T, counters *outcomeCounters) {
		t.Helper()
		labels := methodLabels(t, counters.registry, cosmoshub, tendermint)
		require.NotEmpty(t, labels)
		for label := range labels {
			require.LessOrEqual(t, len(label), 64, "a label of %d bytes: %.80q", len(label), label)
			require.Negative(t, strings.IndexFunc(label, unicode.IsControl), "a raw control character in %q", label)
		}
	}

	t.Run("a body naming an unlisted method is cut, its control character escaped", func(t *testing.T) {
		counters, address := start(t)
		method := "unlisted\n_" + strings.Repeat("x", 60*1024)
		encoded, err := json.Marshal(method)
		require.NoError(t, err)
		body := `{"jsonrpc":"2.0","id":1,"method":` + string(encoded) + `,"params":{}}`
		require.Equal(t, http.StatusOK, sendOverHTTP(t, address, http.MethodPost, "/", body))

		head := chainlib.DefaultApiName + `unlisted\n_`
		label := head + strings.Repeat("x", 64-len(head))
		require.Len(t, label, 64)
		for _, family := range []string{"smartrouter_requests_outcome_total", "smartrouter_customer_requests_total"} {
			require.Eventually(t, func() bool { return counters.sum(t, family, nil) == 1 }, 3*time.Second, 10*time.Millisecond, "%s: one request", family)
			require.Equal(t, 1.0, counters.sum(t, family, map[string]string{"method": label}), "%s: the name's first 64 bytes, \\n escaped", family)
		}
		requireBounded(t, counters)
	})

	t.Run("a URI naming an unlisted method is withheld on the outcome counter", func(t *testing.T) {
		counters, address := start(t)
		const uriMethod = "unlisted_uri_method_"
		status := sendOverHTTP(t, address, http.MethodGet, "/"+uriMethod+strings.Repeat("u", 2000), "")
		require.NotZero(t, status)

		require.Eventually(t, func() bool { return counters.sum(t, "smartrouter_requests_outcome_total", nil) == 1 }, 3*time.Second, 10*time.Millisecond)
		require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total", map[string]string{"method": metrics.DefaultMethodRedacted}),
			"named by URL, so Default-REDACTED (line 687)")
		var customer []string
		for label := range methodLabelsOf(t, counters.registry, "smartrouter_customer_requests_total") {
			customer = append(customer, label)
		}
		require.Len(t, customer, 1, "labels written: %v", customer)
		require.True(t, strings.HasPrefix(customer[0], chainlib.DefaultApiName+uriMethod), "main's name: %q", customer[0])
		require.Len(t, customer[0], 64, "main's name, cut: main labelled it by the whole path")
		requireBounded(t, counters)
	})
}

// methodLabelsOf is every method label value family's series carry on registry.
func methodLabelsOf(t *testing.T, registry prometheus.Gatherer, family string) map[string]bool {
	t.Helper()
	families, err := registry.Gather()
	require.NoError(t, err)
	values := map[string]bool{}
	for _, f := range families {
		if f.GetName() != family {
			continue
		}
		for _, metric := range f.GetMetric() {
			for _, pair := range metric.GetLabel() {
				if pair.GetName() == "method" {
					values[pair.GetValue()] = true
				}
			}
		}
	}
	return values
}
