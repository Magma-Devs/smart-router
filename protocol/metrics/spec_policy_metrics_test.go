package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

var testPolicyReasons = []string{"schema_unknown", "rule_violation", "dependency_invalid", "interface_not_bundled"}

func newSmartRouterForSpecPolicyTest() *SmartRouterMetricsManager {
	return &SmartRouterMetricsManager{
		specPolicyFallback: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{Name: "t_sr_spec_policy_fallback"},
			[]string{"spec", "apiInterface", "reason"},
		),
		specErrorsSectionDropped: prometheus.NewCounterVec(
			prometheus.CounterOpts{Name: "t_sr_spec_errors_section_dropped_total"},
			[]string{"chain_id", "reason"},
		),
		urlToProviderNames: make(map[string][]string),
	}
}

// The boot check's gauge reads 1 only for the chain, interface and reason that fell back, and 0 for
// every other reason and every chain whose policy stands, all written at boot (PRD §5.6, §8.3;
// MAG-5847). The counter counts a chain's drop once, however many of its interfaces load it, and
// holds a 0 series for each reason of every chain.
func TestSetSpecPolicyFallback_PublishesEveryReasonAndCountsADropOncePerChain(t *testing.T) {
	m := newSmartRouterForSpecPolicyTest()

	m.SetSpecPolicyFallback("POLBAD", "jsonrpc", testPolicyReasons, "rule_violation")
	m.SetSpecPolicyFallback("POLBAD", "rest", testPolicyReasons, "rule_violation")
	m.SetSpecPolicyFallback("ETH1", "jsonrpc", testPolicyReasons, "")

	for _, apiInterface := range []string{"jsonrpc", "rest"} {
		for _, reason := range testPolicyReasons {
			want := 0.0
			if reason == "rule_violation" {
				want = 1
			}
			require.Equal(t, want, testutil.ToFloat64(m.specPolicyFallback.WithLabelValues("POLBAD", apiInterface, reason)), "%s %s", apiInterface, reason)
		}
	}
	for _, reason := range testPolicyReasons {
		require.Equal(t, 0.0, testutil.ToFloat64(m.specPolicyFallback.WithLabelValues("ETH1", "jsonrpc", reason)), "a chain whose policy stands: %s", reason)
	}
	require.Equal(t, 12, testutil.CollectAndCount(m.specPolicyFallback), "every reason for every endpoint, 0 included")

	require.Equal(t, 1.0, testutil.ToFloat64(m.specErrorsSectionDropped.WithLabelValues("POLBAD", "rule_violation")), "two interfaces, one dropped section")
	for _, reason := range []string{"schema_unknown", "dependency_invalid", "interface_not_bundled"} {
		require.Equal(t, 0.0, testutil.ToFloat64(m.specErrorsSectionDropped.WithLabelValues("POLBAD", reason)))
	}
	require.Equal(t, 8, testutil.CollectAndCount(m.specErrorsSectionDropped), "a series per chain and reason")

	var disabled *SmartRouterMetricsManager
	disabled.SetSpecPolicyFallback("POLBAD", "jsonrpc", testPolicyReasons, "rule_violation") // metrics off: no panic
}
