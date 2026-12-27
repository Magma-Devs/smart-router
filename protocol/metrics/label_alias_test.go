package metrics

import (
	"sort"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// seriesOf gathers every series of every family on registry, as label maps keyed by family name.
func seriesOf(t *testing.T, registry prometheus.Gatherer) map[string][]map[string]string {
	t.Helper()
	families, err := registry.Gather()
	require.NoError(t, err)
	out := map[string][]map[string]string{}
	for _, family := range families {
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, pair := range metric.GetLabel() {
				labels[pair.GetName()] = pair.GetValue()
			}
			out[family.GetName()] = append(out[family.GetName()], labels)
		}
	}
	return out
}

// requireAliasAddsNoSeries checks one family's series: every series carries alias.To with
// alias.From's value, and the series stay distinct with alias.To removed, so the alias is a
// function of the label it copies and adds no series.
func requireAliasAddsNoSeries(t *testing.T, family string, series []map[string]string, alias LabelAlias) {
	t.Helper()
	require.NotEmpty(t, series, family)
	withoutAlias := map[string]bool{}
	for _, labels := range series {
		from, hasFrom := labels[alias.From]
		require.True(t, hasFrom, "%s: a series without %s", family, alias.From)
		require.Equal(t, from, labels[alias.To], "%s: %s carries %s's value", family, alias.To, alias.From)
		var key []string
		for name, value := range labels {
			if name != alias.To {
				key = append(key, name+"="+value)
			}
		}
		sort.Strings(key)
		withoutAlias[strings.Join(key, ",")] = true
	}
	require.Len(t, withoutAlias, len(series), "%s: %s adds a series", family, alias.To)
}

// The wrapper writes the alias beside the label it copies, keeps const labels, and reads each
// family's own value: a counter, a gauge and a histogram scraped through it read what their setters
// wrote.
func TestWithLabelAliases_CopiesTheValue(t *testing.T) {
	counter := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "t_alias_total", Help: "c", ConstLabels: prometheus.Labels{"pool": "a"}}, []string{"spec", "function"})
	histogram := prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "t_alias_latency_milliseconds", Help: "h", Buckets: []float64{1, 10}}, []string{"function"})
	registry := prometheus.NewRegistry()
	for _, inner := range []prometheus.Collector{counter, histogram} {
		wrapped, err := WithLabelAliases(inner, AliasMethod)
		require.NoError(t, err)
		require.NoError(t, registry.Register(wrapped))
	}

	counter.WithLabelValues("ETH1", "eth_call").Add(3)
	counter.WithLabelValues("ETH1", "eth_getBalance").Inc()
	counter.WithLabelValues("SOL", "eth_call").Inc()
	histogram.WithLabelValues("eth_call").Observe(5)

	series := seriesOf(t, registry)
	requireAliasAddsNoSeries(t, "t_alias_total", series["t_alias_total"], AliasMethod)
	requireAliasAddsNoSeries(t, "t_alias_latency_milliseconds", series["t_alias_latency_milliseconds"], AliasMethod)
	require.Len(t, series["t_alias_total"], 3)
	for _, labels := range series["t_alias_total"] {
		require.Equal(t, "a", labels["pool"])
	}

	require.NoError(t, testutil.GatherAndCompare(registry, strings.NewReader(`
# HELP t_alias_total c
# TYPE t_alias_total counter
t_alias_total{function="eth_call",method="eth_call",pool="a",spec="ETH1"} 3
t_alias_total{function="eth_call",method="eth_call",pool="a",spec="SOL"} 1
t_alias_total{function="eth_getBalance",method="eth_getBalance",pool="a",spec="ETH1"} 1
`), "t_alias_total"))
	require.Equal(t, 1, testutil.CollectAndCount(histogram))
}

// An alias needs its old label and must not name one the family has.
func TestWithLabelAliases_RefusesAFamilyItDoesNotFit(t *testing.T) {
	_, err := WithLabelAliases(prometheus.NewCounterVec(prometheus.CounterOpts{Name: "t_no_function_total", Help: "c"}, []string{"spec"}), AliasMethod)
	require.Error(t, err)
	_, err = WithLabelAliases(prometheus.NewCounterVec(prometheus.CounterOpts{Name: "t_both_total", Help: "c"}, []string{"function", "method"}), AliasMethod)
	require.Error(t, err)
}

// canonicalAliases is every family that carries a canonical label beside its old one, and which.
var canonicalAliases = map[string]LabelAlias{
	"rpc_endpoint_end_to_end_latency_milliseconds":              AliasMethod,
	"rpc_endpoint_requests_in_flight":                           AliasMethod,
	"rpc_endpoint_total_cancelled":                              AliasMethod,
	"rpc_endpoint_total_errored":                                AliasMethod,
	"rpc_endpoint_total_relays_serviced":                        AliasMethod,
	"smartrouter_end_to_end_latency_milliseconds":               AliasMethod,
	"smartrouter_total_errored":                                 AliasMethod,
	"smartrouter_total_relays_serviced":                         AliasMethod,
	"smartrouter_cross_validation_provider_agreements_total":    AliasEndpointID,
	"smartrouter_cross_validation_provider_disagreements_total": AliasEndpointID,
	"smartrouter_csm_provider_blocked":                          AliasEndpointID,
	"smartrouter_node_errors_total":                             AliasEndpointID,
	"smartrouter_node_results_total":                            AliasEndpointID,
	"smartrouter_requests_archive_total":                        AliasEndpointID,
	"smartrouter_requests_batch_total":                          AliasEndpointID,
	"smartrouter_requests_debug_trace_total":                    AliasEndpointID,
	"smartrouter_requests_failed_total":                         AliasEndpointID,
	"smartrouter_requests_read_total":                           AliasEndpointID,
	"smartrouter_requests_success_total":                        AliasEndpointID,
	"smartrouter_requests_total":                                AliasEndpointID,
	"smartrouter_requests_write_total":                          AliasEndpointID,
	"smartrouter_upstream_subscription_notifications_total":     AliasEndpointID,
	"smartrouter_upstream_subscriptions_active":                 AliasEndpointID,
	"smartrouter_provider_access_refused_total":                 AliasProviderEndpointID,
	"smartrouter_provider_refusal_episode":                      AliasProviderEndpointID,
	"smartrouter_provider_verification_check_failures_total":    AliasProviderEndpointID,
	"smartrouter_provider_verification_failed":                  AliasProviderEndpointID,
	"smartrouter_spec_errors_section_dropped_total":             AliasSpec,
}

// Every family of the manager that carries a canonical label is in canonicalAliases, and each one,
// driven through its real setters with several values, carries the canonical label with the old
// label's value and no more series than the old label alone gives.
func TestCanonicalLabels_AddNoSeries(t *testing.T) {
	registry := prometheus.NewRegistry()
	m := NewSmartRouterMetricsManager(SmartRouterMetricsManagerOptions{Registry: registry})
	require.NotNil(t, m)

	for _, spec := range []string{"ETH1", "SOL"} {
		for _, provider := range []string{"provider-a", "provider-b"} {
			for _, method := range []string{"eth_call", "eth_getBalance"} {
				m.AddEndpointRelayServiced(spec, "jsonrpc", provider, method)
				m.AddEndpointRelayErrored(spec, "jsonrpc", provider, method)
				m.AddEndpointRelayCancelled(spec, "jsonrpc", provider, method)
				m.SetEndpointEndToEndLatency(spec, "jsonrpc", provider, method, 12)
				m.AddEndpointInFlightRequest(spec, "jsonrpc", provider, method)
				m.RecordRouterEndToEndLatency(spec, "jsonrpc", method, 12)
				for _, outcome := range []RelayOutcome{RelayOutcomeSuccess, RelayOutcomeError} {
					m.RecordDirectRelayEnd(spec, "jsonrpc", provider, method, 12, outcome, &RelayMetrics{IsWrite: true, IsArchive: true, IsDebugTrace: true})
					m.RecordDirectRelayEnd(spec, "jsonrpc", provider, method, 12, outcome, &RelayMetrics{IsBatch: true})
					m.RecordDirectRelayEnd(spec, "jsonrpc", provider, method, 12, outcome, &RelayMetrics{})
				}
				m.SetRelayNodeErrorMetric(spec, "jsonrpc", provider, method)
				m.SetRelayNodeResultMetric(spec, "jsonrpc", provider, method)
				m.SetCrossValidationMetric(spec, "jsonrpc", method, true, []string{provider}, []string{provider + "-other"})
			}
			m.RecordCacheHitRequest(spec, "jsonrpc", "eth_call", &RelayMetrics{})
			m.SetBlockedProvider(spec, "jsonrpc", provider, "", true)
			failure := ProviderVerificationFailure{Scope: VerificationScopeProvider, Check: "connect"}
			m.CountVerificationCheckFailure(spec, "jsonrpc", provider, "static", failure)
			m.SetProviderVerificationFailures(spec, "jsonrpc", provider, "static", []ProviderVerificationFailure{failure})
			for _, source := range []string{"client", "probe"} {
				m.RecordProviderAccessRefused(spec, "jsonrpc", provider, "https://"+provider+".example/key", source, "403")
			}
			m.SetProviderRefusalEpisode(spec, "jsonrpc", provider, "magma", true, true)
			m.SetUpstreamSubscriptionActive(spec, "jsonrpc", provider, true)
			m.CountUpstreamSubscriptionNotification(spec, "jsonrpc", provider)
		}
		m.SetSpecPolicyFallback(spec, "jsonrpc", []string{"schema_unknown", "rule_violation"}, "rule_violation")
	}

	series := seriesOf(t, registry)
	carrying := map[string]bool{}
	for family, rows := range series {
		labels := rows[0]
		for _, alias := range []LabelAlias{AliasMethod, AliasEndpointID, AliasProviderEndpointID, AliasSpec} {
			_, hasFrom := labels[alias.From]
			_, hasTo := labels[alias.To]
			if hasFrom && hasTo {
				carrying[family] = true
				require.Equal(t, alias, canonicalAliases[family], "%s carries %s beside %s", family, alias.To, alias.From)
				requireAliasAddsNoSeries(t, family, rows, alias)
			}
		}
	}
	for family := range canonicalAliases {
		require.True(t, carrying[family], "%s has no series carrying its canonical label: drive its setter here", family)
	}
	require.Len(t, carrying, len(canonicalAliases))
}

// smartrouter_errors_total carries spec beside chain_id, as InitErrorMetrics registers it.
func TestErrorsTotal_CarriesSpec(t *testing.T) {
	registry := prometheus.NewRegistry()
	collectors := ErrorMetricCollectors()
	require.Len(t, collectors, 1)
	require.NoError(t, registry.Register(collectors[0]))
	inner := collectors[0].(interface{ Unwrap() prometheus.Collector }).Unwrap().(*prometheus.CounterVec)
	inner.WithLabelValues("PROTOCOL_CONNECTION_REFUSED", "internal", "true", "ETH1", "jsonrpc", "client").Inc()
	inner.WithLabelValues("PROTOCOL_CONNECTION_REFUSED", "internal", "true", "", "jsonrpc", "client").Inc()
	requireAliasAddsNoSeries(t, "smartrouter_errors_total", seriesOf(t, registry)["smartrouter_errors_total"], AliasSpec)
}

// The spec-rows counters carry spec beside chain_id, as InitSpecRowsMetrics registers them.
func TestSpecRowsCounters_CarrySpec(t *testing.T) {
	registry := prometheus.NewRegistry()
	collectors := SpecRowsMetricCollectors()
	require.Len(t, collectors, 2)
	for _, collector := range collectors {
		require.NoError(t, registry.Register(collector))
	}
	hits := collectors[0].(interface{ Unwrap() prometheus.Collector }).Unwrap().(*prometheus.CounterVec)
	hits.WithLabelValues("SOLANA", "jsonrpc", "solana.unhealthy", "read").Inc()
	hits.WithLabelValues("ETH1", "jsonrpc", "eth.pruned", "write").Inc()
	mismatches := collectors[1].(interface{ Unwrap() prometheus.Collector }).Unwrap().(*prometheus.CounterVec)
	mismatches.WithLabelValues("SOLANA", "jsonrpc", "differ", "solana.renamed", "CHAIN_SOLANA_SIMULATION_FAILED", "CHAIN_SOLANA_OTHER_NAME", "read").Inc()
	mismatches.WithLabelValues("ETH1", "jsonrpc", "code_only", "", "CHAIN_BLOCK_NOT_FOUND", "", "write").Inc()
	series := seriesOf(t, registry)
	requireAliasAddsNoSeries(t, "smartrouter_spec_error_rows_hits_total", series["smartrouter_spec_error_rows_hits_total"], AliasSpec)
	requireAliasAddsNoSeries(t, "smartrouter_spec_error_rows_mismatch_total", series["smartrouter_spec_error_rows_mismatch_total"], AliasSpec)
}
