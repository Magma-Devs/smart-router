package metrics

import (
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
)

// Each value sits under its own label name: every position is driven with a value of its own.
func TestClientRequestAndConnectionLabels(t *testing.T) {
	m := NewSmartRouterMetricsManager(SmartRouterMetricsManagerOptions{})
	const api, provider, method = "posApi", "posProvider", "eth_call"
	conns := m.EndpointConnections(positionalSpec, api, provider, ConnTransportHTTP, true)
	conns.StageDone(common.UpstreamConnStageTLS, time.Millisecond)
	conns.StageFailed(common.UpstreamConnStageDial)
	conns.RequestSent(true)
	m.RecordRequestSize(positionalSpec, api, method, 10, 20)
	m.RecordOwnLatency(positionalSpec, api, ServedFromCache, time.Millisecond)

	byListener := map[string]string{"spec": positionalSpec, "apiInterface": api}
	byProvider := withLabel(byListener, "endpoint_id", provider)
	byTransport := withLabel(byProvider, "transport", "http")
	for metric, want := range map[string]map[string]string{
		"rpc_endpoint_connections_opened_total":      byTransport,
		"rpc_endpoint_connection_failures_total":     withLabel(byTransport, "stage", "dial"),
		"rpc_endpoint_connection_setup_milliseconds": withLabel(byTransport, "stage", "tls"),
		"rpc_endpoint_http_requests_total":           withLabel(byProvider, "connection", "reused"),
		"smartrouter_own_latency_milliseconds":       withLabel(byListener, "served_from", "cache"),
		"smartrouter_request_size_bytes":             byListener,
		"smartrouter_reply_size_bytes":               byListener,
		"smartrouter_request_bytes_total":            withLabel(byListener, "method", method),
		"smartrouter_reply_bytes_total":              withLabel(byListener, "method", method),
	} {
		require.Contains(t, seriesLabels(t, metric), want, metric)
	}
}

// A router that serves no metrics has no observer, and the untyped nil the connections check for.
func TestEndpointConnections_NoMetrics(t *testing.T) {
	var none *SmartRouterMetricsManager
	require.True(t, none.EndpointConnections("SPEC", "jsonrpc", "node", ConnTransportHTTP, true) == nil)
	none.RecordRequestSize("SPEC", "jsonrpc", "eth_call", 1, 1)
	none.RecordOwnLatency("SPEC", "jsonrpc", ServedFromNone, time.Millisecond)
}

// countSeries is how many series a scrape of registry stores: a histogram's buckets, +Inf, sum and
// count each are one.
func countSeries(t *testing.T, registry *prometheus.Registry) int {
	t.Helper()
	families, err := registry.Gather()
	require.NoError(t, err)
	series := 0
	for _, family := range families {
		for _, metric := range family.GetMetric() {
			if histogram := metric.GetHistogram(); histogram != nil {
				series += len(histogram.GetBucket()) + 3
				continue
			}
			series++
		}
	}
	return series
}

// The families' size is bounded by what the configuration names: each listener (chain and interface),
// its providers and its methods, and never a provider times a method. docs/METRICS.md states the sum.
func TestClientRequestAndConnectionSeries(t *testing.T) {
	const listeners, providers, methods = 4, 5, 30
	registry := prometheus.NewRegistry()
	m := NewSmartRouterMetricsManager(SmartRouterMetricsManagerOptions{Registry: registry})
	before := countSeries(t, registry)
	for l := range listeners {
		spec := fmt.Sprintf("SPEC%d", l)
		for p := range providers {
			m.EndpointConnections(spec, "jsonrpc", fmt.Sprintf("node-%d", p), ConnTransportHTTP, true)
		}
		for i := range methods {
			m.RecordRequestSize(spec, "jsonrpc", fmt.Sprintf("eth_method%d", i), 100, 100)
		}
		for _, servedFrom := range []string{ServedFromProvider, ServedFromCache, ServedFromNone} {
			m.RecordOwnLatency(spec, "jsonrpc", servedFrom, time.Millisecond)
		}
	}
	const perListener = 3*17 + 2*14 // own latency by served_from, and the two sizes
	const perProvider = 2*17 + 5    // the two stages' times, opened, two failures, new and reused
	require.Equal(t, listeners*(perListener+providers*perProvider+methods*2), countSeries(t, registry)-before)
}
