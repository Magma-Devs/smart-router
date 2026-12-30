package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// PublishRouteURLs writes both states of every route it is given, 0 included, and deletes a route it
// is no longer given, on that chain and interface alone.
func TestPublishRouteURLs(t *testing.T) {
	m := NewSmartRouterMetricsManager(SmartRouterMetricsManagerOptions{})
	series := func() map[string]float64 {
		families, err := prometheus.DefaultGatherer.Gather()
		require.NoError(t, err)
		out := map[string]float64{}
		for _, family := range families {
			if family.GetName() != "smartrouter_route_urls" {
				continue
			}
			for _, s := range family.GetMetric() {
				labels := map[string]string{}
				for _, label := range s.GetLabel() {
					labels[label.GetName()] = label.GetValue()
				}
				if labels["spec"] == "ROUTEURLS-6837" {
					out[labels["apiInterface"]+" "+labels["route"]+" "+labels["state"]] = s.GetGauge().GetValue()
				}
			}
		}
		return out
	}

	m.PublishRouteURLs("ROUTEURLS-6837", "rest", map[string]RouteURLs{"-/v3": {InRotation: 1}})
	m.PublishRouteURLs("ROUTEURLS-6837", "jsonrpc", map[string]RouteURLs{"-/-": {InRotation: 2, Fallback: 1}, "archive/-": {}})
	require.Equal(t, map[string]float64{
		"rest -/v3 in_rotation": 1, "rest -/v3 fallback": 0,
		"jsonrpc -/- in_rotation": 2, "jsonrpc -/- fallback": 1,
		"jsonrpc archive/- in_rotation": 0, "jsonrpc archive/- fallback": 0,
	}, series())

	m.PublishRouteURLs("ROUTEURLS-6837", "jsonrpc", map[string]RouteURLs{"-/-": {Fallback: 3}})
	require.Equal(t, map[string]float64{
		"rest -/v3 in_rotation": 1, "rest -/v3 fallback": 0,
		"jsonrpc -/- in_rotation": 0, "jsonrpc -/- fallback": 3,
	}, series())

	require.NotPanics(t, func() {
		(*SmartRouterMetricsManager)(nil).PublishRouteURLs("ROUTEURLS-6837", "rest", nil)
	})
}
