package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// smartrouter_build_info holds exactly one series, labelled with the build: a second call replaces
// the first rather than leaving two builds on the page.
func TestSetBuildInfo_OneSeriesNamingTheBuild(t *testing.T) {
	registry := prometheus.NewRegistry()
	m := NewSmartRouterMetricsManager(SmartRouterMetricsManagerOptions{Registry: registry})

	m.SetBuildInfo("v1.7.6", "8449d17a0b1c2d3e4f5a6b7c8d9e0f1a2b3c4d5e", "5f5ed0b18c89ac5698847daa4e04e259920447fd")
	m.SetBuildInfo("v1.7.7", "0123456789abcdef0123456789abcdef01234567", "none")

	require.Equal(t, 1, testutil.CollectAndCount(m.routerBuildInfo, "smartrouter_build_info"))
	require.Equal(t, 1.0, testutil.ToFloat64(m.routerBuildInfo.WithLabelValues("v1.7.7", "0123456789abcdef0123456789abcdef01234567", "none")))

	families, err := registry.Gather()
	require.NoError(t, err)
	var found bool
	for _, family := range families {
		if family.GetName() != "smartrouter_build_info" {
			continue
		}
		found = true
		require.Len(t, family.GetMetric(), 1)
		labels := map[string]string{}
		for _, pair := range family.GetMetric()[0].GetLabel() {
			labels[pair.GetName()] = pair.GetValue()
		}
		require.Equal(t, map[string]string{"version": "v1.7.7", "commit": "0123456789abcdef0123456789abcdef01234567", "spec_version": "none"}, labels)
	}
	require.True(t, found, "smartrouter_build_info is on the manager's registry")

	var disabled *SmartRouterMetricsManager
	disabled.SetBuildInfo("v1.7.6", "x", "y") // metrics off: no panic
}
