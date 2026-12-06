package cache

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// cache_api_specifics carries spec beside chain_id, with its value.
func TestCacheAPISpecifics_CarriesSpec(t *testing.T) {
	built := newCacheMetrics()
	registry := prometheus.NewRegistry()
	registry.MustRegister(built.collectors()...)
	built.apiSpecifics.WithLabelValues("100", "ETH1", "hit").Set(1)

	families, err := registry.Gather()
	require.NoError(t, err)
	found := false
	for _, family := range families {
		if family.GetName() != "cache_api_specifics" {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, pair := range metric.GetLabel() {
				labels[pair.GetName()] = pair.GetValue()
			}
			require.Equal(t, "ETH1", labels["spec"])
			require.Equal(t, labels["chain_id"], labels["spec"])
			found = true
		}
	}
	require.True(t, found)
}
