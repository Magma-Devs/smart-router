package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

var testSourceReasons = []string{"host_unreachable", "ref_not_found", "not_archive", "no_spec_parsed"}

func newSmartRouterForSpecSourceTest() *SmartRouterMetricsManager {
	return &SmartRouterMetricsManager{
		specSourceInfo:          prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "t_sr_spec_source_info"}, []string{"kind", "source", "commit"}),
		specSourceFallback:      prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "t_sr_spec_source_fallback"}, []string{"reason"}),
		specSourceFallbackTotal: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "t_sr_spec_source_fallback_total"}, []string{"reason"}),
		urlToProviderNames:      make(map[string][]string),
	}
}

// PRD §5.6, §6 (MAG-5601): the source gauge names each source the router loaded; the fallback gauge
// is 1 only for the reason the sources failed, every reason written at boot, and the counter counts
// the fallback once with a 0 series for every other reason.
func TestSetSpecSource_NamesTheSourcesAndEveryFallbackReason(t *testing.T) {
	m := newSmartRouterForSpecSourceTest()

	m.SetSpecSourceInfo("bundled", "/smart-router/specs", "5f5ed0b18c89ac5698847daa4e04e259920447fd")
	m.SetSpecSourceFallback(testSourceReasons, "not_archive")

	require.Equal(t, 1.0, testutil.ToFloat64(m.specSourceInfo.WithLabelValues("bundled", "/smart-router/specs", "5f5ed0b18c89ac5698847daa4e04e259920447fd")))
	for _, reason := range testSourceReasons {
		want := 0.0
		if reason == "not_archive" {
			want = 1
		}
		require.Equal(t, want, testutil.ToFloat64(m.specSourceFallback.WithLabelValues(reason)), reason)
		require.Equal(t, want, testutil.ToFloat64(m.specSourceFallbackTotal.WithLabelValues(reason)), reason)
	}
	require.Equal(t, 4, testutil.CollectAndCount(m.specSourceFallback), "every reason, 0 included")
	require.Equal(t, 4, testutil.CollectAndCount(m.specSourceFallbackTotal), "every reason, 0 included")

	healthy := newSmartRouterForSpecSourceTest()
	healthy.SetSpecSourceFallback(testSourceReasons, "")
	for _, reason := range testSourceReasons {
		require.Equal(t, 0.0, testutil.ToFloat64(healthy.specSourceFallback.WithLabelValues(reason)), "a source that loaded: %s", reason)
	}

	var disabled *SmartRouterMetricsManager
	disabled.SetSpecSourceInfo("bundled", "/smart-router/specs", "unknown") // metrics off: no panic
	disabled.SetSpecSourceFallback(testSourceReasons, "not_archive")
}

// PRD §5.4 (MAG-5609): smartrouter_spec_rows_may_act is 1 when the rows may act and 0 when they are
// counted only.
func TestSetSpecRowsMayAct(t *testing.T) {
	m := &SmartRouterMetricsManager{specRowsMayAct: prometheus.NewGauge(prometheus.GaugeOpts{Name: "t_sr_spec_rows_may_act"})}

	m.SetSpecRowsMayAct(true)
	require.Equal(t, 1.0, testutil.ToFloat64(m.specRowsMayAct))
	m.SetSpecRowsMayAct(false)
	require.Equal(t, 0.0, testutil.ToFloat64(m.specRowsMayAct))

	var unset *SmartRouterMetricsManager
	require.NotPanics(t, func() { unset.SetSpecRowsMayAct(true) })
	require.NotPanics(t, func() { (&SmartRouterMetricsManager{}).SetSpecRowsMayAct(true) })
}
