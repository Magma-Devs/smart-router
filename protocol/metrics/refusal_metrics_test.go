package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// MAG-6269: the refusal path's two families. The counter names a url by its fingerprint, never the
// url; the episode gauge has a series per state only while that state holds, escalated only while
// open, so a firing alert resolves when its series goes.
func TestRefusalPathMetrics_MAG6269(t *testing.T) {
	registry := prometheus.NewRegistry()
	m := NewSmartRouterMetricsManager(SmartRouterMetricsManagerOptions{Registry: registry})
	require.NotNil(t, m)

	m.RecordProviderAccessRefused("ETH1", "jsonrpc", "provider-a", "https://node.example/v1/secret-key", "client", "403")
	counted := seriesOf(t, registry)["smartrouter_provider_access_refused_total"]
	require.Len(t, counted, 1)
	require.Equal(t, URLFingerprint("https://node.example/v1/secret-key"), counted[0]["url"])
	require.Equal(t, "client", counted[0]["source"])
	require.Equal(t, "403", counted[0]["status"])

	states := func() []string {
		var out []string
		for _, labels := range seriesOf(t, registry)["smartrouter_provider_refusal_episode"] {
			require.Equal(t, "customer", labels["key_owner"])
			out = append(out, labels["state"])
		}
		return out
	}
	m.SetProviderRefusalEpisode("ETH1", "jsonrpc", "provider-a", "customer", true, false)
	require.ElementsMatch(t, []string{RefusalEpisodeOpen}, states())
	m.SetProviderRefusalEpisode("ETH1", "jsonrpc", "provider-a", "customer", true, true)
	require.ElementsMatch(t, []string{RefusalEpisodeOpen, RefusalEpisodeEscalated}, states())
	m.SetProviderRefusalEpisode("ETH1", "jsonrpc", "provider-a", "customer", false, true)
	require.Empty(t, states(), "an episode that ended has no series, escalated or not")

	var nilManager *SmartRouterMetricsManager
	nilManager.RecordProviderAccessRefused("ETH1", "jsonrpc", "p", "u", "client", "401")
	nilManager.SetProviderRefusalEpisode("ETH1", "jsonrpc", "p", "unknown", true, false)
}
