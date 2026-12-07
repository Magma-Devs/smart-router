package rpcsmartrouter

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/staticspec"
	"github.com/magma-Devs/smart-router/version"
)

// buildInfoLabels gathers the one smartrouter_build_info series off registry.
func buildInfoLabels(t *testing.T, registry *prometheus.Registry) map[string]string {
	t.Helper()
	families, err := registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "smartrouter_build_info" {
			continue
		}
		require.Len(t, family.GetMetric(), 1, "one series per process")
		require.Equal(t, 1.0, family.GetMetric()[0].GetGauge().GetValue())
		labels := map[string]string{}
		for _, pair := range family.GetMetric()[0].GetLabel() {
			labels[pair.GetName()] = pair.GetValue()
		}
		return labels
	}
	t.Fatal("no smartrouter_build_info series")
	return nil
}

// The build's version and commit are the binary's stamp; spec_version is the commit the bundled
// specs name, unknown for a bundle that names none, none for a router without a bundle.
func TestPublishBuildInfo_NamesTheBinaryAndItsBundledSpecs(t *testing.T) {
	prevVersion, prevCommit := version.Version, version.Commit
	version.Version, version.Commit = "v1.7.6", "8449d17a0b1c2d3e4f5a6b7c8d9e0f1a2b3c4d5e"
	t.Cleanup(func() { version.Version, version.Commit = prevVersion, prevCommit })

	noCommitBundle := t.TempDir()
	contents, err := os.ReadFile("../../specs/ethereum.json")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(noCommitBundle, "ethereum.json"), contents, 0o600))

	cases := []struct {
		name       string
		bundledDir string
		sources    []string
		want       string
	}{
		{"bundle with SPEC_COMMIT", ethereumBundle(t), nil, specSourceTestCommit},
		{"bundle with a source over it", ethereumBundle(t), []string{"../../specs/ethereum.json"}, specSourceTestCommit},
		{"bundle without SPEC_COMMIT", noCommitBundle, nil, staticspec.UnknownCommit},
		{"no bundle", filepath.Join(t.TempDir(), "absent"), []string{"../../specs/ethereum.json"}, noBundleSpecVersion},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			catalog, err := staticspec.LoadSpecCatalog(context.Background(), tc.bundledDir, tc.sources, "", "")
			require.NoError(t, err)

			registry := prometheus.NewRegistry()
			manager := metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{Registry: registry})
			publishBuildInfo(manager, catalog)

			require.Equal(t, map[string]string{
				"version":      "v1.7.6",
				"commit":       "8449d17a0b1c2d3e4f5a6b7c8d9e0f1a2b3c4d5e",
				"spec_version": tc.want,
			}, buildInfoLabels(t, registry))
		})
	}
}
