package rpcsmartrouter

import (
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/staticspec"
	"github.com/magma-Devs/smart-router/version"
)

// noBundleSpecVersion is smartrouter_build_info's spec_version for a router that runs without a
// bundle (outside its image). staticspec.UnknownCommit is a bundle that names no commit.
const noBundleSpecVersion = "none"

// publishBuildInfo writes smartrouter_build_info once per process, after the specs load: the
// binary's stamped version and commit, and the commit of the specs its image bundles.
func publishBuildInfo(metricsManager *metrics.SmartRouterMetricsManager, catalog *staticspec.SpecCatalog) {
	metricsManager.SetBuildInfo(version.Version, version.Commit, bundledSpecVersion(catalog))
}

// bundledSpecVersion is the commit the bundled source names: "none" without a bundle.
func bundledSpecVersion(catalog *staticspec.SpecCatalog) string {
	if catalog == nil || !catalog.Bundled {
		return noBundleSpecVersion
	}
	for _, source := range catalog.Sources {
		if source.Kind == staticspec.SourceKindBundled {
			return source.Commit
		}
	}
	return staticspec.UnknownCommit
}
