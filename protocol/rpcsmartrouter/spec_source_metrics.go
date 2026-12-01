package rpcsmartrouter

import (
	"net/url"

	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/statetracker"
	"github.com/magma-Devs/smart-router/utils/specfetcher"
)

// publishSpecSource writes, once per process, the spec sources the router loaded and whether they
// failed as a whole (PRD §5.6, §6; MAG-5601): smartrouter_spec_source_info and
// smartrouter_spec_source_fallback, every reason written, zeros included.
func publishSpecSource(metricsManager *metrics.SmartRouterMetricsManager, catalog *statetracker.SpecCatalog) {
	for _, source := range catalog.Sources {
		metricsManager.SetSpecSourceInfo(source.Kind, sourceLabel(source.Source), source.Commit)
	}
	metricsManager.SetSpecSourceFallback(specfetcher.SourceFallbackReasons, catalog.SourceFallback)
}

// sourceLabel is a source as the metric names it: a URL without its user info and query, where a
// token could sit.
func sourceLabel(source string) string {
	parsed, err := url.Parse(source)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return source
	}
	parsed.User = nil
	parsed.RawQuery = ""
	parsed.Fragment = ""
	return parsed.String()
}
