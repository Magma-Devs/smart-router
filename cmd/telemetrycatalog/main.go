// telemetrycatalog writes the telemetry catalog: every metric family the router and its cache
// register, their metrics pages' own among them, every declared log event the router writes with its
// fields (through utils.LogEvent, and the narrative lines utils.FormatEvent declares), and every
// error code, as JSON. The file names the build it describes, version and commit, from the
// same -ldflags stamp smartrouter_build_info reports; a build without the stamp writes version
// "dev" and commit "none".
//
//	telemetrycatalog [-out FILE]    write the catalog to FILE (default: stdout)
//
// The committed file (docs/telemetry-catalog.json) is unstamped, and the test beside this command
// fails when it differs from what the code registers. Regenerate it with:
//
//	go run ./cmd/telemetrycatalog -out docs/telemetry-catalog.json
//
// The release generates the copy it attaches with the stamp its binaries carry:
//
//	go run -ldflags "-X github.com/magma-Devs/smart-router/version.Version=<tag> \
//	  -X github.com/magma-Devs/smart-router/version.Commit=<full commit>" ./cmd/telemetrycatalog -out FILE
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/magma-Devs/smart-router/ecosystem/cache"
	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/performance"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/protocol/rpcsmartrouter"
	"github.com/magma-Devs/smart-router/protocol/telemetrycatalog"
	"github.com/magma-Devs/smart-router/version"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("telemetrycatalog", flag.ContinueOnError)
	flags.SetOutput(stderr)
	out := flags.String("out", "", "file to write the catalog to (default: stdout)")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	encoded, err := encodedCatalog()
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if *out == "" {
		_, _ = stdout.Write(encoded)
		return 0
	}
	if err := os.WriteFile(*out, encoded, 0o600); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

// componentSource is one place collectors are built, the process that serves them, the unit of
// each family they build, and the setting the process registers them under.
type componentSource struct {
	component  string
	collectors func() ([]prometheus.Collector, error)
	// units is the map beside the collectors that declares each family's unit.
	units map[string]metrics.FamilyUnit
	// requires names the setting without which the process does not register these collectors;
	// "" when its start registers them whenever it serves metrics. TestRequiresMatchesRegistration
	// holds it to the default registry after that start.
	requires string
	// library is true where the client library builds the collectors, so that no Name literal of
	// this module names their families: a metrics page's own.
	library bool
}

// sources are every place the binary builds a metric collector, or has the client library build
// one. A new place is a new row here; TestCatalogNamesEveryRegisteredFamily fails until it is, and
// TestCatalogNamesEveryFamilyOnTheRoutersPage for a family the library names.
var sources = []componentSource{
	// RPCSmartRouter.Start builds the manager and calls InitErrorMetrics and InitSpecRowsMetrics.
	{"router", routerManagerCollectors, metrics.FamilyUnits, "", false},
	// The manager registers these only with --additional-cache-metrics.
	{"router", additionalCacheCollectors, metrics.FamilyUnits, common.AdditionalCacheMetricsFlagName, false},
	{"router", func() ([]prometheus.Collector, error) { return metrics.ErrorMetricCollectors(), nil }, metrics.FamilyUnits, "", false},
	{"router", func() ([]prometheus.Collector, error) { return metrics.SpecRowsMetricCollectors(), nil }, metrics.FamilyUnits, "", false},
	// The manager builds its metrics page when it has a listen address, which is when the router
	// serves metrics: the page registers its own families.
	{"router", registeredBy(metrics.RegisterMetricsPage), metrics.FamilyUnits, "", true},
	// Registered at package init.
	{"router", func() ([]prometheus.Collector, error) { return holdoff.MetricCollectors(), nil }, holdoff.MetricUnits, "", false},
	// Registered by the first RESP cache the router builds, which it builds only with resp-cache
	// configured (performance.SelectCacheBackend).
	{"router", func() ([]prometheus.Collector, error) { return performance.RespCacheMetricCollectors(), nil }, performance.RespCacheMetricUnits, performance.RespCacheViperKey, false},
	// Registered by the first RESP cache the router builds with --additional-cache-metrics, which
	// takes resp-cache too.
	{"router", func() ([]prometheus.Collector, error) { return performance.RespCacheEntryMetricCollectors(), nil }, performance.RespCacheMetricUnits, common.AdditionalCacheMetricsFlagName, false},
	// CacheServer.InitCache registers them, and builds the metrics page that registers its own.
	{"cache", func() ([]prometheus.Collector, error) { return cache.MetricCollectors(), nil }, cache.MetricUnits, "", false},
	{"cache", registeredBy(cache.RegisterMetricsPage), cache.MetricUnits, "", true},
}

// events are the declared log events the router writes, by name: those utils.LogEvent writes, and the
// narrative lines utils.FormatEvent declares. A new event is a new row here;
// TestCatalogNamesEveryDeclaredEvent fails until it is. A FormatEvent line's fields are the
// attributes of each call, which no marshaller lists: its describer lists each call's attributes
// (telemetrycatalog.DescribeFormatEvent), and tests hold them to the lines the router writes.
var events = []func() (telemetrycatalog.Event, error){
	rpcsmartrouter.ConfigEffectiveCatalogEvent,
	chainlib.ConnectionEndCatalogEvent,
	rpcsmartrouter.RelayEndCatalogEvent,
	rpcsmartrouter.RouterShutdownCatalogEvent,
	rpcsmartrouter.SubscriptionEndCatalogEvent,
	rpcsmartrouter.VerificationEndCatalogEvent,
	// utils.FormatEvent: the provider lifecycle events (docs/PROVIDER-LIFECYCLE-EVENTS.md).
	routersession.ProviderBlockedCatalogEvent,
	routersession.ProviderEpochReleaseCatalogEvent,
	routersession.ProviderPoolEmptyCatalogEvent,
	routersession.ProviderReconnectedCatalogEvent,
	rpcsmartrouter.ProviderReverifiedCatalogEvent,
	routersession.ProviderUnblockedCatalogEvent,
	// utils.FormatEvent: the refusal path's event (docs/REFUSAL-PATH.md).
	rpcsmartrouter.AccessRefusedCatalogEvent,
}

// routerManagerCollectors builds a SmartRouterMetricsManager as the router does without
// --additional-cache-metrics and returns what it registered.
func routerManagerCollectors() ([]prometheus.Collector, error) {
	return managerCollectors(metrics.SmartRouterMetricsManagerOptions{})
}

// additionalCacheCollectors returns what the manager registers with --additional-cache-metrics and
// not without it.
func additionalCacheCollectors() ([]prometheus.Collector, error) {
	without, err := routerManagerCollectors()
	if err != nil {
		return nil, err
	}
	registered := map[string]bool{}
	for _, collector := range without {
		described, err := telemetrycatalog.Describe(collector, "router")
		if err != nil {
			return nil, err
		}
		for _, metric := range described {
			registered[metric.Name] = true
		}
	}
	with, err := managerCollectors(metrics.SmartRouterMetricsManagerOptions{AdditionalCacheMetrics: true})
	if err != nil {
		return nil, err
	}
	var added []prometheus.Collector
	for _, collector := range with {
		described, err := telemetrycatalog.Describe(collector, "router")
		if err != nil {
			return nil, err
		}
		if !registered[described[0].Name] {
			added = append(added, collector)
		}
	}
	if len(added) == 0 {
		return nil, fmt.Errorf("the metrics manager registers nothing more with --%s", common.AdditionalCacheMetricsFlagName)
	}
	return added, nil
}

// managerCollectors builds a SmartRouterMetricsManager from options on a registry of its own and
// returns what it registered.
func managerCollectors(options metrics.SmartRouterMetricsManagerOptions) ([]prometheus.Collector, error) {
	recorder := telemetrycatalog.NewRecorder()
	options.Registry, options.Registerer = prometheus.NewRegistry(), recorder
	if metrics.NewSmartRouterMetricsManager(options) == nil {
		return nil, fmt.Errorf("the metrics manager was not built")
	}
	return recorder.Collectors(), nil
}

// registeredBy returns, as a source's collectors, what register registers on the registerer it is
// given.
func registeredBy(register func(prometheus.Registerer)) func() ([]prometheus.Collector, error) {
	return func() ([]prometheus.Collector, error) {
		recorder := telemetrycatalog.NewRecorder()
		register(recorder)
		return recorder.Collectors(), nil
	}
}

// buildCatalog builds the catalog of this binary, stamped with its version and commit. A family the
// units map of its source does not declare gets neither a unit nor a reason; the test refuses it. A
// family both processes register has a row for each.
func buildCatalog() (*telemetrycatalog.Catalog, error) {
	catalog := &telemetrycatalog.Catalog{
		SchemaVersion: telemetrycatalog.SchemaVersion,
		Version:       version.Version,
		Commit:        version.Commit,
	}
	seen := map[[2]string]bool{}
	for _, source := range sources {
		collectors, err := source.collectors()
		if err != nil {
			return nil, err
		}
		for _, collector := range collectors {
			described, err := telemetrycatalog.Describe(collector, source.component)
			if err != nil {
				return nil, err
			}
			for _, metric := range described {
				row := [2]string{source.component, metric.Name}
				if seen[row] {
					return nil, fmt.Errorf("metric family %s is built in two places of the %s", metric.Name, source.component)
				}
				seen[row] = true
				unit := source.units[metric.Name]
				metric.Unit = string(unit.Unit)
				metric.Unitless = string(unit.Unitless)
				metric.Requires = source.requires
				catalog.Metrics = append(catalog.Metrics, metric)
			}
		}
	}
	telemetrycatalog.SortMetrics(catalog.Metrics)
	for _, describe := range events {
		event, err := describe()
		if err != nil {
			return nil, err
		}
		catalog.Events = append(catalog.Events, event)
	}
	catalog.ErrorCodes = telemetrycatalog.ErrorCodes(common.RegisteredRouterErrors())
	return catalog, nil
}

func encodedCatalog() ([]byte, error) {
	catalog, err := buildCatalog()
	if err != nil {
		return nil, err
	}
	return encode(catalog)
}

func encode(catalog *telemetrycatalog.Catalog) ([]byte, error) {
	var encoded bytes.Buffer
	encoder := json.NewEncoder(&encoded)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(catalog); err != nil {
		return nil, err
	}
	return encoded.Bytes(), nil
}
