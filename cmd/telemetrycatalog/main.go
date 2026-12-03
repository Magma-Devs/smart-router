// telemetrycatalog writes the telemetry catalog: every metric family the router and its cache
// register, every declared log event with its fields, and every error code, as JSON. The file names
// the build it describes, version and commit, from the same -ldflags stamp smartrouter_build_info
// reports; a build without the stamp writes version "dev" and commit "none".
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
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/performance"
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
	// "" when its start registers them. TestRequiresMatchesRegistration holds it to the default
	// registry after that start.
	requires string
}

// sources are every place the binary builds a metric collector. A new place is a new row here;
// TestCatalogNamesEveryRegisteredFamily fails until it is.
var sources = []componentSource{
	// RPCSmartRouter.Start builds the manager and calls InitErrorMetrics and InitSpecRowsMetrics.
	{"router", routerManagerCollectors, metrics.FamilyUnits, ""},
	{"router", func() ([]prometheus.Collector, error) { return metrics.ErrorMetricCollectors(), nil }, metrics.FamilyUnits, ""},
	{"router", func() ([]prometheus.Collector, error) { return metrics.SpecRowsMetricCollectors(), nil }, metrics.FamilyUnits, ""},
	// Registered at package init.
	{"router", func() ([]prometheus.Collector, error) { return holdoff.MetricCollectors(), nil }, holdoff.MetricUnits, ""},
	// Registered by the first RESP cache the router builds, which it builds only with resp-cache
	// configured (performance.SelectCacheBackend).
	{"router", func() ([]prometheus.Collector, error) { return performance.RespCacheMetricCollectors(), nil }, performance.RespCacheMetricUnits, performance.RespCacheViperKey},
	// CacheServer.InitCache registers them.
	{"cache", func() ([]prometheus.Collector, error) { return cache.MetricCollectors(), nil }, cache.MetricUnits, ""},
}

// events are the router's declared log events. A new event is a new row here;
// TestCatalogNamesEveryDeclaredEvent fails until it is.
var events = []func() (telemetrycatalog.Event, error){
	rpcsmartrouter.RelayEndCatalogEvent,
}

// routerManagerCollectors builds a SmartRouterMetricsManager as the router does and returns what it
// registered.
func routerManagerCollectors() ([]prometheus.Collector, error) {
	recorder := telemetrycatalog.NewRecorder()
	if metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{Registry: prometheus.NewRegistry(), Registerer: recorder}) == nil {
		return nil, fmt.Errorf("the metrics manager was not built")
	}
	return recorder.Collectors(), nil
}

// buildCatalog builds the catalog of this binary, stamped with its version and commit. A family the
// units map of its source does not declare gets neither a unit nor a reason; the test refuses it.
func buildCatalog() (*telemetrycatalog.Catalog, error) {
	catalog := &telemetrycatalog.Catalog{
		SchemaVersion: telemetrycatalog.SchemaVersion,
		Version:       version.Version,
		Commit:        version.Commit,
	}
	seen := map[string]bool{}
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
				if seen[metric.Name] {
					return nil, fmt.Errorf("metric family %s is built in two places", metric.Name)
				}
				seen[metric.Name] = true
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
