// telemetrycatalog writes the telemetry catalog: every metric family the router and its cache
// register, every declared log event with its fields, and every error code, as JSON. The release
// attaches the committed file (docs/telemetry-catalog.json) to each release; the test beside this
// command fails when that file differs from what the code registers.
//
//	telemetrycatalog [-out FILE]    write the catalog to FILE (default: stdout)
//
// Regenerate the committed file with:
//
//	go run ./cmd/telemetrycatalog -out docs/telemetry-catalog.json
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

// componentSource is one place collectors are built, and the process that serves them.
type componentSource struct {
	component  string
	collectors func() ([]prometheus.Collector, error)
}

// sources are every place the binary builds a metric collector. A new place is a new row here;
// TestCatalogNamesEveryRegisteredFamily fails until it is.
var sources = []componentSource{
	{"router", routerManagerCollectors},
	{"router", func() ([]prometheus.Collector, error) { return metrics.ErrorMetricCollectors(), nil }},
	{"router", func() ([]prometheus.Collector, error) { return holdoff.MetricCollectors(), nil }},
	{"router", func() ([]prometheus.Collector, error) { return performance.RespCacheMetricCollectors(), nil }},
	{"cache", func() ([]prometheus.Collector, error) { return cache.MetricCollectors(), nil }},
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

func buildCatalog() (*telemetrycatalog.Catalog, error) {
	catalog := &telemetrycatalog.Catalog{SchemaVersion: telemetrycatalog.SchemaVersion}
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
	var encoded bytes.Buffer
	encoder := json.NewEncoder(&encoded)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(catalog); err != nil {
		return nil, err
	}
	return encoded.Bytes(), nil
}
