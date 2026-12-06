package main

import (
	"bytes"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/ecosystem/cache"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/telemetrycatalog"
)

const (
	repoRoot      = "../.."
	committedFile = "../../docs/telemetry-catalog.json"
	regenerate    = "go run ./cmd/telemetrycatalog -out docs/telemetry-catalog.json"
)

// The committed catalog is the one the code builds. A change to a metric family, a declared event's
// fields or the error registry regenerates it in the same commit. The committed file is unstamped;
// the version and commit of the build running this test (a test binary built with -ldflags has
// them) are not compared, and everything else is compared byte for byte.
func TestCommittedCatalogIsCurrent(t *testing.T) {
	committed, err := os.ReadFile(committedFile)
	require.NoError(t, err)
	var stamp struct {
		Version string `json:"version"`
		Commit  string `json:"commit"`
	}
	require.NoError(t, json.Unmarshal(committed, &stamp))
	require.Equal(t, telemetrycatalog.UnstampedVersion, stamp.Version, "docs/telemetry-catalog.json carries a release stamp; regenerate it with\n\n\t%s\n", regenerate)
	require.Equal(t, telemetrycatalog.UnstampedCommit, stamp.Commit, "docs/telemetry-catalog.json carries a release stamp; regenerate it with\n\n\t%s\n", regenerate)

	catalog, err := buildCatalog()
	require.NoError(t, err)
	catalog.Version, catalog.Commit = stamp.Version, stamp.Commit
	built, err := encode(catalog)
	require.NoError(t, err)
	if !bytes.Equal(built, committed) {
		t.Fatalf("docs/telemetry-catalog.json differs from what the code registers; regenerate it with\n\n\t%s\n", regenerate)
	}
}

// Every family declares its unit, or why it has none, in the units map beside its collectors, and
// every row of those maps names a family. A name that ends in a unit declares that unit (a
// _seconds name may hold a Unix time instead).
func TestEveryFamilyDeclaresItsUnit(t *testing.T) {
	declared := map[uintptr]map[string]metrics.FamilyUnit{}
	built := map[uintptr]map[string]bool{}
	for _, source := range sources {
		units := reflect.ValueOf(source.units).Pointer()
		declared[units] = source.units
		if built[units] == nil {
			built[units] = map[string]bool{}
		}
		collectors, err := source.collectors()
		require.NoError(t, err)
		for _, collector := range collectors {
			described, err := telemetrycatalog.Describe(collector, source.component)
			require.NoError(t, err)
			for _, metric := range described {
				built[units][metric.Name] = true
				unit, ok := source.units[metric.Name]
				require.True(t, ok, "%s declares no unit: add it to the units map its source row in cmd/telemetrycatalog names, a metrics.Measured unit or a metrics.Unitless reason", metric.Name)
				require.NoError(t, unit.Validate(), metric.Name)
				if suffix := telemetrycatalog.SuffixUnit(metric.Name); suffix != "" {
					agrees := string(unit.Unit) == suffix || (suffix == string(metrics.UnitSeconds) && unit.Unit == metrics.UnitUnixSeconds)
					require.True(t, agrees, "%s ends in _%s but declares %+v", metric.Name, suffix, unit)
				}
			}
		}
	}
	for units, rows := range declared {
		for name := range rows {
			require.True(t, built[units][name], "a units map declares %s, which its source builds no family of", name)
		}
	}
}

// startRegistrations makes the starts' registrations once per test binary: the cache's registers
// with MustRegister, which panics on a second run (-count).
var startRegistrations sync.Once

// requires is what registration says. After the registrations the processes' starts make whenever
// they serve metrics (the package inits, then those TestStartRegistersUnconditionally pins, each
// with a listen address), a fresh copy of a source's collectors is already on the default registry
// exactly when its row requires nothing. A source registered only under a setting must name it.
func TestRequiresMatchesRegistration(t *testing.T) {
	startRegistrations.Do(func() {
		metrics.InitErrorMetrics()
		metrics.InitSpecRowsMetrics()
		require.NotNil(t, metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{NetworkAddress: "127.0.0.1:0"}))
		require.NotNil(t, cache.NewCacheMetricsServer("127.0.0.1:0"))
	})

	for _, source := range sources {
		collectors, err := source.collectors()
		require.NoError(t, err)
		for _, collector := range collectors {
			described, err := telemetrycatalog.Describe(collector, source.component)
			require.NoError(t, err)
			registered := false
			if err := prometheus.DefaultRegisterer.Register(collector); err != nil {
				var already prometheus.AlreadyRegisteredError
				require.ErrorAs(t, err, &already, described[0].Name)
				registered = true
			} else {
				prometheus.DefaultRegisterer.Unregister(collector)
			}
			if source.requires == "" {
				require.True(t, registered, "%s is not registered when the process starts: its source row in cmd/telemetrycatalog names the setting it is registered under (requires)", described[0].Name)
			} else {
				require.False(t, registered, "%s is registered when the process starts, yet its source row requires %q", described[0].Name, source.requires)
			}
		}
	}
}

// The registrations TestRequiresMatchesRegistration makes stand for the processes' starts: each is a
// statement of the start function's own body, inside no if, loop or switch.
func TestStartRegistersUnconditionally(t *testing.T) {
	for _, c := range []struct{ file, function, call string }{
		{"protocol/rpcsmartrouter/rpcsmartrouter.go", "Start", "metrics.InitErrorMetrics"},
		{"protocol/rpcsmartrouter/rpcsmartrouter.go", "Start", "metrics.InitSpecRowsMetrics"},
		{"protocol/rpcsmartrouter/rpcsmartrouter.go", "Start", "metrics.NewSmartRouterMetricsManager"},
		{"ecosystem/cache/server.go", "InitCache", "NewCacheMetricsServer"},
	} {
		file, err := parser.ParseFile(token.NewFileSet(), filepath.Join(repoRoot, c.file), nil, 0)
		require.NoError(t, err)
		found := false
		for _, decl := range file.Decls {
			function, ok := decl.(*ast.FuncDecl)
			if !ok || function.Name.Name != c.function || function.Body == nil {
				continue
			}
			for _, statement := range function.Body.List {
				var expr ast.Expr
				switch s := statement.(type) {
				case *ast.ExprStmt:
					expr = s.X
				case *ast.AssignStmt:
					if len(s.Rhs) == 1 {
						expr = s.Rhs[0]
					}
				}
				if call, ok := expr.(*ast.CallExpr); ok && types.ExprString(call.Fun) == c.call {
					found = true
				}
			}
		}
		require.True(t, found, "%s: %s no longer calls %s as a statement of its own body; TestRequiresMatchesRegistration must follow where the process registers", c.file, c.function, c.call)
	}
}

// The catalog is complete: every family a non-test file of this module builds with a
// prometheus.New* call is in it, and nothing else is but what the client library builds for a
// source marked library. A file that builds collectors and is not a source of cmd/telemetrycatalog
// fails here, with the family's name.
func TestCatalogNamesEveryRegisteredFamily(t *testing.T) {
	catalog, err := buildCatalog()
	require.NoError(t, err)
	inCatalog := map[string]bool{}
	for _, metric := range catalog.Metrics {
		inCatalog[metric.Name] = true
	}
	fromLibrary := map[string]bool{}
	for _, source := range sources {
		if !source.library {
			continue
		}
		collectors, err := source.collectors()
		require.NoError(t, err)
		for _, collector := range collectors {
			described, err := telemetrycatalog.Describe(collector, source.component)
			require.NoError(t, err)
			for _, metric := range described {
				fromLibrary[metric.Name] = true
			}
		}
	}

	nameLiteral := regexp.MustCompile(`Name:\s+"([a-zA-Z_:][a-zA-Z0-9_:]*)"`)
	inCode := map[string]string{}
	walkModuleGoFiles(t, func(path string, source []byte) {
		if !bytes.Contains(source, []byte("prometheus.New")) {
			return
		}
		for _, match := range nameLiteral.FindAllSubmatch(source, -1) {
			inCode[string(match[1])] = path
		}
	})
	require.NotEmpty(t, inCode)

	for name, path := range inCode {
		require.True(t, inCatalog[name], "%s builds %s, which the catalog lacks: add its collectors to sources in cmd/telemetrycatalog", path, name)
	}
	for name := range inCatalog {
		_, found := inCode[name]
		require.True(t, found || fromLibrary[name], "the catalog lists %s, which no prometheus.New* call in the module names", name)
		require.False(t, found && fromLibrary[name], "%s is named in the module, yet a source marked library builds it", name)
	}
	t.Logf("%d families in %d rows, %d of them the client library's", len(inCatalog), len(catalog.Metrics), len(fromLibrary))
}

// The catalog names every family the router's page serves when it starts, the client library's own
// among them, which no Name literal of this module carries. A manager built with a listen address,
// as Start builds it, on a registry holding what the default registry holds, gathers no family
// outside the catalog's router rows but go_* and process_*.
func TestCatalogNamesEveryFamilyOnTheRoutersPage(t *testing.T) {
	catalog, err := buildCatalog()
	require.NoError(t, err)
	inCatalog := map[string]bool{}
	for _, metric := range catalog.Metrics {
		if metric.Component == "router" {
			inCatalog[metric.Name] = true
		}
	}

	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	require.NotNil(t, metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{NetworkAddress: "127.0.0.1:0", Registry: registry}))
	families, err := registry.Gather()
	require.NoError(t, err)

	var served, missing []string
	for _, family := range families {
		name := family.GetName()
		if strings.HasPrefix(name, "go_") || strings.HasPrefix(name, "process_") {
			continue
		}
		served = append(served, name)
		if !inCatalog[name] {
			missing = append(missing, name)
		}
	}
	require.Contains(t, served, "promhttp_metric_handler_errors_total", "the manager under test serves the metrics page")
	require.Empty(t, missing, "the router's page serves families the catalog lacks: add the place that registers them to sources in cmd/telemetrycatalog")
	t.Logf("%d families on the page at start, %d of them outside go_* and process_*", len(families), len(served))
}

// Every declared event the router writes through utils.LogEvent is in the catalog, and nothing else
// is. The provider lifecycle lines, written through utils.FormatEvent, are not read here.
func TestCatalogNamesEveryDeclaredEvent(t *testing.T) {
	catalog, err := buildCatalog()
	require.NoError(t, err)
	var inCatalog []string
	for _, event := range catalog.Events {
		inCatalog = append(inCatalog, event.Name)
	}

	written := map[string]bool{}
	constants := map[string]map[string]string{} // package directory -> constant -> value
	type call struct{ dir, arg string }
	var calls []call
	walkModuleGoFiles(t, func(path string, source []byte) {
		file, err := parser.ParseFile(token.NewFileSet(), path, source, 0)
		require.NoError(t, err)
		dir := filepath.Dir(path)
		if constants[dir] == nil {
			constants[dir] = map[string]string{}
		}
		ast.Inspect(file, func(node ast.Node) bool {
			switch n := node.(type) {
			case *ast.ValueSpec:
				for i, name := range n.Names {
					if i < len(n.Values) {
						if literal, ok := n.Values[i].(*ast.BasicLit); ok && literal.Kind == token.STRING {
							value, _ := strconv.Unquote(literal.Value)
							constants[dir][name.Name] = value
						}
					}
				}
			case *ast.CallExpr:
				selector, ok := n.Fun.(*ast.SelectorExpr)
				if !ok || selector.Sel.Name != "LogEvent" || len(n.Args) == 0 {
					return true
				}
				switch arg := n.Args[0].(type) {
				case *ast.BasicLit:
					value, _ := strconv.Unquote(arg.Value)
					written[value] = true
				case *ast.Ident:
					calls = append(calls, call{dir: dir, arg: arg.Name})
				default:
					t.Errorf("%s: LogEvent's event name is neither a literal nor a constant", path)
				}
			}
			return true
		})
	})
	for _, c := range calls {
		value, ok := constants[c.dir][c.arg]
		require.True(t, ok, "LogEvent(%s, ...) in %s: no string constant %s in that package", c.arg, c.dir, c.arg)
		written[value] = true
	}
	var inCode []string
	for name := range written {
		inCode = append(inCode, name)
	}
	sort.Strings(inCode)
	sort.Strings(inCatalog)
	require.Equal(t, inCode, inCatalog, "an event utils.LogEvent writes is a row of events in cmd/telemetrycatalog")
}

// walkModuleGoFiles calls visit with every non-test Go file of the root module, skipping nested
// modules (tools/wizard) and testdata.
func walkModuleGoFiles(t *testing.T, visit func(path string, source []byte)) {
	t.Helper()
	require.NoError(t, filepath.WalkDir(repoRoot, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if path != repoRoot {
				if entry.Name() == "testdata" || entry.Name() == "vendor" || strings.HasPrefix(entry.Name(), ".") {
					return filepath.SkipDir
				}
				if _, err := os.Stat(filepath.Join(path, "go.mod")); err == nil {
					return filepath.SkipDir
				}
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		source, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		visit(path, source)
		return nil
	}))
}
