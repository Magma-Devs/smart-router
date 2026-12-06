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
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/protocol/telemetrycatalog"
	"github.com/magma-Devs/smart-router/utils"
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

// Every declared event the router writes is in the catalog, and nothing else is: each name
// utils.LogEvent or utils.LogEventLine writes, and each utils.DeclaredEvent utils.FormatEvent writes.
// An event LogEvent writes is at INFO. An event FormatEvent writes is at exactly the levels its calls
// pass, read off the calls' severities, and its describer lists one line for each call that writes
// it: a new call is a new line there, with the attributes that call passes.
func TestCatalogNamesEveryDeclaredEvent(t *testing.T) {
	catalog, err := buildCatalog()
	require.NoError(t, err)
	var inCatalog []string
	catalogLevels := map[string]string{}
	describedCalls := map[string]int{}
	for _, event := range catalog.Events {
		inCatalog = append(inCatalog, event.Name)
		catalogLevels[event.Name] = event.Level
		describedCalls[event.Name] = event.Calls
	}

	module := modulePath(t)
	type ref struct{ dir, name string }
	constants := map[ref]string{}       // a package's string constants
	declaredNames := map[ref]ast.Expr{} // a package's utils.DeclaredEvent variables: their Name
	var logEventArgs []ref              // LogEvent(constant, ...)
	type formatEventCall struct {
		path     string
		event    ast.Expr // the DeclaredEvent argument: a variable, pkg.Variable or a literal
		severity ast.Expr
		imports  map[string]string // the file's import names, to their directories
	}
	var formatEventCalls []formatEventCall
	written := map[string]bool{}
	formatEventLevels := map[string]map[string]bool{}
	formatEventCallCount := map[string]int{}

	walkModuleGoFiles(t, func(path string, source []byte) {
		file, err := parser.ParseFile(token.NewFileSet(), path, source, 0)
		require.NoError(t, err)
		dir := filepath.Dir(path)
		imports := map[string]string{}
		for _, spec := range file.Imports {
			importPath, _ := strconv.Unquote(spec.Path.Value)
			if !strings.HasPrefix(importPath, module+"/") {
				continue
			}
			name := filepath.Base(importPath)
			if spec.Name != nil {
				name = spec.Name.Name
			}
			imports[name] = filepath.Join(repoRoot, strings.TrimPrefix(importPath, module+"/"))
		}
		ast.Inspect(file, func(node ast.Node) bool {
			switch n := node.(type) {
			case *ast.ValueSpec:
				for i, name := range n.Names {
					if i >= len(n.Values) {
						continue
					}
					if literal, ok := n.Values[i].(*ast.BasicLit); ok && literal.Kind == token.STRING {
						value, _ := strconv.Unquote(literal.Value)
						constants[ref{dir, name.Name}] = value
					}
					if nameExpr, ok := declaredEventName(n.Values[i]); ok {
						declaredNames[ref{dir, name.Name}] = nameExpr
					}
				}
			case *ast.CallExpr:
				selector, ok := n.Fun.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				switch selector.Sel.Name {
				case "LogEvent", "LogEventLine":
					if len(n.Args) == 0 {
						return true
					}
					switch arg := n.Args[0].(type) {
					case *ast.BasicLit:
						value, _ := strconv.Unquote(arg.Value)
						written[value] = true
						catalogLevelIs(t, catalogLevels, value, "info", path)
					case *ast.Ident:
						logEventArgs = append(logEventArgs, ref{dir, arg.Name})
					default:
						t.Errorf("%s: %s's event name is neither a literal nor a constant", path, selector.Sel.Name)
					}
				case "FormatEvent":
					if len(n.Args) < 3 {
						return true
					}
					formatEventCalls = append(formatEventCalls, formatEventCall{path: path, event: n.Args[1], severity: n.Args[0], imports: imports})
				}
			}
			return true
		})
	})

	resolveString := func(dir string, expr ast.Expr) (string, bool) {
		switch e := expr.(type) {
		case *ast.BasicLit:
			value, err := strconv.Unquote(e.Value)
			return value, err == nil
		case *ast.Ident:
			value, ok := constants[ref{dir, e.Name}]
			return value, ok
		}
		return "", false
	}
	for _, arg := range logEventArgs {
		value, ok := constants[arg]
		require.True(t, ok, "LogEvent(%s, ...) in %s: no string constant %s in that package", arg.name, arg.dir, arg.name)
		written[value] = true
		catalogLevelIs(t, catalogLevels, value, "info", arg.dir)
	}
	for _, call := range formatEventCalls {
		dir := filepath.Dir(call.path)
		var nameExpr ast.Expr
		nameDir := dir
		switch e := call.event.(type) {
		case *ast.Ident:
			nameExpr = declaredNames[ref{dir, e.Name}]
		case *ast.SelectorExpr:
			if pkg, ok := e.X.(*ast.Ident); ok {
				nameDir = call.imports[pkg.Name]
				nameExpr = declaredNames[ref{nameDir, e.Sel.Name}]
			}
		default:
			nameExpr, _ = declaredEventName(call.event)
		}
		require.NotNil(t, nameExpr, "%s: FormatEvent's event is neither a utils.DeclaredEvent variable of the module nor a literal one", call.path)
		name, ok := resolveString(nameDir, nameExpr)
		require.True(t, ok, "%s: FormatEvent's utils.DeclaredEvent has a Name that is neither a literal nor a constant", call.path)
		written[name] = true

		severity := ""
		switch e := call.severity.(type) {
		case *ast.SelectorExpr:
			severity = e.Sel.Name
		case *ast.Ident:
			severity = e.Name
		}
		value, known := map[string]uint{"LOG_INFO": utils.LOG_INFO, "LOG_WARN": utils.LOG_WARN}[severity]
		level, declaredLevel := telemetrycatalog.FormatEventLevel(value)
		require.True(t, known && declaredLevel, "%s: FormatEvent(%s, %s, ...): a declared event is written at utils.LOG_INFO or utils.LOG_WARN", call.path, severity, name)
		if formatEventLevels[name] == nil {
			formatEventLevels[name] = map[string]bool{}
		}
		formatEventLevels[name][level] = true
		formatEventCallCount[name]++
	}

	var inCode []string
	for name := range written {
		inCode = append(inCode, name)
	}
	sort.Strings(inCode)
	sort.Strings(inCatalog)
	require.Equal(t, inCode, inCatalog, "an event utils.LogEvent or utils.FormatEvent writes is a row of events in cmd/telemetrycatalog")

	for name, levels := range formatEventLevels {
		cataloged := map[string]bool{}
		for _, level := range strings.Split(catalogLevels[name], "|") {
			cataloged[level] = true
		}
		require.Equal(t, levels, cataloged, "%s: the catalog's level is %q; utils.FormatEvent writes it at %v", name, catalogLevels[name], levels)
	}
	for name, calls := range formatEventCallCount {
		require.Equal(t, calls, describedCalls[name], "%s: %d utils.FormatEvent calls write it; its describer lists one line for each, with that call's attributes", name, calls)
	}
}

// declaredEventName is the Name of a utils.DeclaredEvent composite literal.
func declaredEventName(expr ast.Expr) (ast.Expr, bool) {
	literal, ok := expr.(*ast.CompositeLit)
	if !ok {
		return nil, false
	}
	switch typ := literal.Type.(type) {
	case *ast.SelectorExpr:
		if typ.Sel.Name != "DeclaredEvent" {
			return nil, false
		}
	case *ast.Ident:
		if typ.Name != "DeclaredEvent" {
			return nil, false
		}
	default:
		return nil, false
	}
	for _, element := range literal.Elts {
		if pair, ok := element.(*ast.KeyValueExpr); ok {
			if key, ok := pair.Key.(*ast.Ident); ok && key.Name == "Name" {
				return pair.Value, true
			}
		}
	}
	return nil, false
}

func catalogLevelIs(t *testing.T, levels map[string]string, name, level, where string) {
	t.Helper()
	if catalogued, ok := levels[name]; ok {
		require.Equal(t, level, catalogued, "%s: utils.LogEvent writes %s at INFO", where, name)
	}
}

// modulePath is the root module's path, from its go.mod.
func modulePath(t *testing.T) string {
	t.Helper()
	goMod, err := os.ReadFile(filepath.Join(repoRoot, "go.mod"))
	require.NoError(t, err)
	for _, line := range strings.Split(string(goMod), "\n") {
		if module, ok := strings.CutPrefix(line, "module "); ok {
			return strings.TrimSpace(module)
		}
	}
	t.Fatal("go.mod names no module")
	return ""
}

// The provider lifecycle rows are their contract's (docs/PROVIDER-LIFECYCLE-EVENTS.md): its Events
// table names each event and the level the catalog gives it; every event carries the fields its
// "Declared on every event" table lists, always; and the event's other fields are exactly those its
// row's "Its own fields" column names, error among them where the column names it.
func TestProviderLifecycleCatalog_MatchesTheContract(t *testing.T) {
	catalog, err := buildCatalog()
	require.NoError(t, err)
	lifecycle := map[string]telemetrycatalog.Event{}
	for _, event := range catalog.Events {
		if event.Contract == routersession.ProviderLifecycleContract {
			lifecycle[event.Name] = event
		}
	}
	raw, err := os.ReadFile(filepath.Join(repoRoot, routersession.ProviderLifecycleContract))
	require.NoError(t, err)
	document := string(raw)
	require.NotEmpty(t, lifecycle, "the catalog lists the provider lifecycle events")
	for name, event := range lifecycle {
		require.Contains(t, document, "contract for `schema` "+strconv.Itoa(event.Schema), name)
	}

	declared := map[string]bool{}
	for _, row := range markdownTable(t, document, "## Declared on every event") {
		declared[strings.Trim(row[0], "`")] = true
	}
	require.Equal(t, map[string]bool{"event": true, "schema": true, "upstream": true, "chain": true, "api_interface": true}, declared,
		"the declared fields are event, schema and LifecycleAttrs'")

	contractLevels := map[string]string{"INFO": "info", "WARN": "warn", "INFO or WARN": "info|warn"}
	parenthesised := regexp.MustCompile(`\([^)]*\)`)
	firstName := regexp.MustCompile("`([^`]+)`")
	rows := markdownTable(t, document, "## Events")
	require.Len(t, rows, len(lifecycle), "the contract's Events table lists each provider lifecycle event of the catalog")
	for _, row := range rows {
		require.Len(t, row, 5, "| `event` | Message | Level | When | Its own fields |")
		name := strings.Trim(row[0], "`")
		event, ok := lifecycle[name]
		require.True(t, ok, "the contract lists %s, which the catalog lacks", name)
		require.Equal(t, contractLevels[row[2]], event.Level, "%s: the contract's level is %q", name, row[2])

		own := map[string]bool{}
		for _, clause := range regexp.MustCompile(`[,;]`).Split(parenthesised.ReplaceAllString(row[4], ""), -1) {
			if match := firstName.FindStringSubmatch(clause); match != nil {
				own[match[1]] = true
			}
		}
		catalogOwn := map[string]bool{}
		for _, field := range event.Fields {
			if declared[field.Name] {
				require.True(t, field.Always, "%s: the declared field %s is always present", name, field.Name)
				continue
			}
			catalogOwn[field.Name] = true
			require.Equal(t, "string", field.Type, "%s: %s is a string, as on every narrative line", name, field.Name)
		}
		for field := range declared {
			require.True(t, containsField(event.Fields, field), "%s lacks the declared field %s", name, field)
		}
		require.Equal(t, own, catalogOwn, "%s: the catalog's own fields are the contract's", name)
	}
}

func containsField(fields []telemetrycatalog.Field, name string) bool {
	for _, field := range fields {
		if field.Name == name {
			return true
		}
	}
	return false
}

// markdownTable is the cells of each row of the first table under heading, header and separator
// left out.
func markdownTable(t *testing.T, document, heading string) [][]string {
	t.Helper()
	start := strings.Index(document, "\n"+heading+"\n")
	require.GreaterOrEqual(t, start, 0, "no %q section", heading)
	var rows [][]string
	inTable := false
	for _, line := range strings.Split(document[start+len(heading)+2:], "\n") {
		if !strings.HasPrefix(line, "|") {
			if inTable || strings.HasPrefix(line, "#") {
				break
			}
			continue
		}
		if !inTable {
			inTable = true // the header
			continue
		}
		if strings.HasPrefix(line, "| ---") {
			continue
		}
		var cells []string
		for _, cell := range strings.Split(strings.Trim(line, "|"), " | ") {
			cells = append(cells, strings.TrimSpace(cell))
		}
		rows = append(rows, cells)
	}
	require.NotEmpty(t, rows, "no rows under %q", heading)
	return rows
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
