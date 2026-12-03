package main

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	repoRoot      = "../.."
	committedFile = "../../docs/telemetry-catalog.json"
	regenerate    = "go run ./cmd/telemetrycatalog -out docs/telemetry-catalog.json"
)

// The committed catalog is the one the code builds. A change to a metric family, a declared event's
// fields or the error registry regenerates it in the same commit.
func TestCommittedCatalogIsCurrent(t *testing.T) {
	built, err := encodedCatalog()
	require.NoError(t, err)
	committed, err := os.ReadFile(committedFile)
	require.NoError(t, err)
	if !bytes.Equal(built, committed) {
		t.Fatalf("docs/telemetry-catalog.json differs from what the code registers; regenerate it with\n\n\t%s\n", regenerate)
	}
}

// The catalog is complete: every family a non-test file of this module builds with a
// prometheus.New* call is in it, and nothing else is. A file that builds collectors and is not a
// source of cmd/telemetrycatalog fails here, with the family's name.
func TestCatalogNamesEveryRegisteredFamily(t *testing.T) {
	catalog, err := buildCatalog()
	require.NoError(t, err)
	inCatalog := map[string]bool{}
	for _, metric := range catalog.Metrics {
		inCatalog[metric.Name] = true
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
		require.True(t, found, "the catalog lists %s, which no prometheus.New* call in the module names", name)
	}
	t.Logf("%d families", len(inCatalog))
}

// Every declared event the router writes (utils.LogEvent) is in the catalog, and nothing else is.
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
