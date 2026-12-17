package common

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Each registered verdict is one value. The router compares verdicts by pointer as well as by code
// (relaycore.failureKindOf, the reply and scoring switches), so a second value with a registered
// verdict's fields would be that verdict to errors.Is, the labels and the logs, and no verdict to
// every pointer comparison, each of which would have to know about it. So:
//   - the registry holds one verdict per code and per name;
//   - every row of the classifier's tables names the registry's verdict for its code, not a copy;
//   - every package-level verdict is a registration, RouterErrorUnknown aside;
//   - no router code copies a verdict (*RouterErrorX), and none builds one outside a registration,
//     RouterErrorUnknown and a chain's own verdict (chainOwnVerdict, which has no code).
func TestEachRegisteredVerdictHasOneIdentity(t *testing.T) {
	codes, names := map[uint32]*RouterError{}, map[string]*RouterError{}
	for _, verdict := range RegisteredRouterErrors() {
		require.Nil(t, codes[verdict.Code], "code %d is registered twice", verdict.Code)
		require.Nil(t, names[verdict.Name], "%s is registered twice", verdict.Name)
		codes[verdict.Code], names[verdict.Name] = verdict, verdict
		require.Same(t, verdict, errorRegistryName[verdict.Name])
	}
	require.Same(t, RouterErrorNodeUnrecognizedError, codes[RouterErrorNodeUnrecognizedError.Code])

	for table, rows := range classifierTables() {
		for i, row := range rows {
			if row.RouterError.ChainOwn() {
				continue
			}
			assert.Same(t, codes[row.RouterError.Code], row.RouterError,
				"%s row %d names %s, but not the registry's value for code %d", table, i, row.RouterError.Name, row.RouterError.Code)
		}
	}

	fset, files := moduleSources(t)
	var allowed [][2]token.Pos // the source ranges where a verdict may be built
	for _, file := range files {
		for _, decl := range file.Decls {
			switch decl := decl.(type) {
			case *ast.FuncDecl:
				if file.Name.Name == "common" && decl.Name.Name == "chainOwnVerdict" {
					allowed = append(allowed, [2]token.Pos{decl.Pos(), decl.End()})
				}
			case *ast.GenDecl:
				if file.Name.Name != "common" || decl.Tok != token.VAR {
					continue
				}
				for _, spec := range decl.Specs {
					valueSpec, ok := spec.(*ast.ValueSpec)
					require.True(t, ok)
					for i, name := range valueSpec.Names {
						if !strings.HasPrefix(name.Name, "RouterError") || i >= len(valueSpec.Values) {
							continue
						}
						value := valueSpec.Values[i]
						if _, registered := registeredName(value); registered || name.Name == "RouterErrorUnknown" {
							allowed = append(allowed, [2]token.Pos{value.Pos(), value.End()})
							continue
						}
						t.Errorf("%s: %s is a package-level verdict that is not a registration", fset.Position(name.Pos()), name.Name)
					}
				}
			}
		}
	}
	for _, file := range files {
		ast.Inspect(file, func(node ast.Node) bool {
			switch node := node.(type) {
			case *ast.StarExpr:
				if name := exprName(node.X); strings.HasPrefix(name, "RouterError") && name != "RouterError" {
					t.Errorf("%s: *%s copies a verdict", fset.Position(node.Pos()), name)
				}
			case *ast.CompositeLit:
				if exprName(node.Type) != "RouterError" {
					return true
				}
				for _, span := range allowed {
					if node.Pos() >= span[0] && node.End() <= span[1] {
						return true
					}
				}
				t.Errorf("%s: a RouterError built outside a registration", fset.Position(node.Pos()))
			}
			return true
		})
	}
}

// classifierTables are the classifier's row tables, by name.
func classifierTables() map[string][]errorMapping {
	tables := map[string][]errorMapping{
		"xrpFirstRows": xrpFirstRows, "sidecarRESTRows": sidecarRESTRows, "nodeosRESTRows": nodeosRESTRows,
		"multiversXRESTRows": multiversXRESTRows, "cosmosTxRefusalRows": cosmosTxRefusalRows,
		"tronTxRefusalRows": tronTxRefusalRows, "cometBFTRelayedGRPCRows": cometBFTRelayedGRPCRows,
		"cometBFTRelayedRESTRows": cometBFTRelayedRESTRows, "aptosServerErrorRows": aptosServerErrorRows,
	}
	for family, rows := range chainErrorMappings {
		tables["chainErrorMappings/"+family.String()] = rows
	}
	for family, rows := range chainServerErrorReplyRows {
		tables["chainServerErrorReplyRows/"+family.String()] = rows
	}
	for family, byTransport := range chainInterfaceErrorMappings {
		for transport, rows := range byTransport {
			tables["chainInterfaceErrorMappings/"+family.String()+"/"+transport.String()] = rows
		}
	}
	for name, byTransport := range map[string]map[TransportType][]errorMapping{
		"genericErrorMappings": genericErrorMappings, "genericErrorMappingsWhereEVMJSONRPC": genericErrorMappingsWhereEVMJSONRPC,
		"genericErrorMappingsElsewhere": genericErrorMappingsElsewhere,
	} {
		for transport, rows := range byTransport {
			tables[name+"/"+transport.String()] = rows
		}
	}
	return tables
}

// exprName is the name an expression gives a verdict or its type: X for X and for pkg.X.
func exprName(expr ast.Expr) string {
	switch expr := expr.(type) {
	case *ast.Ident:
		return expr.Name
	case *ast.SelectorExpr:
		return expr.Sel.Name
	}
	return ""
}

// moduleSources parses every non-test Go file of the module, as verdictUses reads them.
func moduleSources(t *testing.T) (*token.FileSet, []*ast.File) {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	require.NoError(t, err)
	fset := token.NewFileSet()
	var files []*ast.File
	require.NoError(t, filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			name := d.Name()
			if path != root && (strings.HasPrefix(name, ".") || name == "vendor" || name == "testdata" || name == "node_modules" || name == "debugging") {
				return filepath.SkipDir
			}
			if path != root {
				if _, err := os.Stat(filepath.Join(path, "go.mod")); err == nil {
					return filepath.SkipDir // another module
				}
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		files = append(files, file)
		return nil
	}))
	require.NotEmpty(t, files)
	return fset, files
}
