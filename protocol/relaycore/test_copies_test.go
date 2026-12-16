package relaycore_test

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// relaycore's own tests cannot import relaycoretest, which imports relaycore: Go refuses that
// import cycle for a package's internal tests. So testing_helpers_test.go, in package relaycore,
// keeps copies of relaycoretest's RelayProcessorMetricsMock and of the helpers that hand the
// processor a response. This test fails when a copy drifts from relaycoretest's.
func TestRelaycoreTestHelpers_TheInPackageCopiesMatchRelaycoretest(t *testing.T) {
	inPackage := declarationSources(t, "testing_helpers_test.go")
	shared := declarationSources(t, "../relaycoretest/testing_helpers.go")

	// The mock is copied whole: its fields and every method, so a method one copy gains fails too.
	mock := func(sources map[string]string) map[string]string {
		copied := map[string]string{}
		for name, source := range sources {
			if name == "RelayProcessorMetricsMock" || strings.HasPrefix(name, "RelayProcessorMetricsMock.") {
				copied[name] = source
			}
		}
		return copied
	}
	require.Contains(t, mock(inPackage), "RelayProcessorMetricsMock.GetChainIdAndApiInterface")
	require.Equal(t, mock(shared), mock(inPackage),
		"protocol/relaycore/testing_helpers_test.go's RelayProcessorMetricsMock has drifted from relaycoretest's: change both")

	// The other declarations both files make are the same code but for the relaycore qualifier
	// relaycoretest needs; the ones only one file makes are not copies.
	var both []string
	for name, source := range inPackage {
		if sharedSource, inBoth := shared[name]; inBoth {
			both = append(both, name)
			require.Equal(t, sharedSource, source,
				"%s in protocol/relaycore/testing_helpers_test.go has drifted from relaycoretest's: change both", name)
		}
	}
	require.Subset(t, both, []string{"SendSuccessResp", "SendProtocolError", "SendNodeError"}, "the helpers both files keep")
	slices.Sort(both)
	t.Logf("compared %s", strings.Join(both, ", "))
}

// declarationSources maps each top-level declaration of the file to its source as gofmt prints
// it, comments left out and the relaycore qualifier dropped: a type to its definition, a method,
// named Type.Method, and a function to their signature and body, and a variable to its value.
func declarationSources(t *testing.T, path string) map[string]string {
	t.Helper()
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, nil, 0)
	require.NoError(t, err)
	source := func(nodes ...any) string {
		var out bytes.Buffer
		for _, node := range nodes {
			require.NoError(t, printer.Fprint(&out, fset, node))
			out.WriteString("\n")
		}
		return strings.ReplaceAll(out.String(), "relaycore.", "")
	}

	sources := map[string]string{}
	for _, decl := range file.Decls {
		switch decl := decl.(type) {
		case *ast.FuncDecl:
			name := decl.Name.Name
			if decl.Recv != nil {
				receiver := decl.Recv.List[0].Type
				if star, isPointer := receiver.(*ast.StarExpr); isPointer {
					receiver = star.X
				}
				receiverType, isNamed := receiver.(*ast.Ident)
				require.True(t, isNamed, "%s's receiver is a named type", name)
				name = receiverType.Name + "." + name
			}
			sources[name] = source(decl.Type, decl.Body)
		case *ast.GenDecl:
			for _, spec := range decl.Specs {
				switch spec := spec.(type) {
				case *ast.TypeSpec:
					sources[spec.Name.Name] = source(spec.Type)
				case *ast.ValueSpec:
					for i, name := range spec.Names {
						if i < len(spec.Values) {
							sources[name.Name] = source(spec.Values[i])
						}
					}
				}
			}
		}
	}
	return sources
}
