package chainlib_test

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
)

// chainlib's own tests cannot import chainlibtest, which imports chainlib: Go refuses that import
// cycle for a package's internal tests. So they keep two copies of chainlibtest's, in package
// chainlib: CreateChainLibMocks (common_test_utils_test.go) and the generated MockChainParser
// (chainlib_mock_test.go). This file is an external test, so it sees both, and it fails when a copy
// drifts from chainlibtest's.

// The two CreateChainLibMocks are the same code but for the chainlib qualifier chainlibtest needs.
func TestCreateChainLibMocks_TheInPackageCopyMatchesChainlibtest(t *testing.T) {
	inPackage := funcSource(t, "common_test_utils_test.go", "CreateChainLibMocks")
	shared := strings.ReplaceAll(funcSource(t, "../chainlibtest/chainlibtest.go", "CreateChainLibMocks"), "chainlib.", "")
	require.NotEmpty(t, inPackage)
	require.Equal(t, shared, inPackage, "protocol/chainlib/common_test_utils_test.go has drifted from chainlibtest.CreateChainLibMocks: change both")
}

// The two generated MockChainParser types have the same methods with the same signatures: both
// come from mockgen over chainlib.ChainParser, so one regenerated without the other fails here.
func TestMockChainParser_TheInPackageCopyMatchesChainlibtest(t *testing.T) {
	inPackage := methodSignatures(reflect.TypeOf(&chainlib.MockChainParser{}))
	shared := methodSignatures(reflect.TypeOf(&chainlibtest.MockChainParser{}))
	// EXPECT returns each copy's own recorder type, which is the only package the two names differ in.
	for name, sig := range shared {
		shared[name] = strings.ReplaceAll(sig, "chainlibtest.", "chainlib.")
	}
	require.NotEmpty(t, inPackage)
	require.Equal(t, shared, inPackage, "protocol/chainlib/chainlib_mock_test.go and protocol/chainlibtest/chainlib_mock.go are generated from different ChainParser interfaces: regenerate both")
}

// funcSource is the named function's signature and body as gofmt prints them, comments left out.
func funcSource(t *testing.T, path, name string) string {
	t.Helper()
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, nil, 0)
	require.NoError(t, err)
	for _, decl := range file.Decls {
		fn, isFunc := decl.(*ast.FuncDecl)
		if !isFunc || fn.Name.Name != name {
			continue
		}
		var out bytes.Buffer
		require.NoError(t, printer.Fprint(&out, fset, fn.Type))
		out.WriteString("\n")
		require.NoError(t, printer.Fprint(&out, fset, fn.Body))
		return out.String()
	}
	t.Fatalf("%s declares no function %s", path, name)
	return ""
}

// methodSignatures maps each method of typ to its parameter and result types, receiver left out.
func methodSignatures(typ reflect.Type) map[string]string {
	signatures := make(map[string]string, typ.NumMethod())
	for i := range typ.NumMethod() {
		method := typ.Method(i)
		var sig strings.Builder
		for in := 1; in < method.Type.NumIn(); in++ {
			sig.WriteString(method.Type.In(in).String())
			sig.WriteString(",")
		}
		sig.WriteString("->")
		for out := range method.Type.NumOut() {
			sig.WriteString(method.Type.Out(out).String())
			sig.WriteString(",")
		}
		signatures[method.Name] = sig.String()
	}
	return signatures
}
