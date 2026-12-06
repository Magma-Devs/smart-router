package rpcsmartrouter

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// RunE binds the command's flags to viper before it reads any setting. That bind is the only one for
// the keys that once bound themselves (MAG-4876), and the external tests drive bindFlagsToViper
// itself (TestRealCommand_TunablesResolveThroughRunEBind), so this pins the call in RunE: no test runs
// the real RunE, which starts the router.
func TestRunE_BindsFlagsBeforeReadingAnySetting(t *testing.T) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "rpcsmartrouter.go", nil, 0)
	require.NoError(t, err)

	var runE *ast.FuncLit
	ast.Inspect(file, func(n ast.Node) bool {
		if fn, isFunc := n.(*ast.FuncDecl); isFunc && fn.Name.Name != "CreateRPCSmartRouterCobraCommand" {
			return false
		}
		if kv, isKV := n.(*ast.KeyValueExpr); isKV {
			if key, isIdent := kv.Key.(*ast.Ident); isIdent && key.Name == "RunE" {
				runE, _ = kv.Value.(*ast.FuncLit)
			}
		}
		return runE == nil
	})
	require.NotNil(t, runE, "CreateRPCSmartRouterCobraCommand's RunE")

	bindAt, firstReadAt := token.NoPos, token.NoPos
	ast.Inspect(runE.Body, func(n ast.Node) bool {
		call, isCall := n.(*ast.CallExpr)
		if !isCall {
			return true
		}
		switch fun := call.Fun.(type) {
		case *ast.Ident:
			if fun.Name == "bindFlagsToViper" && !bindAt.IsValid() {
				bindAt = call.Pos()
			}
		case *ast.SelectorExpr:
			pkg, isIdent := fun.X.(*ast.Ident)
			reads := isIdent && pkg.Name == "viper" && (strings.HasPrefix(fun.Sel.Name, "Get") || fun.Sel.Name == "IsSet")
			if reads && !firstReadAt.IsValid() {
				firstReadAt = call.Pos()
			}
		}
		return true
	})
	require.True(t, bindAt.IsValid(), "RunE calls bindFlagsToViper")
	require.True(t, firstReadAt.IsValid(), "RunE reads its settings from viper")
	require.Less(t, bindAt, firstReadAt, "RunE binds the flags before it reads a setting: %s before %s",
		fset.Position(bindAt), fset.Position(firstReadAt))
}
