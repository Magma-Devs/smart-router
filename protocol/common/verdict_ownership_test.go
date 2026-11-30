package common

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// stepOneFamilies are the families whose tables move into their root specs in Step 1 (PRD §7 Step 1,
// MAG-5607): every verdict only one of these tables names is that chain's own and declares its class.
var stepOneFamilies = []ChainFamily{
	ChainFamilySolana, ChainFamilyBitcoin, ChainFamilyNEAR, ChainFamilyStarknet, ChainFamilyXRP, ChainFamilyCosmosSDK,
}

// verdictUse is where the router's own code names a registered verdict.
type verdictUse struct {
	// tables are the families whose own table names the verdict: their chainErrorMappings entry, or
	// their chainInterfaceErrorMappings entry with the row lists it names (MAG-5253).
	tables map[ChainFamily]bool
	// outside are the other places that name it: transport rows, the XRP rows that stay in code, the
	// Cosmos refusal rows, any other package's logic. Its registration is not one.
	outside []string
}

// verdictUses reads every non-test Go file of the module and reports, per registered verdict name,
// where the router names it. A verdict is the chain's own when one family's table names it and
// nothing else does; otherwise the router relies on it and owns it (PRD §4.1).
func verdictUses(t *testing.T) map[string]*verdictUse {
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

	// The registered verdicts: RouterErrorX = registerError(&RouterError{Name: "X", ...}).
	varToName := map[string]string{}
	definitions := map[token.Pos]bool{}
	// The family tables: each chainErrorMappings and chainInterfaceErrorMappings entry's source range,
	// and the source range of each row list a chainInterfaceErrorMappings entry names.
	type tableRange struct {
		family     ChainFamily
		start, end token.Pos
	}
	var tables []tableRange
	familyByConst := map[string]ChainFamily{"ChainFamilyUnknown": ChainFamilyUnknown}
	for _, family := range ChainFamilies() {
		familyByConst["ChainFamily"+family.String()] = family
	}
	rowListFamilies := map[string][]ChainFamily{} // a row list's name -> the families whose REST chain rows it is
	rowListRanges := map[string][2]token.Pos{}
	for _, file := range files {
		for _, decl := range file.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.VAR {
				continue
			}
			for _, spec := range gen.Specs {
				valueSpec, ok := spec.(*ast.ValueSpec)
				require.True(t, ok)
				for i, name := range valueSpec.Names {
					if i >= len(valueSpec.Values) {
						continue
					}
					if verdict, ok := registeredName(valueSpec.Values[i]); ok {
						varToName[name.Name] = verdict
						definitions[name.Pos()] = true
					}
					if file.Name.Name != "common" {
						continue
					}
					rowListRanges[name.Name] = [2]token.Pos{valueSpec.Values[i].Pos(), valueSpec.Values[i].End()}
					if name.Name != "chainErrorMappings" && name.Name != "chainInterfaceErrorMappings" {
						continue
					}
					literal, ok := valueSpec.Values[i].(*ast.CompositeLit)
					require.True(t, ok, "%s is a map literal", name.Name)
					for _, element := range literal.Elts {
						entry, ok := element.(*ast.KeyValueExpr)
						require.True(t, ok, "a %s entry is key: value", name.Name)
						key, ok := entry.Key.(*ast.Ident)
						require.True(t, ok, "a %s key is a family constant", name.Name)
						family, ok := familyByConst[key.Name]
						require.True(t, ok, "%s is a registered family", key.Name)
						tables = append(tables, tableRange{family: family, start: entry.Value.Pos(), end: entry.Value.End()})
						if name.Name == "chainInterfaceErrorMappings" {
							ast.Inspect(entry.Value, func(node ast.Node) bool {
								if ident, ok := node.(*ast.Ident); ok {
									rowListFamilies[ident.Name] = append(rowListFamilies[ident.Name], family)
								}
								return true
							})
						}
					}
				}
			}
		}
	}
	require.NotEmpty(t, varToName, "no registered verdict found: the registration's shape changed")
	require.NotEmpty(t, tables, "chainErrorMappings not found")
	// A row list a REST chain table names is part of each such family's table.
	for list, families := range rowListFamilies {
		span, declared := rowListRanges[list]
		if !declared {
			continue // a constant, a type or a function, not a row list of this package
		}
		for _, family := range families {
			tables = append(tables, tableRange{family: family, start: span[0], end: span[1]})
		}
	}

	uses := map[string]*verdictUse{}
	for _, verdict := range varToName {
		uses[verdict] = &verdictUse{tables: map[ChainFamily]bool{}}
	}
	for _, file := range files {
		ast.Inspect(file, func(node ast.Node) bool {
			ident, ok := node.(*ast.Ident)
			if !ok || definitions[ident.Pos()] {
				return true
			}
			verdict, ok := varToName[ident.Name]
			if !ok {
				return true
			}
			for _, table := range tables {
				if ident.Pos() >= table.start && ident.Pos() < table.end {
					uses[verdict].tables[table.family] = true
					return true
				}
			}
			position := fset.Position(ident.Pos())
			relative, _ := filepath.Rel(root, position.Filename)
			uses[verdict].outside = append(uses[verdict].outside, relative+":"+strconv.Itoa(position.Line))
			return true
		})
	}
	return uses
}

// registeredName is X when expr is registerError(&RouterError{Name: "X", ...}).
func registeredName(expr ast.Expr) (string, bool) {
	call, ok := expr.(*ast.CallExpr)
	if !ok || len(call.Args) != 1 {
		return "", false
	}
	if fn, ok := call.Fun.(*ast.Ident); !ok || fn.Name != "registerError" {
		return "", false
	}
	unary, ok := call.Args[0].(*ast.UnaryExpr)
	if !ok {
		return "", false
	}
	literal, ok := unary.X.(*ast.CompositeLit)
	if !ok {
		return "", false
	}
	for _, element := range literal.Elts {
		field, ok := element.(*ast.KeyValueExpr)
		if !ok {
			continue
		}
		if key, ok := field.Key.(*ast.Ident); ok && key.Name == "Name" {
			if lit, ok := field.Value.(*ast.BasicLit); ok && lit.Kind == token.STRING {
				name, err := strconv.Unquote(lit.Value)
				return name, err == nil
			}
		}
	}
	return "", false
}

// ownFamily is the one family whose table names the verdict, when nothing else in the router does.
func (u *verdictUse) ownFamily() (ChainFamily, bool) {
	if len(u.outside) > 0 || len(u.tables) != 1 {
		return ChainFamilyUnknown, false
	}
	for family := range u.tables {
		return family, true
	}
	return ChainFamilyUnknown, false
}

// classOfFlags is the class a chain's own verdict's flags give (PRD §7 Step 1): C2 when it is not
// retryable, C3 when it is data scope, C5 when it is retryable and the node is at fault. ok is false
// for flags no row class stands for.
func classOfFlags(routerError *RouterError) (class string, ok bool) {
	switch {
	case !routerError.Retryable:
		return spectypes.ErrorClassC2, true
	case routerError.SubCategory.IsDataScope():
		return spectypes.ErrorClassC3, true
	case routerError.EndpointAtFault():
		return spectypes.ErrorClassC5, true
	}
	return "", false
}

// A verdict declares a class exactly when it is a chain's own: one family's table names it and no
// other router code does (PRD §4.1). Every such verdict of a Step 1 family declares one, named with
// its family's token, with the class its flags give and, on C3, a reason; one the router relies on
// declares none. This is what lets the validator tell the two apart.
func TestFamilyOnlyVerdictsDeclareTheirClass(t *testing.T) {
	uses := verdictUses(t)
	stepOne := map[ChainFamily]bool{}
	for _, family := range stepOneFamilies {
		stepOne[family] = true
	}
	declared := 0
	for _, routerError := range RegisteredRouterErrors() {
		if routerError == RouterErrorUnknown {
			require.Empty(t, routerError.Class, "the unknown default is no chain's own verdict")
			continue // wired into the registry directly, not through registerError
		}
		use, found := uses[routerError.Name]
		require.True(t, found, "%s is registered but its registration was not read", routerError.Name)
		family, own := use.ownFamily()
		if own && stepOne[family] {
			require.NotEmpty(t, routerError.Class, "%s: only %s's table names it, so it is the chain's own verdict and declares its class", routerError.Name, family)
		}
		if routerError.Class == "" {
			require.Empty(t, routerError.Reason, "%s: a reason without a class", routerError.Name)
			continue
		}
		declared++
		require.True(t, own, "%s declares class %s, but the router names it outside one family's table (tables %v, elsewhere %v): it is router-owned", routerError.Name, routerError.Class, use.tables, use.outside)
		token := ChainFamilyToken(family)
		require.True(t, strings.HasPrefix(routerError.Name, "CHAIN_"+token+"_") || strings.HasPrefix(routerError.Name, "NODE_"+token+"_"),
			"%s is %s's own verdict: its name carries the token %s", routerError.Name, family, token)
		class, ok := classOfFlags(routerError)
		require.True(t, ok, "%s: no class stands for its flags", routerError.Name)
		require.Equal(t, class, routerError.Class, "%s: its flags give %s", routerError.Name, class)
		if class == spectypes.ErrorClassC3 {
			require.NotEmpty(t, routerError.Reason, "%s: a C3 verdict declares its reason", routerError.Name)
		} else {
			require.Empty(t, routerError.Reason, "%s: only a C3 verdict declares a reason", routerError.Name)
		}
	}
	require.NotZero(t, declared)

	// Positive controls, one each way, so a reading that finds nothing cannot pass.
	_, own := uses[RouterErrorChainStarknetBlockNotFound.Name].ownFamily()
	require.True(t, own, "only Starknet's table names CHAIN_STARKNET_BLOCK_NOT_FOUND")
	require.NotEmpty(t, uses[RouterErrorChainBlockNotFound.Name].outside, "router code names CHAIN_BLOCK_NOT_FOUND outside the tables")
	require.NotEmpty(t, uses[RouterErrorChainInvalidSequence.Name].outside, "the Cosmos refusal rows, transport rows too, name CHAIN_INVALID_SEQUENCE")
	require.True(t, uses[RouterErrorChainTxNotFound.Name].tables[ChainFamilyMultiversX], "MultiversX's REST chain rows name CHAIN_TX_NOT_FOUND")
}

// Each family has its own token, and no registered verdict is named with a family's name where
// that family's token differs from it.
func TestChainFamilyTokens(t *testing.T) {
	require.Equal(t, "COSMOS", ChainFamilyToken(ChainFamilyCosmosSDK))
	require.Equal(t, "ZKEVM", ChainFamilyToken(ChainFamilyPolygonZkEVM))
	require.Equal(t, "SOLANA", ChainFamilyToken(ChainFamilySolana))
	owner := map[string]ChainFamily{}
	for _, family := range ChainFamilies() {
		token := ChainFamilyToken(family)
		other, taken := owner[token]
		require.False(t, taken, "%s and %s share the token %s", family, other, token)
		owner[token] = family
	}
	for _, routerError := range RegisteredRouterErrors() {
		for _, family := range ChainFamilies() {
			name := strings.ToUpper(family.String())
			if name == ChainFamilyToken(family) {
				continue
			}
			for _, prefix := range []string{"CHAIN_" + name + "_", "NODE_" + name + "_"} {
				require.False(t, strings.HasPrefix(routerError.Name, prefix), "%s: %s's token is %s", routerError.Name, family, ChainFamilyToken(family))
			}
		}
	}
}
