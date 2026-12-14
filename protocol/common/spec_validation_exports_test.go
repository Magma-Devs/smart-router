package common

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// MAG-5840: the generic REST table reads a missing route or a disallowed method by its status alone.
// No text row gives either verdict, so a body that names one under another status is read by that
// status.
func TestTheGenericRESTTableReadsRouteRefusalsByStatusOnly(t *testing.T) {
	statusRows := 0
	for _, mapping := range genericErrorMappings[TransportREST] {
		if mapping.RouterError != RouterErrorNodeEndpointNotFound && mapping.RouterError != RouterErrorNodeMethodNotAllowed {
			continue
		}
		switch mapping.Matcher.(type) {
		case codeEqualsMatcher, codeInRangeMatcher, httpStatusMatcher:
			statusRows++
		default:
			require.Failf(t, "a route-refusal row that reads the body", "%T %s", mapping.Matcher, mapping.RouterError.Name)
		}
	}
	require.NotZero(t, statusRows, "405 keeps its row")
}

// ChainFamilies stops at the first value String() doesn't name, so a family declared without a
// String() case would cut every later family out of the own-name pattern: every declared family is
// in the list.
func TestChainFamiliesListsEveryDeclaredFamily(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "error_registry.go", nil, parser.SkipObjectResolution)
	require.NoError(t, err)
	var declared []string
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.CONST {
			continue
		}
		inBlock := false
		for _, spec := range gen.Specs {
			valueSpec, ok := spec.(*ast.ValueSpec)
			require.True(t, ok)
			for _, name := range valueSpec.Names {
				if name.Name == "ChainFamilyEVM" {
					inBlock = true
				}
				if inBlock && strings.HasPrefix(name.Name, "ChainFamily") {
					declared = append(declared, strings.TrimPrefix(name.Name, "ChainFamily"))
				}
			}
		}
	}
	require.NotEmpty(t, declared, "the ChainFamily const block was not found")
	var listed []string
	for _, family := range ChainFamilies() {
		listed = append(listed, family.String())
	}
	require.Equal(t, declared, listed)
}
