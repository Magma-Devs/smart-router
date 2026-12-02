package common

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// RouteRefusalPhrases reads every REST route-refusal row that matches text: a text row of that verdict
// in another matcher kind would be dropped from the list without a word, and the validator would stop
// refusing its phrase. The 404 and 405 status rows read the status, not a phrase.
func TestRouteRefusalPhrasesAreEveryRouteRow(t *testing.T) {
	phraseRows := 0
	for _, mapping := range genericErrorMappings[TransportREST] {
		if mapping.RouterError != RouterErrorNodeEndpointNotFound && mapping.RouterError != RouterErrorNodeMethodNotAllowed {
			continue
		}
		switch mapping.Matcher.(type) {
		case messageContainsMatcher:
			phraseRows++
		case codeEqualsMatcher, codeInRangeMatcher, httpStatusMatcher:
			// a status row
		default:
			require.Failf(t, "a route-refusal row RouteRefusalPhrases can't read", "%T", mapping.Matcher)
		}
	}
	phrases := RouteRefusalPhrases()
	require.NotZero(t, phraseRows)
	require.Len(t, phrases, phraseRows)
	for _, phrase := range []string{"endpoint not found", "route not found", "path not found", "method not allowed"} {
		require.Contains(t, phrases, phrase, "PRD §4.3 names it")
	}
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
