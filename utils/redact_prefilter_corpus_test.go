package utils

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// redactCorpusSeeds are the string literals of the redaction suites: the texts the url patterns are
// already pinned on, url, query, JSON and cut cases alike.
func redactCorpusSeeds(t *testing.T) []string {
	t.Helper()
	files, err := filepath.Glob("redact*_test.go")
	require.NoError(t, err)
	files = append(files, "log_redaction_test.go")
	var seeds []string
	fset := token.NewFileSet()
	for _, file := range files {
		parsed, err := parser.ParseFile(fset, file, nil, 0)
		require.NoError(t, err, file)
		ast.Inspect(parsed, func(node ast.Node) bool {
			if lit, ok := node.(*ast.BasicLit); ok && lit.Kind == token.STRING {
				if value, err := strconv.Unquote(lit.Value); err == nil && value != "" {
					seeds = append(seeds, value)
				}
			}
			return true
		})
	}
	return seeds
}

// redactCorpusVariants are the forms of a text a url may take in a log line that the prefilter
// could read differently: no scheme, a "//" authority, upper case, an encoded "/", no ":", no ".",
// and an upper-case "localhost".
func redactCorpusVariants(s string) []string {
	variants := []string{
		s,
		strings.ToUpper(s),
		strings.ReplaceAll(s, "/", "%2F"),
		strings.ReplaceAll(s, ":", ""),
		strings.ReplaceAll(s, ".", ""),
		strings.ReplaceAll(s, "localhost", "LOCALHOST"),
		strings.ReplaceAll(s, "://", "//"),
	}
	if i := strings.Index(s, "://"); i >= 0 {
		variants = append(variants, s[i+3:], s[i+1:])
	}
	return variants
}

// redactCorpusExtras are url shapes the suites' literals do not spell out.
var redactCorpusExtras = []string{
	"//host/path/abcdef0123456789",
	"//node.example/v2/abcdef0123456789",
	"host.tld/path?key=abcdef0123456789",
	"host.tld?key=abcdef0123456789",
	"path?key=abcdef0123456789",
	"host/path?key=abcdef0123456789",
	"?apikey=abcdef0123456789",
	"localhost?key=abcdef0123456789",
	"[2001:db8::1]:8545/v2/abcdef0123456789",
	"http://[::1]:8545/abcdef0123456789",
	"2001:db8::1/abcdef0123456789",
	"fe80::1%eth0/abcdef0123456789",
	"HTTPS://NODE.EXAMPLE/V2/ABCDEF0123456789",
	"node.example%2Fv2%2Fabcdef0123456789",
	"https:%2F%2Fnode.example%2Fv2%2Fkey",
	"node-1:8545#abcdef0123456789",
	"dial tcp 10.0.0.1:443: connect: refused /x",
	"prov-1/jsonrpc",
	"/cosmos/bank/v1beta1/balances/cosmos1abcdef?height=10",
	`{"url":"https:\/\/node.example\/v2\/abcdef0123456789","next":"x"}`,
	"https://user:pass@node.example/x " + prefilterSecret + "/" + prefilterSecret,
}

// Over the redaction suites' own texts, each in the forms a url takes in a log line, the prefilter
// returns what running the url patterns on every text with a "/", "?" or "#" returns, with and
// without a registered value, and every text it skips is one no pattern matches.
func TestRedactSecrets_PrefilterMatchesThePatternsOverTheSuitesCorpus(t *testing.T) {
	var corpus []string
	for _, seed := range append(redactCorpusSeeds(t), redactCorpusExtras...) {
		corpus = append(corpus, redactCorpusVariants(seed)...)
	}
	require.Greater(t, len(corpus), 1000, "the suites' literals were read")

	matched, skipped := 0, 0
	for _, s := range corpus {
		if urlPatternsChange(s) {
			matched++
			require.True(t, mayHoldURL(s), "the prefilter skips %q, which a url pattern matches", s)
		}
		if !mayHoldURL(s) && strings.ContainsAny(s, "/?#") {
			skipped++
		}
		for name, r := range prefilterRedactors() {
			require.Equal(t, redactSecretsAlways(r, s), redactSecretsWith(r, s), "%s: %q", name, s)
		}
	}
	require.Greater(t, matched, 100, "the corpus holds texts the patterns change")
	require.Greater(t, skipped, 100, "the corpus holds texts the prefilter skips")
}
