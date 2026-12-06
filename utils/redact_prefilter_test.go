package utils

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// redactSecretsAlways is redactSecretsWith with the url patterns run on every text that holds a
// "/", "?" or "#", as they ran before mayHoldURL: the reference the prefilter is held to.
func redactSecretsAlways(r *secretRedactor, s string) string {
	s = r.replace(s)
	if !strings.Contains(s, "://") && !strings.ContainsAny(s, "/?#") {
		return s
	}
	if strings.Contains(s, `:\/\/`) {
		s = escapedURLInText.ReplaceAllStringFunc(s, redactEscapedURL)
	}
	redacted := urlInText.ReplaceAllStringFunc(s, RedactURL)
	redacted = schemeLessURLInText.ReplaceAllStringFunc(redacted, redactSchemeLessURL)
	if strings.Contains(redacted, RedactedURLMark+RedactedMark) {
		redacted = repeatedURLMark.ReplaceAllString(redacted, RedactedURLMark)
	}
	return redacted
}

// urlPatternsChange reports whether any url pattern matches s.
func urlPatternsChange(s string) bool {
	return escapedURLInText.MatchString(s) || urlInText.MatchString(s) || schemeLessURLInText.MatchString(s)
}

const prefilterSecret = "prefilter-registered-value-0001"

// The redactors the prefilter is checked under: none registered, and one value registered, so the
// mark pass after a registered value is covered too.
func prefilterRedactors() map[string]*secretRedactor {
	return map[string]*secretRedactor{
		"no secret":           nil,
		"a registered secret": newSecretRedactor(map[string]struct{}{prefilterSecret: {}}),
	}
}

// prefilterCases are texts the url patterns change, each of a kind a pattern matches, and texts
// with a "/", "?" or "#" they leave alone.
var (
	prefilterRedacted = []string{
		`Post "https://node.example/v2/abcdef0123456789?key=secret": dial tcp: i/o timeout`,
		`{"url":"https:\/\/node.example\/v2\/abcdef0123456789"}`,
		"wss://node.example:8546/ws/abcdef0123456789",
		"node.example.com/v2/abcdef0123456789",
		"node-1:8545/abcdef0123456789",
		"node-1:8545?apikey=abcdef0123456789",
		"localhost/abcdef0123456789",
		"localhost:8545#abcdef0123456789",
		"a.b/p",
		"10.0.0.1/rpc/abcdef0123456789",
		"https://node.example/" + prefilterSecret,
		"node.example/v2/" + prefilterSecret + "?k=" + prefilterSecret,
	}
	prefilterLeftAlone = []string{
		"prov-1/jsonrpc",
		"/cosmos/bank/v1beta1/balances/cosmos1abcdef",
		"a/b?c#d",
		"x/" + RedactedMark + RedactedMark,
		"x/" + prefilterSecret,
		"x/" + prefilterSecret + prefilterSecret,
		"LOCALHOST/x",
		"?",
	}
)

// RedactSecrets runs the url patterns only on text holding ":", "." or "localhost". The text it
// skips is text no pattern matches, and what it returns is what running them on every text with a
// "/", "?" or "#" returns, with and without a registered value.
func TestRedactSecrets_PrefilterSkipsOnlyTextNoPatternMatches(t *testing.T) {
	for _, s := range prefilterRedacted {
		require.True(t, urlPatternsChange(s), "a pattern matches %q", s)
		require.True(t, mayHoldURL(s), "%q passes the prefilter", s)
	}
	for _, s := range prefilterLeftAlone {
		require.False(t, urlPatternsChange(s), "no pattern matches %q", s)
	}
	for name, r := range prefilterRedactors() {
		for _, s := range append(append([]string{}, prefilterRedacted...), prefilterLeftAlone...) {
			require.Equal(t, redactSecretsAlways(r, s), redactSecretsWith(r, s), "%s: %q", name, s)
		}
	}
	require.Equal(t, "x/"+RedactedMark, redactSecretsWith(prefilterRedactors()["a registered secret"], "x/"+prefilterSecret+prefilterSecret),
		"the marks after a slash still collapse with no url in the text")
}

// FuzzRedactSecrets_Prefilter holds the prefilter to the same two properties over any text.
//
//	go test ./utils/ -run '^$' -fuzz FuzzRedactSecrets_Prefilter -fuzztime 60s -parallel 2
func FuzzRedactSecrets_Prefilter(f *testing.F) {
	for _, s := range append(append([]string{}, prefilterRedacted...), prefilterLeftAlone...) {
		f.Add(s)
	}
	redactors := prefilterRedactors()
	f.Fuzz(func(t *testing.T, s string) {
		if !mayHoldURL(s) && urlPatternsChange(s) {
			t.Fatalf("the prefilter skips %q, which a url pattern matches", s)
		}
		for name, r := range redactors {
			if want, got := redactSecretsAlways(r, s), redactSecretsWith(r, s); want != got {
				t.Fatalf("%s: %q: want %q, got %q", name, s, want, got)
			}
		}
	})
}
