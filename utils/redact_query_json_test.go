package utils

import (
	"encoding/json"
	"math/rand"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A url at the end of a JSON string whose query ends in "=" is followed by the string's closing
// quote. That quote does not open a quoted query value, so the url ends there, the keys after it
// survive and a redacted JSON body is still JSON.
func TestRedactSecrets_AQueryEndingInEqualsInsideJSONKeepsTheJSON(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{
			`{"url":"https://host.example.com/p?a=","b":"c"}`,
			`{"url":"https://host.example.com/[redacted]","b":"c"}`,
		},
		{
			`{"u":"https://host.example.com/p?sig=abc==","next":"v","x":1}`,
			`{"u":"https://host.example.com/[redacted]","next":"v","x":1}`,
		},
		{
			`{"a":{"u":"https://host.example.com/p?x="},"b":"c"}`,
			`{"a":{"u":"https://host.example.com/[redacted]"},"b":"c"}`,
		},
		{
			`["https://host.example.com/p?x=","y"]`,
			`["https://host.example.com/[redacted]","y"]`,
		},
		{
			`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"see https://docs.example.com/err?code=","data":"keep-me"}}`,
			`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"see https://docs.example.com/[redacted]","data":"keep-me"}}`,
		},
		{
			`{"m":"dial node.example.com:443/v2?k=","n":"keep-me"}`,
			`{"m":"dial node.example.com:443/[redacted]","n":"keep-me"}`,
		},
	} {
		require.True(t, json.Valid([]byte(tc.in)), tc.in)
		got := RedactSecrets(tc.in)
		require.Equal(t, tc.want, got)
		require.True(t, json.Valid([]byte(got)), got)
	}
}

// The same inside a JSON string that holds JSON, where every quote is escaped: the escaped quote
// that closes the inner string does not open an escaped quoted value either, so the inner JSON, read
// out of the outer string, is still JSON after the redaction.
func TestRedactSecrets_AQueryEndingInEqualsInsideEscapedJSONKeepsTheJSON(t *testing.T) {
	for _, tc := range []struct{ inner, want string }{
		{
			`{"url":"https://host.example.com/p?a=","b":"c"}`,
			`{"url":"https://host.example.com/[redacted]","b":"c"}`,
		},
		{
			`{"a":{"u":"https://host.example.com/p?x="},"b":"c"}`,
			`{"a":{"u":"https://host.example.com/[redacted]"},"b":"c"}`,
		},
		{
			`["https://host.example.com/p?x=","y"]`,
			`["https://host.example.com/[redacted]","y"]`,
		},
		{
			"{\n  \"u\": \"https://host.example.com/p?x=\"\n}",
			"{\n  \"u\": \"https://host.example.com/[redacted]\"\n}",
		},
		{
			`{"m":"dial node.example.com:443/v2?k=","n":"keep-me"}`,
			`{"m":"dial node.example.com:443/[redacted]","n":"keep-me"}`,
		},
	} {
		outer, err := json.Marshal(map[string]string{"data": tc.inner})
		require.NoError(t, err)
		var got map[string]string
		require.NoError(t, json.Unmarshal([]byte(RedactSecrets(string(outer))), &got))
		require.Equal(t, tc.want, got["data"])
		require.True(t, json.Valid([]byte(got["data"])), got["data"])
	}
}

// A url in a JSON string, and in a JSON string that holds JSON, leaves both JSON, whatever its path
// and query hold: quotes and escapes of either level, values in quotes, marks. Each text decodes back
// to the key after the url.
func TestRedactSecrets_AURLInAJSONStringLeavesTheJSONValid(t *testing.T) {
	withConfiguredSecrets(t)
	type doc struct {
		U string `json:"u"`
		K string `json:"k"`
	}
	check := func(value string) {
		t.Helper()
		inner, err := json.Marshal(doc{U: value, K: "v"})
		require.NoError(t, err)
		var got doc
		require.NoError(t, json.Unmarshal([]byte(RedactSecrets(string(inner))), &got), "%s", inner)
		require.Equal(t, "v", got.K, "%s", inner)

		outer, err := json.Marshal(doc{U: string(inner), K: "v"})
		require.NoError(t, err)
		var gotOuter, gotInner doc
		require.NoError(t, json.Unmarshal([]byte(RedactSecrets(string(outer))), &gotOuter), "%s", outer)
		require.Equal(t, "v", gotOuter.K, "%s", outer)
		require.NoError(t, json.Unmarshal([]byte(gotOuter.U), &gotInner), "%s", outer)
		require.Equal(t, "v", gotInner.K, "%s", outer)
	}

	for _, in := range []string{
		`{"u":"http://h.example.com/p?q=\"a\\","k":"v"}`,
		`{"u":"http://h.example.com/p?q=\"a\\\"","k":"v"}`,
		`{"u":"http://h.example.com/p\\","k":"v"}`,
		`{"u":"http://h.example.com/p?q=\u0026\\","k":"v"}`,
	} {
		require.True(t, json.Valid([]byte(in)), in)
		require.True(t, json.Valid([]byte(RedactSecrets(in))), in)
	}
	for _, value := range []string{
		`http://h.example.com/p?q="a\`,
		`http://h.example.com/p?q="a\"&k=v`,
		`fetch "https://h.example.com/v2/p" failed`,
		`fetch "https://h.example.com/v2/p\" failed`,
		"dial h.example.com:443/v2/p\t\"x\"",
		`see https://h.example.com/p?a=1&b=<c>`,
	} {
		check(value)
	}

	pieces := []string{
		"https://", "http://", "h.example.com", "localhost:8080", "/", "\\/", "?", "#", "=", "&", ";", `"`, `="`, `\`, `\\`,
		`\"`, `=\"`, `\n`, `\t`, `\u0026`, `\u200b`, `\xff`, `\U000e0001`, "\n", "\t", "\u200b", "<", ">", " ", ",",
		"{", "}", "[", "]", "[redacted]", "/[redacted]", "a://b", ":", "'", "x", "v2", "é",
	}
	rng := rand.New(rand.NewSource(5))
	for iter := 0; iter < sweepSize(20000); iter++ {
		var b strings.Builder
		for j := 0; j < 10; j++ {
			b.WriteString(pieces[rng.Intn(len(pieces))])
		}
		check(b.String())
	}
}
