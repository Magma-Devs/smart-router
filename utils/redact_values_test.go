package utils

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const testKey = "KEY123SECRET"

// withConfiguredSecrets runs a test against an empty registry and restores the process's own after.
func withConfiguredSecrets(t *testing.T) {
	t.Helper()
	saved := configuredSecrets.Load()
	configuredSecrets.Store(nil)
	t.Cleanup(func() { configuredSecrets.Store(saved) })
}

// MAG-4863: the shapes RedactSecrets let through. Each must lose the key, and keep the host where
// there is one.
func TestRedactSecrets_ShapesTheURLPassMissed(t *testing.T) {
	withConfiguredSecrets(t)
	cases := []struct{ name, in, want string }{
		{
			"a query with ;",
			`Get "https://eth.example.com/rpc?a=1;apikey=KEY123SECRET": EOF`,
			`Get "https://eth.example.com/[redacted]": EOF`,
		},
		{
			"a scheme-less query with ;",
			`dial eth.example.com/rpc?a=1;apikey=KEY123SECRET failed`,
			`dial eth.example.com/[redacted] failed`,
		},
		{
			"escaped slashes, as JSON allows",
			`{"message":"bad url https:\/\/eth.example.com\/v2\/KEY123SECRET"}`,
			`{"message":"bad url https:\/\/eth.example.com\/[redacted]"}`,
		},
		{
			"an escaped url before an escaped quote keeps the quote",
			`{"m":"see \"https:\/\/eth.example.com\/v2\/KEY123SECRET\" now"}`,
			`{"m":"see \"https:\/\/eth.example.com\/[redacted]\" now"}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, RedactSecrets(tc.in))
		})
	}
}

// A ";" stays a boundary outside a query, so a url in a log attribute list still does not swallow
// what follows it.
func TestRedactSecrets_SemicolonOutsideAQueryStillEndsTheURL(t *testing.T) {
	withConfiguredSecrets(t)
	require.Equal(t, "{url:https://host.example.com/[redacted];method:eth_call}",
		RedactSecrets("{url:https://host.example.com/v2/key;method:eth_call}"))
}

// The shapes no url pattern can see. A registered key is withheld wherever it appears.
func TestRedactSecrets_ARegisteredKeyIsWithheldInAnyShape(t *testing.T) {
	withConfiguredSecrets(t)
	RegisterSecrets(testKey)
	for _, in := range []string{
		"upstream said: invalid api key KEY123SECRET",
		"dial node-host/v2/KEY123SECRET failed",
		"Cannot POST /v2/KEY123SECRET",
		"<pre>Cannot POST /v2/KEY123SECRET</pre>",
		`{"error":{"code":-32000,"message":"key KEY123SECRET is over its limit"}}`,
	} {
		out := RedactSecrets(in)
		require.NotContains(t, out, testKey, in)
		require.Contains(t, out, RedactedMark, in)
	}
}

// A registered key inside a url leaves one mark after the host, as an unregistered one does: the
// url pass stops at the mark the value pass left, and must not add its own beside it.
func TestRedactSecrets_ARegisteredKeyInAURLLeavesOneMark(t *testing.T) {
	withConfiguredSecrets(t)
	RegisterSecrets(testKey)
	for in, want := range map[string]string{
		`Post "https://eth.example.com/v2/KEY123SECRET": EOF`:        `Post "https://eth.example.com/[redacted]": EOF`,
		`Get "https://eth.example.com/rpc?apikey=KEY123SECRET": EOF`: `Get "https://eth.example.com/[redacted]": EOF`,
		`dial eth.example.com/v2/KEY123SECRET failed`:                `dial eth.example.com/[redacted] failed`,
		`{"m":"https:\/\/eth.example.com\/v2\/KEY123SECRET"}`:        `{"m":"https:\/\/eth.example.com\/[redacted]"}`,
	} {
		require.Equal(t, want, RedactSecrets(in), in)
	}
}

// A secret is withheld in the forms it takes in a url and in a JSON string, whatever it contains.
func TestRedactSecrets_ARegisteredKeyIsWithheldInEveryEncoding(t *testing.T) {
	withConfiguredSecrets(t)
	const secret = "abc/def+ghi=jk;l,m)n%1"
	RegisterSecrets(secret)
	quoted, err := json.Marshal(secret)
	require.NoError(t, err)
	jsonEscaped := string(quoted[1 : len(quoted)-1])
	for _, form := range []string{
		secret,
		url.QueryEscape(secret),
		url.PathEscape(secret),
		jsonEscaped,
		strings.ReplaceAll(jsonEscaped, "/", `\/`),
	} {
		require.Equal(t, "token "+RedactedMark+" rejected", RedactSecrets("token "+form+" rejected"), form)
	}
}

// Path words and short values are not secrets; replacing them would mangle every log line.
func TestRegisterSecrets_KeepsWordsOut(t *testing.T) {
	withConfiguredSecrets(t)
	RegisterSecretCandidates("v2", "rpc", "ext", "ethereum-mainnet", "mainnet")
	RegisterSecrets("Bearer", "short")
	require.Nil(t, configuredSecrets.Load(), "nothing here looks like a key")

	RegisterSecretCandidates(testKey, "abcdefghijklmnopqrstuvwxyz")
	RegisterSecrets("lettersonly")
	text := "KEY123SECRET abcdefghijklmnopqrstuvwxyz lettersonly ethereum-mainnet"
	require.Equal(t, "[redacted] [redacted] [redacted] ethereum-mainnet", RedactSecrets(text))
}

// A secret that contains another is replaced whole, not around the shorter one.
func TestRegisterSecrets_TheLongerSecretWins(t *testing.T) {
	withConfiguredSecrets(t)
	RegisterSecrets("KEY123SECRET", "KEY123SECRETEXTENDED")
	require.Equal(t, "a [redacted] b", RedactSecrets("a KEY123SECRETEXTENDED b"))
}

// Text without a registered secret comes back as it was, and a body without one is not copied.
func TestRedactSecretsBytes_LeavesACleanBodyAlone(t *testing.T) {
	withConfiguredSecrets(t)
	RegisterSecrets(testKey)
	body := []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"execution reverted"}}`)
	out := RedactSecretsBytes(body)
	require.Equal(t, body, out)
	require.Same(t, &body[0], &out[0], "the same slice, not a copy")
}

// Tendermint RPC takes a string parameter JSON-quoted, and clients send the quotes raw: the url
// pass takes the quoted value and the query past it. The key is not registered: the url pass alone
// must take it, as it must for a value the router never knew.
func TestRedactSecrets_AQuotedQueryValueDoesNotEndTheURL(t *testing.T) {
	withConfiguredSecrets(t)
	cases := []struct{ name, in, want string }{
		{
			"an abci_query url with its quotes raw",
			`Get "https://rpc.example.com/abci_query?path="/store/acc/key"&apikey=KEY123SECRET": EOF`,
			`Get "https://rpc.example.com/[redacted]": EOF`,
		},
		{
			"scheme-less",
			`dial rpc.example.com/abci_query?path="/store/acc/key"&apikey=KEY123SECRET failed`,
			`dial rpc.example.com/[redacted] failed`,
		},
		{
			"scheme-less, a query and no path",
			`dial rpc.example.com:26657?path="/store/acc/key"&apikey=KEY123SECRET failed`,
			`dial rpc.example.com:26657/[redacted] failed`,
		},
		{
			"in a log attribute list",
			`{url:https://rpc.example.com/abci_query?path="/store/acc/key"&apikey=KEY123SECRET,method:abci_query}`,
			`{url:https://rpc.example.com/[redacted],method:abci_query}`,
		},
		{
			"a value with = and ' inside, as tx_search sends",
			`https://rpc.example.com/tx_search?query="tx.height=5&tx.hash='AB'"&apikey=KEY123SECRET`,
			`https://rpc.example.com/[redacted]`,
		},
		{
			"two quoted values around the key",
			`https://rpc.example.com/abci_query?path="/store/acc/key"&apikey=KEY123SECRET&data="0x00"`,
			`https://rpc.example.com/[redacted]`,
		},
		{
			"the quoted value last",
			`https://rpc.example.com/abci_query?apikey=KEY123SECRET&path="/store/acc/key"`,
			`https://rpc.example.com/[redacted]`,
		},
		{
			// The quote that closes a quoted url is not an opening one: nothing follows "=".
			"a quoted url with a quoted value inside still ends at its own quote",
			`url="https://rpc.example.com/abci_query?path="/store/acc/key"&apikey=KEY123SECRET" next`,
			`url="https://rpc.example.com/[redacted]" next`,
		},
		{
			"a quote that never closes still ends the url",
			`https://rpc.example.com/abci_query?path="/store`,
			`https://rpc.example.com/[redacted]"/store`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, RedactSecrets(tc.in))
			require.NotContains(t, RedactSecrets(tc.in), "KEY123SECRET")
		})
	}
}

// Go's url.Error writes its url with %q, so a quote in the query comes out escaped, \", and so does
// a backslash, a control character, a byte that is not UTF-8 and a rune that does not print. The url
// pass reads a value in escaped quotes whole, as it reads one in raw quotes, and the query past it.
// The errors are a real client's, a failed request's and a refused url's, so a change in how Go
// writes them fails here.
func TestRedactSecrets_AnEscapedQuotedQueryValueDoesNotEndTheURL(t *testing.T) {
	withConfiguredSecrets(t)
	server := closingServer(t)
	for _, query := range []string{
		`q="/a/b"&v=` + testKey,
		`q="x=5&y='AB'"&v=` + testKey,
		`q="/a/b"&d="0x00"&v=` + testKey,
		`q="/a/b"&e=false;v=` + testKey,
		`q="a\b"&v=` + testKey,
		"q=\"a\u200bb\"&v=" + testKey,
		"q=\"a\xffb\"&v=" + testKey,
		"q=\"a\U000E0001b\"&v=" + testKey,
		"q=\"a\tb\"&v=" + testKey,
		"q=\"a\x7fb\"&v=" + testKey,
	} {
		t.Run(strconv.Quote(query), func(t *testing.T) {
			_, err := server.Client().Get(server.URL + "/rpc?" + query)
			require.Error(t, err)
			text := err.Error()
			quoted := strconv.Quote(query)
			require.Contains(t, text, `?`+quoted[1:len(quoted)-1], "Go writes the query escaped")
			redacted := RedactSecrets(text)
			require.Contains(t, redacted, ` "`+server.URL+RedactedURLMark+`": `)
			require.NotContains(t, redacted, testKey)
			require.NotContains(t, ReplaceURLs(text, "[address]"), testKey, "a reply's text drops the whole url")
		})
	}

	for _, tc := range []struct{ name, in, want string }{
		{
			"scheme-less",
			`dial rpc.example.com:26657/rpc?q=\"/a/b\"&v=KEY123SECRET failed`,
			`dial rpc.example.com:26657/[redacted] failed`,
		},
		{
			"an escaped backslash inside",
			`"https://rpc.example.com/rpc?q=\"a\\b\"&v=KEY123SECRET"`,
			`"https://rpc.example.com/[redacted]"`,
		},
		{
			"each escape inside",
			`"https://rpc.example.com/rpc?q=\"\a\b\f\n\r\t\v\\\x00\u00a0\U0010ffff\"&v=KEY123SECRET"`,
			`"https://rpc.example.com/[redacted]"`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, RedactSecrets(tc.in))
		})
	}
}

// closingServer is a server that closes every connection it takes, so a request to it fails with an
// error that writes the request's url.
func closingServer(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			return
		}
		if conn, _, err := hijacker.Hijack(); err == nil {
			conn.Close()
		}
	}))
	t.Cleanup(server.Close)
	return server
}

// The same escapes outside a value in quotes: in a query, and in a path, which Go writes escaped
// when it refuses the url. The url pass reads on past each, and a reply's text drops the whole url.
// The errors are a real client's.
func TestRedactSecrets_AnEscapeInAURLDoesNotEndIt(t *testing.T) {
	withConfiguredSecrets(t)
	server := closingServer(t)
	for _, target := range []string{
		"/rpc?q=a\u200bb&v=" + testKey,
		"/rpc?q=a\u00adb&v=" + testKey,
		"/rpc?q=a\xffb&v=" + testKey,
		"/rpc?q=a\U000E0001b&v=" + testKey,
		"/rpc?q=a\ab&v=" + testKey,
		"/rpc?q=a\bb&v=" + testKey,
		"/rpc?q=a\fb&v=" + testKey,
		"/rpc?q=a\nb&v=" + testKey,
		"/rpc?q=a\rb&v=" + testKey,
		"/rpc?q=a\tb&v=" + testKey,
		"/rpc?q=a\vb&v=" + testKey,
		"/rpc?q=a\x00b&v=" + testKey,
		"/rpc?q=a\x7fb&v=" + testKey,
		"/rpc/a\tb/" + testKey,
		"/rpc/a\x01b/" + testKey + "?v=1",
	} {
		t.Run(strconv.Quote(target), func(t *testing.T) {
			_, err := server.Client().Get(server.URL + target)
			require.Error(t, err)
			text := err.Error()
			quoted := strconv.Quote(target)
			require.Contains(t, text, quoted[1:len(quoted)-1], "Go writes the url escaped")
			redacted := RedactSecrets(text)
			require.Contains(t, redacted, ` "`+server.URL+RedactedURLMark+`": `)
			require.NotContains(t, redacted, testKey)
			require.NotContains(t, ReplaceURLs(text, "[address]"), testKey, "a reply's text drops the whole url")
		})
	}

	for _, tc := range []struct{ name, in, want string }{
		{
			"scheme-less, in a query",
			`dial rpc.example.com:26657/rpc?q=a\u200bb&v=KEY123SECRET failed`,
			`dial rpc.example.com:26657/[redacted] failed`,
		},
		{
			"scheme-less, in a path",
			`dial rpc.example.com:26657/rpc/a\tb/KEY123SECRET failed`,
			`dial rpc.example.com:26657/[redacted] failed`,
		},
		{
			"each escape",
			`"https://rpc.example.com/rpc/\a\b\f\n\r\t\v\x00\u00a0\U0010ffff?q=\a\b\f\n\r\t\v\x00\u00a0\U0010ffff&v=KEY123SECRET"`,
			`"https://rpc.example.com/[redacted]"`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, RedactSecrets(tc.in))
		})
	}
}

// A "://" past a url's start, in its path or query, raw or in a value in quotes, starts no scheme:
// the url is written up to its host all the same.
func TestRedactSecrets_ASchemeInsideAURLStartsNoScheme(t *testing.T) {
	withConfiguredSecrets(t)
	for _, tc := range []struct{ name, in, want string }{
		{
			"a key in the path, then a value in escaped quotes with a scheme",
			`node.example.com/v2/KEY123SECRET?q=\"a://b\"`,
			`node.example.com/[redacted]`,
		},
		{
			"a key in the query, then a value in escaped quotes with a scheme",
			`node.example.com?apikey=KEY123SECRET&q=\"a://b\"`,
			`node.example.com/[redacted]`,
		},
		{
			"a value in escaped quotes that is a url, in text",
			`dial node.example.com:443/KEY123SECRET?q=\"https://x.example.com\" failed`,
			`dial node.example.com:443/[redacted] failed`,
		},
		{
			"a query value that is a url",
			`node.example.com/v2/KEY123SECRET?cb=https://x.example.com`,
			`node.example.com/[redacted]`,
		},
		{
			"a value in raw quotes with a scheme",
			`node.example.com/v2/KEY123SECRET?q="a://b"`,
			`node.example.com/[redacted]`,
		},
		{
			"a scheme in the path",
			`node.example.com/a://b/KEY123SECRET`,
			`node.example.com/[redacted]`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, RedactSecrets(tc.in))
		})
	}
}

// A url inside a query value in quotes, raw or escaped, is redacted on its own, and the value is
// still read whole, along with the query past it.
func TestRedactSecrets_AURLInsideAQuotedQueryValue(t *testing.T) {
	withConfiguredSecrets(t)
	for _, tc := range []struct{ name, in, want string }{
		{
			"raw quotes",
			`localhost:8080?q="https://x.example.com/p"&k=KEY123SECRET`,
			`localhost:8080/[redacted]`,
		},
		{
			"escaped quotes",
			`localhost:8080?q=\"https://x.example.com/p\"&k=KEY123SECRET`,
			`localhost:8080/[redacted]`,
		},
		{
			"an escape in the inner url",
			`localhost:8080?q="https://x.example.com/a\tb"&k=KEY123SECRET`,
			`localhost:8080/[redacted]`,
		},
		{
			"in text",
			`dial rpc.example.com:26657/rpc?q="https://x.example.com/v2/p"&v=KEY123SECRET failed`,
			`dial rpc.example.com:26657/[redacted] failed`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, RedactSecrets(tc.in))
		})
	}
}

// A gRPC method path reads as a scheme-less url, its dotted service name as a host, so its method
// part is redacted, with a "/" before it or not.
func TestRedactSecrets_AGRPCMethodPathReadsAsAURL(t *testing.T) {
	withConfiguredSecrets(t)
	for _, tc := range []struct{ in, want string }{
		{"Method /pkg.v1.Service/Method is not allowed", "Method /pkg.v1.Service/[redacted] is not allowed"},
		{"Method pkg.v1.Service/Method is not allowed", "Method pkg.v1.Service/[redacted] is not allowed"},
		{"/cosmos.bank.v1beta1.Query/AllBalances", "/cosmos.bank.v1beta1.Query/[redacted]"},
		{"cosmos.bank.v1beta1.Query/AllBalances", "cosmos.bank.v1beta1.Query/[redacted]"},
		{`unknown method "/grpc.health.v1.Health/Check"`, `unknown method "/grpc.health.v1.Health/[redacted]"`},
	} {
		require.Equal(t, tc.want, RedactSecrets(tc.in), tc.in)
	}
}
