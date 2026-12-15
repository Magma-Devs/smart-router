package utils

import (
	"encoding/base64"
	"encoding/json"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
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

// A secret is withheld in its base64 forms too, in either alphabet, padded or not, and in the
// forms those take in a url and in a JSON string. A padded form leaves no padding beside the mark.
func TestRedactSecrets_ARegisteredKeyIsWithheldInItsBase64Forms(t *testing.T) {
	// Their standard forms hold a "/" and a "+", so the url-safe forms differ from them, and both
	// are padded.
	for _, secret := range []string{"k3y>>?sec~ret", "K3Y>?>secret~?"} {
		t.Run(secret, func(t *testing.T) {
			withConfiguredSecrets(t)
			RegisterSecrets(secret)
			standard := base64.StdEncoding.EncodeToString([]byte(secret))
			require.NotEqual(t, standard, base64.URLEncoding.EncodeToString([]byte(secret)))
			require.True(t, strings.HasSuffix(standard, "="))
			quoted, err := json.Marshal(standard)
			require.NoError(t, err)
			jsonEscaped := string(quoted[1 : len(quoted)-1])
			for _, form := range []string{
				standard,
				base64.URLEncoding.EncodeToString([]byte(secret)),
				base64.RawStdEncoding.EncodeToString([]byte(secret)),
				base64.RawURLEncoding.EncodeToString([]byte(secret)),
				url.QueryEscape(standard),
				url.PathEscape(standard),
				jsonEscaped,
				strings.ReplaceAll(jsonEscaped, "/", `\/`),
			} {
				require.Equal(t, "token "+RedactedMark+" rejected", RedactSecrets("token "+form+" rejected"), form)
			}
		})
	}
}

// A cut through a secret's base64 form is moved off it, as a cut through the secret is, so neither
// part keeps a piece of it.
func TestCutMiddleRedacted_DoesNotSplitABase64Form(t *testing.T) {
	withConfiguredSecrets(t)
	RegisterSecrets(testKey)
	encoded := base64.StdEncoding.EncodeToString([]byte(testKey))
	text := strings.Repeat("a", 40) + encoded + strings.Repeat("b", 40)
	for head := 1; head < len(text); head++ {
		for _, tail := range []int{0, 1, 7, 30} {
			out := CutMiddleRedacted(text, head, tail, "~")
			for i := 0; i+3 <= len(encoded); i++ {
				require.NotContains(t, out, encoded[i:i+3], "head %d, tail %d: %q", head, tail, out)
			}
		}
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

// A text with a value in escaped quotes is read with the value whole and as a text with none, and
// every byte either reading withholds is withheld. In each case here the raw quotes after the value
// pair one way when it is read whole and another way when it is not.
func TestRedactSecrets_AValueInEscapedQuotesWithholdsWhatReadingWithoutItWithholds(t *testing.T) {
	withConfiguredSecrets(t)
	for _, tc := range []struct{ name, in, want string }{
		{
			"a value in raw quotes right after it",
			`a.example.com/p?k=\"v\"="b.example.com?k="v"/KEY123SECRET`,
			`a.example.com/[redacted]`,
		},
		{
			"a value in raw quotes after the next parameter",
			`a.example.com/p?k=\"v\"&x="b.example.com?k="v"/KEY123SECRET`,
			`a.example.com/[redacted]`,
		},
		{
			"a scheme-less url in the next parameter",
			`a.example.com/p?k=\"v\"&x.b.example.com?y="v"/KEY123SECRET`,
			`a.example.com/[redacted]`,
		},
		{
			"urls with a scheme",
			`https://a.example.com/p?k=\"v\"&x="https://b.example.com?k="v"/KEY123SECRET`,
			`https://a.example.com/[redacted]`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, RedactSecrets(tc.in))
		})
	}
	require.Equal(t, "[address]", ReplaceURLs(`https://a.example.com/p?k=\"v\"&x="https://b.example.com?k="v"/KEY123SECRET`, "[address]"))

	// Over random texts dense in both kinds of quotes, no key the reading without the value in
	// escaped quotes withholds is kept.
	keys := []string{"KEYA1111", "KEYB2222", "KEYC3333"}
	pieces := append([]string{
		"https://", "a.example.com", "b.example.com:443", "localhost:8080", "/", "?", "&", "#", ";", "=",
		`"`, `="`, `\"`, `=\"`, `\\`, `\n`, `\u200b`, "v", "x=", "k=", " ", ",", "[redacted]", "'",
	}, keys...)
	without := func(s string) string {
		s = rawURLInText.ReplaceAllStringFunc(s, RedactURL)
		return rawSchemeLessURLInText.ReplaceAllStringFunc(s, RedactURL)
	}
	rng := rand.New(rand.NewSource(7))
	for iter := 0; iter < sweepSize(20000); iter++ {
		var b strings.Builder
		for j := 0; j < 14; j++ {
			b.WriteString(pieces[rng.Intn(len(pieces))])
		}
		in := b.String()
		got, gotReplaced := RedactSecrets(in), ReplaceURLs(in, "[address]")
		for _, key := range keys {
			require.LessOrEqual(t, strings.Count(got, key), strings.Count(without(in), key), "%q: %q", in, got)
			require.LessOrEqual(t, strings.Count(gotReplaced, key), strings.Count(rawURLInText.ReplaceAllLiteralString(in, "[address]"), key), "%q: %q", in, gotReplaced)
		}
	}
}

// A reading is what the url passes write, with where each part came from: its text is the passes'
// output, its spans make up that text, each part it keeps comes from where it says, in order, and
// keptByBoth over a reading and itself writes that text back.
func TestReadURLsIsTheURLPasses(t *testing.T) {
	pieces := []string{
		"https://", "a.example.com", "b.example.com:443", "localhost:8080", "user:pw@", "/", "?", "#", "&", "=",
		`"`, `="`, `\"`, `=\"`, `\\`, "a://b", "v2", "KEY", " ", ",", "[redacted]", "/[redacted]", "é",
	}
	rng := rand.New(rand.NewSource(8))
	for iter := 0; iter < sweepSize(5000); iter++ {
		var b strings.Builder
		for j := 0; j < 12; j++ {
			b.WriteString(pieces[rng.Intn(len(pieces))])
		}
		s := b.String()
		for _, patterns := range [][]*regexp.Regexp{{urlInText, schemeLessURLInText}, {rawURLInText, rawSchemeLessURLInText}} {
			want := patterns[1].ReplaceAllStringFunc(patterns[0].ReplaceAllStringFunc(s, RedactURL), RedactURL)
			rd := readURLs(s, patterns...)
			require.Equal(t, want, rd.text, "%q", s)
			var text strings.Builder
			kept := 0
			for _, sp := range rd.spans {
				require.Positive(t, sp.len(), "%q", s)
				if sp.written != "" {
					text.WriteString(sp.written)
					continue
				}
				require.LessOrEqual(t, kept, sp.from, "%q", s)
				text.WriteString(s[sp.from:sp.to])
				kept = sp.to
			}
			require.Equal(t, rd.text, text.String(), "%q", s)
			require.Equal(t, want, keptByBoth(s, rd, rd), "%q", s)
		}
	}
}

// byRuns hands twice each run between split bytes that holds a value in escaped quotes, whole, and
// once each part of the text between and around them that is not empty, and writes what each
// returns, in order.
func TestByRunsReadsTwiceOnlyTheRunsThatHoldAValueInEscapedQuotes(t *testing.T) {
	for _, tc := range []struct {
		name, in    string
		once, twice []string
	}{
		{"no value", `a b=c,d`, []string{`a b=c,d`}, nil},
		{"one run", `a b.c/p?q=\"v\"&k=w d`, []string{`a `, ` d`}, []string{`b.c/p?q=\"v\"&k=w`}},
		{"each split byte ends a run", "x=\\\"1\ty=\\\"2\nz=\\\"3\f{w=\\\"4}\r,v=\\\"5", []string{"\t", "\n", "\f{", "}\r,"}, []string{`x=\"1`, `y=\"2`, `z=\"3`, `w=\"4`, `v=\"5`}},
		{"two values in one run", `a=\"b\"&c=\"d\" e`, []string{` e`}, []string{`a=\"b\"&c=\"d\"`}},
		{"runs next to each other", `a=\"b, c=\"d`, []string{`, `}, []string{`a=\"b`, `c=\"d`}},
		{"a run at either end", `=\"a b =\"`, []string{` b `}, []string{`=\"a`, `=\"`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var once, twice []string
			got := byRuns(tc.in, func(part string) string {
				once = append(once, part)
				return "<" + part + ">"
			}, func(run string) string {
				twice = append(twice, run)
				return "[" + run + "]"
			})
			require.Equal(t, tc.once, once)
			require.Equal(t, tc.twice, twice)
			require.Equal(t, tc.in, strings.NewReplacer("<", "", ">", "", "[", "", "]", "").Replace(got), "each part written once, in order")
			require.Len(t, got, len(tc.in)+2*(len(once)+len(twice)))
		})
	}
}

// Reading only the runs that hold a value in escaped quotes twice writes what reading the whole text
// twice writes, in RedactSecrets' url pass and in ReplaceURLs alike: no url match holds a split byte.
func TestRedactURLsReadsTheRunsAsTheWholeText(t *testing.T) {
	pieces := []string{
		"https://", "a.example.com", "b.example.com:443", "localhost:8080", "/", "?", "&", "#", ";", "=", "v", "k=",
		`"`, `="`, `\"`, `=\"`, `\\`, `\n`, "a://b", "/KEY", "[redacted]", " ", "\t", "\n", ",", "{", "}",
	}
	rng := rand.New(rand.NewSource(9))
	for iter := 0; iter < sweepSize(5000); iter++ {
		var b strings.Builder
		for j := 0; j < 24; j++ {
			b.WriteString(pieces[rng.Intn(len(pieces))])
		}
		s := b.String()
		want := keptByBoth(s, readURLs(s, urlInText, schemeLessURLInText), readURLs(s, rawURLInText, rawSchemeLessURLInText))
		require.Equal(t, want, redactURLs(s), "%q", s)
		if strings.Contains(s, "://") {
			require.Equal(t, replaceCovered(s, "[address]", urlInText, rawURLInText), ReplaceURLs(s, "[address]"), "%q", s)
		}
	}
}

// keptByBoth keeps the bytes both readings keep. A run of bytes either leaves out gets what the
// reading that leaves out exactly that run wrote there, or the mark when neither does and either
// wrote one in it.
func TestKeptByBothWithholdsWhatEitherReadingWithholds(t *testing.T) {
	const s = "0123456789"
	// read builds a reading of s that keeps the bytes in keep, in order, and writes after the kept
	// byte at each key of written (-1 before the first) what it maps to.
	read := func(keep string, written map[int]string) reading {
		var rd reading
		if w, ok := written[-1]; ok {
			rd.text += w
			rd.spans = append(rd.spans, span{written: w})
		}
		for _, c := range keep {
			i := strings.IndexRune(s, c)
			rd.text += string(c)
			rd.spans = append(rd.spans, span{from: i, to: i + 1})
			if w, ok := written[i]; ok {
				rd.text += w
				rd.spans = append(rd.spans, span{written: w})
			}
		}
		return rd
	}
	for _, tc := range []struct {
		name string
		a, b reading
		want string
	}{
		{"the same reading", read("0126789", map[int]string{2: RedactedURLMark}), read("0126789", map[int]string{2: RedactedURLMark}), "012" + RedactedURLMark + "6789"},
		{"one reading leaves out more", read("0126789", map[int]string{2: "<a>"}), read("01236789", map[int]string{3: "<b>"}), "012<a>6789"},
		{"the other reading leaves out more", read("01236789", map[int]string{3: "<a>"}), read("0126789", map[int]string{2: "<b>"}), "012<b>6789"},
		{"runs that overlap", read("012789", map[int]string{2: "<a>"}), read("0123489", map[int]string{4: "<b>"}), "012" + RedactedURLMark + "89"},
		{"a run each keeps a byte of", read("01256789", map[int]string{2: "<a>"}), read("01234789", map[int]string{4: "<b>"}), "012" + RedactedURLMark + "789"},
		{"runs with nothing written", read("0156789", nil), read("0123489", nil), "0189"},
		{"one run with nothing written", read("012456789", nil), read("0123456789", nil), "012456789"},
		{"written before the first byte kept", read("3456789", map[int]string{-1: "<a>"}), read("23456789", map[int]string{-1: "<b>"}), "<a>3456789"},
		{"written after the last byte kept", read("0123", map[int]string{3: "<a>"}), read("01234", map[int]string{4: "<b>"}), "0123<a>"},
		{"two writes in one run each reading leaves out", read("0156789", map[int]string{1: "<a>"}), read("0123489", map[int]string{4: "<b>"}), "01" + RedactedURLMark + "89"},
		{"a write just before a byte both keep is in no run left out", read("01246789", nil), read("012356789", map[int]string{5: "<b>"}), "0126789"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, keptByBoth(s, tc.a, tc.b))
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
