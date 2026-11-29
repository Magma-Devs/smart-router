package utils

import (
	"math/rand"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The cuts the log fields use: parser.CapStringLen's, and FormatLongString's for the request log's
// 200-byte budget.
var testCuts = []struct {
	name         string
	head, tail   int
	marker       string
	minCutLength int
}{
	{"the capped field", 150, 100, "...Truncated...", 251},
	{"the request body", 134, 66, "...truncated...", 201},
}

// cutRegistered are registered values, among them values with a split byte, which a cut must not
// split either.
var cutRegistered = []string{
	"CapValueK7mQ2xR9vT4wY8zB3nH6jL5pD",
	"Bearer t0kQ8rW2eY6uI4oP9aS",
	"pass,w0rd{7}Zx9Cv8Bn",
}

// cutShapes each carry a secret: a registered value, or a key in a url. secret is the part no
// fragment of may survive.
var cutShapes = []struct{ name, token, secret string }{
	{"a registered value", "CapValueK7mQ2xR9vT4wY8zB3nH6jL5pD", "CapValueK7mQ2xR9vT4wY8zB3nH6jL5pD"},
	{"a registered value with a space", "Authorization: Bearer t0kQ8rW2eY6uI4oP9aS", "t0kQ8rW2eY6uI4oP9aS"},
	{"a registered value with a comma and braces", "pass,w0rd{7}Zx9Cv8Bn", "w0rd{7}Zx9Cv8Bn"},
	{"a key in a url's query", "https://node.example.com/v1?apikey=Qk9xMz3Lp7Rt2Vw5", "Qk9xMz3Lp7Rt2Vw5"},
	{"a key in a url's path", "https://node.example.com/v2/Zp7wNa4Ks8Dj1Fh6", "Zp7wNa4Ks8Dj1Fh6"},
	{"a scheme-less url", "node.example.com:443/v2/Yh6vBq5Lc9Xm2Tn7", "Yh6vBq5Lc9Xm2Tn7"},
	{"a quoted query value", `http://node.example.com:26657/abci_query?path="/store/acc/key"&apikey=Xg5uCr6Md1Yn3Sp8`, "Xg5uCr6Md1Yn3Sp8"},
	{"a url in a JSON value", `{"url":"https://node.example.com/p?key=Wf4tDs7Ne2Zo4Rq9","b":"c"}`, "Wf4tDs7Ne2Zo4Rq9"},
	{"an escaped url", `"https:\/\/node.example.com\/v2\/Ve3sEt8Of3Ap5Qr1"`, "Ve3sEt8Of3Ap5Qr1"},
	{"a registered value in a url's path", "https://node.example.com/v2/CapValueK7mQ2xR9vT4wY8zB3nH6jL5pD", "CapValueK7mQ2xR9vT4wY8zB3nH6jL5pD"},
	{"localhost", "localhost/v2/Ud2rFu9Pg4Bq6Ps2", "Ud2rFu9Pg4Bq6Ps2"},
	{"a host and port", "node:8080/v2/Tc1qGv1Qh5Cr7Ot3", "Tc1qGv1Qh5Cr7Ot3"},
	// A mark in the text, then a registered value: redacted whole, the two marks join into one.
	{"a registered value after a mark", "v2/[redacted]pass,w0rd{7}Zx9Cv8Bn", "w0rd{7}Zx9Cv8Bn"},
}

// cutFillers are the texts a token sits in: compact JSON, a base64 run, a hex run, prose, a run
// with no split byte at all, and one dense with dots.
var cutFillers = []struct{ name, text string }{
	{"compact JSON", strings.Repeat(`{"a":1,"b":"xyz","c":[true,null]},`, 14)},
	{"base64", `{"data":["` + strings.Repeat("QUJDREVGR0hJSktMTU5PUFFSU1RVVldYWVo+/abc0123=", 10) + `","base64"]}`},
	{"hex", `{"result":"0x` + strings.Repeat("deadbeef0123456789abcdef", 18) + `"}`},
	{"prose", strings.Repeat("the node answered with an error, then ", 12)},
	{"one run", strings.Repeat("abcdefghij", 45)},
	{"dots", strings.Repeat("v1.2.3/a.b?c=d&", 30)},
}

func registerCutValues(t *testing.T) {
	t.Helper()
	withConfiguredSecrets(t)
	RegisterSecrets(cutRegistered...)
}

// CutMiddleRedacted is CutMiddle(RedactSecrets(s)), byte for byte, with a secret of every shape at
// every offset of every filler: across either cut, in the part the cut drops, and at either end.
// And where redacting the whole text withholds the secret, no fragment of it survives the cut, or
// the log layer's pass over it. (A token glued to a word, such as "alocalhost/v2/<key>", is no url
// to RedactSecrets, whole or cut.)
func TestCutMiddleRedacted_IsRedactThenCutAtEveryOffset(t *testing.T) {
	registerCutValues(t)
	cases, withheld := 0, 0
	for _, shape := range cutShapes {
		for _, filler := range cutFillers {
			for i := 0; i <= len(filler.text); i++ {
				s := filler.text[:i] + shape.token + filler.text[i:]
				whole := RedactSecrets(s)
				for _, cut := range testCuts {
					want := CutMiddle(whole, cut.head, cut.tail, cut.marker)
					got := CutMiddleRedacted(s, cut.head, cut.tail, cut.marker)
					if got != want {
						t.Fatalf("%s, %s, offset %d, %s:\n got %q\nwant %q", shape.name, filler.name, i, cut.name, got, want)
					}
					cases++
					if fragment(whole, shape.secret) == "" {
						withheld++
						if f := fragment(RedactSecrets(got), shape.secret); f != "" {
							t.Fatalf("%s, %s, offset %d, %s: a fragment %q of the secret survived in %q", shape.name, filler.name, i, cut.name, f, got)
						}
					}
				}
			}
		}
	}
	require.Greater(t, withheld, cases*9/10, "nearly every case withholds the secret, so the fragment check is not vacuous")
}

// fragment returns an 8-byte part of secret that out holds, or "".
func fragment(out, secret string) string {
	for j := 0; j+8 <= len(secret); j++ {
		if strings.Contains(out, secret[j:j+8]) {
			return secret[j : j+8]
		}
	}
	return ""
}

// Random texts built from url pieces, registered values, split bytes and runs: CutMiddleRedacted is
// CutMiddle(RedactSecrets(s)) for each.
func TestCutMiddleRedacted_IsRedactThenCutOnRandomTexts(t *testing.T) {
	registerCutValues(t)
	pieces := []string{
		"https://", "http://", "wss:", ":\\/\\/", "//", "/", "\\/", "?", "#", "&", "=", `="`, `"`, "'",
		"node.example.com", "a.b", ".", ":", ":443", "8080", "localhost", "local", "host", "v2", "apikey=",
		" ", "\n", ",", "{", "}", "[", "]", "[redacted]", "/[redacted]", ";", ")", "+", "-", "_", "%2F",
		"QUJDREVGR0hJSktM+/=", "deadbeef0123", "abcdefghijklmnop", "é", "€",
		"CapValueK7mQ2xR9vT4wY8zB3nH6jL5pD", "Bearer t0kQ8rW2eY6uI4oP9aS", "pass,w0rd{7}Zx9Cv8Bn",
		"CapValueK7mQ", "t0kQ8rW2eY6",
	}
	rng := rand.New(rand.NewSource(1))
	for iter := 0; iter < 4000; iter++ {
		var b strings.Builder
		size := 260 + rng.Intn(900)
		for b.Len() < size {
			b.WriteString(pieces[rng.Intn(len(pieces))])
			if rng.Intn(4) == 0 {
				b.WriteString(strings.Repeat("x", rng.Intn(120)))
			}
		}
		s := b.String()
		for _, cut := range testCuts {
			want := CutMiddle(RedactSecrets(s), cut.head, cut.tail, cut.marker)
			if got := CutMiddleRedacted(s, cut.head, cut.tail, cut.marker); got != want {
				t.Fatalf("text %d, %s: %q\n got %q\nwant %q", iter, cut.name, s, got, want)
			}
		}
	}
}

// Replies of 4 KB, 64 KB and 1 MB: CutMiddleRedacted redacts no more of them than its windows and
// the way to the nearest split points, whatever their size. A reply with no split point near a
// window is the exception, redacted whole: one url spanning it.
func TestCutMiddleRedacted_RedactsOnlyTheWindows(t *testing.T) {
	registerCutValues(t)
	r := configuredSecrets.Load()
	for _, reply := range cutTestReplies() {
		for _, size := range []int{4 << 10, 64 << 10, 1 << 20} {
			s := reply.build(size)
			out, redacted := cutMiddleRedacted(r, s, 150, 100, "...Truncated...")
			require.Equal(t, CutMiddle(RedactSecrets(s), 150, 100, "...Truncated..."), out, "%s, %d bytes", reply.name, size)
			require.LessOrEqual(t, redacted, 1024, "%s, %d bytes: redacted %d bytes", reply.name, size, redacted)
		}
	}
	// One url spanning the head's window: its end decides what the head shows, so it is redacted whole.
	s := "https://node.example.com/" + strings.Repeat("a", 4096) + "?apikey=Qk9xMz3Lp7Rt2Vw5" + strings.Repeat(" tail", 100)
	out, redacted := cutMiddleRedacted(r, s, 150, 100, "...Truncated...")
	require.Equal(t, CutMiddle(RedactSecrets(s), 150, 100, "...Truncated..."), out)
	require.Greater(t, redacted, 4096)
}

type cutTestReply struct {
	name  string
	build func(size int) string
}

// cutTestReplies are reply shapes of a size asked for: Cosmos-like JSON (type urls, base64 keys and
// signatures), EVM-like logs, a Solana-like account whose data is one base64 string, and an
// eth_getCode-like single hex string.
func cutTestReplies() []cutTestReply {
	repeatTo := func(prefix, unit, suffix string, size int) string {
		n := (size - len(prefix) - len(suffix)) / len(unit)
		return prefix + strings.Repeat(unit, max(n, 1)) + suffix
	}
	cosmosTx := `{"body":{"messages":[{"@type":"/cosmos.bank.v1beta1.MsgSend","from_address":"cosmos1qypqxpq9qcrsszg2pvxq6rs0zqg3yyc5lzv7xu","to_address":"cosmos1qy352eufqy352eufqy352eufqy352eufz8xu4p","amount":[{"denom":"uatom","amount":"1000"}]}],"memo":"","timeout_height":"0"},"auth_info":{"signer_infos":[{"public_key":{"@type":"/cosmos.crypto.secp256k1.PubKey","key":"A2ZyNJxbuzNFXc0Cz+VNpqmhyL8z6UJzQoW6bHcPuw3k"},"mode_info":{"single":{"mode":"SIGN_MODE_DIRECT"}},"sequence":"42"}],"fee":{"amount":[{"denom":"uatom","amount":"5000"}],"gas_limit":"200000"}},"signatures":["bW9ja3NpZ25hdHVyZS1iYXNlNjQvK2VuY29kZWQvc2lnbmF0dXJlLXZhbHVlLWhlcmU9PQ=="]},`
	evmLog := `{"address":"0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48","topics":["0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef","0x000000000000000000000000f39fd6e51aad88f6f4ce6ab8827279cfffb92266"],"data":"0x00000000000000000000000000000000000000000000000000000000000f4240","blockNumber":"0x1312d00","transactionHash":"0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060","logIndex":"0x0","removed":false},`
	return []cutTestReply{
		{"Cosmos-like", func(size int) string {
			return repeatTo(`{"jsonrpc":"2.0","id":1,"result":{"txs":[`, cosmosTx, `{}]}}`, size)
		}},
		{"EVM-like", func(size int) string {
			return repeatTo(`{"jsonrpc":"2.0","id":1,"result":[`, evmLog, `{}]}`, size)
		}},
		{"Solana-like", func(size int) string {
			return repeatTo(`{"jsonrpc":"2.0","result":{"context":{"apiVersion":"2.0.15","slot":341197053},"value":{"data":["`,
				"f0VMRgIBAQAAAAAAAAAAAAMA9wABAAAA6AEAAAAAAABAAAAAAAAAA+/AAAAAAAA=",
				`","base64"],"executable":true,"lamports":1141440,"owner":"BPFLoaderUpgradeab1e11111111111111111111111","rentEpoch":18446744073709551615,"space":36}},"id":1}`, size)
		}},
		{"a single hex string", func(size int) string {
			return repeatTo(`{"jsonrpc":"2.0","id":1,"result":"0x`, "6080604052348015600f57600080fd5b50", `"}`, size)
		}},
	}
}

// No url pattern matches a split byte: the property every split point rests on. Each match of
// each pattern, over random texts dense in url pieces and split bytes, holds none.
func TestURLPatternsNeverMatchASplitByte(t *testing.T) {
	split := 0
	for c := 0; c < 256; c++ {
		if cutClass[c]&cutSplit != 0 {
			split++
			require.Contains(t, " \t\n\f\r,{}", string(rune(c)))
		}
	}
	require.Equal(t, 8, split)

	pieces := []string{
		"https://", ":\\/\\/", "\\/", "/", "?", "#", "=", `="`, `"`, "node.example.com", "a.b", ":443", "localhost",
		" ", "\t", "\n", "\f", "\r", ",", "{", "}", "[redacted]", "/[redacted]", "v2", "x", "é",
	}
	patterns := []*regexp.Regexp{urlInText, escapedURLInText, schemeLessURLInText, repeatedURLMark}
	rng := rand.New(rand.NewSource(2))
	for iter := 0; iter < 20000; iter++ {
		var b strings.Builder
		for j := 0; j < 12; j++ {
			b.WriteString(pieces[rng.Intn(len(pieces))])
		}
		s := b.String()
		for _, pattern := range patterns {
			for _, m := range pattern.FindAllString(s, -1) {
				require.False(t, strings.ContainsAny(m, " \t\n\f\r,{}"), "%v matched %q in %q", pattern, m, s)
			}
		}
	}
}

// A string the cut keeps whole, a negative head or tail, and an empty string come back as
// CutMiddle(RedactSecrets(s)) gives them.
func TestCutMiddleRedacted_ShortAndDegenerate(t *testing.T) {
	registerCutValues(t)
	for _, s := range []string{"", "abc", "https://node.example.com/v2/Zp7wNa4Ks8Dj1Fh6", strings.Repeat("a", 250)} {
		for _, hl := range [][2]int{{150, 100}, {-1, 100}, {150, -1}, {0, 0}} {
			require.Equal(t, CutMiddle(RedactSecrets(s), hl[0], hl[1], "..."), CutMiddleRedacted(s, hl[0], hl[1], "..."), "%q %v", s, hl)
		}
	}
	require.Equal(t, "abc", FormatLongStringRedacted("abc", 200), "a msg the cut keeps whole is left to the log layer")
	long := strings.Repeat("a", 140) + "CapValueK7mQ2xR9vT4wY8zB3nH6jL5pD" + strings.Repeat("b", 100)
	require.Equal(t, FormatLongString(RedactSecrets(long), 200), FormatLongStringRedacted(long, 200))
}
