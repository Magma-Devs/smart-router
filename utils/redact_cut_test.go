package utils

import (
	"fmt"
	"math/rand"
	"os"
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
	{"an escaped quoted query value", `Get "http://node.example.com:26657/rpc?q=\"/a\\b\u200b\xff\"&v=Xi4vDs5Ne0Zm2Tq9": EOF`, "Xi4vDs5Ne0Zm2Tq9"},
	{"a registered value with a space in an escaped quoted query value", `Get "http://node.example.com:26657/rpc?q=\"Bearer t0kQ8rW2eY6uI4oP9aS\"&v=Xp1qRs2Tu3Vw4Xy5": EOF`, "Xp1qRs2Tu3Vw4Xy5"},
	{"a url in a scheme-less url's query", "node.example.com/v2/Xn9aKx0Sk5Er7Zv4?cb=https://x.example.com", "Xn9aKx0Sk5Er7Zv4"},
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

// sweepStep is how far apart the offsets a sweep tries are: every one, or every seventh under the race
// detector (raceEnabled).
func sweepStep() int {
	if raceEnabled {
		return 7
	}
	return 1
}

// offsetStep is how far apart the offsets TestCutMiddleRedacted_IsRedactThenCutAtEveryOffset tries
// are: every one with fullSweeps, else every seventh, or every thirteenth under the race detector.
// Both are prime to the length of the unit each filler repeats, so the offsets tried still fall at
// every place in that unit.
func offsetStep() int {
	switch {
	case fullSweeps:
		return 1
	case raceEnabled:
		return 13
	}
	return 7
}

// fullSweeps runs the redaction sweeps at their full size, as before a change to the url patterns,
// the readings or the cuts: REDACT_FULL_SWEEPS=1 go test ./utils/. A default run tries a part of
// what each tries then.
var fullSweeps = os.Getenv("REDACT_FULL_SWEEPS") != ""

// sweepSize is how many texts a random sweep tries: n by default, a quarter of n under the race
// detector, and ten times n with fullSweeps.
func sweepSize(n int) int {
	switch {
	case fullSweeps:
		return 10 * n
	case raceEnabled:
		return n / 4
	}
	return n
}

// CutMiddleRedacted is CutMiddle(RedactSecrets(s)), byte for byte, or a shorter form of it, with a
// secret of every shape at every offset of every filler (every seventh by default, offsetStep): across
// either cut, in the part the cut drops, and at either end. And where redacting the whole text
// withholds the secret, no fragment of it survives the cut, or the log layer's pass over it. (A token
// glued to a word, such as "alocalhost/v2/<key>", is no url to RedactSecrets, whole or cut.)
//
// Each filler is cutSweepLength bytes long, so that every case is cut in parts rather than redacted
// whole. In compact JSON and in prose every cut is the whole cut. In a base64 or hex run, a run with
// no split byte and a dotted path, a part can find no place to stop within its reach and keeps a
// shorter form, which checkedCut checks; that comes from the cut, not from the url patterns. While
// the fillers were shorter than the size cutMiddleRedacted redacts whole, every case here was
// redacted whole, and so was the whole cut in every filler without any cut being made.
func TestCutMiddleRedacted_IsRedactThenCutAtEveryOffset(t *testing.T) {
	registerCutValues(t)
	r := configuredSecrets.Load()
	cases, withheld, cutInParts, counted := 0, 0, 0, 0
	for _, shape := range cutShapes {
		for _, filler := range cutFillers {
			text := strings.Repeat(filler.text, cutSweepLength/len(filler.text)+1)[:cutSweepLength]
			for i := 0; i <= len(text); i += offsetStep() {
				s := text[:i] + shape.token + text[i:]
				for _, cut := range testCuts {
					checked := checkedCut(r, s, cut.head, cut.tail, cut.marker)
					if checked.err != nil {
						t.Fatalf("%s, %s, offset %d, %s: %v", shape.name, filler.name, i, cut.name, checked.err)
					}
					if !checked.exact && (filler.name == "compact JSON" || filler.name == "prose") {
						t.Fatalf("%s, %s, offset %d, %s: not the whole cut: %q", shape.name, filler.name, i, cut.name, checked.got)
					}
					cases++
					if checked.redacted < len(s) {
						cutInParts++
					}
					if shape.name != cutShapeKeptWhole {
						counted++
					}
					if fragment(checked.whole, shape.secret) == "" {
						if shape.name != cutShapeKeptWhole {
							withheld++
						}
						if f := fragment(RedactSecrets(checked.got), shape.secret); f != "" {
							t.Fatalf("%s, %s, offset %d, %s: a fragment %q of the secret survived in %q", shape.name, filler.name, i, cut.name, f, checked.got)
						}
					}
				}
			}
		}
	}
	require.Equal(t, cases, cutInParts, "every case is cut in parts")
	require.Greater(t, withheld, counted*9/10, "nearly every case withholds the secret, so the fragment check is not vacuous")
}

// cutShapeKeptWhole names the cutShapes row whose secret redacting the whole text keeps: the
// registered value's mark inside the value in escaped quotes ends the value, as a value holds no "[",
// and so the url, before the secret. The row checks the cut against the whole cut, and is left out of
// the share of cases that withhold their secret.
const cutShapeKeptWhole = "a registered value with a space in an escaped quoted query value"

// cutSweepLength is how long a filler TestCutMiddleRedacted_IsRedactThenCutAtEveryOffset sweeps is:
// past what cutMiddleRedacted redacts whole for every test cut, a token aside.
const cutSweepLength = 900

// fragment returns an 8-byte part of secret that out holds, or "".
func fragment(out, secret string) string {
	for j := 0; j+8 <= len(secret); j++ {
		if strings.Contains(out, secret[j:j+8]) {
			return secret[j : j+8]
		}
	}
	return ""
}

// checkCut returns whether cutMiddleRedacted's output on s is CutMiddle(redactSecretsWith(r, s)), and
// an error unless it is that where it says so, or else a shorter form of it: a head that starts the
// whole redaction and is no longer than the whole cut's head, and a tail that ends it and is no longer
// than the whole cut's tail. A shorter form shows nothing the whole cut withholds.
func checkCut(r *secretRedactor, s string, head, tail int, marker string) (bool, error) {
	cut := checkedCut(r, s, head, tail, marker)
	return cut.exact, cut.err
}

// checkedCutResult is checkCut's verdict with the cut's output and the whole redaction of s.
type checkedCutResult struct {
	got, whole string
	exact      bool
	redacted   int // how many bytes of s the cut redacted
	err        error
}

func checkedCut(r *secretRedactor, s string, head, tail int, marker string) checkedCutResult {
	got, redacted, exact := cutMiddleRedacted(r, s, head, tail, marker)
	whole := redactSecretsWith(r, s)
	result := checkedCutResult{got: got, whole: whole, exact: exact, redacted: redacted}
	if exact {
		if want := CutMiddle(whole, head, tail, marker); got != want {
			result.err = fmt.Errorf("an exact cut differs:\n got %q\nwant %q", got, want)
		}
		return result
	}
	reach := cutReach(r, head, tail)
	front, _, _ := headPart(r, s, head, head+1+reach)
	back, _, _ := tailPart(r, s, tail, len(s)-tail-reach)
	wantHead, wantTail := len(whole), len(whole)
	if head+tail < len(whole) {
		wantHead = runeStartAtOrBefore(whole, head)
		wantTail = len(whole) - runeStartAtOrAfter(whole, len(whole)-tail)
	}
	switch {
	case got != front+marker+back:
		result.err = fmt.Errorf("the output %q is not its head, the marker and its tail", got)
	case !strings.HasPrefix(whole, front) || len(front) > wantHead:
		result.err = fmt.Errorf("the head %q does not start the whole cut's head %q", front, whole[:wantHead])
	case !strings.HasSuffix(whole, back) || len(back) > wantTail:
		result.err = fmt.Errorf("the tail %q does not end the whole cut's tail %q", back, whole[len(whole)-wantTail:])
	}
	return result
}

// Random texts built from url pieces, registered values, split bytes and runs, short and long:
// CutMiddleRedacted is the whole cut, or a shorter form of it, for each. Most are the whole cut.
func TestCutMiddleRedacted_OnRandomTextsIsTheWholeCutOrShorter(t *testing.T) {
	registerCutValues(t)
	r := configuredSecrets.Load()
	pieces := []string{
		"https://", "http://", "wss:", ":\\/\\/", "//", "/", "\\/", "?", "#", "&", "=", `="`, `"`, `=\"`, `\"`, `\\`, `\`, `\n`, `\x7f`, `\u200b`, "'",
		"node.example.com", "a.b", ".", ":", ":443", "8080", "localhost", "local", "host", "v2", "apikey=",
		" ", "\n", ",", "{", "}", "[", "]", "[redacted]", "/[redacted]", ";", ")", "+", "-", "_", "%2F",
		"QUJDREVGR0hJSktM+/=", "deadbeef0123", "abcdefghijklmnop", "é", "€",
		"CapValueK7mQ2xR9vT4wY8zB3nH6jL5pD", "Bearer t0kQ8rW2eY6uI4oP9aS", "pass,w0rd{7}Zx9Cv8Bn",
		"CapValueK7mQ", "t0kQ8rW2eY6",
	}
	rng := rand.New(rand.NewSource(1))
	exact, total := 0, 0
	for iter := 0; iter < 4000/sweepStep(); iter++ {
		var b strings.Builder
		size := 260 + rng.Intn(3000)
		for b.Len() < size {
			b.WriteString(pieces[rng.Intn(len(pieces))])
			if rng.Intn(4) == 0 {
				b.WriteString(strings.Repeat("x", rng.Intn(120)))
			}
		}
		s := b.String()
		for _, cut := range testCuts {
			isExact, err := checkCut(r, s, cut.head, cut.tail, cut.marker)
			require.NoError(t, err, "text %d, %s: %q", iter, cut.name, s)
			total++
			if isExact {
				exact++
			}
		}
	}
	require.Greater(t, exact, total/2, "most random texts, dense as they are in url pieces, are cut whole-exactly")
}

// Replies of 4 KB, 64 KB and 1 MB, and texts built to keep a part from finding a place to stop: the
// cut redacts no more of them than its windows and its reach past each, whatever their size, and
// shows nothing the whole cut withholds. The reply shapes are cut whole-exactly at the head.
func TestCutMiddleRedacted_RedactsOnlyTheWindows(t *testing.T) {
	registerCutValues(t)
	r := configuredSecrets.Load()
	bound := 150 + 100 + 2*cutReach(r, 150, 100) + 1
	for _, reply := range cutTestReplies() {
		for _, size := range []int{4 << 10, 64 << 10, 1 << 20} {
			s := reply.build(size)
			out, redacted, _ := cutMiddleRedacted(r, s, 150, 100, "...Truncated...")
			require.LessOrEqual(t, redacted, bound, "%s, %d bytes: redacted %d bytes", reply.name, size, redacted)
			if raceEnabled && size > 64<<10 {
				continue
			}
			_, err := checkCut(r, s, 150, 100, "...Truncated...")
			require.NoError(t, err, "%s, %d bytes", reply.name, size)
			whole := RedactSecrets(s)
			require.True(t, strings.HasPrefix(out, whole[:runeStartAtOrBefore(whole, 150)]), "%s, %d bytes: the head is the whole cut's", reply.name, size)
		}
	}
	for _, crafted := range cutCraftedTexts() {
		for _, size := range []int{64 << 10, 1 << 20, 4 << 20} {
			s := crafted.build(size)
			_, redacted, _ := cutMiddleRedacted(r, s, 150, 100, "...Truncated...")
			require.LessOrEqual(t, redacted, bound, "%s, %d bytes: redacted %d bytes", crafted.name, size, redacted)
			if raceEnabled && size > 64<<10 {
				continue
			}
			_, err := checkCut(r, s, 150, 100, "...Truncated...")
			require.NoError(t, err, "%s, %d bytes", crafted.name, size)
		}
	}
}

// cutCraftedTexts are texts where no split point sits near a window: one url spanning the head, a run
// of anchors and run-cut bytes, a key at the end of a url longer than the reach, and a run with no
// split byte at all. Redacting such a text whole costs its length.
func cutCraftedTexts() []cutTestReply {
	return []cutTestReply{
		{"one url spanning the head", func(size int) string {
			return `{"jsonrpc":"2.0","id":1,"method":"eth_call","params":["https://a.example.com/` + strings.Repeat("a", size) + `"]}`
		}},
		{"an anchored run", func(size int) string {
			return `{"jsonrpc":"2.0","id":1,"method":"eth_call","params":["` + strings.Repeat("a.b:1/", size/6) + `"]}`
		}},
		{"a key at the end of a long url", func(size int) string {
			return strings.Repeat("prefix ", 40) + "https://node.example.com/" + strings.Repeat("a", size) + "?apikey=Qk9xMz3Lp7Rt2Vw5"
		}},
		{"one run", func(size int) string { return strings.Repeat("abcdefghij", size/10) }},
	}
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
// each pattern, over random texts dense in url pieces and split bytes, holds none. Nor does a url
// match hold a bracket outside a "[redacted]" mark: a url ends at "[" and "]", and so does a value
// in quotes, raw or escaped.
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
		"https://", ":\\/\\/", "\\/", "/", "?", "#", "=", `="`, `"`, `=\"`, `\"`, `\\`, `\`, `\t`, `\n`, `\a`, `\x7f`, `\xff`, `\u200b`, `\U000e0001`, "node.example.com", "a.b", ":443", "localhost",
		" ", "\t", "\n", "\f", "\r", ",", "{", "}", "[", "]", "[redacted]", "/[redacted]", "v2", "x", "é",
	}
	patterns := []*regexp.Regexp{urlInText, rawURLInText, escapedURLInText, schemeLessURLInText, rawSchemeLessURLInText, repeatedURLMark}
	// Each split byte and bracket inside a value in quotes, raw or escaped, and after a backslash:
	// no escape %q writes is one.
	var fixed []string
	for _, stop := range []string{" ", "\t", "\n", "\f", "\r", ",", "{", "}", "[", "]"} {
		for _, value := range []string{`="a` + stop + `b"`, `=\"a` + stop + `b\"`, `=\"a\` + stop + `b\"`, `=\"\` + stop + `\"`} {
			fixed = append(fixed,
				`https://node.example.com/p?q`+value+`&k=v`,
				`node.example.com/p?q`+value+`&k=v`,
				`node.example.com:443?q`+value+`&k=v`,
				`https://node.example.com/p\`+stop+`?q`+value)
		}
	}
	rng := rand.New(rand.NewSource(2))
	for iter := 0; iter < len(fixed)+20000; iter++ {
		var s string
		if iter < len(fixed) {
			s = fixed[iter]
		} else {
			var b strings.Builder
			for j := 0; j < 12; j++ {
				b.WriteString(pieces[rng.Intn(len(pieces))])
			}
			s = b.String()
		}
		for _, pattern := range patterns {
			for _, m := range pattern.FindAllString(s, -1) {
				require.False(t, strings.ContainsAny(m, " \t\n\f\r,{}"), "%v matched %q in %q", pattern, m, s)
				if pattern != repeatedURLMark {
					require.False(t, strings.ContainsAny(strings.ReplaceAll(m, RedactedMark, ""), "[]"), "%v matched %q in %q", pattern, m, s)
				}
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

// A long text with a secret of every shape at offsets in and around both windows and their reach:
// the cut is the whole cut, or a shorter form of it, and where redacting the whole text withholds
// the secret, no fragment of it survives the cut, or the log layer's pass over it. In compact JSON and
// prose, split points sit near every window, so those cuts are the whole cut.
func TestCutMiddleRedacted_LongTextsAreNeverLessRedactedThanTheWholeCut(t *testing.T) {
	registerCutValues(t)
	r := configuredSecrets.Load()
	for _, cut := range testCuts {
		reach := cutReach(r, cut.head, cut.tail)
		size := cut.head + cut.tail + 2*reach + 400
		for _, filler := range cutFillers {
			text := strings.Repeat(filler.text, size/len(filler.text)+1)[:size]
			// Every offset near a window's edge or its reach's, and every fifth elsewhere in them.
			edges := []int{cut.head, cut.head + 1 + reach, len(text) - cut.tail, len(text) - cut.tail - reach}
			var offsets []int
			near := func(i int) bool {
				for _, e := range edges {
					if i >= e-48 && i <= e+8 {
						return true
					}
				}
				return false
			}
			for i := 0; i <= len(text); i++ {
				inHead, inTail := i <= cut.head+1+reach+8, i >= len(text)-cut.tail-reach-48
				if (inHead || inTail) && (near(i) || i%5 == 0) && i%sweepStep() == 0 {
					offsets = append(offsets, i)
				}
			}
			for _, shape := range cutShapes {
				exact := 0
				for _, i := range offsets {
					s := text[:i] + shape.token + text[i:]
					checked := checkedCut(r, s, cut.head, cut.tail, cut.marker)
					require.NoError(t, checked.err, "%s, %s, %s, offset %d", cut.name, filler.name, shape.name, i)
					if checked.exact {
						exact++
					}
					if fragment(checked.whole, shape.secret) == "" {
						require.Empty(t, fragment(RedactSecrets(checked.got), shape.secret), "%s, %s, %s, offset %d: %q", cut.name, filler.name, shape.name, i, checked.got)
					}
				}
				if filler.name == "compact JSON" || filler.name == "prose" {
					require.Equal(t, len(offsets), exact, "%s, %s, %s: every cut is the whole cut", cut.name, filler.name, shape.name)
				}
			}
		}
	}
}

// The cut's cost is flat in the size of the text: how much of it gets redacted is bounded by the
// windows and the reach, for a reply, a request body and a text built so that redacting it whole
// costs its length.
func TestCutMiddleRedacted_CostIsFlatInTheTextsSize(t *testing.T) {
	registerCutValues(t)
	r := configuredSecrets.Load()
	texts := append(cutTestReplies(), cutCraftedTexts()...)
	texts = append(texts, cutTestReply{"a raw transaction", func(size int) string {
		return `{"jsonrpc":"2.0","id":1,"method":"eth_sendRawTransaction","params":["0x` + strings.Repeat("f86c0985", size/8) + `"]}`
	}})
	for _, cut := range testCuts {
		bound := cut.head + cut.tail + 2*cutReach(r, cut.head, cut.tail) + 1
		for _, text := range texts {
			for _, size := range []int{4 << 10, 1 << 20, 4 << 20} {
				_, redacted, _ := cutMiddleRedacted(r, text.build(size), cut.head, cut.tail, cut.marker)
				require.LessOrEqual(t, redacted, bound, "%s, %s, %d bytes", cut.name, text.name, size)
			}
		}
	}
}

// BenchmarkCutMiddleRedacted times the request body's cut at 64 KB, 1 MB and 4 MB for a text built
// so that redacting it whole costs its length, and for a raw transaction. Each size costs the same.
func BenchmarkCutMiddleRedacted(b *testing.B) {
	saved := configuredSecrets.Load()
	b.Cleanup(func() { configuredSecrets.Store(saved) })
	configuredSecrets.Store(nil)
	RegisterSecrets(cutRegistered...)
	texts := append(cutCraftedTexts(), cutTestReply{"a raw transaction", func(size int) string {
		return `{"jsonrpc":"2.0","id":1,"method":"eth_sendRawTransaction","params":["0x` + strings.Repeat("f86c0985", size/8) + `"]}`
	}})
	for _, text := range texts {
		for _, size := range []int{64 << 10, 1 << 20, 4 << 20} {
			s := text.build(size)
			b.Run(fmt.Sprintf("%s/%dKB", text.name, size>>10), func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					_ = RedactSecrets(FormatLongStringRedacted(s, 200))
				}
			})
		}
	}
}

// CutHeadRedacted keeps the start of the redacted text and no fragment of a secret: a registered
// value at every offset across the cut, in a text longer than its reach, and a key in a url that
// spans the cut. A text no longer than the cut comes back as is.
func TestCutHeadRedacted_KeepsAStartOfTheRedactionAndNoFragment(t *testing.T) {
	registerCutValues(t)
	const limit = 1024
	require.Equal(t, "short", CutHeadRedacted("short", limit, "..."))
	filler := strings.Repeat("the node answered with an error, then ", 100)
	for _, shape := range cutShapes {
		for i := limit - 60; i <= limit+10; i++ {
			s := filler[:i] + shape.token + filler[i:]
			got := CutHeadRedacted(s, limit, "...")
			require.True(t, strings.HasSuffix(got, "..."), "offset %d", i)
			head := strings.TrimSuffix(got, "...")
			require.True(t, strings.HasPrefix(RedactSecrets(s), head), "%s, offset %d: %q starts the redaction", shape.name, i, head)
			require.LessOrEqual(t, len(head), limit)
			if fragment(RedactSecrets(s), shape.secret) == "" {
				require.Empty(t, fragment(RedactSecrets(got), shape.secret), "%s, offset %d: %q", shape.name, i, got)
			}
		}
	}
	// A url spanning the cut, longer than the reach: the url is left out.
	s := strings.Repeat("x", 1000) + " https://node.example.com/" + strings.Repeat("a", 8192) + "?apikey=Qk9xMz3Lp7Rt2Vw5"
	got := CutHeadRedacted(s, limit, "...")
	require.NotContains(t, got, "aaaa")
	require.True(t, strings.HasPrefix(RedactSecrets(s), strings.TrimSuffix(got, "...")))
}

// The split points rest on what the url patterns match, read off by hand in cutClass and anchorAt.
// Every match of every url pattern, over random texts drawn from the patterns' alphabets, holds an
// anchor; holds its first anchor before any run-cut byte; and keeps the bytes before that anchor at
// the start of its redaction. Editing a pattern without the classes fails here.
func TestURLPatternsAgreeWithTheCutsByteClasses(t *testing.T) {
	pieces := []string{
		"https", "wss", "grpc", "a", "Z", "0", "9", "+", "-", ".", ":", "://", ":\\/\\/", "\\/", "/", "?", "#", "=",
		`="`, `"`, `=\"`, `\"`, `\\`, `\n`, `\t`, `\xff`, `\u200b`, `\u0026`, `\U000e0001`, "'", "&", ";", "@", "user:pass@", "node.example.com", "a.b", "x-y.z1", ":443", ":8080", "localhost",
		"localhos", "l", "v2", "apikey=", "%2F", "~", "!", "*", "$", "_", "é", "€", "[redacted]", "/[redacted]",
	}
	type pattern struct {
		re     *regexp.Regexp
		redact func(string) string
	}
	patterns := map[string]pattern{
		"urlInText":              {urlInText, RedactURL},
		"rawURLInText":           {rawURLInText, RedactURL},
		"escapedURLInText":       {escapedURLInText, redactEscapedURL},
		"schemeLessURLInText":    {schemeLessURLInText, RedactURL},
		"rawSchemeLessURLInText": {rawSchemeLessURLInText, RedactURL},
	}
	rng := rand.New(rand.NewSource(3))
	matches := 0
	for iter := 0; iter < 30000; iter++ {
		var b strings.Builder
		for j := 0; j < 10; j++ {
			b.WriteString(pieces[rng.Intn(len(pieces))])
		}
		s := b.String()
		for name, p := range patterns {
			for _, m := range p.re.FindAllStringIndex(s, -1) {
				matches++
				first := -1
				for k := m[0]; k < m[1] && first < 0; k++ {
					if anchorAt(s, k) {
						first = k
					}
				}
				require.GreaterOrEqual(t, first, 0, "%s matched %q in %q with no anchor", name, s[m[0]:m[1]], s)
				for k := m[0]; k < first; k++ {
					require.Zero(t, cutClass[s[k]]&cutRunCut, "%s matched %q in %q: a run-cut byte before its anchor", name, s[m[0]:m[1]], s)
				}
				require.True(t, strings.HasPrefix(p.redact(s[m[0]:m[1]]), s[m[0]:first]), "%s matched %q in %q: its redaction drops a byte before its anchor", name, s[m[0]:m[1]], s)
			}
		}
	}
	require.Greater(t, matches, 4000, "the texts match the patterns often enough to test them")
}

// A byte that is not UTF-8 at a window's edge: CutMiddle's cut backs off to where a rune starts, so
// the whole cut's head can be a few bytes short of head, and a shorter head keeps no more than it.
func TestCutMiddleRedacted_AShorterPartKeepsNoMoreThanTheWholeCut(t *testing.T) {
	r := newSecretRedactor(map[string]struct{}{"sl/ash:8080x": {}, "1234efgh5678": {}, "%2Fenc12345": {}})
	for _, s := range []string{
		"\r\xa9%2Fenc12345:1234efgh56788sl%2Fash%3A8=",
		"\r\xa9%2Fenc12345:1234efgh56788sl%2Fash%3A8=" + strings.Repeat("\xa9", 40),
	} {
		for _, hl := range [][2]int{{1, 1}, {2, 3}, {3, 1}} {
			_, err := checkCut(r, s, hl[0], hl[1], "...")
			require.NoError(t, err, "%q, head %d, tail %d", s, hl[0], hl[1])
		}
	}
}
