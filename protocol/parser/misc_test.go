package parser

import (
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/utils"
)

// CapStringLen keeps a string of up to 250 bytes whole and cuts a longer one to its first 150 and
// last 100 bytes around "...Truncated...". Its cuts land on rune boundaries, as FormatLongString's
// do: a rune the cut would split is left out, so a logged reply stays valid UTF-8.
func TestCapStringLen(t *testing.T) {
	const marker = "...Truncated..."
	a, b, c := strings.Repeat("a", 150), strings.Repeat("b", 50), strings.Repeat("c", 100)
	for _, tc := range []struct {
		name, in, want string
	}{
		{"short", "abc", "abc"},
		{"250 bytes", a + strings.Repeat("b", 100), a + strings.Repeat("b", 100)},
		{"251 bytes", a + "x" + c, a + marker + c},
		{"ascii", a + b + c, a + marker + c},
		{"3-byte rune across the head cut", a[:149] + "€" + b + c, a[:149] + marker + c},
		{"3-byte rune across the tail cut", a + b + "€" + c[:98], a + marker + c[:98]},
		{"4-byte rune across the head cut", a[:148] + "𝄞" + b + c, a[:148] + marker + c},
		{"4-byte rune across the tail cut", a + b + "𝄞" + c[:97], a + marker + c[:97]},
	} {
		got := CapStringLen(tc.in)
		require.Equal(t, tc.want, got, tc.name)
		require.True(t, utf8.ValidString(got), tc.name)
	}

	// Every length, against runes of every width at every offset.
	runes := strings.Repeat("aé€𝄞", 80)
	for n := 1; n <= len(runes); n++ {
		in := runes[:n]
		if !utf8.ValidString(in) {
			continue
		}
		got := CapStringLen(in)
		require.True(t, utf8.ValidString(got), "length %d: %q", n, got)
	}
}

// A string the cap cuts is redacted before the cut. The log layer replaces a registered value
// whole, so a value the cut had split no longer matched it, and the part the cut kept was written. A
// registered value that straddles either cut, or sits whole in the part the cut drops, leaves no
// fragment behind.
func TestCapStringLen_RedactsBeforeItCuts(t *testing.T) {
	const registered = "CapValueK7mQ2xR9vT4wY8zB3nH6jL5pD" // 33 bytes
	utils.RegisterSecrets(registered)
	for _, tc := range []struct {
		name, in string
		// marked: the mark lands in a part the cut keeps. A value the cut drops whole leaves none.
		marked bool
	}{
		{"across the head cut", strings.Repeat("a", 140) + registered + strings.Repeat("b", 120), true},
		{"across the tail cut", strings.Repeat("a", 160) + registered + strings.Repeat("b", 90), true},
		{"in the part the cut drops", strings.Repeat("a", 155) + registered + strings.Repeat("b", 150), false},
		{"first, before a long tail", registered + strings.Repeat("b", 250), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Greater(t, len(tc.in), 250, "a string the cap cuts")
			got := CapStringLen(tc.in)
			require.Equal(t, tc.marked, strings.Contains(got, utils.RedactedMark), got)
			for i := 0; i+8 <= len(registered); i++ {
				require.NotContains(t, got, registered[i:i+8], "a fragment of the value survived the cut: %q", got)
			}
		})
	}
}

// CapStringLen is the whole field redacted, then cut, with a secret at every offset of a 400-byte
// field: a registered value, and a key in a url that is not registered, in prose and in compact
// JSON. No fragment of the secret survives the cap, or the log layer's pass over what it returns.
func TestCapStringLen_IsRedactThenCutAtEveryOffset(t *testing.T) {
	const registered = "CapValueK7mQ2xR9vT4wY8zB3nH6jL5pD"
	utils.RegisterSecrets(registered)
	for _, tc := range []struct{ name, token, secret, filler string }{
		{"a registered value in prose", registered, registered, strings.Repeat("the node said no, ", 23)},
		{"a key in a url in prose", "https://node.example.com/v2/Zp7wNa4Ks8Dj1Fh6", "Zp7wNa4Ks8Dj1Fh6", strings.Repeat("the node said no, ", 23)},
		{"a registered value in JSON", registered, registered, strings.Repeat(`{"a":1,"b":"xyz"},`, 23)},
		{"a key in a url in JSON", `"https://node.example.com/p?apikey=Qk9xMz3Lp7Rt2Vw5"`, "Qk9xMz3Lp7Rt2Vw5", strings.Repeat(`{"a":1,"b":"xyz"},`, 23)},
	} {
		for i := 0; i <= len(tc.filler); i++ {
			in := tc.filler[:i] + tc.token + tc.filler[i:]
			got := CapStringLen(in)
			require.Equal(t, utils.CutMiddle(utils.RedactSecrets(in), 150, 100, "...Truncated..."), got, "%s, offset %d", tc.name, i)
			logged := utils.RedactSecrets(got)
			for j := 0; j+8 <= len(tc.secret); j++ {
				require.NotContains(t, logged, tc.secret[j:j+8], "%s, offset %d: a fragment of the secret survived", tc.name, i)
			}
		}
	}
}

// The cost of capping a reply on the cache engine's path: a FormatDebug at info, so the line is
// dropped, with 20 registered values. "cut only" is the cap without redaction, "redact whole" is
// RedactSecrets over the reply before the cut, and "CapStringLen" redacts only what the cut keeps.
func BenchmarkCapStringLen(b *testing.B) {
	values := make([]string, 20)
	for i := range values {
		values[i] = fmt.Sprintf("BenchValue%02dK7mQ2xR9vT4wY8zB", i)
	}
	utils.RegisterSecrets(values...)
	utils.SetGlobalLoggingLevel("info")
	b.Cleanup(func() { utils.SetGlobalLoggingLevel("debug") })

	cosmosTx := `{"body":{"messages":[{"@type":"/cosmos.bank.v1beta1.MsgSend","from_address":"cosmos1qypqxpq9qcrsszg2pvxq6rs0zqg3yyc5lzv7xu","to_address":"cosmos1qy352eufqy352eufqy352eufqy352eufz8xu4p","amount":[{"denom":"uatom","amount":"1000"}]}],"memo":"","timeout_height":"0"},"auth_info":{"signer_infos":[{"public_key":{"@type":"/cosmos.crypto.secp256k1.PubKey","key":"A2ZyNJxbuzNFXc0Cz+VNpqmhyL8z6UJzQoW6bHcPuw3k"},"mode_info":{"single":{"mode":"SIGN_MODE_DIRECT"}},"sequence":"42"}],"fee":{"amount":[{"denom":"uatom","amount":"5000"}],"gas_limit":"200000"}},"signatures":["bW9ja3NpZ25hdHVyZS1iYXNlNjQvK2VuY29kZWQvc2lnbmF0dXJlLXZhbHVlLWhlcmU9PQ=="]},`
	evmLog := `{"address":"0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48","topics":["0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef","0x000000000000000000000000f39fd6e51aad88f6f4ce6ab8827279cfffb92266"],"data":"0x00000000000000000000000000000000000000000000000000000000000f4240","blockNumber":"0x1312d00","transactionHash":"0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060","logIndex":"0x0","removed":false},`
	replies := []struct{ name, prefix, unit, suffix string }{
		{"Cosmos-like", `{"jsonrpc":"2.0","id":1,"result":{"txs":[`, cosmosTx, `{}]}}`},
		{"EVM-like", `{"jsonrpc":"2.0","id":1,"result":[`, evmLog, `{}]}`},
		{"Solana-like base64", `{"jsonrpc":"2.0","result":{"context":{"slot":341197053},"value":{"data":["`, "f0VMRgIBAQAAAAAAAAAAAAMA9wABAAAA6AEAAAAAAABAAAAAAAAAA+/AAAAAAAA=", `","base64"],"executable":true,"lamports":1141440,"space":36}},"id":1}`},
		{"one hex string", `{"jsonrpc":"2.0","id":1,"result":"0x`, "6080604052348015600f57600080fd5b50", `"}`},
	}
	caps := []struct {
		name string
		cap  func(string) string
	}{
		{"cut only", func(s string) string { return utils.CutMiddle(s, 150, 100, "...Truncated...") }},
		{"redact whole", func(s string) string {
			return utils.CutMiddle(utils.RedactSecrets(s), 150, 100, "...Truncated...")
		}},
		{"CapStringLen", CapStringLen},
	}
	for _, reply := range replies {
		for _, size := range []int{4 << 10, 64 << 10, 1 << 20} {
			data := []byte(reply.prefix + strings.Repeat(reply.unit, max(1, (size-len(reply.prefix)-len(reply.suffix))/len(reply.unit))) + reply.suffix)
			for _, c := range caps {
				b.Run(fmt.Sprintf("%s/%dKB/%s", reply.name, size>>10, c.name), func(b *testing.B) {
					for i := 0; i < b.N; i++ {
						utils.FormatDebug("returning response", utils.Attribute{Key: "response_data", Value: c.cap(string(data))})
					}
				})
			}
		}
	}
}

// A field only a debug line writes is built only when debug is on: with debug off the line is
// dropped, so the field comes back empty and the reply is neither copied nor capped.
func TestCapForDebugLine_BuildsTheFieldOnlyWithDebugOn(t *testing.T) {
	long := []byte(strings.Repeat("a", 300) + "https://node.example.com/v2/DebugLineKey0123456789")
	utils.SetGlobalLoggingLevel("info")
	t.Cleanup(func() { utils.SetGlobalLoggingLevel("debug") })
	require.Empty(t, CapForDebugLine(long))
	utils.SetGlobalLoggingLevel("debug")
	require.Equal(t, CapStringLen(string(long)), CapForDebugLine(long))
}
