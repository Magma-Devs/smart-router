package rpcInterfaceMessages

import (
	"encoding/base64"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A REST write's own encoded values leave a log line's text, as GraphQL's signed bytes do (MAG-5256):
// the Cosmos tx_bytes or txBytes, a Sidecar tx, a Stellar form tx, a Tron hex, at any depth, and a
// JSON-escaped echo of them. A word, a short value and a read's text stay.
func TestRestMessage_RedactSignedBytes(t *testing.T) {
	const (
		cosmos  = "CpIBCo8BChwvY29zbW9zLmJhbmsudjFiZXRhMS5Nc2dTZW5kEm8K"
		sidecar = "0x45028400d43593c715fdd31c61141abd04a99fd6822c8558"
		stellar = "AAAAAgAAAAB+Ecs01jX14asC/Ny4i1BzFqC/aIuGqTlhTbS1"
	)
	for _, c := range []struct {
		name, body, text, gone string
	}{
		{"cosmos tx_bytes", `{"tx_bytes":"` + cosmos + `","mode":"BROADCAST_MODE_SYNC"}`, `{"code":3,"message":"invalid tx ` + cosmos + `"}`, cosmos},
		{"cosmos txBytes", `{"txBytes":"` + cosmos + `"}`, `refused ` + cosmos, cosmos},
		{"sidecar tx", `{"tx":"` + sidecar + `"}`, `{"cause":"1010: Invalid Transaction","transaction":"` + sidecar + `"}`, sidecar},
		{"stellar form tx", "tx=" + strings.ReplaceAll(stellar, "+", "%2B"), `{"extras":{"envelope_xdr":"` + stellar + `"}}`, stellar},
		{"a JSON-escaped echo", `{"tx":"` + stellar + `"}`, `{"echo":"` + strings.ReplaceAll(stellar, "/", `\/`) + `"}`, strings.ReplaceAll(stellar, "/", `\/`)},
		{"a nested value", `{"raw":{"signature":["` + sidecar + `"]}}`, `bad signature ` + sidecar, sidecar},
		// The request's own text when it is a form: the envelope as it was sent, form-encoded.
		{"a form-encoded request", "tx=" + url.QueryEscape(stellar), "tx=" + url.QueryEscape(stellar), url.QueryEscape(stellar)},
	} {
		t.Run(c.name, func(t *testing.T) {
			write := &RestMessage{Msg: []byte(c.body), IsWrite: true}
			require.True(t, write.CarriesSignedBytes())
			redacted := write.RedactSignedBytes(c.text)
			require.NotContains(t, redacted, c.gone)
			require.Contains(t, redacted, "[REDACTED:")
		})
	}
	t.Run("a word and a short value stay", func(t *testing.T) {
		write := &RestMessage{Msg: []byte(`{"tx_bytes":"dHg=","mode":"BROADCAST_MODE_SYNC"}`), IsWrite: true}
		text := `{"message":"mode BROADCAST_MODE_SYNC: tx dHg= too short"}`
		require.Equal(t, text, write.RedactSignedBytes(text))
	})
	t.Run("a read's text is as it came", func(t *testing.T) {
		read := &RestMessage{Msg: []byte(`{"tx_bytes":"` + cosmos + `"}`)}
		require.False(t, read.CarriesSignedBytes())
		require.Equal(t, "echo "+cosmos, read.RedactSignedBytes("echo "+cosmos))
	})
}

// A REST request's text, read before it is parsed, loses every long run of base64 or hex, a
// form-encoded one included (MAG-5256): Stellar's tx=<envelope> writes + / and = as %2B %2F %3D, and
// no piece of 16 characters of the envelope is left between them. A JSON body loses its run as on
// GraphQL, and an id of 66 characters (0x and 64 hex digits) stays.
func TestRedactRESTSignedBytes(t *testing.T) {
	raw := make([]byte, 180)
	for i := range raw {
		raw[i] = byte(i*13 + 5)
	}
	envelope := base64.StdEncoding.EncodeToString(raw)
	require.True(t, strings.ContainsAny(envelope, "+/"), "setup: the envelope has a + or a /")
	requireNoPieceOf := func(t *testing.T, text, signed string) {
		t.Helper()
		for start := 0; start+16 <= len(signed); start++ {
			require.NotContains(t, text, signed[start:start+16], "a piece of the signed bytes is left: %s", text)
		}
	}
	for _, body := range []string{
		"tx=" + url.QueryEscape(envelope),
		// An encoder that writes its escapes in lower case.
		"tx=" + strings.NewReplacer("+", "%2b", "/", "%2f", "=", "%3d").Replace(envelope),
		"memo=hello&tx=" + url.QueryEscape(envelope) + "&mode=sync",
		`{"tx_bytes":"` + envelope + `"}`,
	} {
		redacted := RedactRESTSignedBytes(body)
		requireNoPieceOf(t, redacted, envelope)
		require.Contains(t, redacted, "[REDACTED:")
	}
	require.Contains(t, RedactRESTSignedBytes("memo=hello&tx="+url.QueryEscape(envelope)+"&mode=sync"), "memo=hello&", "a short value stays")
	id := "0x" + strings.Repeat("ab12", 16)
	require.Equal(t, `{"object":"`+id+`"}`, RedactRESTSignedBytes(`{"object":"`+id+`"}`))
}
