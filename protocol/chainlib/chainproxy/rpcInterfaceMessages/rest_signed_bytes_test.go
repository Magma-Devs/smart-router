package rpcInterfaceMessages

import (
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
