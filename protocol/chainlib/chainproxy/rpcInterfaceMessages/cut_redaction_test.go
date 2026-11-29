package rpcInterfaceMessages

import (
	"bytes"
	"net/http"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/utils"
)

// cutKeyFragment returns an 8-byte part of key that out holds, or "".
func cutKeyFragment(out, key string) string {
	for j := 0; j+8 <= len(key); j++ {
		if strings.Contains(out, key[j:j+8]) {
			return key[j : j+8]
		}
	}
	return ""
}

// A REST error body with no message field stands as the error's text, cut to its first 1 KB. A
// registered value before, across or after the cut leaves no part of itself in the text, redacted
// or not, and what is kept is the start of the redacted body.
func TestExtractErrorMessage_TheCutBodyHoldsNoPartOfASecret(t *testing.T) {
	const key = "RestCutKey0123456789abcdef"
	utils.RegisterSecrets(key)
	for offset := 1024 - len(key) - 4; offset <= 1024+4; offset++ {
		body := strings.Repeat("x", offset) + key + strings.Repeat("y", 300)
		text := extractErrorMessage([]byte(body), http.StatusInternalServerError)
		require.Empty(t, cutKeyFragment(text, key), "offset %d: %q", offset, text)
		require.Empty(t, cutKeyFragment(utils.RedactSecrets(text), key), "offset %d", offset)
		require.True(t, strings.HasPrefix(utils.RedactSecrets(body), strings.TrimSuffix(text, "...")), "offset %d", offset)
	}
	short := `{"detail":"node down"}`
	require.Equal(t, short, extractErrorMessage([]byte(short), http.StatusInternalServerError), "a body under 1 KB stands whole")
}

// A malformed reply goes into a warning, cut to its first 2 KB. A registered value before, across or
// after the cut leaves no part of itself in the warning the log layer writes.
func TestMalformedReplyWarning_TheCutBodyHoldsNoPartOfASecret(t *testing.T) {
	const key = "WarnCutKey0123456789abcdef"
	utils.RegisterSecrets(key)
	var buf bytes.Buffer
	restore := utils.SetStdLogger(zerolog.New(&buf).Level(zerolog.WarnLevel))
	t.Cleanup(restore)
	for offset := maxLoggedBodyBytes - len(key) - 4; offset <= maxLoggedBodyBytes+4; offset++ {
		buf.Reset()
		body := "<html><body>" + strings.Repeat("x", offset-len("<html><body>")) + key + strings.Repeat("y", 300) + "</body></html>"
		hasError, _, _ := checkJsonrpcEnvelope([]byte(body), "JSON-RPC")
		require.True(t, hasError)
		require.Contains(t, buf.String(), "malformed JSON-RPC response", "offset %d", offset)
		require.Empty(t, cutKeyFragment(buf.String(), key), "offset %d: %s", offset, buf.String())
	}
}
