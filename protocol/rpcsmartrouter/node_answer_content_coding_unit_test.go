package rpcsmartrouter

import (
	"errors"
	"net/http"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/stretchr/testify/require"
)

// The error a relay fails with on an answer its sender decoded names, for the log, the coding the
// answer came in: the reply no longer names it (MAG-6492). An answer still in its coding, one the
// router could not decode, names its own, and is read as one it cannot decode.
func TestHTTPStatusRelayError_NamesTheCodingTheAnswerCameIn(t *testing.T) {
	statusErrorOf := func(t *testing.T, err error) *routersession.HTTPStatusError {
		t.Helper()
		var httpErr *routersession.HTTPStatusError
		require.True(t, errors.As(err, &httpErr))
		return httpErr
	}
	decoded := statusErrorOf(t, httpStatusRelayErrorDecodedFrom(http.StatusServiceUnavailable,
		&pairingtypes.RelayReply{Data: []byte(`{"error":"node is syncing"}`)}, "gzip, br"))
	require.Equal(t, "gzip, br", decoded.ContentEncoding)
	require.False(t, decoded.BodyUndecodable)
	require.Equal(t, `{"error":"node is syncing"}`, string(decoded.Body))

	asItCame := statusErrorOf(t, httpStatusRelayErrorDecodedFrom(http.StatusServiceUnavailable, &pairingtypes.RelayReply{
		Data:     []byte("\x1f\x9d\x90\x7b\x00"),
		Metadata: []pairingtypes.Metadata{{Name: "Content-Encoding", Value: "compress"}},
	}, ""))
	require.Equal(t, "compress", asItCame.ContentEncoding)
	require.True(t, asItCame.BodyUndecodable)

	plain := statusErrorOf(t, httpStatusRelayError(http.StatusServiceUnavailable, &pairingtypes.RelayReply{Data: []byte(`{}`)}))
	require.Empty(t, plain.ContentEncoding)
}
