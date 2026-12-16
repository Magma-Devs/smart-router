package chainlib

import (
	"errors"
	"net/http"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// MAG-6466: the reply that forwards an upstream's failed answer over HTTP sends the body in the
// coding the client-facing verdict names, on every listener that forwards one: the node's bytes in
// the node's coding when nothing was masked, the decoded body in none when something was. A
// WebSocket frame has no header to name a coding, so it carries the decoded body either way.
func TestFailedRelayReply_ForwardsTheUpstreamsBodyInItsCoding(t *testing.T) {
	decoded := []byte(`{"jsonrpc":"2.0","id":7,"error":{"code":-32000,"message":"node is syncing"}}`)
	wire := fasthttp.AppendBrotliBytes(nil, decoded)
	failed := errors.New("all providers failed")
	resultOf := func(cf common.ClientFacingError) *common.RelayResult {
		cf.UpstreamStatus, cf.UpstreamContentType = http.StatusServiceUnavailable, common.JSONContentType
		return &common.RelayResult{StatusCode: http.StatusServiceUnavailable, ClientFacing: &cf}
	}
	for _, tc := range []struct {
		name     string
		result   *common.RelayResult
		wantBody []byte
		wantCode string
	}{
		{"nothing masked", resultOf(common.ClientFacingError{UpstreamBody: decoded, UpstreamContentEncoding: "br", UpstreamEncodedBody: wire}), wire, "br"},
		{"a secret masked", resultOf(common.ClientFacingError{UpstreamBody: decoded}), decoded, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			graphQL, ok := buildFailedRelayReply(tc.result, "1", noAnswerGraphQL)
			require.True(t, ok)
			for listener, reply := range map[string]failedRelayReply{
				"REST":     restFailedRelayReplyOf(tc.result, failed, "1"),
				"JSON-RPC": jsonRPCFailedRelayReplyOf(tc.result, failed, "1", []byte(wsFailedRelayRequest), false, false, nil),
				"GraphQL":  graphQL,
			} {
				require.Equal(t, http.StatusServiceUnavailable, reply.status, listener)
				require.True(t, reply.fromUpstream, listener)
				require.Equal(t, tc.wantBody, reply.body, listener)
				require.Equal(t, tc.wantCode, reply.contentEncoding, listener)
				require.Equal(t, common.JSONContentType, reply.contentType, listener)
			}
			frame := jsonRPCFailedRelayReplyOf(tc.result, failed, "1", []byte(wsFailedRelayRequest), false, true, nil)
			require.Equal(t, decoded, frame.body, "a frame carries the body decoded")
			require.Empty(t, frame.contentEncoding)
		})
	}
}
