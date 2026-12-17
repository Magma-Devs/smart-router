package chainlib

import (
	"errors"
	"net/http"
	"testing"

	"github.com/gofiber/fiber/v2"
	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// MAG-6466: the reply that forwards an upstream's failed answer carries, on every listener that
// forwards one, the body as the router read it, decoded and masked, and the node's Retry-After as it
// came. An HTTP reply and a WebSocket frame carry the same body.
func TestFailedRelayReply_ForwardsTheUpstreamsBodyDecoded(t *testing.T) {
	masked := []byte(`{"jsonrpc":"2.0","id":7,"error":{"code":-32000,"message":"rejected by https://node.example/[redacted]"}}`)
	failed := errors.New("all providers failed")
	result := &common.RelayResult{StatusCode: http.StatusServiceUnavailable, ClientFacing: &common.ClientFacingError{
		UpstreamStatus: http.StatusServiceUnavailable, UpstreamContentType: common.JSONContentType, UpstreamRetryAfter: "7",
		UpstreamBody: masked,
	}}
	graphQL, ok := buildFailedRelayReply(result, "1", noAnswerGraphQL)
	require.True(t, ok)
	for listener, reply := range map[string]failedRelayReply{
		"REST":     restFailedRelayReplyOf(result, failed, "1"),
		"JSON-RPC": jsonRPCFailedRelayReplyOf(result, failed, "1", []byte(wsFailedRelayRequest), false, false, nil),
		"GraphQL":  graphQL,
	} {
		require.Equal(t, http.StatusServiceUnavailable, reply.status, listener)
		require.True(t, reply.fromUpstream, listener)
		require.Equal(t, masked, reply.body, listener)
		require.Equal(t, common.JSONContentType, reply.contentType, listener)
		require.Contains(t, reply.headers, retryAfter("7"), listener)
	}
	frame := jsonRPCFailedRelayReplyOf(result, failed, "1", []byte(wsFailedRelayRequest), false, true, nil)
	require.Equal(t, masked, frame.body, "a frame carries the same body")
}

// MAG-6466: the reply sends the body it holds, with no Content-Encoding, and the node's Retry-After
// as it came, with a 429 whose body was dropped too.
func TestSendFailedRelayReply_SendsTheBodyWithoutAContentEncoding(t *testing.T) {
	decoded := []byte(`{"jsonrpc":"2.0","id":7,"error":{"code":-32000,"message":"node is syncing"}}`)
	cf := common.ClientFacingError{
		UpstreamStatus: http.StatusServiceUnavailable, UpstreamContentType: common.JSONContentType, UpstreamRetryAfter: "120",
		UpstreamBody: decoded,
	}
	throttled := common.ClientFacingError{UpstreamStatus: http.StatusTooManyRequests, UpstreamRetryAfter: "Wed, 21 Oct 2026 07:28:00 GMT"}
	app := fiber.New()
	for _, tc := range []struct {
		name           string
		cf             common.ClientFacingError
		wantStatus     int
		wantBody       []byte
		wantRetryAfter string
	}{
		{"a body", cf, http.StatusServiceUnavailable, decoded, "120"},
		{"a 429 whose body was dropped", throttled, http.StatusTooManyRequests, nil, "Wed, 21 Oct 2026 07:28:00 GMT"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fiberCtx := app.AcquireCtx(&fasthttp.RequestCtx{})
			defer app.ReleaseCtx(fiberCtx)
			require.NoError(t, sendFailedRelayReply(fiberCtx, upstreamFailedRelayReply(&tc.cf), nil, nil))
			response := fiberCtx.Response()
			require.Equal(t, tc.wantStatus, response.StatusCode())
			require.Equal(t, string(tc.wantBody), string(response.Body()))
			require.Empty(t, response.Header.Peek(fiber.HeaderContentEncoding))
			require.Equal(t, tc.wantRetryAfter, string(response.Header.Peek(fiber.HeaderRetryAfter)))
		})
	}
}

// retryAfter is the reply header that forwards a node's Retry-After as it came.
func retryAfter(value string) pairingtypes.Metadata {
	return pairingtypes.Metadata{Name: fiber.HeaderRetryAfter, Value: value}
}
