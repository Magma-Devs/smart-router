package chainlib

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"net/http"
	"testing"

	"github.com/gofiber/fiber/v2"
	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// MAG-6466: the reply that forwards an upstream's failed answer over HTTP carries, on every listener
// that forwards one, the decoded body and the node's own bytes beside it, and the node's Retry-After as
// it came. The node's bytes go in the node's coding while the body is the one they decoded to; a body
// in which a secret was masked goes decoded, in no coding. A WebSocket frame has no header to name a
// coding, so it carries the decoded body either way.
func TestFailedRelayReply_ForwardsTheUpstreamsBodyInItsCoding(t *testing.T) {
	decoded := []byte(`{"jsonrpc":"2.0","id":7,"error":{"code":-32000,"message":"node is syncing"}}`)
	masked := []byte(`{"jsonrpc":"2.0","id":7,"error":{"code":-32000,"message":"rejected by https://node.example/[redacted]"}}`)
	wire := fasthttp.AppendBrotliBytes(nil, decoded)
	encoding := common.UpstreamEncoding{ContentEncoding: "br", Body: wire, DecodedDigest: sha256.Sum256(decoded)}
	failed := errors.New("all providers failed")
	resultOf := func(cf common.ClientFacingError) *common.RelayResult {
		cf.UpstreamStatus, cf.UpstreamContentType, cf.UpstreamRetryAfter = http.StatusServiceUnavailable, common.JSONContentType, "7"
		return &common.RelayResult{StatusCode: http.StatusServiceUnavailable, ClientFacing: &cf}
	}
	for _, tc := range []struct {
		name     string
		result   *common.RelayResult
		body     []byte // the decoded body the reply holds
		wantSent []byte
		wantCode string
	}{
		{"as decoded", resultOf(common.ClientFacingError{UpstreamBody: decoded, UpstreamEncoding: encoding}), decoded, wire, "br"},
		{"a secret masked", resultOf(common.ClientFacingError{UpstreamBody: masked, UpstreamEncoding: encoding}), masked, masked, ""},
		{"in no coding", resultOf(common.ClientFacingError{UpstreamBody: decoded}), decoded, decoded, ""},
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
				require.Equal(t, tc.body, reply.body, listener)
				sent, coding := reply.encoding.Reply(reply.body)
				require.Equal(t, tc.wantSent, sent, listener)
				require.Equal(t, tc.wantCode, coding, listener)
				require.Equal(t, common.JSONContentType, reply.contentType, listener)
				require.Contains(t, reply.headers, retryAfter("7"), listener)
			}
			frame := jsonRPCFailedRelayReplyOf(tc.result, failed, "1", []byte(wsFailedRelayRequest), false, true, nil)
			require.Equal(t, tc.body, frame.body, "a frame carries the body decoded")
			require.Zero(t, frame.encoding)
		})
	}
}

// MAG-6466: whether the node's bytes go in the node's coding is decided as the reply is sent, on the
// body about to be sent. A body changed on the way there (a request id put back on it, say) goes
// decoded with no Content-Encoding, so a reply never names a coding its bytes are not in. The node's
// Retry-After goes with it either way, and with a 429 whose body was dropped.
func TestSendFailedRelayReply_DecidesTheCodingOnTheBodyItSends(t *testing.T) {
	decoded := []byte(`{"jsonrpc":"2.0","id":7,"error":{"code":-32000,"message":"node is syncing"}}`)
	wire := fasthttp.AppendBrotliBytes(nil, decoded)
	cf := common.ClientFacingError{
		UpstreamStatus: http.StatusServiceUnavailable, UpstreamContentType: common.JSONContentType, UpstreamRetryAfter: "120",
		UpstreamBody:     decoded,
		UpstreamEncoding: common.UpstreamEncoding{ContentEncoding: "br", Body: wire, DecodedDigest: sha256.Sum256(decoded)},
	}
	restoreID := func(body []byte) []byte {
		return bytes.Replace(body, []byte(`"id":7`), []byte(`"id":"caller-7"`), 1)
	}
	throttled := common.ClientFacingError{UpstreamStatus: http.StatusTooManyRequests, UpstreamRetryAfter: "Wed, 21 Oct 2026 07:28:00 GMT"}
	app := fiber.New()
	for _, tc := range []struct {
		name           string
		cf             common.ClientFacingError
		edit           func([]byte) []byte
		wantStatus     int
		wantBody       []byte
		wantCoding     string
		wantRetryAfter string
	}{
		{"as decoded", cf, nil, http.StatusServiceUnavailable, wire, "br", "120"},
		{"changed after the reply was built", cf, restoreID, http.StatusServiceUnavailable, restoreID(decoded), "", "120"},
		{"a 429 whose body was dropped", throttled, nil, http.StatusTooManyRequests, nil, "", "Wed, 21 Oct 2026 07:28:00 GMT"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fiberCtx := app.AcquireCtx(&fasthttp.RequestCtx{})
			defer app.ReleaseCtx(fiberCtx)
			reply := upstreamFailedRelayReply(&tc.cf)
			if tc.edit != nil {
				reply.body = tc.edit(reply.body)
			}
			require.NoError(t, sendFailedRelayReply(fiberCtx, reply, nil, nil))
			response := fiberCtx.Response()
			require.Equal(t, tc.wantStatus, response.StatusCode())
			require.Equal(t, string(tc.wantBody), string(response.Body()))
			require.Equal(t, tc.wantCoding, string(response.Header.Peek(fiber.HeaderContentEncoding)))
			require.Equal(t, tc.wantRetryAfter, string(response.Header.Peek(fiber.HeaderRetryAfter)))
		})
	}
}

// retryAfter is the reply header that forwards a node's Retry-After as it came.
func retryAfter(value string) pairingtypes.Metadata {
	return pairingtypes.Metadata{Name: fiber.HeaderRetryAfter, Value: value}
}
