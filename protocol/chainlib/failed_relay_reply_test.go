package chainlib

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/stretchr/testify/require"
)

func upstreamAnswered(status int, body, contentType string) *common.RelayResult {
	return &common.RelayResult{StatusCode: status, ClientFacing: &common.ClientFacingError{
		UpstreamStatus:      status,
		UpstreamBody:        []byte(body),
		UpstreamContentType: contentType,
		RouterErrorCode:     2006,
		RouterErrorName:     "NODE_SERVICE_UNAVAILABLE",
	}}
}

func noUpstreamAnswer(status int, cf common.ClientFacingError) *common.RelayResult {
	return &common.RelayResult{StatusCode: status, ClientFacing: &cf}
}

// An upstream's answer goes back byte for byte on every shape: no envelope, no added jsonrpc, no
// guid, and the id the node wrote (the router forwards the caller's request bytes, so it is the
// caller's) (MAG-4481).
func TestFailedRelayReply_UpstreamAnswerGoesBackAsIs(t *testing.T) {
	bodies := map[string]string{
		"JSON-RPC 2.0 error":           `{"jsonrpc":"2.0","id":7,"error":{"code":-32005,"message":"daily request limit reached","data":{"see":"plan"}}}`,
		"JSON-RPC 1.0 error":           `{"id":7,"result":null,"error":{"Code":-1,"Message":"down"}}`,
		"HTML page":                    `<html><body>502 Bad Gateway</body></html>`,
		"plain text":                   `Node temporarily unavailable`,
		"empty":                        ``,
		"batch array":                  `[{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"x"}}]`,
		"url with a key in it, as is":  `{"error":"see https://node.example.com/v1/KEY"}`,
		"large body, as is, untrimmed": strings.Repeat("x", 5000),
	}
	for name, body := range bodies {
		for _, shape := range []noAnswerShape{noAnswerJsonError, noAnswerGraphQL} {
			reply, ok := buildFailedRelayReply(upstreamAnswered(503, body, "text/html"), "g1", shape)
			require.True(t, ok, name)
			require.Equal(t, 503, reply.status, name)
			require.Equal(t, body, string(reply.body), name)
			require.Equal(t, "text/html", reply.contentType, name)
			require.True(t, reply.fromUpstream, name)
		}
	}
}

// A 429 is the node's answer like any other: it goes back as 429 (MAG-4481 B).
func TestFailedRelayReply_429GoesBackAs429(t *testing.T) {
	reply, ok := buildFailedRelayReply(upstreamAnswered(429, `{"error":"rate limited"}`, "application/json"), "g", noAnswerJsonError)
	require.True(t, ok)
	require.Equal(t, 429, reply.status)
	require.Equal(t, `{"error":"rate limited"}`, string(reply.body))
}

// Masked mode applies to the router's own text, never to the node's answer.
func TestFailedRelayReply_MaskedModeDoesNotTouchTheNodesAnswer(t *testing.T) {
	setMasked(t)
	reply, ok := buildFailedRelayReply(upstreamAnswered(503, `{"node":"down"}`, ""), "g", noAnswerJsonError)
	require.True(t, ok)
	require.Equal(t, 503, reply.status)
	require.Equal(t, `{"node":"down"}`, string(reply.body))
}

// No upstream answered: the router's 502 and one sentence, in the {"error": "..."} shape. The
// sentence names the kind of failure and nothing else: no url, no key, no address of the node or of
// the router (MAG-5200). JSON-RPC and Tendermint RPC answer with the router's own error object
// instead (jsonRPCFailedRelayReply, MAG-5247).
func TestFailedRelayReply_NoAnswer(t *testing.T) {
	for _, tc := range []struct {
		name      string
		routerErr *common.RouterError
		want      string
	}{
		{"refused", common.RouterErrorConnectionRefused, "no answer from upstream: connection refused"},
		{"reset", common.RouterErrorConnectionReset, "no answer from upstream: connection reset"},
		{"dns", common.RouterErrorDNSFailure, "no answer from upstream: DNS lookup failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cf := common.ClientFacingError{RouterErrorCode: tc.routerErr.Code, RouterErrorName: tc.routerErr.Name}
			reply, ok := buildFailedRelayReply(noUpstreamAnswer(502, cf), "5907", noAnswerJsonError)
			require.True(t, ok)
			require.Equal(t, 502, reply.status)
			require.False(t, reply.fromUpstream)
			var jsonError struct {
				Error string `json:"error"`
			}
			require.NoError(t, json.Unmarshal(reply.body, &jsonError))
			require.Equal(t, tc.want, jsonError.Error)
		})
	}
}

// Masked mode masks a no-answer reply in both status and body: the listener sends its masked
// reply, and the status is 500.
func TestFailedRelayReply_MaskedNoAnswerIsMaskedInStatusAndBody(t *testing.T) {
	setMasked(t)
	result := noUpstreamAnswer(504, common.ClientFacingError{TimedOut: true, Timeout: time.Second})
	_, ok := buildFailedRelayReply(result, "g", noAnswerJsonError)
	require.False(t, ok, "the listener's masked reply is used")
	require.Equal(t, 500, failedRelayStatus(result))
}

// Without a verdict the listener keeps today's reply and status.
func TestFailedRelayReply_NoVerdictKeepsTodaysReply(t *testing.T) {
	_, ok := buildFailedRelayReply(&common.RelayResult{StatusCode: 500}, "g", noAnswerJsonError)
	require.False(t, ok)
	require.Equal(t, 500, failedRelayStatus(&common.RelayResult{StatusCode: 500}))
	require.Equal(t, 500, failedRelayStatus(nil))
}

func setMasked(t *testing.T) {
	t.Helper()
	previous := metrics.ReturnMaskedErrors
	metrics.ReturnMaskedErrors = "true"
	t.Cleanup(func() { metrics.ReturnMaskedErrors = previous })
}

// GraphQL's no-answer reply is the router's own GraphQL error (MAG-5119, the chapter's cases T9 and
// T10): the status the router chose, one error with the code NO_PROVIDER_ANSWER and the guid, no
// data key, and a sentence of the router's own, which names no provider. The other shapes name the
// kind of failure (MAG-5200); none carries the transport error's text.
func TestFailedRelayReply_GraphQLNoAnswerIsTheRoutersGraphQLError(t *testing.T) {
	refused := common.ClientFacingError{
		RouterErrorCode: 1002,
		RouterErrorName: "PROTOCOL_CONNECTION_REFUSED",
	}
	timedOut := common.ClientFacingError{TimedOut: true, Timeout: 30 * time.Second, RouterErrorCode: 1007, RouterErrorName: "PROTOCOL_CONTEXT_DEADLINE"}
	for _, tc := range []struct {
		name        string
		result      *common.RelayResult
		wantStatus  int
		wantMessage string
	}{
		{"a provider refused the connection (T9)", noUpstreamAnswer(502, refused), 502, "no provider answered the request"},
		{"every provider timed out (T10)", noUpstreamAnswer(504, timedOut), 504, "no provider answered within 30s"},
		{"timed out with no budget recorded", noUpstreamAnswer(504, common.ClientFacingError{TimedOut: true}), 504, "no provider answered within the request's timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reply, ok := buildFailedRelayReply(tc.result, "5907", noAnswerGraphQL)
			require.True(t, ok)
			require.Equal(t, tc.wantStatus, reply.status)
			require.False(t, reply.fromUpstream)
			require.Equal(t, "5907", reply.guid, "the reply also sends the guid as Router-Guid")
			require.Equal(t, "application/json; charset=utf-8", reply.contentType)

			var fields map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(reply.body, &fields))
			require.NotContains(t, fields, "data", "the router's own reply has no data key")
			var body struct {
				Errors []struct {
					Message    string            `json:"message"`
					Extensions map[string]string `json:"extensions"`
				} `json:"errors"`
			}
			require.NoError(t, json.Unmarshal(reply.body, &body))
			require.Len(t, body.Errors, 1)
			require.Equal(t, tc.wantMessage, body.Errors[0].Message)
			require.Equal(t, map[string]string{"code": "NO_PROVIDER_ANSWER", "guid": "5907"}, body.Errors[0].Extensions)
			for _, leak := range []string{"node.example.com", "SECRETKEY", "10.0.0.1", "443", "connection refused", "dial tcp", "http request failed"} {
				require.NotContains(t, string(reply.body), leak, "the reply names no provider and no transport error")
			}
		})
	}

	t.Run("masked mode keeps its masked reply", func(t *testing.T) {
		setMasked(t)
		_, ok := buildFailedRelayReply(noUpstreamAnswer(502, refused), "5907", noAnswerGraphQL)
		require.False(t, ok)
	})
}
