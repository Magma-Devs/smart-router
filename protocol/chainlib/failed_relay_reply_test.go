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

type envelopeReply struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Error   struct {
		Code    int            `json:"code"`
		Message string         `json:"message"`
		Data    map[string]any `json:"data"`
	} `json:"error"`
}

func decodeEnvelope(t *testing.T, out []byte) envelopeReply {
	t.Helper()
	require.True(t, json.Valid(out), "reply must be valid JSON: %s", out)
	var reply envelopeReply
	require.NoError(t, json.Unmarshal(out, &reply))
	require.Equal(t, "2.0", reply.JSONRPC)
	require.Equal(t, -32000, reply.Error.Code)
	return reply
}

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
		for _, shape := range []noAnswerShape{noAnswerJsonRpc, noAnswerJsonError, noAnswerGraphQL} {
			reply, ok := buildFailedRelayReply(upstreamAnswered(503, body, "text/html"), "g1", []byte(`{"jsonrpc":"2.0","id":7}`), shape)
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
	reply, ok := buildFailedRelayReply(upstreamAnswered(429, `{"error":"rate limited"}`, "application/json"), "g", nil, noAnswerJsonError)
	require.True(t, ok)
	require.Equal(t, 429, reply.status)
	require.Equal(t, `{"error":"rate limited"}`, string(reply.body))
}

// Masked mode applies to the router's own text, never to the node's answer.
func TestFailedRelayReply_MaskedModeDoesNotTouchTheNodesAnswer(t *testing.T) {
	setMasked(t)
	reply, ok := buildFailedRelayReply(upstreamAnswered(503, `{"node":"down"}`, ""), "g", nil, noAnswerJsonRpc)
	require.True(t, ok)
	require.Equal(t, 503, reply.status)
	require.Equal(t, `{"node":"down"}`, string(reply.body))
}

// No upstream answered: the router's 502 and one sentence, in each listener's own error shape,
// without router_detail and with a url redacted.
func TestFailedRelayReply_NoAnswer(t *testing.T) {
	refused := common.ClientFacingError{
		Cause:           `http request failed: Post "https://node.example.com/v2/SECRETKEY": dial tcp 10.0.0.1:443: connect: connection refused`,
		RouterErrorCode: 1002,
		RouterErrorName: "PROTOCOL_CONNECTION_REFUSED",
	}

	reply, ok := buildFailedRelayReply(noUpstreamAnswer(502, refused), "5907", []byte(`{"jsonrpc":"2.0","id":"q"}`), noAnswerJsonRpc)
	require.True(t, ok)
	require.Equal(t, 502, reply.status)
	require.False(t, reply.fromUpstream)
	envelope := decodeEnvelope(t, reply.body)
	require.JSONEq(t, `"q"`, string(envelope.ID))
	require.True(t, strings.HasPrefix(envelope.Error.Message, "no answer from upstream: "), envelope.Error.Message)
	require.Contains(t, envelope.Error.Message, "https://node.example.com/[redacted]")
	require.Contains(t, envelope.Error.Message, "connection refused")
	require.NotContains(t, envelope.Error.Message, "SECRETKEY")
	require.Equal(t, map[string]any{
		"guid":              "5907",
		"router_error_code": float64(1002),
		"router_error_name": "PROTOCOL_CONNECTION_REFUSED",
	}, envelope.Error.Data, "no router_detail, no upstream fields")

	reply, ok = buildFailedRelayReply(noUpstreamAnswer(502, refused), "5907", nil, noAnswerJsonError)
	require.True(t, ok)
	require.Equal(t, 502, reply.status)
	var restError struct {
		Error string `json:"error"`
	}
	require.NoError(t, json.Unmarshal(reply.body, &restError))
	require.True(t, strings.HasPrefix(restError.Error, "no answer from upstream: "), restError.Error)
	require.NotContains(t, restError.Error, "SECRETKEY")
}

// MAG-5200: a reset names both ends of the connection. The reply keeps the node's host and
// address and the kind of failure, so a caller can tell which vendor failed, and drops the
// router's own address, on every shape that carries the sentence.
func TestFailedRelayReply_NoAnswerHidesTheRoutersOwnAddress(t *testing.T) {
	reset := common.ClientFacingError{
		Cause:           `http request failed: Post "https://node.example.com/v2/SECRETKEY": read tcp 10.42.1.188:58708->203.0.113.7:443: read: connection reset by peer`,
		RouterErrorCode: 1005,
		RouterErrorName: "PROTOCOL_CONNECTION_RESET",
	}
	want := `no answer from upstream: http request failed: Post "https://node.example.com/[redacted]": read tcp 203.0.113.7:443: read: connection reset by peer`

	reply, ok := buildFailedRelayReply(noUpstreamAnswer(502, reset), "5907", []byte(`{"jsonrpc":"2.0","id":1}`), noAnswerJsonRpc)
	require.True(t, ok)
	require.Equal(t, want, decodeEnvelope(t, reply.body).Error.Message)

	reply, ok = buildFailedRelayReply(noUpstreamAnswer(502, reset), "5907", nil, noAnswerJsonError)
	require.True(t, ok)
	var restError struct {
		Error string `json:"error"`
	}
	require.NoError(t, json.Unmarshal(reply.body, &restError))
	require.Equal(t, want, restError.Error)
}

// A batch that no provider answered gets a batch reply: the router's no-answer error once for each
// request that has an id, under that id. One object with id null matched none of the requests.
func TestFailedRelayReply_NoAnswerToABatchIsABatchReply(t *testing.T) {
	refused := common.ClientFacingError{Cause: "connection refused", RouterErrorCode: 1002, RouterErrorName: "PROTOCOL_CONNECTION_REFUSED"}
	reply, ok := buildFailedRelayReply(noUpstreamAnswer(502, refused), "5907",
		[]byte(`[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber"},{"jsonrpc":"2.0","method":"eth_chainId"},{"jsonrpc":"2.0","id":"b","method":"eth_gasPrice"}]`), noAnswerJsonRpc)
	require.True(t, ok)
	require.Equal(t, 502, reply.status)
	var replies []struct {
		ID    json.RawMessage `json:"id"`
		Error struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(reply.body, &replies), string(reply.body))
	require.Len(t, replies, 2, "the notification gets no reply")
	for i, id := range []string{`1`, `"b"`} {
		require.JSONEq(t, id, string(replies[i].ID))
		require.Equal(t, -32000, replies[i].Error.Code)
		require.True(t, strings.HasPrefix(replies[i].Error.Message, "no answer from upstream: "), replies[i].Error.Message)
	}
}

// A timeout names the request's timeout and keeps the router's 504.
func TestFailedRelayReply_TimeoutNamesTheRequestsTimeout(t *testing.T) {
	timedOut := common.ClientFacingError{TimedOut: true, Timeout: 10 * time.Second, RouterErrorCode: 1007, RouterErrorName: "PROTOCOL_CONTEXT_DEADLINE"}
	reply, ok := buildFailedRelayReply(noUpstreamAnswer(504, timedOut), "g", []byte(`{"jsonrpc":"2.0","id":1}`), noAnswerJsonRpc)
	require.True(t, ok)
	require.Equal(t, 504, reply.status)
	require.Equal(t, "no answer from upstream within 10s", decodeEnvelope(t, reply.body).Error.Message)
}

// Masked mode masks a no-answer reply in both status and body: the listener sends its masked
// reply, and the status is 500.
func TestFailedRelayReply_MaskedNoAnswerIsMaskedInStatusAndBody(t *testing.T) {
	setMasked(t)
	result := noUpstreamAnswer(504, common.ClientFacingError{TimedOut: true, Timeout: time.Second})
	_, ok := buildFailedRelayReply(result, "g", nil, noAnswerJsonRpc)
	require.False(t, ok, "the listener's masked reply is used")
	require.Equal(t, 500, failedRelayStatus(result))
}

// Without a verdict the listener keeps today's reply and status.
func TestFailedRelayReply_NoVerdictKeepsTodaysReply(t *testing.T) {
	_, ok := buildFailedRelayReply(&common.RelayResult{StatusCode: 500}, "g", nil, noAnswerJsonRpc)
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
// data key, and a sentence of the router's own. Unlike the other shapes it carries no transport
// cause at all, not even a redacted one: the cause names a provider's url and address.
func TestFailedRelayReply_GraphQLNoAnswerIsTheRoutersGraphQLError(t *testing.T) {
	refused := common.ClientFacingError{
		Cause:           `http request failed: Post "https://node.example.com/v2/SECRETKEY": dial tcp 10.0.0.1:443: connect: connection refused`,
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
			reply, ok := buildFailedRelayReply(tc.result, "5907", []byte(`{"query":"{ chainIdentifier }"}`), noAnswerGraphQL)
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
		_, ok := buildFailedRelayReply(noUpstreamAnswer(502, refused), "5907", nil, noAnswerGraphQL)
		require.False(t, ok)
	})
}
