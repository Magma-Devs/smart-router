package chainlib

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	gojson "github.com/goccy/go-json"
	"github.com/gorilla/websocket"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// wsFailedRelayRequest is the request every case sends, once as an HTTP POST and once as a
// WebSocket frame. Its id is not the error templates' own (1, -1), so a frame under a template's id
// fails the test.
const wsFailedRelayRequest = `{"jsonrpc":"2.0","id":7,"method":"eth_getBalance","params":["0x0","latest"]}`

// wsFailedRelayCase is one way a request fails: at the relay (result and err from the relay) or
// before it (parseErr, which the HTTP handler gets from SendRelay and the frame loop from
// ParseRelay).
type wsFailedRelayCase struct {
	name     string
	result   *common.RelayResult
	err      error
	parseErr error
	// fromNode is set when the reply is the node's answer (or one carried as it is), which goes
	// back as is; every other frame is the router's own and carries the guid in error.data.
	fromNode bool
}

func wsFailedRelayCases() []wsFailedRelayCase {
	nodeError := []byte(`{"jsonrpc":"2.0","id":7,"error":{"code":-32005,"message":"limit exceeded"}}`)
	unknownWrite := ConvertToJsonRpcRouterError([]byte(wsFailedRelayRequest), RouterReplyOutcomeUnknown, "transaction status unclear",
		map[string]string{"write_outcome": "unknown", "tx_hash": "0xabc", "guid": "123456789012345"})
	_, _, parserSyntaxError := rpcInterfaceMessages.ParseJsonRPCMsgWithBatchFlag([]byte("{"))
	return []wsFailedRelayCase{
		{name: "node answered 503 with a JSON-RPC error", fromNode: true, err: errors.New("all providers failed"), result: &common.RelayResult{
			StatusCode:   http.StatusServiceUnavailable,
			ClientFacing: &common.ClientFacingError{UpstreamStatus: http.StatusServiceUnavailable, UpstreamBody: nodeError, UpstreamContentType: common.JSONContentType},
		}},
		{name: "no node answered", err: errors.New("all providers failed"), result: &common.RelayResult{
			StatusCode:   http.StatusGatewayTimeout,
			ClientFacing: &common.ClientFacingError{TimedOut: true, Timeout: 10 * time.Second, RouterErrorName: "TIMEOUT", RouterErrorCode: 7},
		}},
		{name: "write with an unknown outcome", fromNode: true, err: errors.New("transaction status unclear"), result: &common.RelayResult{
			StatusCode:   http.StatusOK,
			ClientFacing: &common.ClientFacingError{UpstreamStatus: http.StatusOK, UpstreamBody: unknownWrite, UpstreamContentType: common.JSONContentType},
		}},
		{name: "relay error with no verdict", err: errors.New("all providers failed")},
		{name: "selected provider not configured", err: routersession.SelectedProviderNotConfiguredError},
		{name: "method not found", parseErr: common.APINotSupportedError},
		{name: "batch refused", parseErr: rpcInterfaceMessages.ErrJsonrpcBatchRefused},
		{name: "batch too large", parseErr: ErrBatchRequestSizeExceeded},
		{name: "body that is not JSON", parseErr: parserSyntaxError},
	}
}

// relaySender answers every request the way c fails it, on both transports.
func (c wsFailedRelayCase) relaySender() *recordingRelaySender {
	if c.parseErr != nil {
		return &recordingRelaySender{
			send:  answeringWith(nil, c.parseErr),
			parse: func(relayCall) (ProtocolMessage, error) { return nil, c.parseErr },
		}
	}
	return &recordingRelaySender{
		send:       answeringWith(c.result, c.err),
		parse:      func(relayCall) (ProtocolMessage, error) { return plainRelayMessage{}, nil },
		sendParsed: answeringWith(c.result, c.err),
	}
}

// postBody is the body the listener at addr answers request with over HTTP POST.
func postBody(t *testing.T, addr, request string) []byte {
	t.Helper()
	resp, err := http.Post("http://"+addr+"/", "application/json", bytes.NewBufferString(request))
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return body
}

// wsFrame is the frame the listener at addr answers request with over WebSocket.
func wsFrame(t *testing.T, addr, request string) []byte {
	t.Helper()
	client, _, err := websocket.DefaultDialer.Dial("ws://"+addr+"/ws", nil)
	require.NoError(t, err)
	// Close the socket the way a client does and wait for the listener's close reply, so the
	// listener's read loop ends on the close before the next case changes the masked-errors mode
	// it reads on any other ending.
	defer func() {
		_ = client.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
		_ = client.SetReadDeadline(time.Now().Add(3 * time.Second))
		for {
			if _, _, err := client.ReadMessage(); err != nil {
				break
			}
		}
		client.Close()
	}()
	require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte(request)))
	require.NoError(t, client.SetReadDeadline(time.Now().Add(3*time.Second)))
	_, frame, err := client.ReadMessage()
	require.NoError(t, err)
	return frame
}

// withMaskedErrors runs the test body with metrics.ReturnMaskedErrors set to masked.
func withMaskedErrors(t *testing.T, masked string) {
	previous := metrics.ReturnMaskedErrors
	metrics.ReturnMaskedErrors = masked
	t.Cleanup(func() { metrics.ReturnMaskedErrors = previous })
}

// MAG-4478: a WebSocket frame that fails gets the answer an HTTP POST of the same request gets,
// without the status and the headers a frame does not have. The node's answer goes back as is,
// and the router's own error is a JSON-RPC error object under the caller's id, never the old
// {"Error_Received": ...} frame, with the request's guid in error.data: a frame has no Router-Guid
// header. Both transports answer through failedRelayReplyFor, on the JSON-RPC and the Tendermint
// RPC listener, in plain and in masked mode.
func TestWebsocketFailedRelay_AnswersAsThePOSTHandlerDoes(t *testing.T) {
	listeners := []struct {
		name  string
		start func(t *testing.T, ctx context.Context, relay RelaySender) string
	}{
		{"jsonrpc", func(t *testing.T, ctx context.Context, relay RelaySender) string {
			logger, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
			require.NoError(t, err)
			_, addr := startTestJsonRPCListenerWithOptions(t, ctx, common.DEFAULT_HEALTH_PATH, relay, logger)
			return addr
		}},
		{"tendermintrpc", func(t *testing.T, ctx context.Context, relay RelaySender) string {
			_, addr := startTestTendermintListenerWithOptions(t, ctx, common.DEFAULT_HEALTH_PATH, relay)
			return addr
		}},
	}
	for _, masked := range []string{"false", "true"} {
		for _, listener := range listeners {
			for _, c := range wsFailedRelayCases() {
				t.Run("masked="+masked+"/"+listener.name+"/"+c.name, func(t *testing.T) {
					withMaskedErrors(t, masked)
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					addr := listener.start(t, ctx, c.relaySender())

					post := guidPattern.ReplaceAll(postBody(t, addr, wsFailedRelayRequest), []byte("<GUID>"))
					frame := guidPattern.ReplaceAll(wsFrame(t, addr, wsFailedRelayRequest), []byte("<GUID>"))

					require.NotContains(t, string(frame), "Error_Received")
					require.Equal(t, "7", gjson.GetBytes(frame, "id").Raw, "a frame answers under the caller's id: %s", frame)
					if c.fromNode {
						require.JSONEq(t, string(post), string(frame))
						return
					}
					require.Equal(t, "<GUID>", gjson.GetBytes(frame, "error.data.guid").String(), "the router's own frame carries its guid")
					// The POST body's error, with the guid in error.data, under the caller's id: the
					// HTTP templates (method not found, batch errors, parse error) keep their own id.
					// Built here by hand, not with the functions under test.
					require.Equal(t, "2.0", gjson.GetBytes(frame, "jsonrpc").String())
					require.Equal(t, gjson.GetBytes(post, "error.code").Raw, gjson.GetBytes(frame, "error.code").Raw)
					require.Equal(t, gjson.GetBytes(post, "error.message").Raw, gjson.GetBytes(frame, "error.message").Raw)
					wantData := map[string]any{}
					switch postData := gjson.GetBytes(post, "error.data"); {
					case postData.IsObject():
						require.NoError(t, json.Unmarshal([]byte(postData.Raw), &wantData))
					case postData.Exists() && postData.Type != gjson.Null:
						wantData["error"] = postData.Value()
					}
					if _, has := wantData["guid"]; !has {
						wantData["guid"] = "<GUID>"
					}
					want, err := json.Marshal(wantData)
					require.NoError(t, err)
					require.JSONEq(t, string(want), gjson.GetBytes(frame, "error.data").Raw)
				})
			}
		}
	}
}

// MAG-4478, the known gap: a node answer that is not JSON-RPC (an HTML page, a bare 429) has no
// frame form, so the frame is the router's own JSON-RPC error under the caller's id:
// NO_PROVIDER_ANSWER, since no provider gave an answer the frame can carry (MAG-5247). The POST
// handler still sends the node's answer as is.
func TestWebsocketFailedRelay_ANodeAnswerThatIsNotJSONRPCGetsTheRoutersError(t *testing.T) {
	for _, body := range []string{"<html>502 Bad Gateway</html>", "Too Many Requests", ""} {
		t.Run(body, func(t *testing.T) {
			withMaskedErrors(t, "false")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			result := &common.RelayResult{
				StatusCode:   http.StatusBadGateway,
				ClientFacing: &common.ClientFacingError{UpstreamStatus: http.StatusBadGateway, UpstreamBody: []byte(body), UpstreamContentType: "text/html"},
			}
			relay := wsFailedRelayCase{result: result, err: errors.New("all providers failed")}.relaySender()
			logger, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
			require.NoError(t, err)
			_, addr := startTestJsonRPCListenerWithOptions(t, ctx, common.DEFAULT_HEALTH_PATH, relay, logger)

			require.Equal(t, body, string(postBody(t, addr, wsFailedRelayRequest)))

			var frame struct {
				JSONRPC string          `json:"jsonrpc"`
				ID      json.RawMessage `json:"id"`
				Error   struct {
					Code    int    `json:"code"`
					Message string `json:"message"`
				} `json:"error"`
			}
			require.NoError(t, json.Unmarshal(wsFrame(t, addr, wsFailedRelayRequest), &frame))
			require.Equal(t, "2.0", frame.JSONRPC)
			require.JSONEq(t, "7", string(frame.ID))
			require.Equal(t, RouterReplyNoProviderAnswer.Code, frame.Error.Code)
			require.Equal(t, "No provider answered this request.", frame.Error.Message)
		})
	}
}

// The JSON-RPC parser reads with goccy/go-json, so the parse error answer keys on that package's
// SyntaxError, not encoding/json's (TestListenerHandlers_Golden pins the HTTP side).
func TestJSONRPCParseError_KeysOnTheParsersSyntaxError(t *testing.T) {
	reply, ok := jsonRPCRefusal(&gojson.SyntaxError{})
	require.True(t, ok)
	require.Equal(t, -32700, reply.errorCode())
	reply, ok = jsonRPCRefusal(&json.SyntaxError{})
	require.False(t, ok, "encoding/json's SyntaxError is no parse error of the parser's: %+v", reply)
}

// MAG-4478: withGUIDInErrorData puts the guid in error.data whatever error.data holds, and leaves a
// guid already there and a body that is not one error object alone.
func TestWithGUIDInErrorData(t *testing.T) {
	for _, tc := range []struct{ name, body, want string }{
		{"data object", `{"jsonrpc":"2.0","id":7,"error":{"code":-32000,"message":"m","data":{"a":1}}}`, `{"jsonrpc":"2.0","id":7,"error":{"code":-32000,"message":"m","data":{"a":1,"guid":"42"}}}`},
		{"data text", `{"jsonrpc":"2.0","id":-1,"error":{"code":-32700,"message":"Parse error","data":"Failed"}}`, `{"jsonrpc":"2.0","id":-1,"error":{"code":-32700,"message":"Parse error","data":{"error":"Failed","guid":"42"}}}`},
		{"no data", `{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"Method not found"}}`, `{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"Method not found","data":{"guid":"42"}}}`},
		{"guid already there", `{"jsonrpc":"2.0","id":7,"error":{"code":-32000,"message":"m","data":{"guid":"9"}}}`, `{"jsonrpc":"2.0","id":7,"error":{"code":-32000,"message":"m","data":{"guid":"9"}}}`},
		{"batch", `[{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"m"}}]`, `[{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"m"}}]`},
		{"result", `{"jsonrpc":"2.0","id":1,"result":"0x1"}`, `{"jsonrpc":"2.0","id":1,"result":"0x1"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.JSONEq(t, tc.want, string(withGUIDInErrorData([]byte(tc.body), "42")))
		})
	}
}

// MAG-4478: a frame the router writes is always a JSON-RPC error object, with the request's guid in
// error.data, under the caller's id, whatever the frame held: a string id comes back as that
// string, and a frame with no id of its own (a batch refused as a whole, a body that is not JSON)
// gets null, never a template's 1 or -1. A batch the router relayed gets one error per member under
// the member's own id (MAG-5247: the POST handler's batch reply).
func TestWebsocketFailedRelay_TheRoutersFrameIsJSONUnderTheCallersID(t *testing.T) {
	_, _, parserSyntaxError := rpcInterfaceMessages.ParseJsonRPCMsgWithBatchFlag([]byte("{"))
	batch := `[{"jsonrpc":"2.0","id":7,"method":"status","params":[]},{"jsonrpc":"2.0","id":8,"method":"status","params":[]}]`
	// A wantID that opens an array is a batch reply's ids, one per member, in order.
	cases := []struct {
		name, request, wantID string
		failure               wsFailedRelayCase
	}{
		{"string id, method not found", `{"jsonrpc":"2.0","id":"abc","method":"nope","params":[]}`, `"abc"`, wsFailedRelayCase{parseErr: common.APINotSupportedError}},
		{"string id, relay error", `{"jsonrpc":"2.0","id":"abc","method":"status","params":[]}`, `"abc"`, wsFailedRelayCase{err: errors.New("all providers failed")}},
		{"malformed frame", `{`, "null", wsFailedRelayCase{parseErr: parserSyntaxError}},
		{"malformed frame, relay error", `{`, "null", wsFailedRelayCase{err: errors.New("all providers failed")}},
		{"batch too large", batch, "null", wsFailedRelayCase{parseErr: ErrBatchRequestSizeExceeded}},
		{"batch, relay error", batch, "[7,8]", wsFailedRelayCase{err: errors.New("all providers failed")}},
		// The id is read the way the POST reply reads it (encoding/json, a byte order mark dropped).
		{"byte order mark", "\xef\xbb\xbf" + `{"jsonrpc":"2.0","id":7,"method":"status","params":[]}`, "7", wsFailedRelayCase{err: errors.New("all providers failed")}},
		{"id key in capitals", `{"jsonrpc":"2.0","ID":7,"method":"status","params":[]}`, "7", wsFailedRelayCase{err: errors.New("all providers failed")}},
		{"two ids, the last wins", `{"jsonrpc":"2.0","id":7,"method":"status","params":[],"id":8}`, "8", wsFailedRelayCase{err: errors.New("all providers failed")}},
		{"object with no closing brace", `{"jsonrpc":"2.0","id":7,"method":"status"`, "null", wsFailedRelayCase{parseErr: parserSyntaxError}},
		{"id that is not a JSON value", `{"id":tru}`, "null", wsFailedRelayCase{parseErr: parserSyntaxError}},
		{"id that is a cut array", `{"id":[1,`, "null", wsFailedRelayCase{parseErr: parserSyntaxError}},
	}
	listeners := []struct {
		name  string
		start func(t *testing.T, ctx context.Context, relay RelaySender) string
	}{
		{"jsonrpc", func(t *testing.T, ctx context.Context, relay RelaySender) string {
			logger, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
			require.NoError(t, err)
			_, addr := startTestJsonRPCListenerWithOptions(t, ctx, common.DEFAULT_HEALTH_PATH, relay, logger)
			return addr
		}},
		{"tendermintrpc", func(t *testing.T, ctx context.Context, relay RelaySender) string {
			_, addr := startTestTendermintListenerWithOptions(t, ctx, common.DEFAULT_HEALTH_PATH, relay)
			return addr
		}},
	}
	for _, masked := range []string{"false", "true"} {
		for _, listener := range listeners {
			for _, c := range cases {
				t.Run("masked="+masked+"/"+listener.name+"/"+c.name, func(t *testing.T) {
					withMaskedErrors(t, masked)
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					addr := listener.start(t, ctx, c.failure.relaySender())

					frame := wsFrame(t, addr, c.request)
					require.True(t, json.Valid(frame), "a frame is JSON: %q", frame)
					if strings.HasPrefix(c.wantID, "[") {
						wantIDs := gjson.Parse(c.wantID).Array()
						members := gjson.ParseBytes(frame).Array()
						require.Len(t, members, len(wantIDs), "%s", frame)
						for i, id := range wantIDs {
							require.Equal(t, id.Raw, members[i].Get("id").Raw, "%s", frame)
							require.True(t, members[i].Get("error").IsObject(), "%s", frame)
							require.NotEmpty(t, members[i].Get("error.data.guid").String(), "%s", frame)
						}
						return
					}
					require.True(t, gjson.GetBytes(frame, "error").IsObject(), "a frame is one JSON-RPC error: %s", frame)
					require.Equal(t, c.wantID, gjson.GetBytes(frame, "id").Raw, "%s", frame)
					require.NotEmpty(t, gjson.GetBytes(frame, "error.data.guid").String(), "%s", frame)
				})
			}
		}
	}
}

// MAG-4478: withCallersID puts the caller's id on the router's error, null when the request has none.
func TestWithCallersID(t *testing.T) {
	errorBody := `{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"Method not found"}}`
	withID := func(id string) string {
		return `{"jsonrpc":"2.0","id":` + id + `,"error":{"code":-32601,"message":"Method not found"}}`
	}
	batchReply := `[{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"m"}}]`
	for _, tc := range []struct{ name, body, request, want string }{
		{"number id", errorBody, `{"id":7}`, withID("7")},
		{"string id", errorBody, `{"id":"7"}`, withID(`"7"`)},
		{"null id", errorBody, `{"id":null}`, withID("null")},
		{"no id", errorBody, `{"method":"m"}`, withID("null")},
		{"batch request", errorBody, `[{"id":7}]`, withID("null")},
		{"malformed request", errorBody, `{`, withID("null")},
		{"byte order mark", errorBody, "\xef\xbb\xbf" + `{"id":7}`, withID("7")},
		{"space around the request", errorBody, " \n" + `{"id":7}` + "\n", withID("7")},
		{"id key in capitals", errorBody, `{"ID":7}`, withID("7")},
		{"two ids, the last wins", errorBody, `{"id":7,"id":8}`, withID("8")},
		{"object with no closing brace", errorBody, `{"jsonrpc":"2.0","id":7,"method":"m"`, withID("null")},
		{"id that is not a JSON value", errorBody, `{"id":tru}`, withID("null")},
		{"id that is a cut array", errorBody, `{"id":[1,`, withID("null")},
		{"empty request", errorBody, ``, withID("null")},
		{"batch reply", batchReply, `[{"id":7}]`, batchReply},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.JSONEq(t, tc.want, string(withCallersID([]byte(tc.body), []byte(tc.request))))
		})
	}
}

// MAG-4478: a batch no node answered gets, over WebSocket, the reply the POST handler gives: one
// error per member under the member's own id, each carrying the guid. Masked mode changes nothing:
// the sentence is the router's own (MAG-5247).
func TestWebsocketFailedRelay_ABatchNoNodeAnswered(t *testing.T) {
	batch := `[{"jsonrpc":"2.0","id":7,"method":"eth_call","params":[]},{"jsonrpc":"2.0","id":8,"method":"eth_call","params":[]}]`
	noAnswer := wsFailedRelayCase{err: errors.New("all providers failed"), result: &common.RelayResult{
		StatusCode:   http.StatusGatewayTimeout,
		ClientFacing: &common.ClientFacingError{TimedOut: true, Timeout: 30 * time.Second, RouterErrorName: "PROTOCOL_CONTEXT_DEADLINE", RouterErrorCode: 1007},
	}}
	for _, masked := range []string{"false", "true"} {
		t.Run("masked="+masked, func(t *testing.T) {
			withMaskedErrors(t, masked)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			logger, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
			require.NoError(t, err)
			_, addr := startTestJsonRPCListenerWithOptions(t, ctx, common.DEFAULT_HEALTH_PATH, noAnswer.relaySender(), logger)

			post := guidPattern.ReplaceAll(postBody(t, addr, batch), []byte("<GUID>"))
			frame := guidPattern.ReplaceAll(wsFrame(t, addr, batch), []byte("<GUID>"))

			members := gjson.ParseBytes(frame).Array()
			require.Len(t, members, 2, "%s", frame)
			for i, id := range []string{"7", "8"} {
				require.Equal(t, id, members[i].Get("id").Raw, "%s", frame)
				require.Equal(t, "<GUID>", members[i].Get("error.data.guid").String(), "%s", frame)
				require.Equal(t, int64(RouterReplyNoProviderAnswer.Code), members[i].Get("error.code").Int(), "%s", frame)
			}
			require.JSONEq(t, string(post), string(frame))
		})
	}
}

// MAG-4478: a node's answer to a request with a string id goes back as is, under that string id, on
// the JSON-RPC and the Tendermint RPC listener alike.
func TestWebsocketFailedRelay_ANodeAnswerUnderAStringID(t *testing.T) {
	request := `{"jsonrpc":"2.0","id":"abc","method":"eth_getBalance","params":["0x0","latest"]}`
	nodeError := `{"jsonrpc":"2.0","id":"abc","error":{"code":-32005,"message":"limit exceeded"}}`
	fromNode := wsFailedRelayCase{err: errors.New("all providers failed"), result: &common.RelayResult{
		StatusCode:   http.StatusServiceUnavailable,
		ClientFacing: &common.ClientFacingError{UpstreamStatus: http.StatusServiceUnavailable, UpstreamBody: []byte(nodeError), UpstreamContentType: common.JSONContentType},
	}}
	for _, listener := range []string{"jsonrpc", "tendermintrpc"} {
		for _, masked := range []string{"false", "true"} {
			t.Run(listener+"/masked="+masked, func(t *testing.T) {
				withMaskedErrors(t, masked)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				var addr string
				if listener == "jsonrpc" {
					logger, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
					require.NoError(t, err)
					_, addr = startTestJsonRPCListenerWithOptions(t, ctx, common.DEFAULT_HEALTH_PATH, fromNode.relaySender(), logger)
				} else {
					_, addr = startTestTendermintListenerWithOptions(t, ctx, common.DEFAULT_HEALTH_PATH, fromNode.relaySender())
				}

				frame := wsFrame(t, addr, request)
				require.JSONEq(t, nodeError, string(frame))
				require.JSONEq(t, string(postBody(t, addr, request)), string(frame))
			})
		}
	}
}

// lockedLines collects log lines that the socket's goroutines write at the same time.
type lockedLines struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *lockedLines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *lockedLines) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// MAG-4478: a batch the chain refuses is the client's request, not a failure: its frame writes no
// error line, as before this change and as on POST. A frame that does fail (a method the spec does
// not declare) still writes one.
func TestWebsocketFailedRelay_ARefusedBatchWritesNoErrorLine(t *testing.T) {
	batch := `[{"jsonrpc":"2.0","id":7,"method":"eth_call","params":[]}]`
	for _, tc := range []struct {
		name     string
		parseErr error
		wantCode string
		wantLine bool
	}{
		{"batch refused", rpcInterfaceMessages.ErrJsonrpcBatchRefused, "-32090", false},
		{"method not found", common.APINotSupportedError, "-32601", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withMaskedErrors(t, "false")
			lines := &lockedLines{}
			t.Cleanup(utils.SetStdLogger(zerolog.New(lines)))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			logger, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
			require.NoError(t, err)
			_, addr := startTestJsonRPCListenerWithOptions(t, ctx, common.DEFAULT_HEALTH_PATH, wsFailedRelayCase{parseErr: tc.parseErr}.relaySender(), logger)

			frame := wsFrame(t, addr, batch)
			require.Equal(t, tc.wantCode, gjson.GetBytes(frame, "error.code").Raw, "%s", frame)
			require.Equal(t, tc.wantLine, strings.Contains(lines.String(), "jsonrpc ws msg"), "log: %s", lines.String())
		})
	}
}

// MAG-4478: a socket built with no FailedRelay shape answers a failed frame with the JSON-RPC error
// under the caller's id, rather than calling a nil errorBody and taking the socket down.
func TestNewConsumerWebsocketManager_NoFailedRelayShapeAnswersJSONRPC(t *testing.T) {
	cwm := NewConsumerWebsocketManager(ConsumerWebsocketManagerOptions{})
	logger, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	var reply failedRelayReply
	require.NotPanics(t, func() {
		reply = failedRelayReplyFor(nil, errors.New("all providers failed"), "42", []byte(wsFailedRelayRequest), cwm.failedRelay, logger)
	})
	require.True(t, json.Valid(reply.body), "%q", reply.body)
	require.Equal(t, "7", gjson.GetBytes(reply.body, "id").Raw, "%s", reply.body)
	require.Equal(t, "42", gjson.GetBytes(reply.body, "error.data.guid").String(), "%s", reply.body)
}
