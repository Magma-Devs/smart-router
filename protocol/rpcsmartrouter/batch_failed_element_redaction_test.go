package rpcsmartrouter

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// A batch reply with a failed element goes through the node-reply redaction (redactNodeReply) as a
// node error's reply does, under either value of --batch-node-error-on-any, on the listener's HTTP
// and WebSocket paths alike (MAG-5061). Such a batch carries router-identified-node-error whether or
// not the sender filed it as a node error (identifiedNodeError), and the redaction reads the same two
// fields: a write batch with one send accepted and one refused is an answer under either value, and
// a read batch with a failed element beside an answer is one under =false. The failed element's
// message names a node url, as a node's error can, and the client gets it as the redaction writes
// it. The elements that answered are served as the node sent them, and a clean batch is served as
// it came. The pass keeps the sender's filing: relay_end's outcome is the one the sender's reading
// gives, a node error only for the read batch under =true.
func TestBatch_AReplyWithAFailedElementGoesThroughTheNodeReplyRedaction(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	const nodeURL = "https://node.example/v3/0123456789abcdef0123456789abcdef"
	const (
		readBatch = `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_chainId","params":[]}]`
		send      = `{"jsonrpc":"2.0","id":%d,"method":"eth_sendRawTransaction","params":["` + evmRawTx + `"]}`
		accepted  = `{"jsonrpc":"2.0","id":1,"result":"0x5e1a4c3b1f0e2d9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d3e2f1a0b9c8d7e6f5a"}`
		block     = `{"jsonrpc":"2.0","id":1,"result":"0x10"}`
		chainID   = `{"jsonrpc":"2.0","id":2,"result":"0x1"}`
	)
	refusedMessage := "nonce too low (upstream " + nodeURL + ")"
	internalMessage := "internal error (upstream " + nodeURL + ")"
	errorElement := func(code int, message string) string {
		return fmt.Sprintf(`{"jsonrpc":"2.0","id":2,"error":{"code":%d,"message":%q}}`, code, message)
	}
	writeBatch := "[" + fmt.Sprintf(send, 1) + "," + fmt.Sprintf(send, 2) + "]"
	jsonrpc := failedReplyInterfaces()[0]
	require.Equal(t, "jsonrpc", jsonrpc.name)

	for _, tc := range []struct {
		name    string
		request string
		reply   string
		// answered is the element served as the node sent it; failedCode and failedMessage are the
		// failed element's, as the node sent them ("" when every element answers).
		answered      string
		failedCode    int
		failedMessage string
		// filedAsANodeError: relay_end's outcome under --batch-node-error-on-any=true is node_error;
		// under =false, and otherwise, it is ok.
		filedAsANodeError bool
	}{
		{"a write batch with one send accepted and one refused", writeBatch, "[" + accepted + "," + errorElement(-32000, refusedMessage) + "]", accepted, -32000, refusedMessage, false},
		{"a read batch with a failed element beside an answer", readBatch, "[" + block + "," + errorElement(-32603, internalMessage) + "]", block, -32603, internalMessage, true},
		{"a clean read batch", readBatch, "[" + block + "," + chainID + "]", block, 0, "", false},
	} {
		for _, onAny := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/batch-node-error-on-any=%v", tc.name, onAny), func(t *testing.T) {
				withBatchNodeErrorOnAny(t, onAny)
				ends := captureRelayEnds(t)
				iface := jsonrpc
				iface.body = tc.request
				ctx, address, _ := startFailedReplyListener(t, iface, answeringUpstream(t, http.StatusOK, tc.reply, "application/json"))

				read := failedReplySender(t, ctx, iface, address)()
				require.Equal(t, http.StatusOK, read.status)
				requireBatchServedThroughTheRedaction(t, tc.reply, tc.answered, tc.failedCode, tc.failedMessage, read.body)
				if tc.failedMessage != "" {
					require.Equal(t, "true", read.nodeError)
				}
				wantOutcome := relayOutcomeOK
				if tc.filedAsANodeError && onAny {
					wantOutcome = relayOutcomeNodeError
				}
				lines := ends()
				require.NotEmpty(t, lines, "the request writes relay_end")
				var event struct {
					Outcome string `json:"outcome"`
				}
				require.NoError(t, json.Unmarshal([]byte(lines[len(lines)-1]), &event), lines[len(lines)-1])
				require.Equal(t, wantOutcome, event.Outcome, "the request is filed as the sender read it")

				client, _, err := websocket.DefaultDialer.Dial("ws://"+address+"/ws", nil)
				require.NoError(t, err)
				t.Cleanup(func() { _ = client.Close() })
				require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte(tc.request)))
				_ = client.SetReadDeadline(time.Now().Add(10 * time.Second))
				_, frame, err := client.ReadMessage()
				require.NoError(t, err, "the batch is answered on the WebSocket")
				requireBatchServedThroughTheRedaction(t, tc.reply, tc.answered, tc.failedCode, tc.failedMessage, string(frame))
			})
		}
	}
}

// requireBatchServedThroughTheRedaction checks body, a two-element batch reply the client read, against
// reply, the node's: the first element is answered, served as the node sent it; the second, when
// failedMessage is not empty, keeps its code and carries failedMessage as the redaction writes it.
// With no failed element the reply is served as it came.
func requireBatchServedThroughTheRedaction(t *testing.T, reply, answered string, failedCode int, failedMessage, body string) {
	t.Helper()
	if failedMessage == "" {
		require.JSONEq(t, reply, body, "a clean batch is served as the node sent it")
		return
	}
	var elements []json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(body), &elements), "a batch reply is an array: %s", body)
	require.Len(t, elements, 2, body)
	require.JSONEq(t, answered, string(elements[0]), "the element that answered is served as the node sent it")
	var failed struct {
		Error struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(elements[1], &failed), string(elements[1]))
	require.Equal(t, failedCode, failed.Error.Code)
	want := utils.RedactSecrets(failedMessage)
	require.NotEqual(t, failedMessage, want, "the redaction rewrites the node url in the message")
	require.Equal(t, want, failed.Error.Message, "the failed element's message goes through the node-reply redaction")
}
