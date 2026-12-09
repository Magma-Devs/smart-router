package rpcsmartrouter

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// The reply's shape does not decide whether it pairs, and the client never gets one of the router's
// ids: a single request answered by an array is paired as a batch of one, and a batch answered by one
// object is paired by that object's id (Part I §1: a reply under an id the router did not assign is
// C5).
func TestRestoreCallerIDs_TheReplysShapeDoesNotHandTheClientTheRoutersID(t *testing.T) {
	t.Run("a single request answered by a one-element array under the router's id", func(t *testing.T) {
		request := withWireIDs([]byte(`{"jsonrpc":"2.0","id":"abc","method":"eth_chainId","params":[]}`))
		reply, err := request.restoreCallerIDs([]byte(`[`+replyTo(request.elements[0].wire)+`]`), true)
		require.NoError(t, err)
		require.Equal(t, `[`+replyTo(`"abc"`)+`]`, string(reply))
	})
	t.Run("a single request answered by an array under another id", func(t *testing.T) {
		request := withWireIDs([]byte(`{"jsonrpc":"2.0","id":"abc","method":"eth_chainId","params":[]}`))
		_, err := request.restoreCallerIDs([]byte(`[`+replyTo(`"abc"`)+`]`), true)
		require.ErrorIs(t, err, routersession.ErrReplyIDMismatch)
	})
	t.Run("a single request answered by an array of two", func(t *testing.T) {
		request := withWireIDs([]byte(`{"jsonrpc":"2.0","id":"abc","method":"eth_chainId","params":[]}`))
		wire := request.elements[0].wire
		_, err := request.restoreCallerIDs([]byte(`[`+replyTo(wire)+`,`+replyTo(wire)+`]`), true)
		require.ErrorIs(t, err, routersession.ErrReplyIDMismatch)
	})
	t.Run("a batch of one answered by the object alone under the router's id", func(t *testing.T) {
		request := withWireIDs([]byte(`[{"jsonrpc":"2.0","id":"abc","method":"eth_chainId","params":[]}]`))
		reply, err := request.restoreCallerIDs([]byte(replyTo(request.elements[0].wire)), true)
		require.NoError(t, err)
		require.Equal(t, replyTo(`"abc"`), string(reply))
	})
	t.Run("a batch of two answered by one object under the router's id", func(t *testing.T) {
		request := withWireIDs([]byte(`[{"id":"a","method":"m"},{"id":"b","method":"n"}]`))
		reply, err := request.restoreCallerIDs([]byte(replyTo(request.elements[1].wire)), true)
		require.ErrorIs(t, err, routersession.ErrReplyIDMismatch, "the other request has no answer")
		require.Equal(t, replyTo(`"b"`), string(reply), "restored where it pairs")
	})
	t.Run("a batch answered by one object under an id the router did not send", func(t *testing.T) {
		request := withWireIDs([]byte(`[{"id":"a","method":"m"},{"id":"b","method":"n"}]`))
		reply, err := request.restoreCallerIDs([]byte(replyTo(`"zzz"`)), true)
		require.ErrorIs(t, err, routersession.ErrReplyIDMismatch)
		require.Equal(t, replyTo(`"zzz"`), string(reply))
	})
	t.Run("a batch refused whole by one object under id null goes as it is", func(t *testing.T) {
		request := withWireIDs([]byte(`[{"id":"a","method":"m"},{"id":"b","method":"n"}]`))
		body := `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"invalid request"}}`
		reply, err := request.restoreCallerIDs([]byte(body), true)
		require.NoError(t, err)
		require.Equal(t, body, string(reply))
	})
}

// No copy of a reply whose ids do not change, and one copy, exactly its size, of one whose ids do.
func TestApplySplices_CopiesOnceAndOnlyWhenAnIDChanges(t *testing.T) {
	body := []byte(`{"id":7,"result":"0x1"}`)
	same := applySplices(body, []splice{{6, 7, []byte(`7`)}})
	require.Same(t, &body[0], &same[0], "nothing changed: the reply itself")
	changed := applySplices(body, []splice{{6, 7, []byte(`"seven"`)}})
	require.Equal(t, `{"id":"seven","result":"0x1"}`, string(changed))
	require.Equal(t, len(changed), cap(changed), "one allocation of exactly its size")
}

// A split batch whose read part repeats a caller id gets each read its own answer, even when the node
// answers the part out of order: the router pairs by its own ids, which are distinct, and the read
// part's reply comes back in the part's order (byRequestOrder).
func TestWriteBatchSplit_ReadsUnderTheSameIDEachGetTheirOwnAnswer(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	reversing := func(t *testing.T) string {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			parsed := gjson.ParseBytes(body)
			answer := func(request gjson.Result) string {
				method := request.Get("method").String()
				result := `"` + method + `"`
				if method == "eth_sendRawTransaction" {
					result = recordedAnswer(method)
				}
				return `{"jsonrpc":"2.0","id":` + request.Get("id").Raw + `,"result":` + result + `}`
			}
			w.Header().Set("Content-Type", "application/json")
			if !parsed.IsArray() {
				_, _ = w.Write([]byte(answer(parsed)))
				return
			}
			requests := parsed.Array()
			replies := make([]string, 0, len(requests))
			for i := len(requests) - 1; i >= 0; i-- {
				replies = append(replies, answer(requests[i]))
			}
			_, _ = w.Write([]byte("[" + strings.Join(replies, ",") + "]"))
		}))
		t.Cleanup(server.Close)
		return server.URL
	}
	b := batchInterfaces[0]
	body := `[{"jsonrpc":"2.0","id":"x","method":"eth_chainId","params":[]},` +
		`{"jsonrpc":"2.0","id":"x","method":"eth_blockNumber","params":[]},` +
		`{"jsonrpc":"2.0","id":"w","method":"eth_sendRawTransaction","params":["` + evmRawTx + `"]}]`
	read := startFailedReplyRouter(t, writeIface("jsonrpc batch", b.chainID, b.apiInterface, http.MethodPost, "/", body), reversing(t), reversing(t))()
	require.Equal(t, http.StatusOK, read.status, read.body)
	objects := batchReplyObjects(t, read)
	require.Len(t, objects, 3, read.body)
	require.JSONEq(t, `{"jsonrpc":"2.0","id":"x","result":"eth_chainId"}`, string(objects[0]), read.body)
	require.JSONEq(t, `{"jsonrpc":"2.0","id":"x","result":"eth_blockNumber"}`, string(objects[1]), read.body)
	require.Equal(t, `"w"`, gjson.GetBytes(objects[2], "id").Raw)
}
