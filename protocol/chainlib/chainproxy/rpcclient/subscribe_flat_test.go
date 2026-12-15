package rpcclient

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/goccy/go-json"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

// rippledLikeServer answers the way rippled's WebSocket API does, as read from a live rippled
// 3.4.1: a request's arguments are its own top-level fields, an error is a name at the reply's top
// level, and a stream's frames carry no JSON-RPC members at all.
//   - subscribe with "streams":["ledger"] is answered with a result that names no subscription,
//     then pushes the frames in ledgerFrames;
//   - subscribe with any other stream is refused with malformedStream;
//   - "kick" pushes one ledger frame before its answer, for a connection with no subscription;
//   - any other method is answered with lgrNotFound.
//
// It records every frame it reads.
type rippledLikeServer struct {
	srv          *httptest.Server
	ledgerFrames []string

	mu     sync.Mutex
	frames []map[string]json.RawMessage
}

func newRippledLikeServer(t *testing.T, ledgerFrames ...string) *rippledLikeServer {
	t.Helper()
	rs := &rippledLikeServer{ledgerFrames: ledgerFrames}
	upgrader := websocket.Upgrader{}
	rs.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var req map[string]json.RawMessage
			if err := json.Unmarshal(data, &req); err != nil {
				return
			}
			rs.mu.Lock()
			rs.frames = append(rs.frames, req)
			rs.mu.Unlock()
			var method string
			_ = json.Unmarshal(req["command"], &method)
			if method == "" {
				continue // the client answering something; rippled would answer it with an error
			}
			id := string(req["id"])
			var writes []string
			switch {
			case method == "subscribe" && string(req["streams"]) == `["ledger"]`:
				writes = append([]string{`{"id":` + id + `,"result":{"ledger_index":86042},"status":"success","type":"response"}`}, rs.ledgerFrames...)
			case method == "subscribe":
				writes = []string{`{"error":"malformedStream","error_code":71,"error_message":"Stream malformed.","id":` + id + `,"status":"error","type":"response"}`}
			case method == "kick":
				writes = []string{`{"type":"ledgerClosed","ledger_index":1}`, `{"id":` + id + `,"result":{},"status":"success","type":"response"}`}
			default:
				writes = []string{`{"error":"lgrNotFound","error_code":21,"error_message":"ledgerNotFound","id":` + id + `,"status":"error","type":"response"}`}
			}
			for _, frame := range writes {
				if err := conn.WriteMessage(websocket.TextMessage, []byte(frame)); err != nil {
					return
				}
			}
		}
	}))
	t.Cleanup(rs.srv.Close)
	return rs
}

func (rs *rippledLikeServer) dial(t *testing.T) *Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := DialWebsocket(ctx, "ws"+strings.TrimPrefix(rs.srv.URL, "http"), nil)
	require.NoError(t, err)
	t.Cleanup(client.Close)
	return client
}

func (rs *rippledLikeServer) received() []map[string]json.RawMessage {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return append([]map[string]json.RawMessage(nil), rs.frames...)
}

func nextPush(t *testing.T, pushes <-chan *JsonrpcMessage) *JsonrpcMessage {
	t.Helper()
	select {
	case msg := <-pushes:
		return msg
	case <-time.After(5 * time.Second):
		t.Fatal("no push arrived")
		return nil
	}
}

// rippled reads a subscribe's arguments from its own top level, answers it with a result that names
// no subscription, and pushes frames with no JSON-RPC members. Subscribe could read none of that.
func TestSubscribeFlat_OpensAStreamTheNodeNamesNowhere(t *testing.T) {
	frames := []string{
		`{"fee_base":10,"ledger_hash":"5CCD48","ledger_index":86043,"type":"ledgerClosed"}`,
		`{"fee_base":10,"ledger_hash":"A8A5DD","ledger_index":86044,"type":"ledgerClosed"}`,
	}
	rs := newRippledLikeServer(t, frames...)
	client := rs.dial(t)

	pushes := make(chan *JsonrpcMessage, 10)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sub, resp, err := client.SubscribeFlat(ctx, "subscribe", pushes, map[string]interface{}{"streams": []interface{}{"ledger"}})
	require.NoError(t, err)
	require.NotNil(t, sub)
	defer sub.Unsubscribe()
	require.JSONEq(t, `{"ledger_index":86042}`, string(resp.Result))

	sent := rs.received()
	require.Len(t, sent, 1)
	require.JSONEq(t, `"subscribe"`, string(sent[0]["command"]))
	require.JSONEq(t, `["ledger"]`, string(sent[0]["streams"]), "the arguments travel as top-level fields")
	require.NotContains(t, sent[0], "params", "rippled ignores a nested params")

	for _, frame := range frames {
		push := nextPush(t, pushes)
		require.JSONEq(t, frame, string(push.Frame()), "the push arrives as the node sent it")
		require.Empty(t, push.Method)
		require.Empty(t, push.ID)
	}
}

// rippled refuses with a name at the reply's top level, which a JSON-RPC error object cannot hold.
// It used to decode as an empty error: code 0, no message, nothing for the registry to read.
func TestSubscribeFlat_ANodesErrorIsReadByItsName(t *testing.T) {
	rs := newRippledLikeServer(t)
	client := rs.dial(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sub, resp, err := client.SubscribeFlat(ctx, "subscribe", make(chan *JsonrpcMessage), map[string]interface{}{"streams": []interface{}{"bogus"}})
	require.NoError(t, err, "the node's error is the caller's answer, as Subscribe returns it")
	require.Nil(t, sub)
	require.NotNil(t, resp.Error)
	require.Equal(t, "malformedStream: Stream malformed.", resp.Error.Message)
	require.Zero(t, resp.Error.Code, "error_code is rippled's numbering, not a JSON-RPC code")
}

func TestCallContextFlat_ANodesErrorIsReadByItsName(t *testing.T) {
	rs := newRippledLikeServer(t)
	client := rs.dial(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := client.CallContextFlat(ctx, nil, "ledger", map[string]interface{}{"ledger_index": 1})
	require.NoError(t, err)
	require.NotNil(t, resp.Error)
	require.Equal(t, "lgrNotFound: ledgerNotFound", resp.Error.Message)
}

// A push that names no subscription reaches a connection with none to take it after an
// unsubscribe, for as long as the node goes on streaming. It is dropped. The call path used to
// answer it with "invalid request", which only draws another error frame from the node.
func TestUntaggedPush_WithNoSubscriptionIsDroppedUnanswered(t *testing.T) {
	rs := newRippledLikeServer(t)
	client := rs.dial(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := client.CallContextFlat(ctx, nil, "kick", nil)
	require.NoError(t, err)

	require.Never(t, func() bool {
		for _, frame := range rs.received() {
			if _, answered := frame["error"]; answered {
				return true
			}
		}
		return false
	}, 300*time.Millisecond, 20*time.Millisecond, "the client answered a push nobody asked it about")
}

// Nothing in a push says which subscription it is for, so two such subscriptions on one connection
// each get every push. The router opens each on a connection of its own.
func TestSubscribeFlat_TwoOnOneConnectionEachGetEveryPush(t *testing.T) {
	rs := newRippledLikeServer(t, `{"type":"ledgerClosed","ledger_index":7}`)
	client := rs.dial(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	first := make(chan *JsonrpcMessage, 10)
	sub, _, err := client.SubscribeFlat(ctx, "subscribe", first, map[string]interface{}{"streams": []interface{}{"ledger"}})
	require.NoError(t, err)
	defer sub.Unsubscribe()
	require.JSONEq(t, `{"type":"ledgerClosed","ledger_index":7}`, string(nextPush(t, first).Frame()))

	second := make(chan *JsonrpcMessage, 10)
	other, _, err := client.SubscribeFlat(ctx, "subscribe", second, map[string]interface{}{"streams": []interface{}{"ledger"}})
	require.NoError(t, err)
	defer other.Unsubscribe()
	require.JSONEq(t, `{"type":"ledgerClosed","ledger_index":7}`, string(nextPush(t, second).Frame()))
	require.JSONEq(t, `{"type":"ledgerClosed","ledger_index":7}`, string(nextPush(t, first).Frame()),
		"the second subscribe's stream reaches the first subscription too")
}

// Params that do not make a request fail Subscribe before anything is sent, which a caller that
// scores the node by its calls must be able to tell from a failed send. The text is unchanged.
func TestSubscribe_ParamsThatMakeNoRequestAreNotSent(t *testing.T) {
	rs := newRippledLikeServer(t)
	client := rs.dial(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, tc := range []struct {
		name   string
		params interface{}
		text   string
	}{
		{name: "an object without a query", params: map[string]interface{}{"streams": []interface{}{"ledger"}}, text: "type assertion failed"},
		{name: "a scalar", params: "ledger", text: "unknown parameters type"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := client.Subscribe(ctx, nil, "subscribe", make(chan *JsonrpcMessage), tc.params)
			require.Error(t, err)
			require.True(t, errors.Is(err, ErrRequestNotSent))
			require.Contains(t, err.Error(), tc.text)
			require.NotContains(t, err.Error(), ErrRequestNotSent.Error())
		})
	}
	require.Empty(t, rs.received(), "nothing reached the node")
}

// The frame is kept only where the JSON-RPC members cannot carry the message, so every other
// message costs nothing extra.
func TestParseMessage_KeepsTheFrameOnlyWhereTheMembersCannotCarryIt(t *testing.T) {
	for _, tc := range []struct {
		name string
		raw  string
		kept bool
	}{
		{name: "a rippled stream frame", raw: `{"type":"ledgerClosed","ledger_index":86043}`, kept: true},
		{name: "a rippled error", raw: `{"error":"malformedStream","error_code":71,"id":3,"status":"error","type":"response"}`, kept: true},
		{name: "a rippled result", raw: `{"id":2,"result":{},"status":"success","type":"response"}`},
		{name: "a JSON-RPC error", raw: `{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"method not found"}}`},
		{name: "an eth_subscription push", raw: `{"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":"0x1","result":{}}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msgs, batch := parseMessage(json.RawMessage(tc.raw))
			require.False(t, batch)
			require.Len(t, msgs, 1)
			if tc.kept {
				require.JSONEq(t, tc.raw, string(msgs[0].Frame()))
			} else {
				require.Nil(t, msgs[0].Frame())
			}
		})
	}
}
