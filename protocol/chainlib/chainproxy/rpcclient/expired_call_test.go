package rpcclient

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

// holdingNode is a WebSocket node that answers each call but "hold", whose reply waits for release.
type holdingNode struct {
	url         string
	connections atomic.Int32
	held        chan struct{} // closed when "hold" reached the node
	release     chan struct{}
}

func startHoldingNode(t *testing.T) *holdingNode {
	t.Helper()
	node := &holdingNode{held: make(chan struct{}), release: make(chan struct{})}
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		node.connections.Add(1)
		replies := make(chan []byte, 256)
		done := make(chan struct{})
		defer close(done)
		go func() {
			for {
				select {
				case reply := <-replies:
					if conn.WriteMessage(websocket.TextMessage, reply) != nil {
						return
					}
				case <-done:
					return
				}
			}
		}()
		for {
			_, raw, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var request JsonrpcMessage
			if json.Unmarshal(raw, &request) != nil {
				return
			}
			reply := []byte(`{"jsonrpc":"2.0","id":` + string(request.ID) + `,"result":"` + request.Method + `"}`)
			if request.Method != "hold" {
				replies <- reply
				continue
			}
			close(node.held)
			go func() {
				select {
				case <-node.release:
					replies <- reply
				case <-done:
				}
			}()
		}
	}))
	t.Cleanup(srv.Close)
	node.url = "ws" + strings.TrimPrefix(srv.URL, "http")
	return node
}

// TestSend_AnExpiredCallLeavesTheConnectionAlone is MAG-4037's regression: a call whose context
// has already ended is not written to the shared WebSocket, so the calls in flight on it keep their
// connection and get their replies.
//
// send picks between a ready dispatch and an ended context at random, so the expired calls repeat
// until the chance that none of them reached the write path is under one in 2^60.
func TestSend_AnExpiredCallLeavesTheConnectionAlone(t *testing.T) {
	node := startHoldingNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	client, err := DialContext(ctx, node.url, nil)
	require.NoError(t, err)
	defer client.Close()

	type answer struct {
		reply *JsonrpcMessage
		err   error
	}
	held := make(chan answer, 1)
	go func() {
		reply, err := client.CallContext(ctx, json.RawMessage(`"held"`), "hold", nil, false, false)
		held <- answer{reply, err}
	}()
	select {
	case <-node.held:
	case <-ctx.Done():
		t.Fatal("the held call never reached the node")
	}

	expired, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelExpired()
	for range 60 {
		_, err := client.CallContext(expired, nil, "expired", nil, false, false)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	}

	reply, err := client.CallContext(ctx, nil, "ordinary", nil, false, false)
	require.NoError(t, err)
	require.JSONEq(t, `"ordinary"`, string(reply.Result))
	close(node.release)
	got := <-held
	require.NoError(t, got.err, "the call in flight keeps its connection")
	require.JSONEq(t, `"hold"`, string(got.reply.Result))
	require.EqualValues(t, 1, node.connections.Load(), "no second connection is dialed")
}
