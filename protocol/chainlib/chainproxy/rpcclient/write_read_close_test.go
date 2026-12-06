package rpcclient

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
)

// The peer can close after reading a request, before writeJSON returns to the
// sender. Channels force that ordering without sleeps or a scheduler lottery.
type closeDuringWriteCodec struct {
	writes      chan interface{}
	reads       chan *JsonrpcMessage
	writeReturn chan struct{}
	closedCh    chan interface{}
	closeOnce   sync.Once
	writeOnce   sync.Once
	writeErr    error
}

func newCloseDuringWriteCodec() *closeDuringWriteCodec {
	return &closeDuringWriteCodec{
		writes: make(chan interface{}, 4), reads: make(chan *JsonrpcMessage, 1),
		writeReturn: make(chan struct{}), closedCh: make(chan interface{}),
	}
}
func (c *closeDuringWriteCodec) peerInfo() PeerInfo         { return PeerInfo{Transport: "ws"} }
func (c *closeDuringWriteCodec) remoteAddr() string         { return "controlled-peer" }
func (c *closeDuringWriteCodec) closed() <-chan interface{} { return c.closedCh }
func (c *closeDuringWriteCodec) close()                     { c.closeOnce.Do(func() { close(c.closedCh) }) }
func (c *closeDuringWriteCodec) finishWrite()               { c.writeOnce.Do(func() { close(c.writeReturn) }) }
func (c *closeDuringWriteCodec) writeJSON(ctx context.Context, msg interface{}) error {
	c.writes <- msg
	select {
	case <-c.writeReturn:
		return c.writeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (c *closeDuringWriteCodec) readBatch() ([]*JsonrpcMessage, bool, error) {
	select {
	case msg, ok := <-c.reads:
		if ok {
			return []*JsonrpcMessage{msg}, false, nil
		}
		return nil, false, io.EOF
	case <-c.closedCh:
		return nil, false, io.EOF
	}
}

func receiveWriteClose[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(2 * time.Second):
		t.Fatal("request did not finish after the peer closed")
		var zero T
		return zero
	}
}

func TestClient_ReadCloseBeforeWriteAcknowledged(t *testing.T) {
	for _, method := range []string{"call", "subscribe", "flat subscribe", "batch"} {
		t.Run(method, func(t *testing.T) {
			codec := newCloseDuringWriteCodec()
			client := initClient(codec, randomIDGenerator(), new(serviceRegistry))
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(func() { codec.finishWrite(); cancel(); client.Close() })
			done := make(chan error, 1)
			go func() {
				var err error
				switch method {
				case "call":
					_, err = client.CallContext(ctx, nil, "eth_blockNumber", nil, true, false)
				case "subscribe":
					_, _, err = client.Subscribe(ctx, nil, "eth_subscribe", make(chan *JsonrpcMessage, 1), []interface{}{"newHeads"})
				case "flat subscribe":
					_, _, err = client.SubscribeFlat(ctx, "subscribe", make(chan *JsonrpcMessage, 1), map[string]interface{}{"streams": []string{"ledger"}})
				case "batch":
					err = client.BatchCallContext(ctx, []BatchElemWithId{{Method: "eth_blockNumber"}, {Method: "eth_chainId"}}, false)
				}
				done <- err
			}()
			receiveWriteClose(t, codec.writes)
			close(codec.reads)
			receiveWriteClose(t, codec.closedCh)
			codec.finishWrite()
			require.ErrorIs(t, receiveWriteClose(t, done), io.EOF)
			require.Empty(t, codec.writes, "a sent request is not resubmitted")

			// A buffered write on the already-dead connection must not create
			// another orphan, even though there is no second read-error event.
			go func() { _, err := client.CallContext(ctx, nil, "eth_blockNumber", nil, true, false); done <- err }()
			require.ErrorIs(t, receiveWriteClose(t, done), io.EOF)
			receiveWriteClose(t, codec.writes)
			require.NoError(t, client.Notify(ctx, "notification"))
		})
	}
}

func TestClient_WriteFailureReconnectsAfterReadClose(t *testing.T) {
	first, second := newCloseDuringWriteCodec(), newCloseDuringWriteCodec()
	first.writeErr = io.ErrClosedPipe
	client := initClient(first, randomIDGenerator(), new(serviceRegistry))
	client.reconnectFunc = func(context.Context) (ServerCodec, error) { return second, nil }
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() { first.finishWrite(); second.finishWrite(); cancel(); client.Close() })
	type answer struct {
		msg *JsonrpcMessage
		err error
	}
	done := make(chan answer, 1)
	go func() {
		m, e := client.CallContext(ctx, nil, "eth_blockNumber", nil, true, false)
		done <- answer{m, e}
	}()
	receiveWriteClose(t, first.writes)
	close(first.reads)
	receiveWriteClose(t, first.closedCh)
	first.finishWrite()
	request := receiveWriteClose(t, second.writes).(*JsonrpcMessage)
	second.reads <- &JsonrpcMessage{Version: Vsn, ID: request.ID, Result: json.RawMessage(`"0x456"`)}
	second.finishWrite()
	got := receiveWriteClose(t, done)
	require.NoError(t, got.err)
	require.JSONEq(t, `"0x456"`, string(got.msg.Result))
}

func TestClient_ReplyBeforeWriteAcknowledgedSurvivesReadClose(t *testing.T) {
	codec := newCloseDuringWriteCodec()
	client := initClient(codec, randomIDGenerator(), new(serviceRegistry))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() { codec.finishWrite(); cancel(); client.Close() })
	type answer struct {
		msg *JsonrpcMessage
		err error
	}
	done := make(chan answer, 1)
	go func() {
		m, e := client.CallContext(ctx, nil, "eth_blockNumber", nil, true, false)
		done <- answer{m, e}
	}()
	request := receiveWriteClose(t, codec.writes).(*JsonrpcMessage)
	codec.reads <- &JsonrpcMessage{Version: Vsn, ID: request.ID, Result: json.RawMessage(`"0x123"`)}
	close(codec.reads)
	receiveWriteClose(t, codec.closedCh)
	codec.finishWrite()
	got := receiveWriteClose(t, done)
	require.NoError(t, got.err)
	require.JSONEq(t, `"0x123"`, string(got.msg.Result))
}

func TestClient_CloseFinishesPreservedRequest(t *testing.T) {
	codec := newCloseDuringWriteCodec()
	client := initClient(codec, randomIDGenerator(), new(serviceRegistry))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() { codec.finishWrite(); cancel(); client.Close() })
	done := make(chan error, 1)
	go func() { _, e := client.CallContext(ctx, nil, "eth_blockNumber", nil, true, false); done <- e }()
	receiveWriteClose(t, codec.writes)
	close(codec.reads)
	receiveWriteClose(t, codec.closedCh)
	client.Close()
	codec.finishWrite()
	require.ErrorIs(t, receiveWriteClose(t, done), io.EOF)
}
