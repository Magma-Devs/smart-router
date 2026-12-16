package rpcclient

import (
	"context"
	"encoding/json"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Fail the read while dispatch is still waiting for the writer's completion.
// The codec's close signal proves dispatch handled the read failure first.
type failingReadCodec struct {
	*scriptedCodec
	fail chan struct{}
}

func (c *failingReadCodec) readBatch() ([]*JsonrpcMessage, bool, error) {
	select {
	case <-c.fail:
		return nil, false, io.EOF
	case <-c.closedCh:
		return nil, false, ErrClientQuit
	}
}

func TestReadFailureBeforeWriteCompletion(t *testing.T) {
	for _, reconnect := range []bool{false, true} {
		name := "successful_write_returns_read_error"
		if reconnect {
			name = "reconnected_write_waits_for_new_reply"
		}
		t.Run(name, func(t *testing.T) {
			codec := &failingReadCodec{scriptedCodec: newScriptedCodec(), fail: make(chan struct{})}
			client := initClient(codec, randomIDGenerator(), new(serviceRegistry))
			defer client.Close()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			op := &requestOp{ids: []json.RawMessage{json.RawMessage(`1`)}, resp: make(chan *JsonrpcMessage, 1)}
			select {
			case client.reqInit <- op:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			close(codec.fail)
			select {
			case <-codec.closedCh:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if reconnect {
				replacement := newScriptedCodec()
				select {
				case client.reconnected <- replacement:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				replacement.incoming <- []*JsonrpcMessage{{Version: Vsn, ID: json.RawMessage(`1`), Result: json.RawMessage(`true`)}}
			}
			client.reqSent <- nil
			response, err := op.wait(ctx, client)
			if reconnect {
				require.NoError(t, err)
				require.Equal(t, json.RawMessage(`true`), response.Result)
			} else {
				require.ErrorIs(t, err, io.EOF)
				require.Nil(t, response)
			}
		})
	}
}
