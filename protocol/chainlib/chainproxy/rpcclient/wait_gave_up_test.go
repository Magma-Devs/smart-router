package rpcclient

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// replyRaceCodec is a node that answers each request and, before the request's write returns,
// waits until the client's read loop has handed that answer to dispatch, then runs
// onAnswered. A test cancels the caller's context there: the caller reaches wait with its
// context ended and its reply already in dispatch's hands, the moment MAG-6043 is about.
type replyRaceCodec struct {
	incoming chan []*JsonrpcMessage
	closedCh chan interface{}
	once     sync.Once
	entries  atomic.Int64 // times readBatch was entered

	onAnswered func()

	mu      sync.Mutex
	written []*JsonrpcMessage
}

func newReplyRaceCodec() *replyRaceCodec {
	return &replyRaceCodec{incoming: make(chan []*JsonrpcMessage, 16), closedCh: make(chan interface{})}
}

func (c *replyRaceCodec) peerInfo() PeerInfo { return PeerInfo{} }
func (c *replyRaceCodec) readBatch() ([]*JsonrpcMessage, bool, error) {
	c.entries.Add(1)
	select {
	case msgs := <-c.incoming:
		return msgs, false, nil
	case <-c.closedCh:
		return nil, false, ErrClientQuit
	}
}
func (c *replyRaceCodec) close()                     { c.once.Do(func() { close(c.closedCh) }) }
func (c *replyRaceCodec) closed() <-chan interface{} { return c.closedCh }
func (c *replyRaceCodec) remoteAddr() string         { return "reply-race" }

func (c *replyRaceCodec) writeJSON(_ context.Context, v interface{}) error {
	var requests []*JsonrpcMessage
	switch m := v.(type) {
	case *JsonrpcMessage:
		requests = []*JsonrpcMessage{m}
	case []*JsonrpcMessage:
		requests = m
	case map[string]interface{}: // CallContextFlat, SubscribeFlat
		id, _ := m["id"].(json.RawMessage)
		requests = []*JsonrpcMessage{{ID: id, Method: "flat"}}
	}
	c.mu.Lock()
	c.written = append(c.written, requests...)
	c.mu.Unlock()

	var answers []*JsonrpcMessage
	for _, req := range requests {
		if req.Method == "" || len(req.ID) == 0 {
			continue // the client answering a push: nothing to reply to
		}
		answers = append(answers, &JsonrpcMessage{Version: Vsn, ID: req.ID, Result: json.RawMessage(`"0xabc"`)})
	}
	if len(answers) == 0 {
		return nil
	}
	// The read loop is parked in readBatch now. Once it is entered again, dispatch has
	// received the answers (readOp is unbuffered) and is handling them.
	entered := c.entries.Load()
	c.incoming <- answers
	deadline := time.Now().Add(5 * time.Second)
	for c.entries.Load() == entered && time.Now().Before(deadline) {
		time.Sleep(50 * time.Microsecond)
	}
	if c.onAnswered != nil {
		c.onAnswered()
	}
	return nil
}

func (c *replyRaceCodec) writtenCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.written)
}

// boundedly runs f and fails the test when it has not returned within limit: a wedged
// dispatch loop shows as a call that never returns.
func boundedly(t *testing.T, limit time.Duration, what string, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		f()
	}()
	select {
	case <-done:
	case <-time.After(limit):
		t.Fatalf("%s did not return within %s: the client's dispatch loop is blocked", what, limit)
	}
}

// TestWait_ACallerThatGivesUpAsItsReplyArrivesNeverBlocksDispatch is MAG-6043's regression. A
// caller whose context ends just as its reply arrives takes ctx.Done in wait and tells dispatch
// to forget the request, while dispatch, already holding the reply, sends it on op.resp. On an
// unbuffered resp both waited on each other forever: the call never returned, nothing else on
// the connection moved, and Close never returned.
//
// The codec makes that moment certain: the context ends only after dispatch has the reply.
// What wait then picks between its ended context and the reply is the runtime's random choice,
// so each kind of request runs that moment rounds times, on a fresh client each time.
func TestWait_ACallerThatGivesUpAsItsReplyArrivesNeverBlocksDispatch(t *testing.T) {
	const rounds = 20
	const limit = 5 * time.Second

	for _, tc := range []struct {
		name string
		// do sends the request; sub is the subscription it opened, if any.
		do func(ctx context.Context, c *Client) (sub *ClientSubscription, err error)
	}{
		{"Subscribe", func(ctx context.Context, c *Client) (*ClientSubscription, error) {
			sub, _, err := c.Subscribe(ctx, nil, "eth_subscribe", make(chan *JsonrpcMessage, 8), []interface{}{"newHeads"})
			return sub, err
		}},
		{"SubscribeFlat", func(ctx context.Context, c *Client) (*ClientSubscription, error) {
			sub, _, err := c.SubscribeFlat(ctx, "subscribe", make(chan *JsonrpcMessage, 8), map[string]interface{}{"streams": []string{"ledger"}})
			return sub, err
		}},
		{"CallContext", func(ctx context.Context, c *Client) (*ClientSubscription, error) {
			_, err := c.CallContext(ctx, nil, "eth_blockNumber", nil, true, false)
			return nil, err
		}},
		{"CallContextFlat", func(ctx context.Context, c *Client) (*ClientSubscription, error) {
			_, err := c.CallContextFlat(ctx, nil, "ledger_current", nil)
			return nil, err
		}},
		{"BatchCallContext", func(ctx context.Context, c *Client) (*ClientSubscription, error) {
			var a, b string
			return nil, c.BatchCallContext(ctx, []BatchElemWithId{
				{Method: "eth_blockNumber", Result: &a},
				{Method: "eth_chainId", Result: &b},
			}, false)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gaveUp := 0
			for round := 0; round < rounds; round++ {
				codec := newReplyRaceCodec()
				client, err := newClient(context.Background(), func(context.Context) (ServerCodec, error) { return codec, nil })
				require.NoError(t, err)

				ctx, cancel := context.WithCancel(context.Background())
				codec.onAnswered = cancel
				var sub *ClientSubscription
				boundedly(t, limit, tc.name, func() { sub, err = tc.do(ctx, client) })
				cancel()
				if err != nil {
					require.ErrorIs(t, err, context.Canceled)
					gaveUp++
				} else if sub != nil {
					sub.Unsubscribe()
				}
				codec.onAnswered = nil
				boundedly(t, limit, "Close", client.Close)
			}
			t.Logf("%d of %d rounds gave up with the reply in dispatch's hands", gaveUp, rounds)
		})
	}
}

// TestWait_ASubscriptionWhoseCallerGaveUpIsEnded pins the other half of MAG-6043: once the
// reply send cannot block, dispatch starts the subscription a caller that gave up never
// receives. Nobody holds it, so the client ends it.
//
// The subscription's dispatch entry is observed as TestUnsubscribe_ForgetsDispatchEntry
// observes it: an id-bearing push naming the subscription is claimed silently while the entry
// exists, and answered by the call path once it is gone.
func TestWait_ASubscriptionWhoseCallerGaveUpIsEnded(t *testing.T) {
	const limit = 5 * time.Second
	checked := 0
	for round := 0; round < 40 && checked < 5; round++ {
		codec := newReplyRaceCodec()
		client, err := newClient(context.Background(), func(context.Context) (ServerCodec, error) { return codec, nil })
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		codec.onAnswered = cancel
		ch := make(chan *JsonrpcMessage, 8)
		var sub *ClientSubscription
		boundedly(t, limit, "Subscribe", func() {
			sub, _, err = client.Subscribe(ctx, nil, "eth_subscribe", ch, []interface{}{"newHeads"})
		})
		cancel()
		codec.onAnswered = nil
		if err == nil {
			// wait took the reply: an ordinary subscription, the caller's to end.
			sub.Unsubscribe()
			boundedly(t, limit, "Close", client.Close)
			continue
		}
		require.ErrorIs(t, err, context.Canceled)
		checked++

		written := codec.writtenCount()
		require.Eventually(t, func() bool {
			codec.incoming <- []*JsonrpcMessage{{
				Version: Vsn,
				ID:      json.RawMessage(`99`),
				Method:  "chain_newHead",
				Params:  json.RawMessage(`{"subscription":"0xabc","result":{"number":"0x1"}}`),
			}}
			return codec.writtenCount() > written
		}, limit, 10*time.Millisecond,
			"a subscription whose caller gave up keeps its dispatch entry: nobody ends it")
		boundedly(t, limit, "Close", client.Close)
	}
	require.Positive(t, checked, "no round gave up with the reply in dispatch's hands")
}
