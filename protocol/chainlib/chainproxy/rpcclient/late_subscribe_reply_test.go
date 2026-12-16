package rpcclient

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// sentRequest returns the id of the request for method the client wrote, waiting for it.
func (c *replyRaceCodec) sentRequest(t *testing.T, method string, nth int) json.RawMessage {
	t.Helper()
	var id json.RawMessage
	require.Eventually(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		seen := 0
		for _, m := range c.written {
			if m.Method == method {
				if seen == nth {
					id = m.ID
					return true
				}
				seen++
			}
		}
		return false
	}, 5*time.Second, time.Millisecond, "the client never sent %s", method)
	return id
}

// sendReply hands the client the node's reply to request id.
func (c *replyRaceCodec) sendReply(id json.RawMessage, result string, nodeErr *JsonError) {
	reply := &JsonrpcMessage{Version: Vsn, ID: id, Error: nodeErr}
	if nodeErr == nil {
		reply.Result = json.RawMessage(result)
	}
	c.incoming <- []*JsonrpcMessage{reply}
}

// giveUpOnSubscribe runs subscribe until the client has sent it, then ends its context and
// waits for it to return the context's error. Once it has, dispatch has removed the request:
// any reply to it arrives late.
func giveUpOnSubscribe(t *testing.T, codec *replyRaceCodec, method string, nth int,
	subscribe func(ctx context.Context) error,
) json.RawMessage {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- subscribe(ctx) }()
	id := codec.sentRequest(t, method, nth)
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("the subscribe did not return once its context ended")
	}
	return id
}

func newWithholdingClient(t *testing.T) (*replyRaceCodec, *Client) {
	t.Helper()
	codec := newReplyRaceCodec()
	codec.withhold.Store(true)
	client, err := newClient(context.Background(), func(context.Context) (ServerCodec, error) { return codec, nil })
	require.NoError(t, err)
	t.Cleanup(func() { boundedly(t, 5*time.Second, "Close", client.Close) })
	return codec, client
}

// TestLateReply_TheNodeIsToldToEndASubscriptionItsCallerGaveUpOn is the late half of MAG-6043.
// A subscribe's caller gives up before any reply comes, and dispatch removes the request. The
// node then answers it. That reply finds no request, and the subscription it opened stayed on
// the node with nothing on the connection reading it. The client now keeps a record of the
// request, and the late reply has the node told to end the subscription, as wait does for a
// reply that came in time.
func TestLateReply_TheNodeIsToldToEndASubscriptionItsCallerGaveUpOn(t *testing.T) {
	for _, tc := range []struct {
		name, method string
		subscribe    func(ctx context.Context, c *Client, method string) error
		result       string
		nodeErr      *JsonError
		want         string // the unsubscribe the node receives, "" for none
	}{
		{"EVM", "eth_subscribe", subscribeWith([]interface{}{"newHeads"}), `"0xabc"`, nil, `eth_unsubscribe ["0xabc"]`},
		{"Solana", "accountSubscribe", subscribeWith([]interface{}{"acct"}), `7`, nil, `accountUnsubscribe [7]`},
		{"SubstrateDerived", "author_submitAndWatchExtrinsic", subscribeWith([]interface{}{"0x01"}), `"xt1"`, nil, `author_unwatchExtrinsic ["xt1"]`},
		{"SubstrateNamedByTheCaller", "chainHead_v1_follow", subscribeNaming("chainHead_v1_unfollow", []interface{}{true}), `"f1"`, nil, `chainHead_v1_unfollow ["f1"]`},
		{"Tendermint", "subscribe", subscribeWith(map[string]interface{}{"query": "tm.event='Tx'"}), `{}`, nil, `unsubscribe {"query":"tm.event='Tx'"}`},
		{"NoneNamedByTheCaller", "eth_subscribe", subscribeNaming("", []interface{}{"newHeads"}), `"0xabc"`, nil, ""},
		{"TheNodeRefusedIt", "eth_subscribe", subscribeWith([]interface{}{"newHeads"}), "", &JsonError{Code: -32000, Message: "no"}, ""},
		{"NoSubscriptionID", "eth_subscribe", subscribeWith([]interface{}{"newHeads"}), `null`, nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			codec, client := newWithholdingClient(t)
			id := giveUpOnSubscribe(t, codec, tc.method, 0, func(ctx context.Context) error {
				return tc.subscribe(ctx, client, tc.method)
			})
			codec.sendReply(id, tc.result, tc.nodeErr)
			// The same reply again: the record is used once.
			codec.sendReply(id, tc.result, tc.nodeErr)

			if tc.want == "" {
				require.Never(t, func() bool { return len(codec.unsubscribes()) > 0 }, 300*time.Millisecond, 10*time.Millisecond,
					"the node is told to end a subscription the late reply did not open, or with no method")
				return
			}
			require.Eventually(t, func() bool { return len(codec.unsubscribes()) > 0 }, 5*time.Second, time.Millisecond,
				"the node is never told to end the subscription a late reply opened")
			require.Never(t, func() bool { return len(codec.unsubscribes()) > 1 }, 300*time.Millisecond, 10*time.Millisecond,
				"one record ended the subscription twice")
			require.Equal(t, []string{tc.want}, codec.unsubscribes())
		})
	}
}

func subscribeWith(params interface{}) func(ctx context.Context, c *Client, method string) error {
	return func(ctx context.Context, c *Client, method string) error {
		_, _, err := c.Subscribe(ctx, nil, method, make(chan *JsonrpcMessage, 8), params)
		return err
	}
}

func subscribeNaming(unsubscribeMethod string, params interface{}) func(ctx context.Context, c *Client, method string) error {
	return func(ctx context.Context, c *Client, method string) error {
		_, _, err := c.SubscribeWithUnsubscribe(ctx, nil, method, unsubscribeMethod, make(chan *JsonrpcMessage, 8), params)
		return err
	}
}

// TestLateReply_AnIDSentAgainIsNotReadAsLate: a caller can name a subscribe's request id, so a
// second subscribe can go out under the id of one whose caller gave up. A reply under that id
// may then belong to either, so the record is dropped and nothing is sent.
func TestLateReply_AnIDSentAgainIsNotReadAsLate(t *testing.T) {
	codec, client := newWithholdingClient(t)
	reqID := json.RawMessage(`1`)
	giveUpOnSubscribe(t, codec, "eth_subscribe", 0, func(ctx context.Context) error {
		_, _, err := client.Subscribe(ctx, reqID, "eth_subscribe", make(chan *JsonrpcMessage, 8), []interface{}{"newHeads"})
		return err
	})

	type result struct {
		sub *ClientSubscription
		err error
	}
	second := make(chan result, 1)
	go func() {
		sub, _, err := client.Subscribe(context.Background(), reqID, "eth_subscribe", make(chan *JsonrpcMessage, 8), []interface{}{"logs"})
		second <- result{sub, err}
	}()
	codec.sentRequest(t, "eth_subscribe", 1)
	codec.sendReply(reqID, `"0xdef"`, nil)
	var got result
	select {
	case got = <-second:
	case <-time.After(5 * time.Second):
		t.Fatal("the second subscribe never received its reply")
	}
	require.NoError(t, got.err)
	t.Cleanup(got.sub.Unsubscribe)

	codec.sendReply(reqID, `"0xabc"`, nil)
	require.Never(t, func() bool { return len(codec.unsubscribes()) > 0 }, 300*time.Millisecond, 10*time.Millisecond,
		"a reply under an id sent again was read as the late reply to the request that gave up")
}

// TestLateReply_ALiveSubscriptionsIDIsNeverEnded: a late reply that names the id of a
// subscription live on the same connection would, sent on, end that live subscription. The
// node is told nothing.
func TestLateReply_ALiveSubscriptionsIDIsNeverEnded(t *testing.T) {
	codec, client := newWithholdingClient(t)
	lateID := giveUpOnSubscribe(t, codec, "eth_subscribe", 0, func(ctx context.Context) error {
		_, _, err := client.Subscribe(ctx, nil, "eth_subscribe", make(chan *JsonrpcMessage, 8), []interface{}{"newHeads"})
		return err
	})

	live := make(chan *ClientSubscription, 1)
	go func() {
		sub, _, err := client.Subscribe(context.Background(), nil, "eth_subscribe", make(chan *JsonrpcMessage, 8), []interface{}{"logs"})
		if err == nil {
			live <- sub
		}
		close(live)
	}()
	codec.sendReply(codec.sentRequest(t, "eth_subscribe", 1), `"0xabc"`, nil)
	sub, ok := <-live
	require.True(t, ok, "the live subscribe failed")
	t.Cleanup(sub.Unsubscribe)

	codec.sendReply(lateID, `"0xabc"`, nil)
	require.Never(t, func() bool { return len(codec.unsubscribes()) > 0 }, 300*time.Millisecond, 10*time.Millisecond,
		"a late reply ended the live subscription that goes by the same id")
}

// testHandler is a client handler with a clock the test moves and a record of every
// unsubscribe it hands off.
func testHandler(t *testing.T) (h *handler, now *time.Time, ended *[]string) {
	t.Helper()
	h = newHandler(context.Background(), newReplyRaceCodec(), randomIDGenerator(), new(serviceRegistry))
	clock := time.Unix(1_700_000_000, 0)
	h.now = func() time.Time { return clock }
	var sent []string
	h.endOnNode = func(method string, params interface{}) bool {
		raw, err := json.Marshal(params)
		require.NoError(t, err)
		sent = append(sent, method+" "+string(raw))
		return true
	}
	return h, &clock, &sent
}

func gaveUpSubscribeOp(id string) *requestOp {
	op := newRequestOp([]json.RawMessage{json.RawMessage(id)})
	op.sub = &ClientSubscription{}
	op.nodeUnsub = nodeUnsubscribe{method: "eth_unsubscribe"}
	return op
}

// TestLateReply_TheRecordExpires: a reply later than gaveUpSubscribeTTL is not read as the
// subscribe's.
func TestLateReply_TheRecordExpires(t *testing.T) {
	h, now, ended := testHandler(t)
	for _, id := range []string{`1`, `2`} {
		op := gaveUpSubscribeOp(id)
		h.addRequestOp(op)
		h.giveUpRequestOp(op)
	}

	*now = now.Add(gaveUpSubscribeTTL - time.Second)
	h.handleResponse(&JsonrpcMessage{Version: Vsn, ID: json.RawMessage(`1`), Result: json.RawMessage(`"0xa"`)})
	require.Equal(t, []string{`eth_unsubscribe ["0xa"]`}, *ended)

	*now = now.Add(2 * time.Second)
	h.handleResponse(&JsonrpcMessage{Version: Vsn, ID: json.RawMessage(`2`), Result: json.RawMessage(`"0xb"`)})
	require.Equal(t, []string{`eth_unsubscribe ["0xa"]`}, *ended, "an expired record ended a subscription")
}

// TestLateReply_TheRecordIsBounded: a connection never holds more than gaveUpSubscribeLimit
// records. At the limit the record that expires first goes.
func TestLateReply_TheRecordIsBounded(t *testing.T) {
	h, now, ended := testHandler(t)
	for i := 0; i < gaveUpSubscribeLimit+50; i++ {
		*now = now.Add(time.Millisecond)
		op := gaveUpSubscribeOp(fmt.Sprint(i))
		h.addRequestOp(op)
		h.giveUpRequestOp(op)
		require.LessOrEqual(t, len(h.gaveUp), gaveUpSubscribeLimit)
	}
	require.Len(t, h.gaveUp, gaveUpSubscribeLimit)
	require.Empty(t, h.respWait)

	h.handleResponse(&JsonrpcMessage{Version: Vsn, ID: json.RawMessage(`0`), Result: json.RawMessage(`"0xa"`)})
	require.Empty(t, *ended, "the oldest record outlived the limit")
	last := fmt.Sprint(gaveUpSubscribeLimit + 49)
	h.handleResponse(&JsonrpcMessage{Version: Vsn, ID: json.RawMessage(last), Result: json.RawMessage(`"0xb"`)})
	require.Equal(t, []string{`eth_unsubscribe ["0xb"]`}, *ended)
}

// TestLateReply_AReplyThatCameInTimeLeavesNoRecord: once a reply has arrived, wait ends its
// subscription (endUnclaimedSubscription). A record as well would read a repeat of that
// reply as late and tell the node a second time.
func TestLateReply_AReplyThatCameInTimeLeavesNoRecord(t *testing.T) {
	h, _, _ := testHandler(t)
	op := gaveUpSubscribeOp(`1`)
	h.addRequestOp(op)
	delete(h.respWait, `1`) // handleResponse took the reply
	h.giveUpRequestOp(op)
	require.Empty(t, h.gaveUp)
}

// TestDerivedNodeUnsubscribeMethod pins the names Subscribe derives an unsubscribe from when
// its caller names none.
func TestDerivedNodeUnsubscribeMethod(t *testing.T) {
	for _, tc := range []struct {
		subscribe  string
		tendermint bool
		want       string
	}{
		{"eth_subscribe", false, "eth_unsubscribe"},
		{"pathfinder_subscribe", false, "pathfinder_unsubscribe"},
		{"subscribe", true, "unsubscribe"},
		{"subscribe", false, ""},
		{"eth_subscribe", true, ""},
		{"accountSubscribe", false, "accountUnsubscribe"},
		{"slotSubscribe", false, "slotUnsubscribe"},
		{"chain_subscribeNewHeads", false, "chain_unsubscribeNewHeads"},
		{"chain_subscribeFinalizedHeads", false, "chain_unsubscribeFinalizedHeads"},
		{"state_subscribeStorage", false, "state_unsubscribeStorage"},
		{"state_subscribeRuntimeVersion", false, "state_unsubscribeRuntimeVersion"},
		{"author_submitAndWatchExtrinsic", false, "author_unwatchExtrinsic"},
		{"chainHead_v1_follow", false, ""},
		{"transactionWatch_v1_submitAndWatch", false, ""},
		{"Filecoin.ChainNotify", false, ""},
		{"Subscribe", false, ""},
		{"_subscribe", false, ""},
		{"chain_subscribe_x", false, ""},
		{"chain_subscribex", false, ""},
	} {
		require.Equal(t, tc.want, derivedNodeUnsubscribeMethod(tc.subscribe, tc.tendermint), "%s (tendermint %v)", tc.subscribe, tc.tendermint)
	}
}
