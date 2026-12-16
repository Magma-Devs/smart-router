package rpcclient

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// sendPush hands the client one push frame from the node, in a read of its own.
func (c *replyRaceCodec) sendPush(method, subscription string) {
	c.incoming <- []*JsonrpcMessage{subscriptionPush(method, subscription)}
}

func subscriptionPush(method, subscription string) *JsonrpcMessage {
	return &JsonrpcMessage{
		Version: Vsn,
		Method:  method,
		Params:  json.RawMessage(`{"subscription":` + subscription + `,"result":{}}`),
	}
}

// TestOrphanPush_ASubscribeAnsweredTwoMinutesAfterItsCallerGaveUpIsEndedByItsPushes: a
// subscribe's caller gives up, and the node answers it two minutes later, past the record
// giveUpRequestOp keeps. The reply opens a subscription nobody holds, and the node pushes on
// it. The first push has the node told to end it, once, however many pushes follow.
func TestOrphanPush_ASubscribeAnsweredTwoMinutesAfterItsCallerGaveUpIsEndedByItsPushes(t *testing.T) {
	h, now, ended := testHandler(t)
	op := gaveUpSubscribeOp(`1`)
	op.nodeUnsub.subscribeMethod = "eth_subscribe"
	h.addRequestOp(op)
	h.giveUpRequestOp(op)

	*now = now.Add(2 * time.Minute)
	h.handleMsg(&JsonrpcMessage{Version: Vsn, ID: json.RawMessage(`1`), Result: json.RawMessage(`"0xabc"`)})
	require.Empty(t, *ended, "the reply is past the record, so the reply alone tells the node nothing")

	for i := 0; i < 3; i++ {
		h.handleMsg(subscriptionPush("eth_subscription", `"0xabc"`))
	}
	require.Equal(t, []string{`eth_unsubscribe ["0xabc"]`}, *ended)
}

// TestOrphanPush_TheNodeIsToldToEndASubscriptionNobodyHolds runs a fake node that never
// answers a subscribe in time: its caller gives up, and the node then pushes on the
// subscription it opened. The node receives one unsubscribe, named for the push's method or
// by the method the subscribe's caller named for it.
func TestOrphanPush_TheNodeIsToldToEndASubscriptionNobodyHolds(t *testing.T) {
	for _, tc := range []struct {
		name, method string
		subscribe    func(ctx context.Context, c *Client, method string) error
		push, id     string
		want         string // the unsubscribe the node receives, "" for none
	}{
		{"EVM", "eth_subscribe", subscribeWith([]interface{}{"newHeads"}), "eth_subscription", `"0xabc"`, `eth_unsubscribe ["0xabc"]`},
		{"Solana", "accountSubscribe", subscribeWith([]interface{}{"acct"}), "accountNotification", `7`, `accountUnsubscribe [7]`},
		{"NamedByTheCaller", "foo_subscribe", subscribeNaming("foo_unfollow", []interface{}{"x"}), "foo_subscription", `"f1"`, `foo_unfollow ["f1"]`},
		{"NoneNamedByTheCaller", "eth_subscribe", subscribeNaming("", []interface{}{"newHeads"}), "eth_subscription", `"0xabc"`, ""},
		{"APushWithNoUnsubscribe", "chain_subscribeNewHeads", subscribeWith(nil), "chain_newHead", `"h1"`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			codec, client := newWithholdingClient(t)
			giveUpOnSubscribe(t, codec, tc.method, 0, func(ctx context.Context) error {
				return tc.subscribe(ctx, client, tc.method)
			})
			for i := 0; i < 3; i++ {
				codec.sendPush(tc.push, tc.id)
			}

			if tc.want == "" {
				require.Never(t, func() bool { return len(codec.unsubscribes()) > 0 }, 300*time.Millisecond, 10*time.Millisecond,
					"the node is told to end a subscription with no unsubscribe for it")
				return
			}
			require.Eventually(t, func() bool { return len(codec.unsubscribes()) > 0 }, 5*time.Second, time.Millisecond,
				"the node is never told to end a subscription nobody holds")
			require.Never(t, func() bool { return len(codec.unsubscribes()) > 1 }, 300*time.Millisecond, 10*time.Millisecond,
				"the node is told more than once")
			require.Equal(t, []string{tc.want}, codec.unsubscribes())
		})
	}
}

// TestOrphanPush_APushBeforeItsSubscribesReplyIsNotEnded: a node can push on a fresh
// subscription before it answers the subscribe. Those pushes name an id no subscription holds
// yet, and the subscribe is still waiting for its reply, so the node is told nothing. Once
// the reply comes, the pushes reach the subscription.
func TestOrphanPush_APushBeforeItsSubscribesReplyIsNotEnded(t *testing.T) {
	codec, client := newWithholdingClient(t)
	ch := make(chan *JsonrpcMessage, 8)
	type result struct {
		sub *ClientSubscription
		err error
	}
	done := make(chan result, 1)
	go func() {
		sub, _, err := client.Subscribe(context.Background(), nil, "eth_subscribe", ch, []interface{}{"newHeads"})
		done <- result{sub, err}
	}()
	id := codec.sentRequest(t, "eth_subscribe", 0)
	codec.sendPush("eth_subscription", `"0xabc"`)
	codec.sendPush("eth_subscription", `"0xabc"`)
	codec.sendReply(id, `"0xabc"`, nil)

	var got result
	select {
	case got = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the subscribe never received its reply")
	}
	require.NoError(t, got.err)
	t.Cleanup(got.sub.Unsubscribe)

	codec.sendPush("eth_subscription", `"0xabc"`)
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("a push after the reply never reached the subscription")
	}
	require.Never(t, func() bool { return len(codec.unsubscribes()) > 0 }, 300*time.Millisecond, 10*time.Millisecond,
		"a push that came before its subscribe's reply had the node end the subscription")
}

// TestOrphanPush_PushesAfterTheOwnerEndedASubscriptionAreNotEnded: a node goes on pushing for
// a moment after it is told to end a subscription, and a node that reuses ids can give that
// id to the next subscription. A push that trails the owner's end has the node told nothing.
func TestOrphanPush_PushesAfterTheOwnerEndedASubscriptionAreNotEnded(t *testing.T) {
	h, _, ended := testHandler(t)
	sub := &ClientSubscription{subid: "0xabc", requestID: "1"}
	h.clientSubs[sub.subid] = sub
	h.subsByRequestID[sub.requestID] = sub
	h.forgetClientSub(sub)

	h.handleMsg(subscriptionPush("eth_subscription", `"0xabc"`))
	h.handleMsg(subscriptionPush("eth_subscription", `"0xabc"`))
	require.Empty(t, *ended, "a push that trails the owner's end had the node told again")

	h.handleMsg(subscriptionPush("eth_subscription", `"0xdef"`))
	require.Equal(t, []string{`eth_unsubscribe ["0xdef"]`}, *ended, "a subscription nobody ever held is ended")
}

// TestOrphanPush_ALateReplyAndItsPushesTellTheNodeOnce: a late reply inside the record has
// the node told, and the pushes that follow before the node acts on it tell it nothing more.
func TestOrphanPush_ALateReplyAndItsPushesTellTheNodeOnce(t *testing.T) {
	h, _, ended := testHandler(t)
	op := gaveUpSubscribeOp(`1`)
	op.nodeUnsub.subscribeMethod = "eth_subscribe"
	h.addRequestOp(op)
	h.giveUpRequestOp(op)

	h.handleMsg(&JsonrpcMessage{Version: Vsn, ID: json.RawMessage(`1`), Result: json.RawMessage(`"0xabc"`)})
	h.handleMsg(subscriptionPush("eth_subscription", `"0xabc"`))
	require.Equal(t, []string{`eth_unsubscribe ["0xabc"]`}, *ended)
}

// TestOrphanPush_TheAskedSetIsBounded: a connection remembers at most orphanAskedLimit ids it
// told the node to end; past it the oldest goes. The pushes come a second apart, inside the rate.
func TestOrphanPush_TheAskedSetIsBounded(t *testing.T) {
	h, now, ended := testHandler(t)
	for i := 0; i <= orphanAskedLimit; i++ {
		*now = now.Add(time.Second)
		h.handleMsg(subscriptionPush("accountNotification", strconv.Itoa(i)))
	}
	require.Len(t, *ended, orphanAskedLimit+1)
	require.Len(t, h.asked, orphanAskedLimit)
	require.Len(t, h.askedOrder, orphanAskedLimit)
	h.handleMsg(subscriptionPush("accountNotification", strconv.Itoa(orphanAskedLimit)))
	require.Len(t, *ended, orphanAskedLimit+1, "the newest id was asked twice")
}

// TestOrphanPush_APushTheClientCouldNotSendForIsAskedAgain: with nodeUnsubscribeLimit
// unsubscribes already in flight, the client sends nothing and records nothing, so the next
// push for the id asks again.
func TestOrphanPush_APushTheClientCouldNotSendForIsAskedAgain(t *testing.T) {
	h, _, ended := testHandler(t)
	send := h.endOnNode
	full := true
	h.endOnNode = func(method string, params interface{}) bool {
		if full {
			return false
		}
		return send(method, params)
	}
	h.handleMsg(subscriptionPush("eth_subscription", `"0xabc"`))
	require.Empty(t, *ended)
	full = false
	h.handleMsg(subscriptionPush("eth_subscription", `"0xabc"`))
	require.Equal(t, []string{`eth_unsubscribe ["0xabc"]`}, *ended)

	c := &Client{}
	c.nodeUnsubs.Store(nodeUnsubscribeLimit)
	require.False(t, c.startNodeUnsubscribe(nil, "eth_unsubscribe", []interface{}{"0xabc"}), "an unsubscribe past the limit was started")
	require.EqualValues(t, nodeUnsubscribeLimit, c.nodeUnsubs.Load())
}

// TestOrphanPush_EachLateReplyForAReusedKeyTellsTheNode: a Tendermint subscription is named by
// its query, which every subscribe to that query reuses. Each late reply for it opened a
// subscription of its own, so each has the node told, whether the node was told for the query
// before or its owner ended a subscription to it.
func TestOrphanPush_EachLateReplyForAReusedKeyTellsTheNode(t *testing.T) {
	h, _, ended := testHandler(t)
	const query = "tm.event='NewBlock'"
	want := `unsubscribe {"query":"tm.event='NewBlock'"}`
	lateReply := func(id string) {
		op := newRequestOp([]json.RawMessage{json.RawMessage(id)})
		op.sub = &ClientSubscription{}
		op.subId = query
		op.nodeUnsub = nodeUnsubscribe{method: "unsubscribe", query: query, subscribeMethod: "subscribe"}
		h.addRequestOp(op)
		h.giveUpRequestOp(op)
		h.handleResponse(&JsonrpcMessage{Version: Vsn, ID: json.RawMessage(id), Result: json.RawMessage(`{}`)})
	}

	lateReply(`1`)
	lateReply(`2`)
	require.Equal(t, []string{want, want}, *ended)

	owned := &ClientSubscription{subid: query, requestID: "3"}
	h.clientSubs[query] = owned
	h.subsByRequestID[owned.requestID] = owned
	h.forgetClientSub(owned)
	lateReply(`4`)
	require.Equal(t, []string{want, want, want}, *ended)
}

// TestOrphanPush_TheRateIsBoundedPerConnection: a node pushes on 100 ids nobody holds within one
// second, and answers every unsubscribe at once (endOnNode never refuses). The connection sends
// orphanPushUnsubscribesPerSecond unsubscribes in that second. A push past the rate records
// nothing, so the same pushes a second later have the next ids told.
func TestOrphanPush_TheRateIsBoundedPerConnection(t *testing.T) {
	h, now, ended := testHandler(t)
	pushAll := func() {
		for i := 0; i < 100; i++ {
			h.handleMsg(subscriptionPush("eth_subscription", strconv.Quote("0x"+strconv.Itoa(i))))
		}
	}
	pushAll()
	require.Len(t, *ended, orphanPushUnsubscribesPerSecond)
	require.Len(t, h.asked, orphanPushUnsubscribesPerSecond, "a push past the rate was recorded")

	*now = now.Add(999 * time.Millisecond)
	pushAll()
	require.Len(t, *ended, orphanPushUnsubscribesPerSecond, "the second is not over")

	*now = now.Add(time.Millisecond)
	pushAll()
	require.Len(t, *ended, 2*orphanPushUnsubscribesPerSecond)
	require.Equal(t, `eth_unsubscribe ["0x8"]`, (*ended)[orphanPushUnsubscribesPerSecond], "the next second tells the next id")

	op := gaveUpSubscribeOp(`1`)
	h.addRequestOp(op)
	h.giveUpRequestOp(op)
	h.handleMsg(&JsonrpcMessage{Version: Vsn, ID: json.RawMessage(`1`), Result: json.RawMessage(`"0xlate"`)})
	require.Len(t, *ended, 2*orphanPushUnsubscribesPerSecond+1, "a recorded late reply is the router's own subscribe, outside the push rate")
}

// TestOrphanPush_AnOverlongIDIsNotEnded: a push naming an id longer than orphanIDMaxLen has the
// node told nothing, and the connection remembers nothing for it.
func TestOrphanPush_AnOverlongIDIsNotEnded(t *testing.T) {
	h, _, ended := testHandler(t)
	long := strings.Repeat("a", orphanIDMaxLen+1)
	h.handleMsg(subscriptionPush("eth_subscription", strconv.Quote(long)))
	require.Empty(t, *ended)
	require.Empty(t, h.asked)

	h.handleMsg(subscriptionPush("eth_subscription", strconv.Quote(long[1:])))
	require.Equal(t, []string{`eth_unsubscribe ["` + long[1:] + `"]`}, *ended)
}

// TestOrphanPush_TheUnsubscribeGoesOnlyOverTheConnectionThatSawThePush: a client redials, and
// an unsubscribe started for the old connection is never written on the new one, where the id
// can name a live subscription. Over the connection it was started for, it is written.
func TestOrphanPush_TheUnsubscribeGoesOnlyOverTheConnectionThatSawThePush(t *testing.T) {
	codec, client := newWithholdingClient(t)
	replaced := newReplyRaceCodec()

	done := make(chan struct{})
	go func() {
		defer close(done)
		client.unsubscribeOnNode(replaced, "eth_unsubscribe", []interface{}{"0xabc"})
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("an unsubscribe for a replaced connection waited")
	}
	require.Empty(t, codec.unsubscribes(), "an unsubscribe for a replaced connection was written on the current one")

	require.True(t, client.startNodeUnsubscribe(codec, "eth_unsubscribe", []interface{}{"0xabc"}))
	require.Eventually(t, func() bool { return len(codec.unsubscribes()) == 1 }, 5*time.Second, time.Millisecond,
		"an unsubscribe for the current connection was not written")
}
