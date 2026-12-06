package rpcclient

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestTendermintQuery_ALateReplyNeverEndsAQueryAnotherSubscriptionHolds: a Tendermint unsubscribe
// names the query, so the node ends every subscription to it. Subscribe A to q gives up, and a
// fake node answers it late. While subscribe B to the same q waits for its reply, or once it is
// live, the node receives no unsubscribe for q. With no other holder, it receives one.
func TestTendermintQuery_ALateReplyNeverEndsAQueryAnotherSubscriptionHolds(t *testing.T) {
	const query = "tm.event='NewBlock'"
	want := `unsubscribe {"query":"tm.event='NewBlock'"}`
	subscribe := subscribeWith(map[string]interface{}{"query": query})

	for _, tc := range []struct {
		name    string
		other   bool // subscribe B to q is sent before A's late reply
		bLive   bool // B's reply comes before A's late reply
		wantEnd bool
	}{
		{"AnotherSubscribeInFlight", true, false, false},
		{"AnotherSubscriptionLive", true, true, false},
		{"NoOtherHolder", false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			codec, client := newWithholdingClient(t)
			idA := giveUpOnSubscribe(t, codec, "subscribe", 0, func(ctx context.Context) error {
				return subscribe(ctx, client, "subscribe")
			})

			bDone := make(chan error, 1)
			if tc.other {
				go func() { bDone <- subscribe(context.Background(), client, "subscribe") }()
				idB := codec.sentRequest(t, "subscribe", 1)
				if tc.bLive {
					codec.sendReply(idB, `{}`, nil)
					select {
					case err := <-bDone:
						require.NoError(t, err)
					case <-time.After(5 * time.Second):
						t.Fatal("subscribe B never received its reply")
					}
				}
			}

			codec.sendReply(idA, `{}`, nil)
			if !tc.wantEnd {
				require.Never(t, func() bool { return len(codec.unsubscribes()) > 0 }, 300*time.Millisecond, 10*time.Millisecond,
					"the node was told to end a query another subscription on the connection holds")
				return
			}
			require.Eventually(t, func() bool { return len(codec.unsubscribes()) > 0 }, 5*time.Second, time.Millisecond,
				"the node is never told to end a query nobody holds")
			require.Never(t, func() bool { return len(codec.unsubscribes()) > 1 }, 300*time.Millisecond, 10*time.Millisecond,
				"the node is told more than once")
			require.Equal(t, []string{want}, codec.unsubscribes())
		})
	}
}

// TestTendermintQuery_AnUnclaimedSubscriptionIsEndedOnlyWithNoOtherHolder: a subscription whose
// reply came as its caller gave up is ended on the node when dispatch drops it, unless a
// subscribe to the same query on the connection still waits for its reply.
func TestTendermintQuery_AnUnclaimedSubscriptionIsEndedOnlyWithNoOtherHolder(t *testing.T) {
	const query = "tm.event='Tx'"
	for _, tc := range []struct {
		name     string
		inFlight bool
		want     []string
	}{
		{"AnotherSubscribeInFlight", true, nil},
		{"NoOtherHolder", false, []string{`unsubscribe {"query":"tm.event='Tx'"}`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _, ended := testHandler(t)
			if tc.inFlight {
				b := newRequestOp([]json.RawMessage{json.RawMessage(`2`)})
				b.sub = &ClientSubscription{}
				b.subId = query
				h.addRequestOp(b)
			}
			a := &ClientSubscription{subid: query, requestID: "1"}
			a.endOnNode = &pendingNodeEnd{method: "unsubscribe", params: map[string]interface{}{"query": query}, conn: h.conn}
			h.clientSubs[query] = a
			h.subsByRequestID[a.requestID] = a
			h.forgetClientSub(a)
			require.Equal(t, tc.want, *ended)
		})
	}
}

// TestTendermintQuery_ASubscriptionItsOwnerEndedHoldsNothing: a Tendermint subscription to q is
// answered and then ended by its owner, which drops its dispatch entry. A later subscribe to q
// gives up and is answered late: no subscription holds q any more, so the node receives one
// unsubscribe for it.
func TestTendermintQuery_ASubscriptionItsOwnerEndedHoldsNothing(t *testing.T) {
	const query = "tm.event='NewBlock'"
	codec, client := newWithholdingClient(t)
	ch := make(chan *JsonrpcMessage, 8)
	done := make(chan *ClientSubscription, 1)
	go func() {
		sub, _, err := client.Subscribe(context.Background(), nil, "subscribe", ch, map[string]interface{}{"query": query})
		require.NoError(t, err)
		done <- sub
	}()
	codec.sendReply(codec.sentRequest(t, "subscribe", 0), `{}`, nil)
	var owned *ClientSubscription
	select {
	case owned = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the first subscribe never received its reply")
	}
	owned.Unsubscribe()

	idLate := giveUpOnSubscribe(t, codec, "subscribe", 1, func(ctx context.Context) error {
		return subscribeWith(map[string]interface{}{"query": query})(ctx, client, "subscribe")
	})
	codec.sendReply(idLate, `{}`, nil)
	require.Eventually(t, func() bool { return len(codec.unsubscribes()) == 1 }, 5*time.Second, time.Millisecond,
		"a subscription its owner ended still held the query")
	require.Equal(t, []string{`unsubscribe {"query":"tm.event='NewBlock'"}`}, codec.unsubscribes())
}
