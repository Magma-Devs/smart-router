package rpcsmartrouter

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// MAG-6553: a gRPC stream opens without waiting on the node, so a node refuses a replacement with
// the status it ends the new stream with, not by failing the open. These tests hold that refusal to
// the replacement hold-off a refused WebSocket subscribe gets (830-18), and pin where the gRPC side
// clears that hold-off: a stream's first message on the url.

// replacementHoldoffHarness is a feed whose stream is live on a url out of rotation (out), with one
// url in rotation (in) for its replacements, and a clock the replacement hold-off reads.
type replacementHoldoffHarness struct {
	t       *testing.T
	manager *DirectGRPCSubscriptionManager
	out, in *common.NodeUrl
	clock   *movableClock
}

// newReplacementHoldoffHarness opens the feed's first stream on out, a node that sends one message
// and holds the stream, and takes out out of rotation. in runs script on every stream opened on it.
func newReplacementHoldoffHarness(t *testing.T, script func(n int, stream grpc.ServerStream) error) (*replacementHoldoffHarness, *scriptedStreamNode) {
	t.Helper()
	outNode := startScriptedStreamNode(t, func(_ int, stream grpc.ServerStream) error { return sendOnceAndHold(t, stream, "out") })
	inNode := startScriptedStreamNode(t, script)
	manager := newGRPCFailoverManager(t, []string{outNode.addr, inNode.addr}, nil)
	h := &replacementHoldoffHarness{
		t:       t,
		manager: manager,
		out:     &common.NodeUrl{Url: "grpc://" + outNode.addr},
		in:      &common.NodeUrl{Url: "grpc://" + inNode.addr},
		clock:   withReplacementClock(&manager.subscriptionEndpoints),
	}
	first := subscribeHostWith(t, manager, "h", spectypes.SpecCategory{HangingApi: true})
	require.Equal(t, "out", awaitStreamPayload(t, first), "premise: the feed's stream is live on the first url")
	ranks := map[string]int{h.out.Url: inRotationRank + 2}
	manager.SetURLLendRank(func(url string) int { return ranks[url] })
	return h, inNode
}

// join subscribes a new client to the feed and requires it to be served at once by the stream on
// the url out of rotation, then waits until no open is in flight.
func (h *replacementHoldoffHarness) join(uid string) {
	h.t.Helper()
	message := newGrpcSubscriptionMessageWithCategory(h.t, []byte(`{"host":"h"}`), spectypes.SpecCategory{HangingApi: true})
	_, _, err := h.manager.StartSubscription(context.Background(), message, "dapp", "2.2.2.2", uid, nil)
	require.NoError(h.t, err, uid)
	require.Equal(h.t, h.out.Url, grpcEndpointOfClient(h.manager, h.manager.ClientKey("dapp", "2.2.2.2", uid)),
		"%s is served at once by the displaced stream", uid)
	require.Eventually(h.t, func() bool { return grpcNoOpenInFlight(h.manager) }, 5*time.Second, 5*time.Millisecond)
}

// noLiveStreamOn waits until no live stream for the feed is open on url.
func (h *replacementHoldoffHarness) noLiveStreamOn(url string) {
	h.t.Helper()
	paramsKey, _ := subscriptionParamsKey(h.t, h.manager, "h")
	require.Eventually(h.t, func() bool { return !h.manager.liveStreamIsOn(paramsKey, url) }, 5*time.Second, 5*time.Millisecond,
		"the replacement the node ended is still live")
}

// TestGRPCJoin_AReplacementTheNodeEndsBeforeItsFirstMessageHoldsItsUrlOff: the url in rotation
// accepts each replacement's stream and ends it with a status before its first message, as a node
// refuses a stream. That is the replacement's attempt failing, as a refused dial is, so no
// replacement goes to the url again until the probe backoff ends. Before, the open counted as the
// replacement's success, and each client arriving after the stream ended sent the url another
// replacement: an attempt per client, where main sent none.
func TestGRPCJoin_AReplacementTheNodeEndsBeforeItsFirstMessageHoldsItsUrlOff(t *testing.T) {
	for _, code := range []codes.Code{
		codes.PermissionDenied, // a refusal of the router's key: the stream ends with it
		codes.Unimplemented,    // the node's claim about itself
	} {
		t.Run(code.String(), func(t *testing.T) {
			h, in := newReplacementHoldoffHarness(t, func(_ int, _ grpc.ServerStream) error {
				return status.Error(code, "refused")
			})
			joinInTurn := func(n int, name string) {
				t.Helper()
				for i := range n {
					h.join(fmt.Sprintf("%s-%d", name, i))
					h.noLiveStreamOn(h.in.Url)
				}
			}

			joinInTurn(5, "held")
			require.Equal(t, int32(1), in.opened.Load(), "one replacement, then the url is held off for replacements")

			h.clock.advance(pastHoldoff(1))
			joinInTurn(1, "after-30s")
			require.Equal(t, int32(2), in.opened.Load(), "once the hold-off ended, the next client's replacement tried again")

			h.clock.advance(pastHoldoff(1))
			joinInTurn(2, "within-60s")
			require.Equal(t, int32(2), in.opened.Load(), "the second failure held the url off for 60 s")
		})
	}
}

// A replacement's stream the node ends once it has stayed up for restoreStableAfter was accepted: a
// quiet feed can go minutes without a message, so its end is the stream failing after it opened,
// which a restore is for, not the replacement's attempt failing. The url is not held off for it.
// The restored stream sends nothing, so no first message clears a hold-off that was recorded.
func TestGRPCJoin_AReplacementThatStayedUpIsNotAFailedAttempt(t *testing.T) {
	end := make(chan struct{})
	h, in := newReplacementHoldoffHarness(t, func(n int, stream grpc.ServerStream) error {
		if n > 1 {
			<-stream.Context().Done()
			return nil
		}
		select {
		case <-end:
			return status.Error(codes.Unavailable, "max connection age reached")
		case <-stream.Context().Done():
			return nil
		}
	})
	h.manager.restoreStableAfter = 200 * time.Millisecond

	h.join("joiner")
	awaitGRPCReplacementOn(t, h.manager, h.in.Url)
	time.Sleep(2 * h.manager.restoreStableAfter)
	close(end)
	require.Eventually(t, func() bool { return in.opened.Load() == 2 }, 5*time.Second, 5*time.Millisecond, "the replacement was never restored")
	require.False(t, h.manager.replacementHoldoffs().HeldOff(h.in.Url, h.in.Url), "a replacement that stayed up held its url off")
}

// TestGRPCJoin_AStreamsFirstMessageClearsTheReplacementHoldOff pins where the gRPC side clears a
// url's replacement hold-off. A gRPC stream opens without the node's answer, so the open says
// nothing about the url: its strikes stand while the stream is silent, and its first message clears
// them, as an answered subscribe does on the WebSocket side. A replacement's stream and a client's
// own stream clear them alike.
func TestGRPCJoin_AStreamsFirstMessageClearsTheReplacementHoldOff(t *testing.T) {
	strike := func(h *replacementHoldoffHarness) {
		t.Helper()
		h.manager.replacementHoldoffs().RecordRateLimit(h.in.Url, h.in.Url, 0)
		h.clock.advance(pastHoldoff(1))
		require.False(t, h.manager.replacementHoldoffs().HeldOff(h.in.Url, h.in.Url), "premise: the hold-off ran out")
	}
	// strikesStood reports whether the url's earlier strike still stands: the next failure holds it
	// off for 60 s, not 30 s. It records that failure.
	strikesStood := func(h *replacementHoldoffHarness) bool {
		return h.manager.replacementHoldoffs().RecordRateLimit(h.in.Url, h.in.Url, 0) > holdoff.InitialHoldoff
	}

	t.Run("a replacement's stream that has sent nothing clears nothing", func(t *testing.T) {
		h, _ := newReplacementHoldoffHarness(t, func(_ int, stream grpc.ServerStream) error {
			<-stream.Context().Done()
			return nil
		})
		strike(h)
		h.join("joiner")
		awaitGRPCReplacementOn(t, h.manager, h.in.Url)
		require.True(t, strikesStood(h), "the stream's open cleared the url's strikes")
	})

	t.Run("a replacement's first message clears them", func(t *testing.T) {
		speak := make(chan struct{})
		h, _ := newReplacementHoldoffHarness(t, func(_ int, stream grpc.ServerStream) error {
			<-speak
			return sendOnceAndHold(t, stream, "in")
		})
		strike(h)
		h.join("joiner")
		awaitGRPCReplacementOn(t, h.manager, h.in.Url)
		// A client joins the replacement, so the test sees its first message arrive.
		later := subscribeHostWithUID(t, h.manager, "h", "later")
		close(speak)
		require.Equal(t, "in", awaitStreamPayload(t, later))
		require.False(t, strikesStood(h), "the replacement's first message left the url's strikes standing")
	})

	t.Run("a client's own stream's first message clears them too", func(t *testing.T) {
		var speak atomic.Bool
		h, _ := newReplacementHoldoffHarness(t, func(_ int, stream grpc.ServerStream) error {
			for !speak.Load() {
				select {
				case <-stream.Context().Done():
					return nil
				case <-time.After(5 * time.Millisecond):
				}
			}
			return sendOnceAndHold(t, stream, "own")
		})
		strike(h)
		// Another feed, with no live stream: the client's own stream opens on the url in rotation.
		own := subscribeHostWithUID(t, h.manager, "other", "own")
		speak.Store(true)
		require.Equal(t, "own", awaitStreamPayload(t, own))
		require.False(t, strikesStood(h), "a client's first message on the url left its strikes standing")
	})
}

// subscribeHostWithUID is subscribeHostWith from the client stream uid.
func subscribeHostWithUID(t *testing.T, manager *DirectGRPCSubscriptionManager, host, uid string) <-chan *pairingtypes.RelayReply {
	t.Helper()
	message := newGrpcSubscriptionMessageWithCategory(t, []byte(`{"host":"`+host+`"}`), spectypes.SpecCategory{HangingApi: true})
	_, replies, err := manager.StartSubscription(context.Background(), message, "dapp", "3.3.3.3", uid, nil)
	require.NoError(t, err)
	return replies
}
