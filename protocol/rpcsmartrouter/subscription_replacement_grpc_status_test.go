package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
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

// feedOf is the feed a request naming host subscribes to.
func feedOf(t *testing.T, manager *DirectGRPCSubscriptionManager, host string) subscriptionFeed {
	t.Helper()
	paramsKey, _ := subscriptionParamsKey(t, manager, host)
	return subscriptionFeed{method: streamingMethodPath, params: paramsKey}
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
// accepts each replacement's stream and ends it before its first message, as a node refuses a stream.
// That is the replacement's attempt failing, as a refused dial is, so no replacement goes to the url
// again until the probe backoff ends. Before, the open counted as the replacement's success, and each
// client arriving after the stream ended sent the url another replacement.
//
// Whatever the node ends it with. OK and CANCELLED are not a client's attempt failing
// (streamEndIsAttemptFailure), but a replacement that ended with either served nobody.
func TestGRPCJoin_AReplacementTheNodeEndsBeforeItsFirstMessageHoldsItsUrlOff(t *testing.T) {
	for _, code := range []codes.Code{
		codes.PermissionDenied, // a refusal of the router's key: the stream ends with it
		codes.NotFound,         // a refusal of this request
		codes.Unimplemented,    // the node's claim about itself
		codes.Unavailable,      // the node's own failure, which a restore is for
		codes.OK,               // the node closed the stream as if it were complete
		codes.Canceled,         // the node, or a proxy before it, reset the stream
	} {
		t.Run(code.String(), func(t *testing.T) {
			h, in := newReplacementHoldoffHarness(t, func(_ int, _ grpc.ServerStream) error {
				return status.Error(code, "refused") // nil for OK
			})
			// Each replacement is one stream: what a restore sends the url is not what is counted here.
			h.manager.maxRestoresWithoutProgress = 0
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

// TestGRPCLeftRotation_ClientsStayWhileTheUrlInRotationEndsReplacements: the clients on a url out of
// rotation are ended after its grace while another url can take them (MAG-5868), and a url whose
// replacement just failed cannot (anotherURLTakesASubscription). Before, a gRPC replacement the node
// ended was no failure, so the router ended the clients of the one stream that served them, for them
// to subscribe again on a url that serves nobody.
func TestGRPCLeftRotation_ClientsStayWhileTheUrlInRotationEndsReplacements(t *testing.T) {
	for _, code := range []codes.Code{codes.PermissionDenied, codes.Unavailable, codes.OK, codes.Canceled} {
		t.Run(code.String(), func(t *testing.T) {
			h, in := newReplacementHoldoffHarness(t, func(_ int, _ grpc.ServerStream) error {
				return status.Error(code, "refused") // nil for OK
			})
			h.manager.maxRestoresWithoutProgress = 0
			h.join("trigger")
			h.noLiveStreamOn(h.in.Url)
			require.Equal(t, int32(1), in.opened.Load(), "premise: the url in rotation ended one replacement")

			// One grace that ends within the hold-off, and one that begins past it.
			const grace = holdoff.InitialHoldoff / 2
			probeCycle := func() int { return h.manager.EndSubscriptionsOutOfRotation(h.clock.Now(), grace) }
			require.Zero(t, probeCycle())
			h.clock.advance(grace)
			require.Zero(t, probeCycle(), "the only url in rotation just ended a replacement: the clients stay where they are served")

			// The control: with nothing left that says the url cannot take them, they are ended as before.
			h.clock.advance(pastHoldoff(1) - grace)
			require.Zero(t, probeCycle(), "the grace starts once the hold-off ended")
			h.clock.advance(grace)
			require.Equal(t, 1, probeCycle())
		})
	}
}

// twoFeedHarness is two feeds of one method, "refused" and "served", each live on a url out of
// rotation (out). The one url in rotation (in) serves the second, and ends every stream for the first
// with a status of the test's choice.
type twoFeedHarness struct {
	t             *testing.T
	manager       *DirectGRPCSubscriptionManager
	in            *restoreUpstream
	outURL, inURL string
	clock         *movableClock
}

func newTwoFeedHarness(t *testing.T, refusal codes.Code) *twoFeedHarness {
	t.Helper()
	out, in := startRestoreUpstream(t), startRestoreUpstream(t)
	in.reject("refused", refusal)
	manager := newGRPCFailoverManager(t, []string{out.addr, in.addr}, nil)
	manager.maxRestoresWithoutProgress = 0 // a replacement is one stream
	h := &twoFeedHarness{
		t: t, manager: manager, in: in, outURL: "grpc://" + out.addr, inURL: "grpc://" + in.addr,
		clock: withReplacementClock(&manager.subscriptionEndpoints),
	}
	for _, feed := range []string{"refused", "served"} {
		subscribeHostWith(t, manager, feed, spectypes.SpecCategory{HangingApi: true})
		require.Equal(t, h.outURL, h.urlOfFirst(feed), "premise: each feed's stream is live on the first url")
	}
	ranks := map[string]int{h.outURL: inRotationRank + 2}
	manager.SetURLLendRank(func(url string) int { return ranks[url] })
	return h
}

// urlOfFirst is the url feed's first client is on, "" once its stream ended.
func (h *twoFeedHarness) urlOfFirst(feed string) string {
	return grpcEndpointOfClient(h.manager, h.manager.ClientKey("dapp", "1.1.1.1", "conn-"+feed))
}

// join subscribes a new client to feed and returns the url it is on, once no open is in flight and
// the stream in ended for the refused feed is gone.
func (h *twoFeedHarness) join(feed, uid string) string {
	h.t.Helper()
	subscribeHostWithUID(h.t, h.manager, feed, uid)
	url := grpcEndpointOfClient(h.manager, h.manager.ClientKey("dapp", "3.3.3.3", uid))
	refused, _ := subscriptionParamsKey(h.t, h.manager, "refused")
	require.Eventually(h.t, func() bool {
		return grpcNoOpenInFlight(h.manager) && !h.manager.liveStreamIsOn(refused, h.inURL)
	}, 5*time.Second, 5*time.Millisecond)
	return url
}

// oneFeedsEnds are statuses a node ends a feed's stream with that say nothing of the node's other feeds:
// it refused what the request asks for, or closed the stream without a word (refusedFeeds).
var oneFeedsEnds = []codes.Code{codes.NotFound, codes.OK, codes.Canceled}

// TestGRPCJoin_AFeedTheUrlInRotationRefusesHoldsNoOtherFeedBack: a node that ended one feed's stream with
// a status that says nothing of the others may serve them, so another feed's replacement still opens
// there at once, and only the refused feed waits for its hold-off. Held off for every feed, the url took
// no replacement for as long as the refused feed's clients kept arriving, and the other feed's clients
// stayed on the url out of rotation beside a node that serves them.
func TestGRPCJoin_AFeedTheUrlInRotationRefusesHoldsNoOtherFeedBack(t *testing.T) {
	for _, code := range oneFeedsEnds {
		t.Run(code.String(), func(t *testing.T) {
			h := newTwoFeedHarness(t, code)
			require.Equal(t, h.outURL, h.join("refused", "refused-1"))
			require.Equal(t, 1, h.in.streamsOpened("refused"), "premise: the url in rotation ended the feed's replacement")

			require.Equal(t, h.outURL, h.join("served", "served-1"), "served at once by its live stream")
			require.Equal(t, h.inURL, h.join("served", "served-2"), "its replacement is open on the url in rotation")

			// The served feed's messages from the url clear nothing of what it said about the refused one.
			served, _ := subscriptionParamsKey(t, h.manager, "served")
			require.Eventually(t, func() bool {
				h.manager.lock.RLock()
				defer h.manager.lock.RUnlock()
				return h.manager.joinableSubscriptions[served].messageSeq.Load() > 0
			}, 5*time.Second, 5*time.Millisecond, "the replacement delivered nothing")
			require.Equal(t, h.outURL, h.join("refused", "refused-2"))
			require.Equal(t, 1, h.in.streamsOpened("refused"), "the refused feed's replacement waits for the hold-off")
			h.clock.advance(pastHoldoff(1))
			h.join("refused", "refused-3")
			require.Equal(t, 2, h.in.streamsOpened("refused"), "and tries again once it ended")
		})
	}
}

// TestGRPCLeftRotation_OnlyTheFeedTheUrlInRotationRefusesStays is the same rule for the clients
// already on the url out of rotation (MAG-5868): the served feed's are ended after the grace, for them
// to subscribe again on the url in rotation, and the refused feed's stay on the one stream that serves
// them. Held off for every feed, the url kept both on a node that may be frozen; not held off at all,
// it had both ended.
func TestGRPCLeftRotation_OnlyTheFeedTheUrlInRotationRefusesStays(t *testing.T) {
	for _, code := range oneFeedsEnds {
		t.Run(code.String(), func(t *testing.T) {
			h := newTwoFeedHarness(t, code)
			h.join("refused", "refused-1")
			require.Equal(t, 1, h.in.streamsOpened("refused"), "premise: the url in rotation ended the feed's replacement")

			const grace = holdoff.InitialHoldoff / 2 // it ends within the refused feed's hold-off
			require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(h.clock.Now(), grace))
			h.clock.advance(grace)
			require.Equal(t, 1, h.manager.EndSubscriptionsOutOfRotation(h.clock.Now(), grace))
			require.Empty(t, h.urlOfFirst("served"), "the url in rotation can take the served feed's clients")
			require.Equal(t, h.outURL, h.urlOfFirst("refused"), "and not the refused feed's")
			require.Equal(t, h.inURL, h.join("served", "served-again"), "the served feed's client subscribes again there")
		})
	}
}

// TestGRPCJoin_AUrlInRotationThatFailsOneFeedIsHeldOffForTheOthers: a node that failed, that refused the
// router itself, or that does not offer the method, would do the same to the next feed. So one ended
// replacement holds the url off for the other feeds of the method too: none is sent one, and none has
// its clients ended for a url that takes none of them (MAG-5868). Held off for the refused feed alone,
// each quiet feed had its clients ended again and again.
func TestGRPCJoin_AUrlInRotationThatFailsOneFeedIsHeldOffForTheOthers(t *testing.T) {
	for _, code := range []codes.Code{codes.PermissionDenied, codes.Unavailable, codes.Unimplemented} {
		t.Run(code.String(), func(t *testing.T) {
			h := newTwoFeedHarness(t, code)
			h.in.reject("served", code)
			h.join("refused", "refused-1")
			require.Equal(t, 1, h.in.streamsOpened("refused"), "premise: the url in rotation ended the feed's replacement")

			require.Equal(t, h.outURL, h.join("served", "other-1"))
			require.Zero(t, h.in.streamsOpened("served"), "the other feed's replacement waits for the hold-off")

			const grace = holdoff.InitialHoldoff / 2 // it ends within the hold-off
			require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(h.clock.Now(), grace))
			h.clock.advance(grace)
			require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(h.clock.Now(), grace))
			require.Equal(t, h.outURL, h.urlOfFirst("served"), "its clients stay on the stream that serves them")
		})
	}
}

// TestRefusedFeeds is which feeds each status a node ends a replacement's stream with speaks for: the one
// request's, every feed of its method, or every feed.
func TestRefusedFeeds(t *testing.T) {
	feed := subscriptionFeed{method: "the.Service/Method", params: "the params"}
	thisMethod, everyFeed := subscriptionFeed{method: feed.method}, subscriptionFeed{}
	want := map[codes.Code]subscriptionFeed{
		codes.InvalidArgument:    feed,
		codes.NotFound:           feed,
		codes.OutOfRange:         feed,
		codes.AlreadyExists:      feed,
		codes.FailedPrecondition: feed,
		codes.Unimplemented:      thisMethod,
		codes.PermissionDenied:   everyFeed,
		codes.Unauthenticated:    everyFeed,
		codes.ResourceExhausted:  everyFeed,
		codes.Unavailable:        everyFeed,
		codes.Internal:           everyFeed,
		codes.Unknown:            everyFeed,
		codes.DeadlineExceeded:   everyFeed,
		codes.Aborted:            everyFeed,
		codes.DataLoss:           everyFeed,
		codes.Canceled:           feed,
		codes.OK:                 feed,
	}
	require.Len(t, want, int(codes.Unauthenticated)+1, "premise: every status is here")
	for code, scope := range want {
		require.Equal(t, scope, refusedFeeds(feed, status.Error(code, "ended")), code.String())
	}
	require.Equal(t, everyFeed, refusedFeeds(feed, errors.New("connection reset")), "an error with no status")
}

// TestReplacementHoldoffScopes: a url held off for some feeds takes a replacement of any other. A
// subscription the url answers clears what held its own feed off there, alone or with others, and
// nothing that did not.
func TestReplacementHoldoffScopes(t *testing.T) {
	const url, elsewhere = "grpc://a.example.com:443", "grpc://b.example.com:443"
	feed := subscriptionFeed{method: "events", params: "events, one filter"}
	sameMethod := subscriptionFeed{method: "events", params: "events, another filter"}
	otherMethod := subscriptionFeed{method: "checkpoints", params: "checkpoints"}
	for name, tt := range map[string]struct {
		scope subscriptionFeed
		held  map[subscriptionFeed]bool
	}{
		"for the feed alone":           {scope: feed, held: map[subscriptionFeed]bool{feed: true, sameMethod: false, otherMethod: false}},
		"for every feed of its method": {scope: subscriptionFeed{method: feed.method}, held: map[subscriptionFeed]bool{feed: true, sameMethod: true, otherMethod: false}},
		"for every feed":               {scope: subscriptionFeed{}, held: map[subscriptionFeed]bool{feed: true, sameMethod: true, otherMethod: true}},
	} {
		t.Run(name, func(t *testing.T) {
			for answered := range tt.held {
				endpoints := &subscriptionEndpoints{}
				endpoints.holdOffReplacements(url, tt.scope)
				for asked, held := range tt.held {
					require.Equal(t, held, endpoints.heldOffForReplacements(url, asked), asked.params)
					require.False(t, endpoints.heldOffForReplacements(elsewhere, asked), "another url")
				}
				endpoints.replacementAnswered(url, answered)
				for asked, held := range tt.held {
					require.Equal(t, held && !tt.held[answered], endpoints.heldOffForReplacements(url, asked), "%s, after an answer to %s", asked.params, answered.params)
				}
			}
		})
	}
}

// TestReplacementFailed: an attempt to open a replacement that failed at the node holds its url off for every
// feed. One that never reached the node holds nothing off: the manager was closing, or the url's own pool had
// no room for it.
func TestReplacementFailed(t *testing.T) {
	const url = "grpc://a.example.com:443"
	closing, closeManager := context.WithCancel(context.Background())
	closeManager()
	for name, tt := range map[string]struct {
		ctx  context.Context
		err  error
		held bool
	}{
		"at the node":                {ctx: context.Background(), err: errors.New("connection refused"), held: true},
		"because the manager closed": {ctx: closing, err: errors.New("connection refused")},
		"for want of a free place":   {ctx: context.Background(), err: fmt.Errorf("no connection: %w", ErrNoFreeUpstreamConnection)},
	} {
		t.Run(name, func(t *testing.T) {
			endpoints := &subscriptionEndpoints{}
			endpoints.replacementFailed(tt.ctx, url, subscriptionFeed{}, tt.err)
			require.Equal(t, tt.held, endpoints.heldOffForReplacements(url, subscriptionFeed{method: "events", params: "events"}))
		})
	}
}

// A params key holds the client's whole request, and the registry keeps what it holds a url off by for an
// hour after the last failure, so the key a feed is held off by is no copy of the request.
func TestReplacementHoldoffKeyDoesNotGrowWithTheRequest(t *testing.T) {
	const url = "grpc://a.example.com:443"
	keyOf := func(params string) string {
		return replacementHoldoffKey(url, subscriptionFeed{method: "events", params: params})
	}
	require.Len(t, keyOf(strings.Repeat("a large request", 1000)), len(keyOf("a small request")))
	require.NotEqual(t, keyOf("one filter"), keyOf("another filter"))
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
	require.False(t, h.manager.heldOffForReplacements(h.in.Url, feedOf(t, h.manager, "h")), "a replacement that stayed up held its url off")
}

// A replacement the node answered was accepted too, however soon after its first message the node ends
// the stream: the url is not held off, and the next client's replacement opens there at once.
func TestGRPCJoin_AReplacementThatAnsweredIsNotAFailedAttempt(t *testing.T) {
	h, in := newReplacementHoldoffHarness(t, func(_ int, stream grpc.ServerStream) error {
		if err := stream.SendMsg(marshalStreamPayload(t, "in")); err != nil {
			return err
		}
		return status.Error(codes.Unavailable, "shutting down")
	})
	h.manager.maxRestoresWithoutProgress = 0
	for n := range int32(2) {
		h.join(fmt.Sprintf("client-%d", n))
		h.noLiveStreamOn(h.in.Url)
		require.Equal(t, n+1, in.opened.Load())
		require.False(t, h.manager.heldOffForReplacements(h.in.Url, feedOf(t, h.manager, "h")), "a replacement that answered held its url off")
	}
}

// A replacement that failed is one failed attempt, however its restore goes on: a stream the restore opened
// is not a replacement's, so its end holds the url off no longer than the first one's did.
func TestGRPCJoin_AFailedReplacementIsOneFailedAttempt(t *testing.T) {
	end := make(chan struct{})
	h, in := newReplacementHoldoffHarness(t, func(n int, stream grpc.ServerStream) error {
		if n > 1 {
			select {
			case <-end:
			case <-stream.Context().Done():
			}
		}
		return status.Error(codes.Unavailable, "shutting down")
	})
	h.manager.maxRestoresWithoutProgress = 1
	h.join("joiner")
	require.Eventually(t, func() bool { return in.opened.Load() == 2 }, 5*time.Second, 5*time.Millisecond, "the replacement was never restored")
	feed := feedOf(t, h.manager, "h")
	require.True(t, h.manager.heldOffForReplacements(h.in.Url, feed), "premise: the replacement's own stream held the url off")

	h.clock.advance(pastHoldoff(1))
	close(end)
	h.noLiveStreamOn(h.in.Url)
	require.False(t, h.manager.heldOffForReplacements(h.in.Url, feed), "the restored stream's end held the url off again")
}

// A replacement whose last client left before its first message was ended by the router. Its stream ends
// with CANCELLED, as one the node reset does, but the node refused nothing: the url is not held off, and
// the next client's replacement opens there at once.
func TestGRPCJoin_AReplacementItsLastClientLeftIsNotAFailedAttempt(t *testing.T) {
	h, in := newReplacementHoldoffHarness(t, func(_ int, stream grpc.ServerStream) error {
		<-stream.Context().Done()
		return nil
	})
	h.join("trigger")
	awaitGRPCReplacementOn(t, h.manager, h.in.Url)
	subscribeHostWithUID(t, h.manager, "h", "only-one")
	client := h.manager.ClientKey("dapp", "3.3.3.3", "only-one")
	require.Equal(t, h.in.Url, grpcEndpointOfClient(h.manager, client), "premise: the client joined the replacement")

	require.NoError(t, h.manager.UnsubscribeAll(context.Background(), client))
	h.noLiveStreamOn(h.in.Url)
	feed := feedOf(t, h.manager, "h")
	require.Never(t, func() bool { return h.manager.heldOffForReplacements(h.in.Url, feed) }, 100*time.Millisecond, 5*time.Millisecond)
	h.join("next")
	// The open returns before the node's handler runs, so the node counts the stream a moment later.
	require.Eventually(t, func() bool { return in.opened.Load() == 2 }, 5*time.Second, 5*time.Millisecond,
		"the next client's replacement did not open on the url")
}

// TestGRPCJoin_AStreamsFirstMessageClearsTheReplacementHoldOff pins where the gRPC side clears a
// url's replacement hold-off. A gRPC stream opens without the node's answer, so the open says
// nothing about the url: its strikes stand while the stream is silent, and its first message clears
// them, as an answered subscribe does on the WebSocket side: those that hold the url off for every
// feed, for every feed of the stream's method, and for its own. A replacement's stream and a client's
// own stream clear them alike.
func TestGRPCJoin_AStreamsFirstMessageClearsTheReplacementHoldOff(t *testing.T) {
	// strikes is what stands against the url in rotation: for a replacement of every feed, after one
	// could not be opened there, and of the feeds of one method, or of the harness's feed alone, after
	// the node ended one.
	type strikes struct{ everyFeed, thisMethod, thisFeed bool }
	strike := func(h *replacementHoldoffHarness) {
		t.Helper()
		feed := feedOf(t, h.manager, "h")
		h.manager.replacementFailed(context.Background(), h.in.Url, subscriptionFeed{}, errors.New("connection refused"))
		h.manager.holdOffReplacements(h.in.Url, subscriptionFeed{method: feed.method})
		h.manager.holdOffReplacements(h.in.Url, feed)
		require.True(t, h.manager.heldOffForReplacements(h.in.Url, feed), "premise: the url is held off")
		h.clock.advance(pastHoldoff(1))
		require.False(t, h.manager.heldOffForReplacements(h.in.Url, feed), "premise: the hold-off ran out")
	}
	// stood reports which of the earlier strikes still stand: the next failure under the same key
	// holds the url off for 60 s, not 30 s. It records that failure.
	stood := func(h *replacementHoldoffHarness) strikes {
		again := func(scope subscriptionFeed) bool {
			key := replacementHoldoffKey(h.in.Url, scope)
			return h.manager.replacementHoldoffs().RecordRateLimit(key, key, 0) > holdoff.InitialHoldoff
		}
		feed := feedOf(t, h.manager, "h")
		return strikes{everyFeed: again(subscriptionFeed{}), thisMethod: again(subscriptionFeed{method: feed.method}), thisFeed: again(feed)}
	}

	t.Run("a replacement's stream that has sent nothing clears nothing", func(t *testing.T) {
		h, _ := newReplacementHoldoffHarness(t, func(_ int, stream grpc.ServerStream) error {
			<-stream.Context().Done()
			return nil
		})
		strike(h)
		h.join("joiner")
		awaitGRPCReplacementOn(t, h.manager, h.in.Url)
		require.Equal(t, strikes{everyFeed: true, thisMethod: true, thisFeed: true}, stood(h), "the stream's open cleared the url's strikes")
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
		require.Equal(t, strikes{}, stood(h), "the replacement's first message left the url's strikes standing")
	})

	// A node that failed for a moment: the replacement it ended is restored, and once the node answers
	// the restored stream, the url takes replacements again without waiting for the hold-off to end.
	t.Run("the first message of a stream a restore opened for a failed replacement clears them", func(t *testing.T) {
		speak := make(chan struct{})
		h, in := newReplacementHoldoffHarness(t, func(n int, stream grpc.ServerStream) error {
			if n == 1 {
				return status.Error(codes.Unavailable, "restarting")
			}
			<-speak
			return sendOnceAndHold(t, stream, "in")
		})
		feed := feedOf(t, h.manager, "h")
		h.join("joiner")
		require.Eventually(t, func() bool { return in.opened.Load() == 2 }, 5*time.Second, 5*time.Millisecond, "the replacement was never restored")
		require.True(t, h.manager.heldOffForReplacements(h.in.Url, feed), "the restored stream's open cleared the hold-off")
		close(speak)
		require.Eventually(t, func() bool { return !h.manager.heldOffForReplacements(h.in.Url, feed) }, 5*time.Second, 5*time.Millisecond,
			"the restored stream's first message left the url held off")
	})

	t.Run("a client's own stream to another feed of the method clears all but the first feed's own", func(t *testing.T) {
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
		require.Equal(t, strikes{thisFeed: true}, stood(h), "the url answered, so it serves the method, and it said nothing about the first feed")
	})
}

// TestReplacementHoldOffsAreNotCountedAsRateLimits: smartrouter_rate_limit_holdoffs_total says an
// upstream is rate-limiting the router, and an alert on it reads it so. A replacement that failed says
// nothing of the kind, and a url that refuses many feeds would be counted once for each.
func TestReplacementHoldOffsAreNotCountedAsRateLimits(t *testing.T) {
	recorded := func(provider string) (count float64) {
		families, err := prometheus.DefaultGatherer.Gather()
		require.NoError(t, err)
		for _, family := range families {
			for _, metric := range family.GetMetric() {
				for _, label := range metric.GetLabel() {
					if family.GetName() == "smartrouter_rate_limit_holdoffs_total" && label.GetValue() == provider {
						count += metric.GetCounter().GetValue()
					}
				}
			}
		}
		return count
	}
	const limited, refusing = "grpcs://rate-limited.example.com", "grpcs://refuses-replacements.example.com"
	before := recorded(limited)
	holdoff.NewRegistry().RecordRateLimit(limited, limited, 0)
	require.Equal(t, before+1, recorded(limited), "premise: a rate limit is counted under its url's host")

	endpoints, feed := &subscriptionEndpoints{}, subscriptionFeed{method: "method", params: "params"}
	endpoints.replacementFailed(context.Background(), refusing, subscriptionFeed{}, errors.New("connection refused"))
	endpoints.holdOffReplacements(refusing, feed)
	require.True(t, endpoints.heldOffForReplacements(refusing, feed), "premise: the url is held off")
	endpoints.replacementAnswered(refusing, feed)
	require.False(t, endpoints.heldOffForReplacements(refusing, feed), "premise: and cleared")
	require.Zero(t, recorded(refusing))
}

// TestReplacementHoldOffsAreLogged: with no metric for it, the log is where an operator reads that a url
// takes no replacements: at info, which url, of which subscriptions, and for how long. A gRPC method is
// named whole, with a dot for the slash the log's redaction would cut it at.
func TestReplacementHoldOffsAreLogged(t *testing.T) {
	const url = "grpc://a.example.com:443"
	feed := subscriptionFeed{method: "sui.rpc.v2.SubscriptionService/SubscribeEvents", params: "the params"}
	for name, tt := range map[string]struct {
		scope                subscriptionFeed
		method, hashedParams string
	}{
		"of every feed":     {scope: subscriptionFeed{}, method: "any", hashedParams: "any"},
		"of one method":     {scope: subscriptionFeed{method: feed.method}, method: "sui.rpc.v2.SubscriptionService.SubscribeEvents", hashedParams: "any"},
		"of one feed alone": {scope: feed, method: "sui.rpc.v2.SubscriptionService.SubscribeEvents", hashedParams: utils.ToHexString(feed.params)},
	} {
		t.Run(name, func(t *testing.T) {
			read := captureAtInfo(t)
			endpoints := &subscriptionEndpoints{logPrefix: "DirectGRPC"}
			withReplacementClock(endpoints) // no jitter on the hold-off
			endpoints.holdOffReplacements(url, tt.scope)

			var line map[string]string
			require.NoError(t, json.Unmarshal([]byte(read()), &line), "one line")
			require.Equal(t, map[string]string{
				"level":        "info",
				"message":      "DirectGRPC: a replacement failed on an endpoint, sending it no replacement for a while",
				"endpoint":     metrics.NodeLogName("", url),
				"method":       tt.method,
				"hashedParams": tt.hashedParams,
				"holdoff":      "30s",
			}, line)
		})
	}
}

// subscribeHostWithUID is subscribeHostWith from the client stream uid.
func subscribeHostWithUID(t *testing.T, manager *DirectGRPCSubscriptionManager, host, uid string) <-chan *pairingtypes.RelayReply {
	t.Helper()
	message := newGrpcSubscriptionMessageWithCategory(t, []byte(`{"host":"`+host+`"}`), spectypes.SpecCategory{HangingApi: true})
	_, replies, err := manager.StartSubscription(context.Background(), message, "dapp", "3.3.3.3", uid, nil)
	require.NoError(t, err)
	return replies
}
