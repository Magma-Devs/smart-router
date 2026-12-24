package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/metrics"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
)

// MAG-6535: smartrouter_upstream_subscriptions_active counts, per provider, the subscriptions the
// router holds open upstream, once however many clients share one, from the provider's
// acknowledgement to the router's end of it; smartrouter_upstream_subscription_notifications_total
// counts what they deliver, once per notification. A provider that acknowledges and sends nothing
// reads a gauge of 1 beside a counter at 0, which is what an alert on a silent upstream reads.

const (
	upstreamActiveFamily        = "smartrouter_upstream_subscriptions_active"
	upstreamNotificationsFamily = "smartrouter_upstream_subscription_notifications_total"
)

// upstreamMetrics is a metrics manager on a registry of its own, read back by provider.
type upstreamMetrics struct {
	t        *testing.T
	registry *prometheus.Registry
	manager  *metrics.SmartRouterMetricsManager
}

func newUpstreamMetrics(t *testing.T) *upstreamMetrics {
	t.Helper()
	registry := prometheus.NewRegistry()
	manager := metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{Registry: registry})
	require.NotNil(t, manager)
	return &upstreamMetrics{t: t, registry: registry, manager: manager}
}

// read is the value of family's series for provider, and whether the series exists. Every series
// carries provider_address with endpoint_id beside it, holding the same name.
func (u *upstreamMetrics) read(family, provider string) (value float64, found bool) {
	u.t.Helper()
	families, err := u.registry.Gather()
	require.NoError(u.t, err)
	for _, f := range families {
		if f.GetName() != family {
			continue
		}
		for _, metric := range f.GetMetric() {
			labels := map[string]string{}
			for _, pair := range metric.GetLabel() {
				labels[pair.GetName()] = pair.GetValue()
			}
			if labels["provider_address"] != provider {
				continue
			}
			require.Equal(u.t, provider, labels["endpoint_id"], "%s carries endpoint_id beside provider_address", family)
			require.Len(u.t, labels, 4, "%s: spec, apiInterface, provider_address and endpoint_id, got %v", family, labels)
			if gauge := metric.GetGauge(); gauge != nil {
				return gauge.GetValue(), true
			}
			return metric.GetCounter().GetValue(), true
		}
	}
	return 0, false
}

// active is the provider's gauge, 0 when it has no series.
func (u *upstreamMetrics) active(provider string) float64 {
	u.t.Helper()
	value, _ := u.read(upstreamActiveFamily, provider)
	return value
}

// notifications is the provider's counter; the test fails when it has no series.
func (u *upstreamMetrics) notifications(provider string) float64 {
	u.t.Helper()
	value, found := u.read(upstreamNotificationsFamily, provider)
	require.True(u.t, found, "%s has no series for %s", upstreamNotificationsFamily, provider)
	return value
}

func (u *upstreamMetrics) requireActive(provider string, want float64, why string) {
	u.t.Helper()
	require.Eventually(u.t, func() bool { return u.active(provider) == want },
		5*time.Second, 10*time.Millisecond, "%s: %s reads %v, want %v", why, provider, u.active(provider), want)
}

// meteredReleaseHarness is newReleaseHarness with its manager writing to a registry of its own,
// and the node's url named node-a.
func meteredReleaseHarness(t *testing.T) (*releaseHarness, *upstreamMetrics) {
	t.Helper()
	h := newReleaseHarness(t)
	u := newUpstreamMetrics(t)
	h.manager.metricsManager = u.manager
	h.manager.SetEndpointNames(map[string]string{h.srv.URL(): "node-a"})
	return h, u
}

// pushCounter reads a client's pushes until its channel closes, counting them and keeping the
// number of the last one the node sent (the mock numbers its pushes from 1).
type pushCounter struct {
	received atomic.Int64
	last     atomic.Int64
	done     chan struct{}
}

func countPushes(replies <-chan *pairingtypes.RelayReply) *pushCounter {
	c := &pushCounter{done: make(chan struct{})}
	go func() {
		defer close(c.done)
		for reply := range replies {
			var frame struct {
				Params struct {
					Result struct {
						Number int64 `json:"number"`
					} `json:"result"`
				} `json:"params"`
			}
			if json.Unmarshal(reply.Data, &frame) == nil {
				c.last.Store(frame.Params.Result.Number)
			}
			c.received.Add(1)
		}
	}()
	return c
}

// Three clients share one upstream subscription: the gauge reads 1, not 3, and the counter reads
// the number of notifications the node sent, which is what the first client received, not the
// sum of what the three clients received.
func TestUpstreamSubscriptionMetrics_WSASharedSubscriptionCountsOnceAndEachNotificationOnce(t *testing.T) {
	h, u := meteredReleaseHarness(t)

	creator := h.subscribe("ws-1")
	t.Cleanup(creator.disconnect)
	creatorPushes := countPushes(creator.replies)
	u.requireActive("node-a", 1, "the creator's subscription")

	joiners := make([]*pushCounter, 0, 2)
	for _, uid := range []string{"ws-2", "ws-3"} {
		joiner := h.subscribe(uid)
		t.Cleanup(joiner.disconnect)
		joiners = append(joiners, countPushes(joiner.replies))
	}
	require.Equal(t, 1, h.upstreamCalls("eth_subscribe"), "the joiners share the creator's upstream subscription")
	require.Equal(t, 1.0, u.active("node-a"), "one upstream subscription, however many clients")

	for _, joiner := range joiners {
		require.Eventually(t, func() bool { return joiner.received.Load() >= 3 },
			10*time.Second, 10*time.Millisecond, "each joiner receives the shared pushes")
	}

	// The node stops pushing and keeps the subscription. Once the last push has reached the
	// creator, the counter reads exactly what the node sent.
	h.srv.silent.Store(true)
	require.Eventually(t, func() bool {
		sent := creatorPushes.last.Load()
		return sent > 0 && creatorPushes.received.Load() == sent && u.notifications("node-a") == float64(sent)
	}, 10*time.Second, 50*time.Millisecond,
		"the counter reads the notifications the node sent (%d), got %v", creatorPushes.last.Load(), u.notifications("node-a"))
	time.Sleep(200 * time.Millisecond)
	sent := creatorPushes.last.Load()
	require.Equal(t, float64(sent), u.notifications("node-a"), "the counter stays where the node stopped")
	fanOut := creatorPushes.received.Load() + joiners[0].received.Load() + joiners[1].received.Load()
	require.Greater(t, fanOut, sent, "the clients received more pushes between them than the node sent")
	require.Equal(t, 1.0, u.active("node-a"), "the silent subscription is still held")

	h.manager.Close()
	require.Equal(t, 0.0, u.active("node-a"), "Close ends every subscription it held")
}

// A node that acknowledges the subscribe and pushes nothing: the gauge reads 1 and the counter's
// series exists at 0 and stays there, which is the condition the alert on a silent upstream reads.
func TestUpstreamSubscriptionMetrics_WSANodeThatAcknowledgesAndSendsNothing(t *testing.T) {
	h, u := meteredReleaseHarness(t)
	h.srv.silent.Store(true)

	first := h.subscribe("ws-1")
	t.Cleanup(first.disconnect)
	second := h.subscribe("ws-2")
	t.Cleanup(second.disconnect)

	require.Equal(t, 1.0, u.active("node-a"))
	require.Equal(t, 0.0, u.notifications("node-a"), "the counter's series exists before the first notification")
	time.Sleep(300 * time.Millisecond) // 15 of the node's push intervals
	require.Equal(t, 0.0, u.notifications("node-a"), "nothing was delivered")
	require.Equal(t, 1.0, u.active("node-a"), "the subscription is still held")
}

// The gauge falls when the router ends the subscription, by each of the paths a client takes out
// of it, and by Close. A restore on the subscription's own url keeps it counted once, and the
// restored subscription's notifications are counted under the same provider.
func TestUpstreamSubscriptionMetrics_WSTheGaugeFallsWhenTheSubscriptionEnds(t *testing.T) {
	t.Run("the last client unsubscribes", func(t *testing.T) {
		h, u := meteredReleaseHarness(t)
		first, second := h.subscribe("ws-1"), h.subscribe("ws-2")
		t.Cleanup(first.disconnect)
		t.Cleanup(second.disconnect)
		require.Equal(t, 1.0, u.active("node-a"))

		h.unsubscribe(first)
		require.Equal(t, 1.0, u.active("node-a"), "another client still holds the subscription")
		h.unsubscribe(second)
		require.Equal(t, 0.0, u.active("node-a"))
	})

	t.Run("the last client's connection closes", func(t *testing.T) {
		h, u := meteredReleaseHarness(t)
		sub := h.subscribe("ws-1")
		t.Cleanup(sub.disconnect)
		require.Equal(t, 1.0, u.active("node-a"))
		h.connectionClosed(sub)
		u.requireActive("node-a", 0, "the connection closed")
	})

	t.Run("the last client's context ends", func(t *testing.T) {
		h, u := meteredReleaseHarness(t)
		sub := h.subscribe("ws-1")
		require.Equal(t, 1.0, u.active("node-a"))
		sub.disconnect()
		u.requireActive("node-a", 0, "the client's context ended")
	})

	t.Run("the manager closes", func(t *testing.T) {
		h, u := meteredReleaseHarness(t)
		sub := h.subscribe("ws-1")
		t.Cleanup(sub.disconnect)
		require.Equal(t, 1.0, u.active("node-a"))
		h.manager.Close()
		require.Equal(t, 0.0, u.active("node-a"))
		h.manager.Close()
		require.Equal(t, 0.0, u.active("node-a"), "a second Close counts nothing off again")
	})

	t.Run("a restore keeps it counted once", func(t *testing.T) {
		h, u := meteredReleaseHarness(t)
		sub := h.subscribe("ws-1")
		t.Cleanup(sub.disconnect)
		pushes := countPushes(sub.replies)
		require.Eventually(t, func() bool { return pushes.received.Load() >= 1 }, 10*time.Second, 10*time.Millisecond)

		h.srv.dropConnections()
		require.Eventually(t, func() bool { return h.upstreamCalls("eth_subscribe") == 2 },
			10*time.Second, 10*time.Millisecond, "the router restores the subscription on its url")
		before := u.notifications("node-a")
		require.Eventually(t, func() bool { return u.notifications("node-a") > before },
			10*time.Second, 10*time.Millisecond, "the restored subscription's notifications are counted")
		require.Equal(t, 1.0, u.active("node-a"), "the restored subscription is the same one, counted once")

		h.unsubscribe(sub)
		require.Equal(t, 0.0, u.active("node-a"))
	})
}

// #1008's end: a subscription whose url stayed out of rotation for the grace is ended, and its
// provider's gauge falls; the client that subscribes again is counted under the provider in
// rotation.
func TestUpstreamSubscriptionMetrics_WSAnEndAfterTheURLLeftRotationLowersTheGauge(t *testing.T) {
	const grace = leftRotationTestGrace
	h := newDisplacementHarness(t)
	u := newUpstreamMetrics(t)
	h.manager.metricsManager = u.manager
	h.manager.SetEndpointNames(map[string]string{h.first.URL(): "node-a", h.second.URL(): "node-b"})

	creator := h.subscribe("ws-1")
	t.Cleanup(creator.disconnect)
	joiner := h.subscribe("ws-2")
	t.Cleanup(joiner.disconnect)
	require.Equal(t, 1.0, u.active("node-a"))

	h.takeOutOfRotation(h.first)
	t0 := time.Now()
	require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(t0, grace))
	require.Equal(t, 1.0, u.active("node-a"), "within the grace the subscription is held")
	require.Equal(t, 1, h.manager.EndSubscriptionsOutOfRotation(t0.Add(grace), grace))
	require.Equal(t, 0.0, u.active("node-a"), "the ended subscription is no longer counted")

	again := h.subscribe("ws-1-again")
	t.Cleanup(again.disconnect)
	require.Equal(t, h.second.URL(), h.urlOfSubscriptionFor(again.clientKey))
	require.Equal(t, 1.0, u.active("node-b"))
	require.Equal(t, 0.0, u.active("node-a"))
	require.Eventually(t, func() bool { return u.notifications("node-b") > 0 },
		10*time.Second, 10*time.Millisecond, "the provider in rotation's notifications are its own")
}

// Two clients share one gRPC stream: the gauge reads 1, the counter's series exists at 0 before
// the node sends anything, and reads each message the node sent once. The last client leaving
// lowers the gauge.
func TestUpstreamSubscriptionMetrics_GRPCASharedStreamCountsEachMessageOnce(t *testing.T) {
	node := startFakeStreamingUpstream(t)
	manager, endpoints := newGRPCManagerAgainstUpstreams(t, node.addr)
	defer manager.Stop()
	u := newUpstreamMetrics(t)
	manager.metricsManager = u.manager
	manager.SetEndpointNames(map[string]string{endpoints[0].Url: "node-a"})

	ctx := context.Background()
	message := newGrpcSubscriptionMessage(t)
	_, firstReplies, err := manager.StartSubscription(ctx, message, "dapp", "1.1.1.1", "stream-1", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, node)
	_, secondReplies, err := manager.StartSubscription(ctx, message, "dapp", "2.2.2.2", "stream-2", nil)
	require.NoError(t, err)
	require.Equal(t, int64(1), manager.GetActiveSubscriptionCount(), "the second client shares the first's stream")

	require.Equal(t, 1.0, u.active("node-a"))
	require.Equal(t, 0.0, u.notifications("node-a"), "a stream that has delivered nothing reads 0, not absent")

	for _, marker := range []string{"one", "two", "three"} {
		node.messages <- marshalStreamPayload(t, marker)
		require.Equal(t, marker, awaitStreamPayload(t, firstReplies))
		require.Equal(t, marker, awaitStreamPayload(t, secondReplies))
	}
	require.Equal(t, 3.0, u.notifications("node-a"), "three messages, each counted once for two clients")

	require.NoError(t, manager.UnsubscribeAll(ctx, manager.ClientKey("dapp", "1.1.1.1", "stream-1")))
	require.Equal(t, 1.0, u.active("node-a"), "the other client still holds the stream")
	require.NoError(t, manager.UnsubscribeAll(ctx, manager.ClientKey("dapp", "2.2.2.2", "stream-2")))
	u.requireActive("node-a", 0, "the last client left")
	require.Equal(t, 3.0, u.notifications("node-a"))
}

// Stop empties the gRPC manager's maps without releasing each stream; each listener's cleanup
// releases its own once Stop cancels it, and lowers the gauge.
func TestUpstreamSubscriptionMetrics_GRPCStopLowersTheGauge(t *testing.T) {
	node := startFakeStreamingUpstream(t)
	manager, endpoints := newGRPCManagerAgainstUpstreams(t, node.addr)
	defer manager.Stop()
	u := newUpstreamMetrics(t)
	manager.metricsManager = u.manager
	manager.SetEndpointNames(map[string]string{endpoints[0].Url: "node-a"})

	_, _, err := manager.StartSubscription(context.Background(), newGrpcSubscriptionMessage(t), "dapp", "1.1.1.1", "stream-1", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, node)
	require.Equal(t, 1.0, u.active("node-a"))

	manager.Stop()
	u.requireActive("node-a", 0, "the stopped stream's listener released it")
}

// #1008's end on gRPC: the stream whose url stayed out of rotation for the grace is ended and its
// provider's gauge falls; the client that subscribes again is counted under the provider in
// rotation.
func TestUpstreamSubscriptionMetrics_GRPCAnEndAfterTheURLLeftRotationLowersTheGauge(t *testing.T) {
	const grace = leftRotationTestGrace
	firstNode, secondNode := startFakeStreamingUpstream(t), startFakeStreamingUpstream(t)
	manager, endpoints := newGRPCManagerAgainstUpstreams(t, firstNode.addr, secondNode.addr)
	defer manager.Stop()
	u := newUpstreamMetrics(t)
	manager.metricsManager = u.manager
	manager.SetEndpointNames(map[string]string{endpoints[0].Url: "node-a", endpoints[1].Url: "node-b"})
	var ranks atomic.Pointer[map[string]int]
	ranks.Store(&map[string]int{})
	manager.SetURLLendRank(func(url string) int { return (*ranks.Load())[url] })

	ctx := context.Background()
	message := newGrpcSubscriptionMessage(t)
	_, replies, err := manager.StartSubscription(ctx, message, "dapp", "1.1.1.1", "stream-1", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, firstNode)
	require.Equal(t, 1.0, u.active("node-a"))

	ranks.Store(&map[string]int{endpoints[0].Url: 2})
	t0 := time.Now()
	require.Zero(t, manager.EndSubscriptionsOutOfRotation(t0, grace))
	require.Equal(t, 1, manager.EndSubscriptionsOutOfRotation(t0.Add(grace), grace))
	awaitClosed(t, replies, 5*time.Second)
	u.requireActive("node-a", 0, "the ended stream is no longer counted")

	_, againReplies, err := manager.StartSubscription(ctx, message, "dapp", "1.1.1.1", "stream-1-again", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, secondNode)
	require.Equal(t, 1.0, u.active("node-b"))
	secondNode.messages <- marshalStreamPayload(t, "from-the-url-in-rotation")
	require.Equal(t, "from-the-url-in-rotation", awaitStreamPayload(t, againReplies))
	require.Equal(t, 1.0, u.notifications("node-b"))
	require.Equal(t, 0.0, u.notifications("node-a"))
	require.Equal(t, 0.0, u.active("node-a"))
}

// A stream the node ends before its first message moves to the next endpoint (MAG-5849): its count
// moves with it, from the provider that refused it to the provider that serves it.
func TestUpstreamSubscriptionMetrics_GRPCARefusedStreamMovesItsCount(t *testing.T) {
	refusing, serving := startRestoreUpstream(t), startRestoreUpstream(t)
	refusing.reject("h", codes.PermissionDenied)
	manager := newGRPCFailoverManager(t, []string{refusing.addr, serving.addr}, nil)
	u := newUpstreamMetrics(t)
	manager.metricsManager = u.manager
	manager.SetEndpointNames(map[string]string{"grpc://" + refusing.addr: "node-a", "grpc://" + serving.addr: "node-b"})

	replies := subscribeHostWith(t, manager, "h", spectypes.SpecCategory{HangingApi: true})
	require.Equal(t, "h", awaitStreamPayload(t, replies), "the second endpoint serves the subscription")
	require.Equal(t, 1, refusing.streamsOpened("h"))

	require.Equal(t, 1.0, u.active("node-b"), "the moved stream is counted under the provider that serves it")
	require.Equal(t, 0.0, u.active("node-a"), "and no longer under the one that refused it")
	require.Equal(t, 1.0, u.notifications("node-b"))
	require.Equal(t, 0.0, u.notifications("node-a"), "the refusing provider delivered nothing")
}

// upstreamCountRecorder records each change upstreamSubscriptionCount makes to the gauge.
type upstreamCountRecorder struct {
	metrics.NoOpConsumerMetrics
	changes []string
}

func (r *upstreamCountRecorder) SetUpstreamSubscriptionActive(_, _, provider string, add bool) {
	if add {
		r.changes = append(r.changes, "+"+provider)
		return
	}
	r.changes = append(r.changes, "-"+provider)
}

// A subscription is counted once however often its start is reached, its end lowers the series its
// start raised once however often it is reached, and a move lowers the old provider's series and
// raises the new one's, only while the subscription is counted.
func TestUpstreamSubscriptionCount_CountsEachSubscriptionOnce(t *testing.T) {
	recorder := &upstreamCountRecorder{}
	var count upstreamSubscriptionCount

	count.closeLocked(recorder, "SUI", "grpc")
	count.moveLocked(recorder, "SUI", "grpc", "node-b")
	require.Empty(t, recorder.changes, "a subscription that was never counted changes nothing")

	count.openLocked(recorder, "SUI", "grpc", "node-a")
	count.openLocked(recorder, "SUI", "grpc", "node-a")
	require.Equal(t, []string{"+node-a"}, recorder.changes, "counted once")

	count.moveLocked(recorder, "SUI", "grpc", "node-a")
	require.Equal(t, []string{"+node-a"}, recorder.changes, "a move to the provider it is counted under changes nothing")
	count.moveLocked(recorder, "SUI", "grpc", "node-b")
	require.Equal(t, []string{"+node-a", "-node-a", "+node-b"}, recorder.changes)

	count.closeLocked(recorder, "SUI", "grpc")
	count.closeLocked(recorder, "SUI", "grpc")
	require.Equal(t, []string{"+node-a", "-node-a", "+node-b", "-node-b"}, recorder.changes,
		"the end lowers the series of the provider it is counted under, once")

	count.moveLocked(recorder, "SUI", "grpc", "node-c")
	require.Len(t, recorder.changes, 4, "an ended subscription does not move")

	var none upstreamSubscriptionCount
	require.NotPanics(t, func() {
		none.openLocked(nil, "SUI", "grpc", "node-a")
		none.moveLocked(nil, "SUI", "grpc", "node-b")
		none.closeLocked(nil, "SUI", "grpc")
	}, "a manager built without metrics")
}
