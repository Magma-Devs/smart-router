package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestWS_ASubscribeAnsweredAfterItsClientLeftIsEndedWithTheSpecUnsubscribe: a client leaves
// while the node has not yet answered its subscribe, so the router's subscribe gives up. The
// node answers later and the subscription it opens stays on the pooled connection unless the
// node is told to end it (MAG-6043). The router hands rpcclient the unsubscribe the spec pairs
// with the subscribe, chainHead_v1_unfollow here, which no name derivation reaches.
func TestWS_ASubscribeAnsweredAfterItsClientLeftIsEndedWithTheSpecUnsubscribe(t *testing.T) {
	srv := newMockSubscriptionServer()
	srv.messageInterval = 20 * time.Millisecond
	srv.notificationMethod = "chainHead_v1_followEvent"
	gate := make(chan struct{})
	srv.subscribeGate.Store(&gate)
	release := sync.OnceFunc(func() { close(gate) })
	t.Cleanup(srv.Close)
	t.Cleanup(release)
	manager := NewDirectWSSubscriptionManager(
		getTestMetricsManager(), "jsonrpc", "ACA", "jsonrpc",
		[]*common.NodeUrl{{Url: srv.URL()}}, nil, nil, nil,
	)
	t.Cleanup(manager.Close)

	body, err := json.Marshal(map[string]interface{}{
		"jsonrpc": "2.0", "method": "chainHead_v1_follow", "params": []interface{}{true}, "id": 1,
	})
	require.NoError(t, err)
	msg := &mockWSProtocolMessageWithRawData{
		mockWSProtocolMessage: mockWSProtocolMessage{
			method: "chainHead_v1_follow",
			params: []interface{}{true},
			parseDirectives: subscriptionDirectives(
				[2]string{"chainHead_v1_follow", "chainHead_v1_unfollow"},
				[2]string{"chain_subscribeNewHeads", "chain_unsubscribeNewHeads"},
			),
		},
		rawData: body,
	}
	ctx, leave := context.WithCancel(context.Background())
	t.Cleanup(leave)
	done := make(chan error, 1)
	go func() {
		_, _, err := manager.StartSubscription(ctx, msg, "dapp", "10.0.0.1", "ws-aca", nil)
		done <- err
	}()
	require.Eventually(t, func() bool { return slices.Contains(srv.ObservedMethods(), "chainHead_v1_follow") },
		5*time.Second, time.Millisecond, "the subscribe never reached the node")
	leave()
	select {
	case err := <-done:
		require.Error(t, err, "the subscribe succeeded although its client left before the node answered")
	case <-time.After(10 * time.Second):
		t.Fatal("the subscribe did not return once its client left")
	}

	release() // the node answers now, after the router gave up
	if !assert.Eventually(t, func() bool { return len(srv.requestsFor("chainHead_v1_unfollow")) == 1 },
		10*time.Second, 10*time.Millisecond) {
		t.Fatalf("the node must be told the spec's unfollow for the subscription it opened late; it saw %v", srv.ObservedMethods())
	}
	require.Eventually(t, func() bool { return srv.liveSubscriptions() == 0 }, 10*time.Second, 10*time.Millisecond,
		"the node still publishes a subscription nobody reads")
}

// TestWS_ARestoreAnsweredAfterItGaveUpIsEndedWithTheSpecUnsubscribe is the restore's half of
// MAG-6043: handleUpstreamDisconnect re-subscribes, the node answers only after the restore gave
// up, and the subscription that reply opens is ended with the spec's unsubscribe, as the first
// subscribe's is. The restore's own teardown ends the subscription it replaced with the same
// method, so the test reads the id: only the late path names the one the node minted second.
func TestWS_ARestoreAnsweredAfterItGaveUpIsEndedWithTheSpecUnsubscribe(t *testing.T) {
	srv := newMockSubscriptionServer()
	srv.messageInterval = 20 * time.Millisecond
	srv.notificationMethod = "chainHead_v1_followEvent"
	t.Cleanup(srv.Close)
	manager := NewDirectWSSubscriptionManager(
		getTestMetricsManager(), "jsonrpc", "ACA", "jsonrpc",
		[]*common.NodeUrl{{Url: srv.URL()}}, nil, nil, nil,
	)
	t.Cleanup(manager.Close)

	body, err := json.Marshal(map[string]interface{}{
		"jsonrpc": "2.0", "method": "chainHead_v1_follow", "params": []interface{}{true}, "id": 1,
	})
	require.NoError(t, err)
	msg := &mockWSProtocolMessageWithRawData{
		mockWSProtocolMessage: mockWSProtocolMessage{
			method: "chainHead_v1_follow",
			params: []interface{}{true},
			parseDirectives: subscriptionDirectives(
				[2]string{"chainHead_v1_follow", "chainHead_v1_unfollow"},
				[2]string{"chain_subscribeNewHeads", "chain_unsubscribeNewHeads"},
			),
		},
		rawData: body,
	}
	clientCtx, leave := context.WithCancel(context.Background())
	t.Cleanup(leave)
	_, _, err = manager.StartSubscription(clientCtx, msg, "dapp", "10.0.0.1", "ws-aca", nil)
	require.NoError(t, err)

	manager.lock.RLock()
	require.Len(t, manager.activeSubscriptions, 1)
	var hashedParams string
	var activeSub *directActiveSubscription
	for hp, sub := range manager.activeSubscriptions {
		hashedParams, activeSub = hp, sub
	}
	firstID := activeSub.upstreamID
	manager.lock.RUnlock()
	require.False(t, activeSub.isWrite, "a write subscription is never restored, so this test would prove nothing")
	require.Equal(t, "chainHead_v1_unfollow", activeSub.unsubscribeMethod)

	gate := make(chan struct{})
	srv.subscribeGate.Store(&gate)
	release := sync.OnceFunc(func() { close(gate) })
	t.Cleanup(release)

	restoreCtx, giveUp := context.WithCancel(context.Background())
	t.Cleanup(giveUp)
	restored := make(chan struct{})
	go func() {
		defer close(restored)
		manager.handleUpstreamDisconnect(restoreCtx, hashedParams, activeSub, nil)
	}()
	require.Eventually(t, func() bool { return len(srv.requestsFor("chainHead_v1_follow")) == 2 },
		5*time.Second, time.Millisecond, "the restore never re-subscribed")
	giveUp()
	select {
	case <-restored:
	case <-time.After(10 * time.Second):
		t.Fatal("the restore did not return once its context ended")
	}

	release() // the node answers the re-subscribe now, after the restore gave up
	secondID := srv.subscriptionID + "-2"
	require.NotEqual(t, firstID, secondID)
	wantSecond := [2]string{"chainHead_v1_unfollow", `"` + secondID + `"`}
	if !assert.Eventually(t, func() bool { return slices.Contains(srv.requestsFor("chainHead_v1_unfollow"), wantSecond) },
		10*time.Second, 10*time.Millisecond) {
		t.Fatalf("the node must be told the spec's unfollow for the subscription the restore opened late; it saw %v", srv.requestsFor("chainHead_v1_unfollow"))
	}
	require.Eventually(t, func() bool { return srv.liveSubscriptions() == 0 }, 10*time.Second, 10*time.Millisecond,
		"the node still publishes a subscription nobody reads")
}
