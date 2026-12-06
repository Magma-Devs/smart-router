package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
)

// subscription_end for a client's gRPC server stream: a real client stream through the router's
// gRPC listener to a streaming node, ended each way it can end.

// grpcSubscriptionEndHarness is a router serving the feed method as a subscription over one node,
// named node-g.
type grpcSubscriptionEndHarness struct {
	manager *DirectGRPCSubscriptionManager
	conn    *grpc.ClientConn
	read    func() []map[string]any
}

func newGRPCSubscriptionEndHarness(t *testing.T, nodeAddr string) *grpcSubscriptionEndHarness {
	t.Helper()
	read := captureSubscriptionEnds(t)
	manager := newManagerAgainstUpstream(t, nodeAddr)
	manager.SetEndpointNames(map[string]string{"grpc://" + nodeAddr: "node-g"})
	t.Cleanup(manager.Stop)
	return &grpcSubscriptionEndHarness{manager: manager, conn: dialRestoreListener(t, manager), read: read}
}

// subscribe opens a client stream through the router for host, as customer dapp-a, and returns it
// with the function that cancels it.
func (h *grpcSubscriptionEndHarness) subscribe(t *testing.T, host string) (grpc.ClientStream, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	ctx = metadata.AppendToOutgoingContext(ctx, chainlib.CustomerIDHeader, "dapp-a")
	stream, err := h.conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true}, "/"+restoreFeedMethod, grpc.ForceCodec(restoreRawCodec{}))
	require.NoError(t, err)
	request, err := proto.Marshal(&grpc_reflection_v1.ServerReflectionRequest{Host: host})
	require.NoError(t, err)
	require.NoError(t, stream.SendMsg(request))
	require.NoError(t, stream.CloseSend())
	return stream, cancel
}

// attached waits until the manager holds count clients on its one subscription.
func (h *grpcSubscriptionEndHarness) attached(t *testing.T, count int) {
	t.Helper()
	require.Eventually(t, func() bool {
		h.manager.lock.RLock()
		defer h.manager.lock.RUnlock()
		for _, sub := range h.manager.activeSubscriptions {
			sub.lock.RLock()
			clients := len(sub.connectedClients)
			sub.lock.RUnlock()
			return clients == count
		}
		return false
	}, 10*time.Second, 10*time.Millisecond, "the router never attached %d clients", count)
}

// receive reads one push off the client's stream.
func receive(t *testing.T, stream grpc.ClientStream) {
	t.Helper()
	var payload []byte
	require.NoError(t, stream.RecvMsg(&payload))
}

// streamEndsWith waits for the client's stream to end and returns its error: io.EOF for OK.
func streamEndsWith(t *testing.T, stream grpc.ClientStream) error {
	t.Helper()
	ended := make(chan error, 1)
	go func() {
		for {
			var payload []byte
			if err := stream.RecvMsg(&payload); err != nil {
				ended <- err
				return
			}
		}
	}()
	select {
	case err := <-ended:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("the client's stream did not end within 10s")
		return nil
	}
}

// subscribeGUIDs is the GUID of each stream subscribe the listener took, in order.
func subscribeGUIDs(t *testing.T) []string {
	t.Helper()
	var guids []string
	for _, record := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 200000) {
		if !strings.Contains(string(record), "in <<< GRPC stream subscribe") {
			continue
		}
		var line map[string]any
		require.NoError(t, json.Unmarshal(record, &line), string(record))
		guids = append(guids, fmt.Sprint(line["GUID"]))
	}
	return guids
}

// requireGRPCEvent checks what every gRPC subscription_end carries: the listener's chain and
// interface, the method, the provider's name, the customer, and none of the request's params or the
// node's address.
func requireGRPCEvent(t *testing.T, event map[string]any, nodeAddr string, secrets ...string) {
	t.Helper()
	require.Equal(t, "SUI", event["chain"])
	require.Equal(t, "grpc", event["api_interface"])
	require.Equal(t, restoreFeedMethod, event["method"])
	require.Equal(t, "node-g", event["upstream"])
	require.Equal(t, "dapp-a", event["customer"])
	require.NotContains(t, event, "connection", "a gRPC stream is its own connection, which no relay numbers")
	require.GreaterOrEqual(t, event["duration_ms"], float64(0))
	line, err := json.Marshal(event)
	require.NoError(t, err)
	for _, secret := range append(secrets, nodeAddr) {
		require.NotContains(t, string(line), secret)
	}
}

// The client ends its stream: one event, connection_closed, with the pushes it was sent and the
// GUID of its subscribe.
func TestGRPCSubscriptionEnd_TheClientEndsItsStream(t *testing.T) {
	upstream := startFakeStreamingUpstream(t)
	h := newGRPCSubscriptionEndHarness(t, upstream.addr)

	stream, cancel := h.subscribe(t, "host-param-1")
	requireUpstreamStreamOpened(t, upstream)
	upstream.messages <- marshalStreamPayload(t, "first")
	upstream.messages <- marshalStreamPayload(t, "second")
	receive(t, stream)
	receive(t, stream)
	cancel()

	event := subscriptionEnds(t, h.read, 1)[0]
	require.Equal(t, "connection_closed", event["end_reason"])
	require.Equal(t, float64(2), event["pushes"])
	require.Equal(t, false, event["shared"])
	guids := subscribeGUIDs(t)
	require.Len(t, guids, 1)
	require.Equal(t, guids[0], event["GUID"], "the subscribe's GUID, the one its relay_end carries")
	requireGRPCEvent(t, event, upstream.addr, "host-param-1")
}

// The node ends the stream with OK: one event, upstream_ended, and none more when the client's
// stream closes after it.
func TestGRPCSubscriptionEnd_TheUpstreamEndsTheStream(t *testing.T) {
	upstream := startFakeStreamingUpstream(t)
	h := newGRPCSubscriptionEndHarness(t, upstream.addr)

	stream, _ := h.subscribe(t, "host-param-1")
	requireUpstreamStreamOpened(t, upstream)
	upstream.messages <- marshalStreamPayload(t, "only")
	receive(t, stream)
	close(upstream.messages)
	require.ErrorIs(t, streamEndsWith(t, stream), io.EOF, "the node's OK reaches the client")

	event := subscriptionEnds(t, h.read, 1)[0]
	require.Equal(t, "upstream_ended", event["end_reason"])
	require.Equal(t, float64(1), event["pushes"])
	requireGRPCEvent(t, event, upstream.addr, "host-param-1")
}

// The node ends the stream with a status a restore would only repeat: upstream_ended.
func TestGRPCSubscriptionEnd_TheUpstreamRefusesTheStream(t *testing.T) {
	upstream := startRestoreUpstream(t)
	upstream.reject("host-param-1", codes.InvalidArgument)
	h := newGRPCSubscriptionEndHarness(t, upstream.addr)

	stream, _ := h.subscribe(t, "host-param-1")
	require.Equal(t, codes.InvalidArgument, status.Code(streamEndsWith(t, stream)))

	event := subscriptionEnds(t, h.read, 1)[0]
	require.Equal(t, "upstream_ended", event["end_reason"])
	require.Equal(t, float64(0), event["pushes"])
	requireGRPCEvent(t, event, upstream.addr, "host-param-1")
}

// The node's stream fails and the router cannot restore it: upstream_lost.
func TestGRPCSubscriptionEnd_TheUpstreamIsLost(t *testing.T) {
	upstream := startRestoreUpstream(t)
	fail := upstream.endFirstStreamOf("host-param-1")
	h := newGRPCSubscriptionEndHarness(t, upstream.addr)
	h.manager.maxRestoresWithoutProgress = 0 // the first failure gives the subscription up

	stream, _ := h.subscribe(t, "host-param-1")
	receive(t, stream)
	fail()
	require.Equal(t, codes.Unavailable, status.Code(streamEndsWith(t, stream)))

	event := subscriptionEnds(t, h.read, 1)[0]
	require.Equal(t, "upstream_lost", event["end_reason"])
	require.Equal(t, float64(1), event["pushes"])
	requireGRPCEvent(t, event, upstream.addr, "host-param-1")
}

// The router stops: router_shutdown.
func TestGRPCSubscriptionEnd_RouterShutdown(t *testing.T) {
	upstream := startFakeStreamingUpstream(t)
	h := newGRPCSubscriptionEndHarness(t, upstream.addr)

	stream, _ := h.subscribe(t, "host-param-1")
	requireUpstreamStreamOpened(t, upstream)
	h.attached(t, 1)
	h.manager.Stop()
	require.Equal(t, codes.Unavailable, status.Code(streamEndsWith(t, stream)))

	event := subscriptionEnds(t, h.read, 1)[0]
	require.Equal(t, "router_shutdown", event["end_reason"])
	requireGRPCEvent(t, event, upstream.addr, "host-param-1")
}

// The router stops while its subscriptions' listeners can run before Stop reaches them: each still
// ends router_shutdown, with UNAVAILABLE. The test holds the manager's lock, so a listener that a
// cancel woke first ends its clients while Stop waits for the lock.
func TestGRPCSubscriptionEnd_RouterShutdownRecordedBeforeAnyListenerWakes(t *testing.T) {
	upstream := startFakeStreamingUpstream(t)
	h := newGRPCSubscriptionEndHarness(t, upstream.addr)

	stream, _ := h.subscribe(t, "host-param-1")
	requireUpstreamStreamOpened(t, upstream)
	h.attached(t, 1)

	h.manager.lock.RLock()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		h.manager.Stop()
	}()
	time.Sleep(300 * time.Millisecond)
	h.manager.lock.RUnlock()
	<-stopped

	require.Equal(t, codes.Unavailable, status.Code(streamEndsWith(t, stream)))
	event := subscriptionEnds(t, h.read, 1)[0]
	require.Equal(t, "router_shutdown", event["end_reason"])
}

// The router's process exits once Stop returns, so each client's router_shutdown is written by then.
// The listener's cleanup runs on a goroutine Stop does not wait for: the test keeps it from running
// until Stop has returned, as a process that exits first would, then lets it run, which writes
// nothing twice.
func TestGRPCSubscriptionEnd_RouterShutdownWrittenBeforeStopReturns(t *testing.T) {
	upstream := startFakeStreamingUpstream(t)
	h := newGRPCSubscriptionEndHarness(t, upstream.addr)

	stream, _ := h.subscribe(t, "host-param-1")
	requireUpstreamStreamOpened(t, upstream)
	h.attached(t, 1)
	h.manager.lock.RLock()
	subs := make(map[string]*grpcActiveSubscription, len(h.manager.activeSubscriptions))
	for hashedParams, sub := range h.manager.activeSubscriptions {
		subs[hashedParams] = sub
		sub.cleanedUp.Store(true) // the listener's cleanup returns at once
	}
	h.manager.lock.RUnlock()
	require.Len(t, subs, 1)

	h.manager.Stop()

	events := h.read()
	require.Len(t, events, 1, "Stop returned before the client's subscription_end was written")
	require.Equal(t, "router_shutdown", events[0]["end_reason"])
	requireGRPCEvent(t, events[0], upstream.addr, "host-param-1")

	for hashedParams, sub := range subs {
		sub.cleanedUp.Store(false)
		h.manager.cleanupSubscription(hashedParams, sub)
	}
	require.Equal(t, codes.Unavailable, status.Code(streamEndsWith(t, stream)))
	subscriptionEnds(t, h.read, 1)
}

// A subscription ended by two paths at once reports the first reason recorded: a shutdown stays
// router_shutdown when the restore it interrupted then fails.
func TestGRPCSubscriptionEnd_TheFirstReasonRecordedIsKept(t *testing.T) {
	sub := &grpcActiveSubscription{}
	require.Equal(t, subscriptionEndSubscriptionClosed, sub.clientsEndReason())
	sub.endsFor(subscriptionEndRouterShutdown)
	sub.endsFor(subscriptionEndUpstreamLost)
	require.Equal(t, subscriptionEndRouterShutdown, sub.clientsEndReason())
}

// Two clients on one upstream stream: two events, the joiner's shared, each with its own reason.
func TestGRPCSubscriptionEnd_SharedStream(t *testing.T) {
	upstream := startFakeStreamingUpstream(t)
	h := newGRPCSubscriptionEndHarness(t, upstream.addr)

	creator, _ := h.subscribe(t, "host-param-1")
	requireUpstreamStreamOpened(t, upstream)
	h.attached(t, 1)
	joiner, leave := h.subscribe(t, "host-param-1")
	h.attached(t, 2)
	upstream.messages <- marshalStreamPayload(t, "both")
	receive(t, creator)
	receive(t, joiner)

	leave()
	joinerEnd := subscriptionEnds(t, h.read, 1)[0]
	require.Equal(t, "connection_closed", joinerEnd["end_reason"])
	require.Equal(t, true, joinerEnd["shared"])
	require.Equal(t, float64(1), joinerEnd["pushes"])

	close(upstream.messages)
	require.ErrorIs(t, streamEndsWith(t, creator), io.EOF)
	events := subscriptionEnds(t, h.read, 2)
	creatorEnd := events[1]
	require.Equal(t, "upstream_ended", creatorEnd["end_reason"])
	require.Equal(t, false, creatorEnd["shared"])
	require.Equal(t, float64(1), creatorEnd["pushes"])
	require.NotEqual(t, joinerEnd["GUID"], creatorEnd["GUID"])
	for _, event := range events {
		requireGRPCEvent(t, event, upstream.addr, "host-param-1")
	}
}

// A client that never reads falls a buffer behind and is dropped: client_too_slow, with the pushes
// it was sent. The client that keeps up writes nothing until it ends. Driven through the manager:
// gRPC's flow-control windows would hold far more than a buffer between the router and a client.
func TestGRPCSubscriptionEnd_ClientTooSlow(t *testing.T) {
	read := captureSubscriptionEnds(t)
	upstream := startFakeStreamingUpstream(t)
	manager := newManagerAgainstUpstream(t, upstream.addr)
	defer manager.Stop()

	message := newGrpcSubscriptionMessage(t)
	_, creatorReplies, err := manager.StartSubscription(utils.WithUniqueIdentifier(context.Background(), 41), message, "dapp-a", "1.1.1.1", "creator-conn", nil)
	require.NoError(t, err)
	requireUpstreamStreamOpened(t, upstream)
	_, _, err = manager.StartSubscription(utils.WithUniqueIdentifier(context.Background(), 42), message, "dapp-a", "1.1.1.1", "laggard-conn", nil)
	require.NoError(t, err)
	go func() {
		for range creatorReplies {
		}
	}()
	for i := 0; i <= subscriptionClientReplyBuffer; i++ {
		upstream.messages <- marshalStreamPayload(t, fmt.Sprintf("push-%d", i))
	}

	event := subscriptionEnds(t, read, 1)[0]
	require.Equal(t, "client_too_slow", event["end_reason"])
	require.Equal(t, "42", event["GUID"])
	require.Equal(t, true, event["shared"])
	require.Equal(t, float64(subscriptionClientReplyBuffer), event["pushes"])
}

// Unsubscribe, which no listener calls today, ends the client's subscription as client_unsubscribed.
func TestGRPCSubscriptionEnd_Unsubscribe(t *testing.T) {
	read := captureSubscriptionEnds(t)
	upstream := startFakeStreamingUpstream(t)
	manager := newManagerAgainstUpstream(t, upstream.addr)
	defer manager.Stop()

	ack, _, err := manager.StartSubscription(utils.WithUniqueIdentifier(context.Background(), 41), newGrpcSubscriptionMessage(t), "dapp-a", "1.1.1.1", "conn-1", nil)
	require.NoError(t, err)
	var routerID string
	for _, entry := range ack.GetMetadata() {
		if entry.Name == MetadataGRPCSubscriptionID {
			routerID = entry.Value
		}
	}
	require.NoError(t, manager.Unsubscribe(context.Background(), routerID, manager.ClientKey("dapp-a", "1.1.1.1", "conn-1")))
	// The listener's release when the stream then closes finds nothing more to report.
	require.NoError(t, manager.UnsubscribeAll(context.Background(), manager.ClientKey("dapp-a", "1.1.1.1", "conn-1")))

	event := subscriptionEnds(t, read, 1)[0]
	require.Equal(t, "client_unsubscribed", event["end_reason"])
	require.Equal(t, "41", event["GUID"])
}
