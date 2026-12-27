package rpcsmartrouter

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy"
	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// MAG-5849: a node that accepts the connection and ends a new subscription's stream with a status
// before its first message has failed that attempt, as a refused dial has. The walk that placed
// the stream goes on to the next endpoint within the relay retry limit, and the client, which got
// the stream's acknowledgement and nothing else, is served from there.

// subscribeHostWith opens a subscription whose request names host, on an API of category, from the
// client stream "conn-"+host.
func subscribeHostWith(t *testing.T, manager *DirectGRPCSubscriptionManager, host string, category spectypes.SpecCategory) <-chan *pairingtypes.RelayReply {
	t.Helper()
	message := newGrpcSubscriptionMessageWithCategory(t, []byte(`{"host":"`+host+`"}`), category)
	_, replies, err := manager.StartSubscription(context.Background(), message, "dapp", "1.1.1.1", "conn-"+host, nil)
	require.NoError(t, err, "the stream opens and is acknowledged before the node's status arrives")
	return replies
}

// newChargedGRPCFailoverManager is newGRPCFailoverManager with optimizer, which is told of the
// failures the manager charges.
func newChargedGRPCFailoverManager(t *testing.T, primary, backup []string, optimizer WebSocketEndpointOptimizer) *DirectGRPCSubscriptionManager {
	t.Helper()
	tier := func(addrs []string) []*common.NodeUrl {
		endpoints := make([]*common.NodeUrl, 0, len(addrs))
		for _, addr := range addrs {
			endpoints = append(endpoints, &common.NodeUrl{Url: "grpc://" + addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true}})
		}
		return endpoints
	}
	config := DefaultGRPCStreamingConfig()
	config.ConnectionTimeout = grpcFailoverDialTimeout
	primaryTier, backupTier := tier(primary), tier(backup)
	manager := NewDirectGRPCSubscriptionManager(nil, "SUI", spectypes.APIInterfaceGrpc, primaryTier, backupTier, optimizer, config)
	t.Cleanup(manager.Stop)
	for _, endpoint := range append(primaryTier, backupTier...) {
		pool, err := manager.getOrCreatePool(endpoint)
		require.NoError(t, err)
		pool.descriptors.cache.Store("grpc.reflection.v1.ServerReflection.ServerReflectionInfo", streamingMethodDescriptor(t))
	}
	return manager
}

// A refusal of the router (an expired key, a spent quota) and the endpoint's own failure move the
// subscription on: the second primary serves it, and the backup is not asked.
func TestGRPCSubscribe_AStreamTheNodeEndsBeforeItsFirstMessageMovesToTheNextEndpoint(t *testing.T) {
	for _, code := range []codes.Code{
		codes.PermissionDenied,  // P2 of the ticket: an expired key
		codes.Unauthenticated,   // a revoked credential
		codes.ResourceExhausted, // a spent quota
		codes.Unavailable,       // P2b: a load balancer with no backend
		codes.Internal,
	} {
		t.Run(code.String(), func(t *testing.T) {
			primary1, primary2, backup := startRestoreUpstream(t), startRestoreUpstream(t), startRestoreUpstream(t)
			primary1.reject("h", code)
			manager := newGRPCFailoverManager(t, []string{primary1.addr, primary2.addr}, []string{backup.addr})

			replies := subscribeHostWith(t, manager, "h", spectypes.SpecCategory{HangingApi: true})
			require.Equal(t, "h", awaitStreamPayload(t, replies), "the second primary serves the subscription")

			require.Equal(t, 1, primary1.streamsOpened("h"), "the refusing primary is asked once")
			require.Equal(t, 1, primary2.streamsOpened("h"))
			require.Zero(t, backup.totalOpened(), "the backup tier is for when every primary failed")
			require.Equal(t, int64(1), manager.GetActiveSubscriptionCount())
			requireStillOpen(t, replies)
		})
	}

	t.Run("every primary refusing: the backup serves", func(t *testing.T) {
		primary1, primary2, backup := startRestoreUpstream(t), startRestoreUpstream(t), startRestoreUpstream(t)
		primary1.reject("h", codes.PermissionDenied)
		primary2.reject("h", codes.Unavailable)
		manager := newGRPCFailoverManager(t, []string{primary1.addr, primary2.addr}, []string{backup.addr})

		replies := subscribeHostWith(t, manager, "h", spectypes.SpecCategory{HangingApi: true})
		require.Equal(t, "h", awaitStreamPayload(t, replies), "the backup serves the subscription")
		require.Equal(t, [3]int{1, 1, 1}, [3]int{primary1.streamsOpened("h"), primary2.streamsOpened("h"), backup.streamsOpened("h")},
			"[first primary, second primary, backup]: each is asked once")
	})

	t.Run("a node past the refusing one that refuses the connection is passed too", func(t *testing.T) {
		primary1, backup := startRestoreUpstream(t), startRestoreUpstream(t)
		dead := startRefusingGRPCEndpoint(t)
		primary1.reject("h", codes.PermissionDenied)
		manager := newGRPCFailoverManager(t, []string{primary1.addr, dead.addr}, []string{backup.addr})

		replies := subscribeHostWith(t, manager, "h", spectypes.SpecCategory{HangingApi: true})
		require.Equal(t, "h", awaitStreamPayload(t, replies), "the backup serves the subscription")
		require.Equal(t, int32(1), dead.dials.Load(), "the walk goes on past the refused stream as it goes past a refused dial")
	})
}

// The walk the refused stream goes on with is the one that placed it: its retry limit counts the
// attempt the node refused, and when it is spent the client's stream ends as it did before, with
// UNAVAILABLE for a refusal of the router and none of the node's text.
func TestGRPCSubscribe_ARefusedStreamMovesWithinTheRelayRetryLimit(t *testing.T) {
	for _, tc := range []struct {
		name    string
		retries int
		opened  [3]int // [first primary, second primary, backup]
	}{
		{"limit 0: the refused attempt was the only one", 0, [3]int{1, 0, 0}},
		{"limit 1: the second primary was the one retry", 1, [3]int{1, 1, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			primary1, primary2, backup := startRestoreUpstream(t), startRestoreUpstream(t), startRestoreUpstream(t)
			primary1.reject("h", codes.PermissionDenied)
			primary2.reject("h", codes.PermissionDenied)
			manager := newGRPCFailoverManager(t, []string{primary1.addr, primary2.addr}, []string{backup.addr})
			manager.relayRetryLimit = func() int { return tc.retries }

			replies := subscribeHostWith(t, manager, "h", spectypes.SpecCategory{HangingApi: true})
			awaitClosed(t, replies, 3*time.Second)

			endErr := manager.SubscriptionEndError(clientKeyOf(manager, "h"))
			require.Equal(t, codes.Unavailable, status.Code(endErr), "got %v", endErr)
			require.NotContains(t, status.Convert(endErr).Message(), "rejected", "the node's text about the router's key reaches no client")
			// A move or a restore, had one started, would have opened a stream well within this.
			time.Sleep(300 * time.Millisecond)
			require.Equal(t, tc.opened, [3]int{primary1.streamsOpened("h"), primary2.streamsOpened("h"), backup.streamsOpened("h")})
			require.Eventually(t, func() bool { return manager.GetActiveSubscriptionCount() == 0 },
				3*time.Second, 10*time.Millisecond, "the ended subscription is released")
		})
	}
}

// What does not move: a write, which may have reached the node; a request the error registry reads
// as its own fault (INVALID_ARGUMENT, rated non-retryable), which every node would refuse; and a
// stream that delivered before it was refused, which the walk placed and is over.
func TestGRPCSubscribe_WhatARefusedStreamDoesNotMovePast(t *testing.T) {
	t.Run("a write is sent to one node", func(t *testing.T) {
		primary1, primary2 := startRestoreUpstream(t), startRestoreUpstream(t)
		primary1.reject("w", codes.PermissionDenied)
		manager := newGRPCFailoverManager(t, []string{primary1.addr, primary2.addr}, nil)

		replies := subscribeHostWith(t, manager, "w", spectypes.SpecCategory{HangingApi: true, Stateful: common.CONSISTENCY_SELECT_ALL_PROVIDERS})
		awaitClosed(t, replies, 3*time.Second)
		require.Equal(t, codes.Unavailable, status.Code(manager.SubscriptionEndError(clientKeyOf(manager, "w"))))
		time.Sleep(300 * time.Millisecond)
		require.Zero(t, primary2.totalOpened(), "the transaction is not submitted to a second node")
	})

	for _, code := range []codes.Code{codes.InvalidArgument} {
		t.Run("the request's own fault: "+code.String(), func(t *testing.T) {
			primary1, primary2 := startRestoreUpstream(t), startRestoreUpstream(t)
			primary1.reject("bad", code)
			manager := newGRPCFailoverManager(t, []string{primary1.addr, primary2.addr}, nil)

			replies := subscribeHostWith(t, manager, "bad", spectypes.SpecCategory{HangingApi: true})
			awaitClosed(t, replies, 3*time.Second)
			endErr := manager.SubscriptionEndError(clientKeyOf(manager, "bad"))
			require.Equal(t, code, status.Code(endErr), "the client gets the node's status, got %v", endErr)
			time.Sleep(300 * time.Millisecond)
			require.Zero(t, primary2.totalOpened(), "another node would refuse the same request")
		})
	}

	t.Run("a stream refused after it delivered", func(t *testing.T) {
		primary1, primary2 := startRestoreUpstream(t), startRestoreUpstream(t)
		manager := newGRPCFailoverManager(t, []string{primary1.addr, primary2.addr}, nil)

		replies := subscribeHostWith(t, manager, "h", spectypes.SpecCategory{HangingApi: true})
		require.Equal(t, "h", awaitStreamPayload(t, replies))
		primary1.refuseAll()

		awaitClosed(t, replies, 3*time.Second)
		require.Equal(t, codes.Unavailable, status.Code(manager.SubscriptionEndError(clientKeyOf(manager, "h"))))
		time.Sleep(300 * time.Millisecond)
		require.Zero(t, primary2.totalOpened(), "the walk ended when the stream answered")
	})
}

// The refused attempt is charged as an HTTP relay's node error is: the endpoint's own failure is
// scored, and a refusal of the router is not (the registry puts the endpoint at fault for the
// first alone).
func TestGRPCSubscribe_ARefusedStreamIsChargedAsARelayIs(t *testing.T) {
	for _, tc := range []struct {
		code    codes.Code
		charged int
	}{
		{codes.Unavailable, 1},
		{codes.PermissionDenied, 0},
	} {
		t.Run(tc.code.String(), func(t *testing.T) {
			withFreshRelayHoldoff(t)
			primary1, primary2 := startRestoreUpstream(t), startRestoreUpstream(t)
			primary1.reject("h", tc.code)
			optimizer := &chargingOptimizer{charged: map[string]int{}}
			manager := newChargedGRPCFailoverManager(t, []string{primary1.addr, primary2.addr}, nil, optimizer)

			replies := subscribeHostWith(t, manager, "h", spectypes.SpecCategory{HangingApi: true})
			require.Equal(t, "h", awaitStreamPayload(t, replies))
			require.Equal(t, tc.charged, optimizer.failures()["grpc://"+primary1.addr])
			require.Zero(t, optimizer.failures()["grpc://"+primary2.addr], "the endpoint that serves is not charged")
		})
	}
}

// scriptedStreamNode is a gRPC node that runs script on each stream once it has read the request,
// with the stream's number on this node, from 1. opened counts the streams.
type scriptedStreamNode struct {
	addr   string
	opened atomic.Int32
}

func startScriptedStreamNode(t *testing.T, script func(n int, stream grpc.ServerStream) error) *scriptedStreamNode {
	t.Helper()
	node := &scriptedStreamNode{}
	handler := func(_ any, stream grpc.ServerStream) error {
		var request []byte
		if err := stream.RecvMsg(&request); err != nil {
			return err
		}
		return script(int(node.opened.Add(1)), stream)
	}
	server := grpc.NewServer(grpc.UnknownServiceHandler(handler), grpc.ForceServerCodec(grpcproxy.RawBytesCodec{}))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	node.addr = listener.Addr().String()
	return node
}

// sendOnceAndHold sends marker as the stream's one message and holds the stream open until the
// router ends it.
func sendOnceAndHold(t *testing.T, stream grpc.ServerStream, marker string) error {
	if err := stream.SendMsg(marshalStreamPayload(t, marker)); err != nil {
		return err
	}
	<-stream.Context().Done()
	return nil
}

// subscriptionParamsKey is the key a subscription whose request names host is shared under.
func subscriptionParamsKey(t *testing.T, manager *DirectGRPCSubscriptionManager, host string) (string, *rpcInterfaceMessages.GrpcMessage) {
	t.Helper()
	message := newGrpcSubscriptionMessageWithCategory(t, []byte(`{"host":"`+host+`"}`), spectypes.SpecCategory{HangingApi: true})
	grpcMessage, ok := message.GetRPCMessage().(*rpcInterfaceMessages.GrpcMessage)
	require.True(t, ok)
	return manager.hashSubscriptionParams(grpcMessage.Path, grpcMessage.Msg), grpcMessage
}

// A client arriving with the same params asks, under the manager's lock alone, which url a live
// stream is on (liveStreamIsOn, joinableNowLocked, displaceSubscriptionLocked), so the move writes
// the url under that lock as well as the subscription's. Run with -race: a url written under the
// subscription's lock alone races with each of those reads.
func TestGRPCSubscribe_TheURLOfAMovingStreamIsReadSafelyByArrivingClients(t *testing.T) {
	primary1, primary2 := startRestoreUpstream(t), startRestoreUpstream(t)
	primary1.reject("h", codes.PermissionDenied)
	manager := newGRPCFailoverManager(t, []string{primary1.addr, primary2.addr}, nil)
	require.True(t, manager.config.SubscriptionSharingEnabled)
	paramsKey, _ := subscriptionParamsKey(t, manager, "h")

	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			select {
			case <-stop:
				return
			default:
				manager.liveStreamIsOn(paramsKey, "grpc://"+primary2.addr)
			}
		}
	}()
	replies := subscribeHostWith(t, manager, "h", spectypes.SpecCategory{HangingApi: true})
	require.Equal(t, "h", awaitStreamPayload(t, replies), "the second primary serves the subscription")
	close(stop)
	<-stopped
	require.True(t, manager.liveStreamIsOn(paramsKey, "grpc://"+primary2.addr), "the moved stream is on the second primary")
}

// The move opens no second stream for one feed on a node that already holds a live one for it (a
// replacement opened in the background while the stream was displaced, or another displaced
// stream): main's walk opens none either (createNewSubscription). The refused stream is then
// handled as when the walk cannot go on: a refusal of the router ends it with UNAVAILABLE, and the
// live stream is untouched.
func TestGRPCSubscribe_ARefusedStreamDoesNotMoveOntoANodeThatHoldsALiveStreamForItsFeed(t *testing.T) {
	refuse := make(chan struct{})
	primary1 := startScriptedStreamNode(t, func(_ int, stream grpc.ServerStream) error {
		select {
		case <-refuse:
			return status.Error(codes.PermissionDenied, "api key has expired")
		case <-stream.Context().Done():
			return nil
		}
	})
	primary2 := startScriptedStreamNode(t, func(_ int, stream grpc.ServerStream) error { return sendOnceAndHold(t, stream, "live") })
	manager := newGRPCFailoverManager(t, []string{primary1.addr, primary2.addr}, nil)
	paramsKey, grpcMessage := subscriptionParamsKey(t, manager, "h")

	// The client's stream opens on the first primary, which sends nothing yet.
	replies := subscribeHostWith(t, manager, "h", spectypes.SpecCategory{HangingApi: true})
	require.Eventually(t, func() bool { return primary1.opened.Load() == 1 }, 3*time.Second, 10*time.Millisecond)

	// A second live stream for the same feed is open on the second primary.
	second := &common.NodeUrl{Url: "grpc://" + primary2.addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true}}
	_, live, err := manager.createNewSubscription(context.Background(), second, nil, grpcMessage.Path, "", grpcMessage.Msg, nil, paramsKey,
		manager.ClientKey("dapp", "1.1.1.1", "conn-live"), false)
	require.NoError(t, err)
	require.Equal(t, "live", awaitStreamPayload(t, live))
	require.True(t, manager.liveStreamIsOn(paramsKey, second.Url))

	// The first primary now refuses the client's stream before its first message.
	close(refuse)
	awaitClosed(t, replies, 3*time.Second)
	require.Equal(t, codes.Unavailable, status.Code(manager.SubscriptionEndError(clientKeyOf(manager, "h"))))
	// A move, had one started, would have opened its stream well within this.
	time.Sleep(300 * time.Millisecond)
	require.Equal(t, int32(1), primary2.opened.Load(), "no second stream for the feed on the node that holds one")
	requireStillOpen(t, live)
}

// A quiet feed can go minutes without a message. A stream the node ends once it has stayed up for
// restoreStableAfter was accepted, so its end is not the walk's attempt failing: it is restored on
// its own endpoint, as main restores it, and the endpoint is not charged with a failed attempt.
func TestGRPCSubscribe_AQuietStreamTheNodeEndsAfterItWasUpIsRestoredNotMoved(t *testing.T) {
	end := make(chan struct{})
	primary1 := startScriptedStreamNode(t, func(n int, stream grpc.ServerStream) error {
		if n > 1 {
			return sendOnceAndHold(t, stream, "restored")
		}
		select {
		case <-end:
			return status.Error(codes.Unavailable, "max connection age reached")
		case <-stream.Context().Done():
			return nil
		}
	})
	primary2 := startScriptedStreamNode(t, func(_ int, stream grpc.ServerStream) error { return sendOnceAndHold(t, stream, "moved") })
	optimizer := &chargingOptimizer{charged: map[string]int{}}
	manager := newChargedGRPCFailoverManager(t, []string{primary1.addr, primary2.addr}, nil, optimizer)
	manager.restoreStableAfter = 200 * time.Millisecond

	replies := subscribeHostWith(t, manager, "h", spectypes.SpecCategory{HangingApi: true})
	require.Eventually(t, func() bool { return primary1.opened.Load() == 1 }, 3*time.Second, 10*time.Millisecond)
	time.Sleep(2 * manager.restoreStableAfter)
	close(end)

	require.Equal(t, "restored", awaitStreamPayload(t, replies), "the stream is restored on its own endpoint")
	require.Zero(t, primary2.opened.Load(), "the stream does not move")
	require.Zero(t, optimizer.failures()["grpc://"+primary1.addr], "a stream that was up is not charged as a failed attempt")
}

// The node's claim about itself or its data moves on, as an HTTP relay is retried past it (the
// error registry rates each retryable): NOT_FOUND and OUT_OF_RANGE (data this node does not hold),
// UNIMPLEMENTED (a method this node does not offer), FAILED_PRECONDITION and ALREADY_EXISTS. The
// node answered for itself, so it is not charged. When every node the walk reaches gives it, the
// client's stream ends with the node's status, as before.
func TestGRPCSubscribe_TheNodesClaimAboutItselfMovesUncharged(t *testing.T) {
	for _, code := range []codes.Code{codes.NotFound, codes.OutOfRange, codes.Unimplemented, codes.FailedPrecondition, codes.AlreadyExists} {
		t.Run(code.String(), func(t *testing.T) {
			withFreshRelayHoldoff(t)
			primary1, primary2 := startRestoreUpstream(t), startRestoreUpstream(t)
			primary1.reject("h", code)
			optimizer := &chargingOptimizer{charged: map[string]int{}}
			manager := newChargedGRPCFailoverManager(t, []string{primary1.addr, primary2.addr}, nil, optimizer)

			replies := subscribeHostWith(t, manager, "h", spectypes.SpecCategory{HangingApi: true})
			require.Equal(t, "h", awaitStreamPayload(t, replies), "the second primary serves the subscription")
			require.Equal(t, [2]int{1, 1}, [2]int{primary1.streamsOpened("h"), primary2.streamsOpened("h")})
			require.Zero(t, optimizer.failures()["grpc://"+primary1.addr], "the node answered for itself")
		})
	}

	t.Run("every node gives it: the client gets the node's status", func(t *testing.T) {
		primary1, primary2 := startRestoreUpstream(t), startRestoreUpstream(t)
		primary1.reject("h", codes.NotFound)
		primary2.reject("h", codes.NotFound)
		manager := newGRPCFailoverManager(t, []string{primary1.addr, primary2.addr}, nil)

		replies := subscribeHostWith(t, manager, "h", spectypes.SpecCategory{HangingApi: true})
		awaitClosed(t, replies, 3*time.Second)
		endErr := manager.SubscriptionEndError(clientKeyOf(manager, "h"))
		require.Equal(t, codes.NotFound, status.Code(endErr), "got %v", endErr)
		require.Equal(t, [2]int{1, 1}, [2]int{primary1.streamsOpened("h"), primary2.streamsOpened("h")})
	})
}
