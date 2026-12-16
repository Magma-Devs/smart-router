package rpcsmartrouter

import (
	"context"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
	"google.golang.org/protobuf/types/dynamicpb"
)

// End to end, through the router's gRPC listener: repeated JSON requests for a method the node does
// not describe cost it one reflection lookup per reflection-timeout, not one per request.

// reflectionStreamLog records when a node opened each of its reflection streams.
type reflectionStreamLog struct {
	mu sync.Mutex
	at []time.Time
}

func (l *reflectionStreamLog) record() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.at = append(l.at, time.Now())
}

func (l *reflectionStreamLog) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.at)
}

// from returns the times of the streams opened after the first n.
func (l *reflectionStreamLog) from(n int) []time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]time.Time(nil), l.at[n:]...)
}

// startReflectionCountingNode is startReflectingNode, recording the reflection streams it serves.
func startReflectionCountingNode(t *testing.T) (addr string, reflectionStreams *reflectionStreamLog) {
	t.Helper()
	file := reflectedFile()
	request, reply := file.Messages().ByName("Request"), file.Messages().ByName("Reply")
	handler := func(_ any, _ context.Context, decode func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
		if err := decode(dynamicpb.NewMessage(request)); err != nil {
			return nil, err
		}
		return dynamicpb.NewMessage(reply), nil
	}
	reflectionStreams = &reflectionStreamLog{}
	counting := func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
		if strings.Contains(info.FullMethod, "ServerReflectionInfo") {
			reflectionStreams.record()
		}
		return next(srv, ss)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer(grpc.StreamInterceptor(counting))
	for service, method := range map[string]string{"routertest.reflected.v1.Query": "Get", "routertest.reflected.v1.Tx": "Broadcast"} {
		srv.RegisterService(&grpc.ServiceDesc{
			ServiceName: service,
			HandlerType: (*any)(nil),
			Methods:     []grpc.MethodDesc{{MethodName: method, Handler: handler}},
			Metadata:    file.Path(),
		}, struct{}{})
	}
	reflection.Register(srv)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String(), reflectionStreams
}

// requireNoDefinitionFromTheNode requires that a request ended on the node's missing definition: one
// relay_end, NODE_UNIMPLEMENTED, with one attempt, not sent for want of the method's definition
// (ErrNoMethodDescriptor). That verdict and that attempt come only from the method definition lookup,
// so the request reached it and was not refused before.
func requireNoDefinitionFromTheNode(t *testing.T, read func() []string, seen int) {
	t.Helper()
	events := newRelayEndsSince(read, seen)
	require.Len(t, events, 1, "one relay_end")
	require.Equal(t, common.RouterErrorNodeUnimplemented.Name, relayEndField(t, events[0], "error_code"), "the method definition lookup answered")
	attempts, isList := relayEndField(t, events[0], "attempts").([]any)
	require.True(t, isList)
	require.Len(t, attempts, 1, "one attempt, on the one provider")
	attempt, isObject := attempts[0].(map[string]any)
	require.True(t, isObject)
	require.Equal(t, attemptOutcomeNotSent, attempt["outcome"], "the method definition lookup answered")
	require.Contains(t, attempt["message"], routersession.ErrNoMethodDescriptor.Error(), "for want of the method's definition")
}

// settled waits until the node has opened no reflection stream for quiet, so what the router does at
// startup (the warm-up sweep, the reflection snapshot) is not counted against the requests that
// follow. It returns how many streams the node has opened.
func settled(t *testing.T, streams *reflectionStreamLog, quiet time.Duration) int {
	t.Helper()
	last, since := streams.count(), time.Now()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
		if now := streams.count(); now != last {
			last, since = now, time.Now()
		} else if time.Since(since) >= quiet {
			return last
		}
	}
	t.Fatal("the node's reflection streams did not settle")
	return 0
}

// requireOneLookupPerReflectionTimeout requires that the node's reflection streams opened while the
// requests ran (lookups) are each at least one reflection-timeout after the one before. The router
// remembers the node's "not described" for one reflection-timeout from the moment the answer
// arrives, which is after the node opened that lookup's stream, so a lapse allows one more lookup
// and no sooner. A slow run makes more lapses, and so more lookups, but never two within the memory.
func requireOneLookupPerReflectionTimeout(t *testing.T, lookups []time.Time, started time.Time, elapsed time.Duration, requests int) {
	t.Helper()
	offsets := make([]time.Duration, 0, len(lookups))
	for _, at := range lookups {
		offsets = append(offsets, at.Sub(started).Round(time.Millisecond))
	}
	t.Logf("%d requests over %v: lookups at %v", requests, elapsed.Round(time.Millisecond), offsets)
	for i := 1; i < len(lookups); i++ {
		require.GreaterOrEqual(t, lookups[i].Sub(lookups[i-1]), protobufCheckReflectionTimeout,
			"%d requests over %v: lookups at %v, two within one reflection-timeout (%v)",
			requests, elapsed.Round(time.Millisecond), offsets, protobufCheckReflectionTimeout)
	}
	require.LessOrEqual(t, len(lookups), 1+int(elapsed/protobufCheckReflectionTimeout),
		"%d requests over %v cost the node at most one lookup, plus one per reflection-timeout (%v) they took: lookups at %v",
		requests, elapsed.Round(time.Millisecond), protobufCheckReflectionTimeout, offsets)
}

func TestGRPCListener_RepeatedJSONRequestsForAnUndescribedMethodCostTheNodeOneLookup(t *testing.T) {
	const requests = 20
	read := captureRelayEnds(t)
	addr, reflectionStreams := startReflectionCountingNode(t)
	client, _, _ := startProtobufCheckRouterServing(t, undescribedReadMethod, undescribedWriteMethod, addr)

	// The first request opens the connection; let its startup reflection finish.
	_, _, err := invokeRaw(t, client, undescribedReadMethod, []byte(`{"id":"7"}`))
	require.Error(t, err)
	before := settled(t, reflectionStreams, 300*time.Millisecond)

	started := time.Now()
	for range requests {
		seen := len(read())
		_, _, err := invokeRaw(t, client, undescribedReadMethod, []byte(`{"id":"7"}`))
		require.Error(t, err, "no definition of the method, so the request is not sent")
		requireNoDefinitionFromTheNode(t, read, seen)
	}
	elapsed := time.Since(started)
	requireOneLookupPerReflectionTimeout(t, reflectionStreams.from(before), started, elapsed, requests)
}

// A method missing from a service the node describes and lists: the service list cannot answer for
// it, so only the memory of the service's last read keeps repeated requests from each asking the
// node again. That memory lapses one reflection-timeout after each read, the warm-up sweep's or a
// request's, so the requests cost one more read per reflection-timeout they take.
func TestGRPCListener_RepeatedJSONRequestsForAMethodADescribedServiceLacksCostTheNodeOneLookup(t *testing.T) {
	const requests = 20
	const missingMethod = "routertest.reflected.v1.Query/Nope"
	read := captureRelayEnds(t)
	addr, reflectionStreams := startReflectionCountingNode(t)
	client, _, _ := startProtobufCheckRouterServing(t, missingMethod, reflectedWriteMethod, addr)

	_, _, err := invokeRaw(t, client, missingMethod, []byte(`{"id":"7"}`))
	require.Error(t, err)
	before := settled(t, reflectionStreams, 300*time.Millisecond)

	started := time.Now()
	for range requests {
		seen := len(read())
		_, _, err := invokeRaw(t, client, missingMethod, []byte(`{"id":"7"}`))
		require.Error(t, err, "the service has no such method, so the request is not sent")
		requireNoDefinitionFromTheNode(t, read, seen)
	}
	elapsed := time.Since(started)
	requireOneLookupPerReflectionTimeout(t, reflectionStreams.from(before), started, elapsed, requests)
}

// A relay the router has ended, for a method whose "not described" answer is remembered, is a
// cancellation and not the endpoint's fault, as it was before the answer was remembered. Without
// the sentinel the answer is an unclassified error, which marks the endpoint unhealthy.
func TestSendGRPCRelay_AnEndedRelayForARememberedMethodIsNotTheEndpointsFault(t *testing.T) {
	addr, _ := startReflectingNode(t)
	nodeUrl := common.NodeUrl{Url: "grpc://" + addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true, ReflectionTimeout: time.Second}}
	connection, err := routersession.NewDirectRPCConnection(context.Background(), nodeUrl, 5, "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close() })
	sender := &DirectRPCRelaySender{directConnection: connection, endpointName: "grpc-endpoint", chainFamily: common.ChainFamily(-1)}
	relay := func(ctx context.Context, path string) error {
		_, err := sender.sendGRPCRelay(ctx, &grpcStatusChainMessage{mockChainMessage: &mockChainMessage{
			apiInterface: "grpc",
			rpcMessage:   &rpcInterfaceMessages.GrpcMessage{Path: path, Msg: []byte(`{"id":"7"}`)},
		}}, 2*time.Second)
		return err
	}

	for _, path := range []string{undescribedReadMethod, "routertest.reflected.v1.Query/Nope"} {
		// A live relay: no definition, and the answer is remembered from here on.
		require.ErrorIs(t, relay(context.Background(), path), routersession.ErrNoMethodDescriptor, path)

		cancelled, cancel := context.WithCancel(context.Background())
		cancel()
		expired, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		for name, ctx := range map[string]context.Context{"cancelled": cancelled, "past the caller's deadline": common.WithCallerDeadline(expired)} {
			err := relay(ctx, path)
			require.Error(t, err)
			clientCancel := common.IsClientCancellation(err, ctx)
			require.True(t, clientCancel, "%s, %s: the relay's end is its own: %v", path, name, err)
			unhealthy, backoff := classifyEndpointHealth(healthVerdict(err, common.ChainFamily(-1), common.TransportGRPC), clientCancel)
			require.False(t, unhealthy, "%s, %s: the endpoint is not marked unhealthy", path, name)
			require.False(t, backoff, "%s, %s: nor held off", path, name)
		}
		cancelExpired()
	}
}
