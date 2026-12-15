package rpcsmartrouter

import (
	"context"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

// MAG-5835: what relay_end records for a request the router refused before any upstream was asked.
// A refusal names no transport fault, and its code is the router's verdict, never one read from the
// refusal's words or the parser error inside it.

// A gRPC request refused before a provider is picked, the caller's mistake, is recorded with
// USER_INVALID_PARAMS, the verdict an attempt refused the same way carries. A body cut short makes
// the parser say "unexpected EOF", and the binary check wraps the io sentinel itself, so the relay's
// code read PROTOCOL_CONNECTION_CLOSED though no connection was opened.
func TestRelayEnd_AGRPCRequestRefusedBeforeAProviderIsPickedNamesNoConnectionFault(t *testing.T) {
	t.Run("a binary body cut short", func(t *testing.T) {
		read := captureRelayEnds(t)
		addr, calls := startDecodingNode(t)
		client, _ := startProtobufCheckRouter(t, addr)

		seen := len(read())
		// Field 1 says five bytes follow, and one does.
		_, _, err := invokeRaw(t, client, protobufCheckReadMethod, []byte{0x0a, 0x05, 0x61})
		require.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
		require.Zero(t, calls.Load(), "premise: no node receives the request")

		events := newRelayEndsSince(read, seen)
		require.Len(t, events, 1)
		require.Equal(t, relayOutcomeRejectedBeforeDispatch, relayEndField(t, events[0], "outcome"))
		require.Equal(t, common.RouterErrorUserInvalidParams.Name, relayEndField(t, events[0], "error_code"))
		require.Empty(t, relayEndField(t, events[0], "attempts"))
	})
	t.Run("JSON cut short", func(t *testing.T) {
		read := captureRelayEnds(t)
		addr, calls := startReflectingNode(t)
		client, _, _ := startProtobufCheckRouterServing(t, reflectedReadMethod, reflectedWriteMethod, addr)

		for _, method := range []string{reflectedReadMethod, reflectedWriteMethod} {
			seen := len(read())
			_, _, err := invokeRaw(t, client, method, []byte(`{"id":`))
			require.Equal(t, codes.InvalidArgument, status.Code(err), "%s: %v", method, err)

			events := newRelayEndsSince(read, seen)
			require.Len(t, events, 1, method)
			require.Equal(t, relayOutcomeRejectedBeforeDispatch, relayEndField(t, events[0], "outcome"), method)
			require.Equal(t, common.RouterErrorUserInvalidParams.Name, relayEndField(t, events[0], "error_code"), method)
		}
		require.Zero(t, calls.Load(), "no node receives the requests")
	})
}

// A JSON gRPC request whose value the method's message does not read is refused when it is sent,
// after a provider is picked, and nothing is sent (MAG-5676). The conversion's error repeats the
// caller's value, so its text named the verdict: a value reading "rate limit exceeded" was recorded
// NODE_RATE_LIMITED, "connection reset by peer" PROTOCOL_CONNECTION_RESET, and so on, in relay_end
// and in smartrouter_errors_total. Each attempt is filed by the sender's verdict instead
// (MAG-5134), whatever the value says.
func TestRelayEnd_ARefusedGRPCRequestsVerdictIsNotReadFromTheCallersValue(t *testing.T) {
	counted := captureErrorsTotal(t)
	read := captureRelayEnds(t)
	const providers = 3
	var addrs []string
	var calls []*atomic.Int32
	for range providers {
		addr, count := startReflectingNode(t)
		addrs = append(addrs, addr)
		calls = append(calls, count)
	}
	client, endpoints, _ := startProtobufCheckRouterConfigured(t, nil, reflectedReadMethod, reflectedWriteMethod, addrs...)

	callerFault := string(common.ErrorSourceClient) + " " + common.RouterErrorUserInvalidParams.Name
	for _, body := range []string{
		`{"inner":5}`,
		`{"inner":"unexpected EOF"}`,
		`{"inner":"connection reset by peer"}`,
		`{"inner":"rate limit exceeded"}`,
	} {
		for _, method := range []string{reflectedReadMethod, reflectedWriteMethod} {
			counted.reset()
			seen := len(read())
			_, _, err := invokeRaw(t, client, method, []byte(body))
			require.Equal(t, codes.InvalidArgument, status.Code(err), "%s %s: %v", method, body, err)

			events := newRelayEndsSince(read, seen)
			require.Len(t, events, 1, "%s %s", method, body)
			require.Equal(t, relayOutcomeRejectedBeforeDispatch, relayEndField(t, events[0], "outcome"), "%s %s", method, body)
			require.Equal(t, common.RouterErrorUserInvalidParams.Name, relayEndField(t, events[0], "error_code"), "%s %s", method, body)
			attempts, isList := relayEndField(t, events[0], "attempts").([]any)
			require.True(t, isList, "%s %s", method, body)
			require.NotEmpty(t, attempts, "%s %s", method, body)
			for _, raw := range attempts {
				attempt, isObject := raw.(map[string]any)
				require.True(t, isObject)
				require.Equal(t, attemptOutcomeNotSent, attempt["outcome"], "%s %s", method, body)
				require.Equal(t, common.RouterErrorUserInvalidParams.Name, attempt["error_code"], "%s %s", method, body)
			}

			// Each attempt's goroutine counts the attempt before it hands the processor its result (the
			// deferred SetResponse in sendRelayToDirectEndpoints), and relay_end is written once the
			// relay has every listed attempt's result. So with the event read, every count for these
			// attempts has landed: each once, under the caller's fault, and none under another name.
			callerCounts := map[string]int{}
			for key, n := range counted.read() {
				if strings.HasPrefix(key, string(common.ErrorSourceClient)+" ") {
					callerCounts[key] = n
				}
			}
			require.Equal(t, map[string]int{callerFault: len(attempts)}, callerCounts, "%s %s", method, body)
		}
	}
	for i, count := range calls {
		require.Zero(t, count.Load(), "node %d received a request", i)
	}
	for i, endpoint := range endpoints {
		require.True(t, endpoint.IsEnabled(), "endpoint %d switched off", i)
		require.Zero(t, endpoint.ConnectionRefusals, "endpoint %d marked unhealthy", i)
	}
}

// refusedStreamNoCallWindow is how long a test watches a node for a call that a refused request must
// never make.
const refusedStreamNoCallWindow = 500 * time.Millisecond

// countingStreamUpstream is a gRPC node that counts the calls that reach it, a stream whose request
// never came included, and refuses each with UNIMPLEMENTED.
func countingStreamUpstream(t *testing.T) (addr string, calls *atomic.Int32) {
	t.Helper()
	calls = &atomic.Int32{}
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(any, grpc.ServerStream) error {
		calls.Add(1)
		return status.Error(codes.Unimplemented, "counted")
	}))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)
	return lis.Addr().String(), calls
}

// A gRPC subscription request that is its own fault (JSON or a binary body the method's input message
// does not read, a method the node does not describe as server-streaming) is refused before it
// reaches the node. Its relay_end is rejected_before_dispatch with one not_sent attempt, both under
// the router's verdict: not no_answer with a transport_error attempt, and never a code read from the
// parser's words ("unexpected EOF" read PROTOCOL_CONNECTION_CLOSED). The node gets no call at all: the
// request is read before the stream opens.
func TestSubscriptionRelayEnd_ARequestTheRouterRefusesIsNotSent(t *testing.T) {
	for _, tc := range []struct {
		name      string
		body      []byte
		unary     bool // the node describes the method as a single-reply call
		wantErr   error
		wantCode  *common.RouterError
		wantClaim string // what the client is told (chainlib.grpcSubscriptionStartReply)
	}{
		{"a JSON value of the wrong type", []byte(`{"host":5}`), false, chainlib.ErrSubscriptionRequestNotValidJSON, common.RouterErrorUserInvalidParams, ""},
		{"a binary body cut short, which the parser calls unexpected EOF", []byte{0x2a, 0x02, 0x08, 0x80}, false, chainlib.ErrSubscriptionRequestDoesNotDecode, common.RouterErrorUserInvalidParams, "unexpected EOF"},
		{"a method that is not server-streaming", []byte(`{"host":"g"}`), true, chainlib.ErrSubscriptionMethodNotServerStreaming, common.RouterErrorUserInvalidRequest, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr, calls := countingStreamUpstream(t)
			manager := newManagerAgainstUpstream(t, addr)
			defer manager.Stop()
			if tc.unary {
				connectionForUpstream(t, manager).descriptors.cache.Store("grpc.reflection.v1.ServerReflection.ServerReflectionInfo", unaryMethodDescriptor(t))
			}

			message := newGrpcSubscriptionMessageWithRequest(t, tc.body)
			ctx := chainlib.WithSubscriptionUpstream(utils.WithUniqueIdentifier(context.Background(), 1))
			_, _, err := manager.StartSubscription(ctx, message, "dapp", "1.1.1.1", "conn-g", nil)
			require.ErrorIs(t, err, tc.wantErr)
			if tc.wantClaim != "" {
				require.Contains(t, err.Error(), tc.wantClaim, "premise: the parser's words are in the error")
			}
			// A stream opened and closed without its message reaches the node a moment after the manager
			// returns, so the node is watched for a while, not read once.
			require.Never(t, func() bool { return calls.Load() > 0 }, refusedStreamNoCallWindow, 10*time.Millisecond, "the node gets no call")
			require.Equal(t, 1, chainlib.SubscriptionUpstreamFrom(ctx).Record().Tries, "premise: the walk's one try")

			server := &RPCSmartRouterServer{listenEndpoint: &routersession.RPCEndpoint{ChainID: "SUI", ApiInterface: spectypes.APIInterfaceGrpc}}
			end := server.buildSubscriptionRelayEnd(ctx, chainlib.NewProtocolMessage(message, nil, &pairingtypes.RelayPrivateData{}, "dapp", "1.1.1.1"), time.Now(), err)
			require.Equal(t, relayOutcomeRejectedBeforeDispatch, end.outcome)
			require.Equal(t, tc.wantCode.Name, end.errorCode)

			event := relayEndEventJSON(t, end)
			attempts, isList := event["attempts"].([]any)
			require.True(t, isList)
			require.Len(t, attempts, 1)
			attempt, isObject := attempts[0].(map[string]any)
			require.True(t, isObject)
			require.Equal(t, attemptOutcomeNotSent, attempt["outcome"])
			require.Equal(t, tc.wantCode.Name, attempt["error_code"])
			require.NotContains(t, attempt, "batch", "an attempt not sent went out in no batch")
			require.NotContains(t, attempt, "sent_ms", "an attempt not sent was not sent")
		})
	}
}

// A walk that failed over before the request fault (subscribeWithFailover) had an earlier try go to
// another endpoint, here a refused dial, which the record does not keep: relay_end cannot say no
// upstream was asked, so the request is no_answer, as a unary request with an attempt that went out
// is, under the router's verdict on the last try. Only a walk's one try is rejected_before_dispatch.
func TestSubscriptionRelayEnd_ARequestFaultAfterAFailoverIsNoAnswer(t *testing.T) {
	refusing, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	refusingAddr := refusing.Addr().String()
	require.NoError(t, refusing.Close())
	addr, calls := countingStreamUpstream(t)

	refusingEndpoint := &common.NodeUrl{Url: "grpc://" + refusingAddr, GrpcConfig: common.GrpcConfig{AllowInsecure: true}}
	describing := &common.NodeUrl{Url: "grpc://" + addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true}}
	manager := NewDirectGRPCSubscriptionManager(nil, "SUI", spectypes.APIInterfaceGrpc, []*common.NodeUrl{refusingEndpoint, describing}, nil, nil, nil)
	defer manager.Stop()
	manager.relayRetryLimit = func() int { return 1 }
	pool, err := manager.getOrCreatePool(describing)
	require.NoError(t, err)
	conn, err := pool.take(context.Background(), false)
	require.NoError(t, err)
	conn.descriptors.cache.Store("grpc.reflection.v1.ServerReflection.ServerReflectionInfo", unaryMethodDescriptor(t))

	message := newGrpcSubscriptionMessageWithRequest(t, []byte(`{"host":"g"}`))
	ctx := chainlib.WithSubscriptionUpstream(utils.WithUniqueIdentifier(context.Background(), 1))
	_, _, err = manager.StartSubscription(ctx, message, "dapp", "1.1.1.1", "conn-g", nil)
	require.ErrorIs(t, err, chainlib.ErrSubscriptionMethodNotServerStreaming)
	record := chainlib.SubscriptionUpstreamFrom(ctx).Record()
	require.Equal(t, 2, record.Tries, "premise: the refused dial, then the request fault")
	require.Zero(t, calls.Load(), "the describing node gets no call")

	server := &RPCSmartRouterServer{listenEndpoint: &routersession.RPCEndpoint{ChainID: "SUI", ApiInterface: spectypes.APIInterfaceGrpc}}
	end := server.buildSubscriptionRelayEnd(ctx, chainlib.NewProtocolMessage(message, nil, &pairingtypes.RelayPrivateData{}, "dapp", "1.1.1.1"), time.Now(), err)
	require.Equal(t, relayOutcomeNoAnswer, end.outcome)
	require.Equal(t, common.RouterErrorUserInvalidRequest.Name, end.errorCode)
	require.Len(t, end.attempts, 1, "the record keeps the last try")
	require.Equal(t, attemptOutcomeNotSent, end.attempts[0].outcome)
}
