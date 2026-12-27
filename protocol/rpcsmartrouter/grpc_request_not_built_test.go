package rpcsmartrouter

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

// grpcTestCounter sums the counter name over the test chain's series, every provider and method.
// The default registry keeps counting across tests, so callers compare a before and an after.
func grpcTestCounter(t *testing.T, name string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	var total float64
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "spec" && label.GetValue() == "GRPCTEST" {
					total += metric.GetCounter().GetValue()
				}
			}
		}
	}
	return total
}

// A request the router could not build was never sent, so it counts against no provider, and on a
// write its outcome is not_sent (MAG-5134). A JSON request for a method no provider of the chain
// describes is one: the router holds no definition to convert it with. No provider's request or
// node-error counter moves, and relay_end reads it rejected before dispatch, every attempt not_sent,
// every copy of the write not_sent. A not_sent attempt names nothing against its upstream: no
// error_code (the router's verdict, NODE_UNIMPLEMENTED, reads "not implemented on this node"), and no
// batch or sent_ms, since nothing went out; its message says why. The client gets the router's own
// status, UNIMPLEMENTED with one sentence (every node asked answered that it does not describe the
// method, as a binary call to it gets from the node), in place of the router's raw error under
// Unknown, and a
// reply that names no node, no retry and no participant, since no node received the request; a
// write's says Router-Write-Outcome: not_sent. A binary request for the same method is sent as it
// is, and does count: the control that the counters are read.
func TestGRPCListener_ARequestTheRouterCouldNotBuildCountsAgainstNoProvider(t *testing.T) {
	const providers = 3
	mm := metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{})
	withMetrics := func(server *RPCSmartRouterServer) { server.smartRouterEndpointMetrics = mm }
	var codesMu sync.Mutex
	codesCounted := map[string]int{}
	common.SetErrorMetricsCallback(func(_ uint32, name, _ string, _ bool, _, apiInterface string, source common.ErrorSource) {
		codesMu.Lock()
		defer codesMu.Unlock()
		codesCounted[name]++
		// A client's request, counted under its interface (MAG-5598).
		if source == common.ErrorSourceClient {
			codesCounted["client/"+apiInterface]++
		}
	})
	t.Cleanup(func() { common.SetErrorMetricsCallback(nil) })
	captured := &lockedLog{}
	t.Cleanup(utils.SetStdLogger(zerolog.New(captured).Level(zerolog.TraceLevel)))
	read := captureRelayEnds(t)
	var addrs []string
	for range providers {
		addr, _ := startReflectingNode(t)
		addrs = append(addrs, addr)
	}
	client, _, _ := startProtobufCheckRouterConfigured(t, withMetrics, undescribedReadMethod, undescribedWriteMethod, addrs...)

	counters := func() [3]float64 {
		return [3]float64{
			grpcTestCounter(t, "smartrouter_requests_total"),
			grpcTestCounter(t, "smartrouter_requests_failed_total"),
			grpcTestCounter(t, "smartrouter_node_errors_total"),
		}
	}
	for _, method := range []string{undescribedReadMethod, undescribedWriteMethod} {
		before := counters()
		seen := len(read())
		_, trailer, err := invokeRaw(t, client, method, []byte(`{"id":"7"}`))
		require.Error(t, err, "%s: no provider can convert the request", method)
		require.Equal(t, codes.Unimplemented, status.Code(err), "%s: %v", method, err)
		require.Equal(t, common.GRPCMethodNotDescribedError.Error(), status.Convert(err).Message(), method)
		require.NotEmpty(t, trailer.Get(common.GUID_HEADER_NAME), "%s: the reply carries the request id", method)
		require.Empty(t, trailer.Get(common.PROVIDER_ADDRESS_HEADER_NAME), "%s: no node received it", method)
		require.Empty(t, trailer.Get(common.RETRY_COUNT_HEADER_NAME), "%s: nothing went out, so nothing was retried", method)
		require.Empty(t, trailer.Get(common.STATEFUL_ALL_PROVIDERS_HEADER_NAME), "%s: no node took part", method)
		if method == undescribedWriteMethod {
			require.Equal(t, []string{writeOutcomeNotSent}, trailer.Get(common.WRITE_OUTCOME_HEADER_NAME), "%s: the write was not sent", method)
		} else {
			require.Empty(t, trailer.Get(common.WRITE_OUTCOME_HEADER_NAME), "%s: a read has no write outcome", method)
		}

		events := newRelayEndsSince(read, seen)
		require.Len(t, events, 1, "%s: one relay_end", method)
		require.Equal(t, relayOutcomeRejectedBeforeDispatch, relayEndField(t, events[0], "outcome"), "%s: no upstream was asked", method)
		require.Equal(t, common.RouterErrorNodeUnimplemented.Name, relayEndField(t, events[0], "error_code"),
			"%s: the relay's code is the router's verdict on its attempts, which name none against their upstreams", method)
		attempts, isList := relayEndField(t, events[0], "attempts").([]any)
		require.True(t, isList, "%s: relay_end lists the attempts", method)
		require.NotEmpty(t, attempts, method)
		for _, raw := range attempts {
			attempt, isObject := raw.(map[string]any)
			require.True(t, isObject)
			require.Equal(t, attemptOutcomeNotSent, attempt["outcome"], "%s: an attempt the router never sent", method)
			require.Equal(t, "", attempt["error_code"], "%s: no error code against the upstream", method)
			require.NotContains(t, attempt, "retryable", "%s: no verdict without a code", method)
			require.NotContains(t, attempt, "batch", "%s: it went out in no batch", method)
			require.NotContains(t, attempt, "sent_ms", "%s: it was never sent", method)
			require.Contains(t, attempt["message"], "no definition of the gRPC method", "%s: the message says why", method)
			if method == undescribedWriteMethod {
				require.Equal(t, writeOutcomeNotSent, attempt["write_outcome"], "%s: the write ran nowhere through it", method)
			} else {
				require.Nil(t, attempt["write_outcome"], "%s: a read has no write outcome", method)
			}
		}
		time.Sleep(200 * time.Millisecond) // a relay's counters are recorded asynchronously
		require.Equal(t, before, counters(), "%s: [requests, failed, node errors] for the chain's providers", method)
	}

	// The attempts are filed by the sender's verdict, not by their text: nothing counts as
	// UNKNOWN_ERROR, and no error line names a provider the router asked nothing (MAG-5134).
	codesMu.Lock()
	require.Zero(t, codesCounted[common.RouterErrorUnknown.Name], "counted %v", codesCounted)
	require.Positive(t, codesCounted["client/grpc"], "the attempts are counted as a client's, on grpc: %v", codesCounted)
	codesMu.Unlock()
	for _, line := range captured.snapshot() {
		require.False(t, strings.Contains(line, `"level":"error"`) && strings.Contains(line, "grpc-node-"), "an error line names a provider: %s", line)
	}

	// The control: a binary request for the method is sent as it is, and the nodes refuse it.
	before := counters()
	_, _, err := invokeRaw(t, client, undescribedReadMethod, []byte{0x08, 0x01})
	require.Error(t, err)
	require.Eventually(t, func() bool { return counters()[0] > before[0] }, 5*time.Second, 20*time.Millisecond,
		"a request sent to a provider counts for it")
}

// A JSON request whose method definition no node asked could look up, for want of an answer rather
// than for the node's answer that it lacks the method, reaches no node and gets UNAVAILABLE with the
// router's sentence (MAG-5134): another lookup may succeed. Here every node's reflection is
// unavailable. A write's reply says it was not sent, and names no node. No provider could be sent the
// request, so its router error is NO_PROVIDERS, never NO_PROVIDER_ANSWER, which says the request was
// sent (MAG-5131).
func TestGRPCListener_ARequestWhoseLookupFailedWithoutAnAnswerIsUnavailable(t *testing.T) {
	var addrs []string
	for range 2 {
		addrs = append(addrs, startUnavailableReflectionNode(t))
	}
	client, _, _ := startProtobufCheckRouterConfigured(t, nil, undescribedReadMethod, undescribedWriteMethod, addrs...)
	for _, method := range []string{undescribedReadMethod, undescribedWriteMethod} {
		_, trailer, err := invokeRaw(t, client, method, []byte(`{"id":"7"}`))
		require.Equal(t, codes.Unavailable, status.Code(err), "%s: %v", method, err)
		requireGRPCRouterReply(t, err, trailer, codes.Unavailable, chainlib.RouterReplyNoProviders)
		require.Equal(t, common.GRPCRequestNotSentError.Error(), status.Convert(err).Message(), method)
		require.Empty(t, trailer.Get(common.PROVIDER_ADDRESS_HEADER_NAME), "%s: no node received it", method)
		if method == undescribedWriteMethod {
			require.Equal(t, []string{writeOutcomeNotSent}, trailer.Get(common.WRITE_OUTCOME_HEADER_NAME), "%s: the write was not sent", method)
		}
	}
}

// A node that serves the method and no reflection says nothing about the method: a JSON request
// through such nodes is a lookup that failed without the node's answer about the method,
// UNAVAILABLE, while a binary call to the same method is served (MAG-5134). It reads the same once
// the node's "no reflection" is remembered.
func TestGRPCListener_AJSONRequestThroughNodesWithoutReflectionIsUnavailable(t *testing.T) {
	var addrs []string
	for range 2 {
		addrs = append(addrs, startNodeWhoseReflectionAnswers(t, status.New(codes.Unimplemented, "unknown service grpc.reflection.v1.ServerReflection")))
	}
	client, _, _ := startProtobufCheckRouterConfigured(t, nil, undescribedReadMethod, undescribedWriteMethod, addrs...)
	requireUnavailable := func(which string) {
		t.Helper()
		_, _, err := invokeRaw(t, client, undescribedReadMethod, []byte(`{"id":"7"}`))
		require.Equal(t, codes.Unavailable, status.Code(err), "%s: %v", which, err)
		require.Equal(t, common.GRPCRequestNotSentError.Error(), status.Convert(err).Message(), which)
	}
	requireUnavailable("the first JSON request")
	_, _, err := invokeRaw(t, client, undescribedReadMethod, []byte{})
	require.NoError(t, err, "the nodes serve the method")
	requireUnavailable("a JSON request the remembered answer serves")
}

// startUnavailableReflectionNode starts a gRPC node whose reflection answers UNAVAILABLE, and every
// other method of which answers SERVING.
func startUnavailableReflectionNode(t *testing.T) string {
	return startNodeWhoseReflectionAnswers(t, status.New(codes.Unavailable, "reflection is restarting"))
}

// startNodeWhoseReflectionAnswers starts a gRPC node whose reflection answers reflection, and every
// other method of which answers SERVING.
func startNodeWhoseReflectionAnswers(t *testing.T, reflection *status.Status) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		if method, _ := grpc.MethodFromServerStream(stream); strings.HasPrefix(method, "/grpc.reflection.") {
			return reflection.Err()
		}
		request := &healthpb.HealthCheckRequest{}
		if err := stream.RecvMsg(request); err != nil {
			return err
		}
		return stream.SendMsg(&healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING})
	}))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

// An attempt the router never sent asked no node, so the reply's headers leave it out (MAG-5134). A
// read whose first attempt was never sent and whose second was answered reports no retry and names
// the provider that answered alone; a failed attempt that went out is still a retry, named as one;
// and a provider with an attempt still out was sent something, whatever its other attempt was. A
// write's router-fast-tx-participants names the copies that went out, not one the router never sent.
func TestReplyHeaders_LeaveOutAnAttemptNeverSent(t *testing.T) {
	const neverAsked, failed, answered = "grpc-node-0", "grpc-node-1", "grpc-node-2"
	neverSent := relaycore.RelayError{
		Err:          fmt.Errorf("%w: not described by the node", routersession.ErrNoMethodDescriptor),
		ProviderInfo: common.ProviderInfo{ProviderAddress: neverAsked},
	}
	wentOut := relaycore.RelayError{Err: errors.New("connection reset by peer"), ProviderInfo: common.ProviderInfo{ProviderAddress: failed}}
	answer := common.RelayResult{ProviderInfo: common.ProviderInfo{ProviderAddress: answered}, Reply: &pairingtypes.RelayReply{}}
	headersFor := func(processor *MockRelayProcessorForHeaders, stateful uint32, result common.RelayResult) []pairingtypes.Metadata {
		result.Reply = nil
		if result.ProviderInfo.ProviderAddress != "" {
			result.Reply = &pairingtypes.RelayReply{}
		}
		message := &MockProtocolMessage{api: &spectypes.Api{Name: "Get", Category: spectypes.SpecCategory{Stateful: stateful}}}
		(&RPCSmartRouterServer{}).appendHeadersToRelayResult(context.Background(), &result, uint64(len(processor.protocolErrors)), processor, message, "Get", nil, true)
		return result.Reply.Metadata
	}

	t.Run("read", func(t *testing.T) {
		metadata := headersFor(&MockRelayProcessorForHeaders{
			selection:      relaycore.Stateless,
			usedProviders:  dispatchedTo(neverAsked, answered),
			successResults: []common.RelayResult{answer},
			protocolErrors: []relaycore.RelayError{neverSent},
		}, common.NO_STATE, answer)
		require.Empty(t, headerValues(metadata, common.RETRY_COUNT_HEADER_NAME), "the attempt never sent is no retry")
		require.Equal(t, []string{answered}, headerValues(metadata, common.PROVIDER_ADDRESS_HEADER_NAME))
	})

	t.Run("read with a failure that went out", func(t *testing.T) {
		metadata := headersFor(&MockRelayProcessorForHeaders{
			selection:      relaycore.Stateless,
			usedProviders:  dispatchedTo(neverAsked, failed, answered),
			successResults: []common.RelayResult{answer},
			protocolErrors: []relaycore.RelayError{neverSent, wentOut},
		}, common.NO_STATE, answer)
		require.Equal(t, []string{"1"}, headerValues(metadata, common.RETRY_COUNT_HEADER_NAME), "the failed attempt went out")
		require.Equal(t, []string{failed + "," + answered}, headerValues(metadata, common.PROVIDER_ADDRESS_HEADER_NAME))
	})

	t.Run("nothing answered, an attempt still out", func(t *testing.T) {
		metadata := headersFor(&MockRelayProcessorForHeaders{
			selection:      relaycore.Stateless,
			usedProviders:  dispatchedTo(neverAsked, neverAsked),
			protocolErrors: []relaycore.RelayError{neverSent},
		}, common.NO_STATE, common.RelayResult{})
		require.Equal(t, []string{neverAsked}, headerValues(metadata, common.PROVIDER_ADDRESS_HEADER_NAME),
			"its second attempt went out")
	})

	t.Run("write", func(t *testing.T) {
		metadata := headersFor(&MockRelayProcessorForHeaders{
			selection:            relaycore.Stateful,
			usedProviders:        dispatchedTogether(answered, neverAsked),
			statefulRelayTargets: []string{answered, neverAsked},
			successResults:       []common.RelayResult{answer},
			protocolErrors:       []relaycore.RelayError{neverSent},
		}, common.CONSISTENCY_SELECT_ALL_PROVIDERS, answer)
		require.Equal(t, []string{fmt.Sprintf("%v", []string{answered})}, headerValues(metadata, common.STATEFUL_ALL_PROVIDERS_HEADER_NAME),
			"the copy never sent took no part")
	})
}
