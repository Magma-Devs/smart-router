package rpcsmartrouter

import (
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	relaycoretest "github.com/magma-Devs/smart-router/protocol/relaycoretest"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// Through the router's gRPC listener with nodes that describe the method (MAG-5676): JSON requests
// the method's message cannot read, as reads and as writes, are answered INVALID_ARGUMENT with one
// sentence, reach no node, change no endpoint's health or provider's score, and are never reported
// as a write that may have been submitted. A body that does not parse, is cut short, or puts a { or
// [ in front of binary bytes is refused before a provider is picked; a value of the wrong type is
// found by the conversion when the request is sent, and then nothing is sent either.
func TestGRPCListener_JSONRequestsTheMethodCannotReadAreRefusedAndLeaveEveryProviderOn(t *testing.T) {
	const providers, rounds = 3, 3
	benchAfter(t, 3)
	read := captureRelayEnds(t)
	var addrs []string
	var calls []*atomic.Int32
	for range providers {
		addr, count := startReflectingNode(t)
		addrs = append(addrs, addr)
		calls = append(calls, count)
	}
	client, endpoints, server := startProtobufCheckRouterServing(t, reflectedReadMethod, reflectedWriteMethod, addrs...)

	// A request the conversion reads is served, which also has the router look the method up.
	_, _, err := invokeRaw(t, client, reflectedReadMethod, []byte(`{"id":"7"}`))
	require.NoError(t, err)
	served := func() (total int32) {
		for _, count := range calls {
			total += count.Load()
		}
		return total
	}
	require.Equal(t, int32(1), served())
	time.Sleep(200 * time.Millisecond) // the served read's samples reach the optimizer asynchronously
	reports := providerReports(server, providers)

	bodies := map[string]struct {
		body           []byte
		refusedAtParse bool // refused before a provider is picked
	}{
		"cut short":                    {[]byte(`{"id":`), true},
		"a syntax error":               {[]byte(`{"id" 7}`), true},
		"a [ in front of binary bytes": {[]byte{'[', 0x00, 0x01, 0xff}, true},
		"a value of the wrong type":    {[]byte(`{"inner":5}`), false},
		"an array":                     {[]byte(`[{"id":"7"}]`), false},
	}
	for round := 0; round < rounds; round++ {
		for name, tc := range bodies {
			for _, method := range []string{reflectedReadMethod, reflectedWriteMethod} {
				seen := len(read())
				_, trailer, err := invokeRaw(t, client, method, tc.body)
				require.Equal(t, codes.InvalidArgument, status.Code(err), "%s %s: %v", method, name, err)
				require.Equal(t, routersession.ErrGRPCRequestNotValidJSON.Error(), status.Convert(err).Message(), "%s %s", method, name)
				require.NotEmpty(t, trailer.Get(common.GUID_HEADER_NAME), "the refusal carries the request id")

				events := newRelayEndsSince(read, seen)
				require.Len(t, events, 1, "%s %s: one relay_end", method, name)
				outcome := relayEndField(t, events[0], "outcome")
				require.NotEqual(t, relayOutcomeWriteUnknown, outcome, "%s %s: the request never left the router", method, name)
				if tc.refusedAtParse {
					require.Equal(t, relayOutcomeRejectedBeforeDispatch, outcome, "%s %s", method, name)
				} else {
					// Refused when it is sent, and not retried: every node that describes the method
					// refuses it the same way. A read ends on its one attempt; a write is sent to every
					// provider once, as any write is. Each attempt is not_sent, with the caller's
					// verdict and no send (MAG-5134), and the relay was rejected before dispatch.
					attempts, isList := relayEndField(t, events[0], "attempts").([]any)
					require.True(t, isList, "%s %s: relay_end lists the attempts", method, name)
					want := 1
					if method == reflectedWriteMethod {
						want = providers
					}
					require.Len(t, attempts, want, "%s %s: the refusal is not retried", method, name)
					require.Equal(t, relayOutcomeRejectedBeforeDispatch, outcome, "%s %s: no upstream was asked", method, name)
					require.Equal(t, common.RouterErrorUserInvalidParams.Name, relayEndField(t, events[0], "error_code"), "%s %s", method, name)
					for _, raw := range attempts {
						attempt, isObject := raw.(map[string]any)
						require.True(t, isObject)
						require.Equal(t, attemptOutcomeNotSent, attempt["outcome"], "%s %s: never sent", method, name)
						require.Equal(t, common.RouterErrorUserInvalidParams.Name, attempt["error_code"], "%s %s: the caller's mistake", method, name)
						require.NotContains(t, attempt, "batch", "%s %s", method, name)
						require.NotContains(t, attempt, "sent_ms", "%s %s", method, name)
					}
				}
			}
		}
	}
	time.Sleep(200 * time.Millisecond) // a sample would reach the optimizer asynchronously

	require.Equal(t, int32(1), served(), "no node received any of them")
	for i, endpoint := range endpoints {
		require.True(t, endpoint.IsEnabled(), "endpoint %d switched off", i)
		require.Zero(t, endpoint.ConnectionRefusals, "endpoint %d marked unhealthy", i)
	}
	require.Equal(t, reports, providerReports(server, providers), "a provider's availability or score moved")
	snapshot := server.sessionManager.ProviderRoutingSnapshot()
	require.Empty(t, snapshot.Blocked, "a provider was blocked")
	require.Len(t, snapshot.ValidAddresses, providers)

	// The router still serves a request the conversion reads. A read, not a write: a write's
	// replies from every node would set the shared message's parsing data at once.
	_, _, err = invokeRaw(t, client, reflectedReadMethod, []byte(`{"id":"8"}`))
	require.NoError(t, err)
	require.Equal(t, int32(2), served())
}

// The refusal is the answer whatever else an attempt failed with (MAG-5676). A node that gives no
// definition of the method fails a request before anything is sent, and the request is retried on a
// node that describes the method, whose conversion refuses the body and ends the relay. A write is
// sent to both and fails on both every time. The relay's error was picked from the two in no order,
// and the lookup failure, when picked, reached the client as Unknown.
func TestGRPCListener_AConversionRefusalIsTheAnswerBesideANodeWithNoMethodDefinition(t *testing.T) {
	const calls = 20
	undescribing, _ := startDecodingNode(t)
	describing, _ := startReflectingNode(t)
	client, _, _ := startProtobufCheckRouterServing(t, reflectedReadMethod, reflectedWriteMethod, undescribing, describing)

	for _, method := range []string{reflectedReadMethod, reflectedWriteMethod} {
		for i := range calls {
			_, trailer, err := invokeRaw(t, client, method, []byte(`{"inner":5}`))
			require.Equal(t, codes.InvalidArgument, status.Code(err), "%s call %d: %v", method, i, err)
			require.Equal(t, routersession.ErrGRPCRequestNotValidJSON.Error(), status.Convert(err).Message(), "%s call %d", method, i)
			require.NotEmpty(t, trailer.Get(common.GUID_HEADER_NAME), "%s call %d: the refusal carries the request id", method, i)
		}
	}
}

// A JSON write that no provider could convert for want of the method's definition (MAG-5675) also
// never left the router, so it is not reported as possibly submitted either.
func TestGRPCListener_AJSONWriteNoProviderDescribesIsNotPossiblySubmitted(t *testing.T) {
	read := captureRelayEnds(t)
	var addrs []string
	for range 3 {
		addr, _ := startReflectingNode(t)
		addrs = append(addrs, addr)
	}
	client, _, _ := startProtobufCheckRouterServing(t, undescribedReadMethod, undescribedWriteMethod, addrs...)

	seen := len(read())
	_, _, err := invokeRaw(t, client, undescribedWriteMethod, []byte(`{"id":"7"}`))
	require.Error(t, err)
	events := newRelayEndsSince(read, seen)
	require.Len(t, events, 1)
	require.NotEqual(t, relayOutcomeWriteUnknown, relayEndField(t, events[0], "outcome"))
}

// The per-endpoint relay metric agrees with the release (MAG-5676): a JSON request whose value does
// not convert to the method's message is found when it is sent, after a provider is picked, and
// nothing is sent. Each attempt counts as cancelled, as one with no method definition does, and not
// in rpc_endpoint_total_errored or a provider's failed requests.
func TestGRPCListener_JSONRequestsTheConversionCannotReadAreNotCountedAsEndpointErrors(t *testing.T) {
	mm := metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{})
	withMetrics := func(server *RPCSmartRouterServer) { server.smartRouterEndpointMetrics = mm }
	var addrs []string
	for range 3 {
		addr, _ := startReflectingNode(t)
		addrs = append(addrs, addr)
	}
	client, _, _ := startProtobufCheckRouterConfigured(t, withMetrics, reflectedReadMethod, reflectedWriteMethod, addrs...)

	for _, method := range []string{reflectedReadMethod, reflectedWriteMethod} {
		for name, body := range map[string][]byte{
			"a value of the wrong type": []byte(`{"inner":5}`),
			"an array":                  []byte(`[{"id":"7"}]`),
		} {
			errored := endpointRelayCount(t, "rpc_endpoint_total_errored", method)
			cancelled := endpointRelayCount(t, "rpc_endpoint_total_cancelled", method)
			for range 3 {
				_, _, err := invokeRaw(t, client, method, body)
				require.Equal(t, codes.InvalidArgument, status.Code(err), "%s %s: %v", method, name, err)
			}
			require.Eventually(t, func() bool {
				return endpointRelayCount(t, "rpc_endpoint_total_cancelled", method) >= cancelled+3
			}, 5*time.Second, 20*time.Millisecond, "%s %s: each attempt counts as cancelled", method, name)
			require.Equal(t, errored, endpointRelayCount(t, "rpc_endpoint_total_errored", method),
				"%s %s: no attempt counts as an endpoint error", method, name)
		}
	}
}

// A write's attempt the router gave up on before the request reached the node settles that endpoint,
// for either error that stops it there: no definition of the method (MAG-5675), or a request the
// method's message cannot read (MAG-5676). Each is read by the error itself. The relay processor files
// such an attempt by its sender's verdict, which says it did not reach the node (MAG-5134); its text
// would read UNKNOWN_ERROR, which may have. An error nothing classifies still leaves the write's
// outcome unknown.
func TestUnclearWriteOutcomeFor_AnAttemptNeverSentSettlesItsEndpoint(t *testing.T) {
	for _, tc := range []struct {
		name        string
		err         error
		wantUnclear bool
	}{
		{"no definition of the method", fmt.Errorf("failed to get method descriptor: %w", fmt.Errorf("%w: %w", routersession.ErrNoMethodDescriptor, errors.New("symbol routertest.v1.Tx"))), false},
		{"a type lookup the node failed", fmt.Errorf("failed to parse input message: %w", fmt.Errorf("%w (%s)", routersession.ErrTypeLookupFailed, "ResourceExhausted")), false},
		{"a request the method's message cannot read", fmt.Errorf("failed to parse input message: %w", fmt.Errorf("%w: %v", routersession.ErrGRPCRequestNotValidJSON, errors.New("expecting message, got number"))), false},
		{"control: an error nothing classifies", errors.New("zork"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg := writeMessage(common.CONSISTENCY_SELECT_ALL_PROVIDERS)
			processor := newWriteOutcomeProcessor(t, msg, 1)
			relaycoretest.SendProtocolError(processor, "provider@a", 0, tc.err)
			drain(t, processor)

			_, _, protocolErrors := processor.GetResultsData()
			require.Len(t, protocolErrors, 1)
			if tc.wantUnclear {
				require.Same(t, common.RouterErrorUnknown, protocolErrors[0].RouterError, "the control's text reads UNKNOWN_ERROR")
				require.True(t, protocolErrors[0].RouterError.MayHaveReachedNode, "which may have reached the node")
			} else {
				require.False(t, protocolErrors[0].RouterError.MayHaveReachedNode, "filed by its verdict, which did not reach the node")
			}

			unclear := unclearWriteOutcomeFor(msg, processor)
			if tc.wantUnclear {
				require.NotNil(t, unclear)
			} else {
				require.Nil(t, unclear, "nothing was sent, so nothing can have been submitted: %v", unclear)
			}
		})
	}
}

// conversionRefusal answers only a relay no attempt got an answer from. A node's answer, or a node's
// error, beside a refusal is still the reply; without one, the refusal is the reply in whichever
// order the attempts came back.
func TestConversionRefusal_OnlyWhenNoAttemptGotAnAnswer(t *testing.T) {
	refusal := fmt.Errorf("failed to parse input message: %w", fmt.Errorf("%w: %v", routersession.ErrGRPCRequestNotValidJSON, errors.New("expecting message, got number")))
	lookup := fmt.Errorf("failed to get method descriptor: %w", routersession.ErrNoMethodDescriptor)
	for _, tc := range []struct {
		name        string
		send        func(p *relaycore.RelayProcessor)
		attempts    int
		wantRefusal bool
	}{
		{"a lookup failure, then the refusal", func(p *relaycore.RelayProcessor) {
			relaycoretest.SendProtocolError(p, "provider@a", 0, lookup)
			relaycoretest.SendProtocolError(p, "provider@b", 0, refusal)
		}, 2, true},
		{"the refusal, then a lookup failure", func(p *relaycore.RelayProcessor) {
			relaycoretest.SendProtocolError(p, "provider@a", 0, refusal)
			relaycoretest.SendProtocolError(p, "provider@b", 0, lookup)
		}, 2, true},
		{"no refusal", func(p *relaycore.RelayProcessor) {
			relaycoretest.SendProtocolError(p, "provider@a", 0, lookup)
		}, 1, false},
		{"an answer beside the refusal", func(p *relaycore.RelayProcessor) {
			relaycoretest.SendSuccessResp(p, "provider@a", 0)
			relaycoretest.SendProtocolError(p, "provider@b", 0, refusal)
		}, 2, false},
		{"a node's error beside the refusal", func(p *relaycore.RelayProcessor) {
			relaycoretest.SendNodeError(p, "provider@a", 0)
			relaycoretest.SendProtocolError(p, "provider@b", 0, refusal)
		}, 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			processor := newWriteOutcomeProcessor(t, writeMessage(common.CONSISTENCY_SELECT_ALL_PROVIDERS), tc.attempts)
			tc.send(processor)
			drain(t, processor)

			got := conversionRefusal(processor)
			if tc.wantRefusal {
				require.ErrorIs(t, got, routersession.ErrGRPCRequestNotValidJSON)
			} else {
				require.NoError(t, got)
			}
		})
	}
	require.NoError(t, conversionRefusal(nil), "a request that failed before a processor existed")
}

// A type lookup the node failed is read as a missing method definition is (MAG-5676): the node's gap,
// retried on another provider, not the endpoint's fault, and never sent.
func TestClassifyDirectRPCError_ATypeLookupTheNodeFailedIsTheNodesGap(t *testing.T) {
	err := fmt.Errorf("failed to parse input message: %w", fmt.Errorf("%w (%s)", routersession.ErrTypeLookupFailed, "Unavailable"))
	verdict, _ := classifyDirectRPCError(err, common.ChainFamily(-1), common.TransportGRPC)
	require.Equal(t, common.RouterErrorNodeUnimplemented, verdict)
	require.True(t, verdict.Retryable, "another provider may describe the type")
	require.False(t, verdict.EndpointAtFault(), "nothing was sent to the endpoint")
	require.True(t, requestNeverSent(err))
}
