package rpcsmartrouter

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// requireRouterSentence checks that err carries sentence as the router's sentence for the caller
// (common.RouterSentence): the whole message a gRPC client is answered with.
func requireRouterSentence(t *testing.T, err error, sentence string) {
	t.Helper()
	var carried common.RouterSentence
	require.ErrorAs(t, err, &carried)
	require.Equal(t, sentence, carried.RouterSentence())
}

// callGRPCRouter makes one call of method through a router's gRPC listener with the given metadata
// (name, value pairs), and returns the call's trailer and error.
func callGRPCRouter(t *testing.T, client *grpc.ClientConn, method string, md ...string) (metadata.MD, error) {
	t.Helper()
	callCtx, callCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer callCancel()
	if len(md) > 0 {
		callCtx = metadata.AppendToOutgoingContext(callCtx, md...)
	}
	var trailer metadata.MD
	err := client.Invoke(callCtx, "/"+method, wrapperspb.Int64(5), &wrapperspb.Int64Value{}, grpc.Trailer(&trailer))
	return trailer, err
}

// A cross-validated call whose caller asks, with its own headers, for more participants than the
// router has providers for is refused before any provider is asked, as the caller's to fix:
// INVALID_ARGUMENT, REQUEST_REFUSED, with the router's sentence naming the headers (MAG-6223). The
// trailers keep the structured failure reason and the request id. Without the headers the call would
// not be cross-validated at all, so no retry of it can be staffed.
func TestGRPCListener_ACrossValidationItsCallerAsksTooMuchOfIsRefusedInvalidArgument(t *testing.T) {
	client := startRelayEndGRPCRouter(t, `{"name": "`+relayEndGRPCMethod+`", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 0}}`, startStalledReflectionNode(t))

	trailer, err := callGRPCRouter(t, client, relayEndGRPCMethod,
		common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS, "2",
		common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD, "1")

	requireGRPCRouterReply(t, err, trailer, codes.InvalidArgument, chainlib.RouterReplyRequestRefused)
	require.Equal(t, chainlib.CrossValidationHeadersAskTooMuchMessage, status.Convert(err).Message())
	require.Equal(t, []string{"failed"}, trailer.Get(common.CROSS_VALIDATION_STATUS_HEADER_NAME))
	require.Equal(t, []string{common.CrossValidationReasonInsufficientCapacity}, trailer.Get(common.CROSS_VALIDATION_FAILURE_REASON_HEADER))
	require.Empty(t, trailer.Get(common.PROVIDER_ADDRESS_HEADER_NAME), "no provider was asked")
}

// A call the operator's own policy cross-validates over more participants than the router has
// providers for is refused before any provider is asked. The caller reads that refusal's own
// sentence, not the sentence of the no-provider refusal it wraps, and the trailers keep the structured
// failure reason and the request id. No provider can staff it: UNAVAILABLE, NO_PROVIDERS (MAG-5131).
// The caller's headers change nothing when the policy cannot be staffed without them either (MAG-6223).
func TestGRPCListener_ACrossValidationAboveTheProviderCountIsAnsweredWithItsSentence(t *testing.T) {
	two := 2
	client := startGRPCRouterConfigured(t, "GRPCTEST", grpcTestCollection("", `{"name": "`+relayEndGRPCMethod+`", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 0}}`), startStalledReflectionNode(t),
		func(server *RPCSmartRouterServer) {
			resolver, err := NewCrossValidationPolicyResolver(CrossValidationConfig{Policies: []CrossValidationPolicyEntry{{
				ChainID: "GRPCTEST", ApiInterface: spectypes.APIInterfaceGrpc, Method: relayEndGRPCMethod,
				CrossValidationPolicy: CrossValidationPolicy{Enabled: true, MaxParticipants: Bound{Floor: &two}, AgreementThreshold: Bound{Floor: &two}},
			}}})
			require.NoError(t, err)
			server.crossValidationResolver = resolver
		})

	for name, md := range map[string][]string{
		"without the caller's headers": nil,
		"with the caller's headers": {
			common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS, "3",
			common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD, "2",
		},
	} {
		t.Run(name, func(t *testing.T) {
			trailer, err := callGRPCRouter(t, client, relayEndGRPCMethod, md...)

			requireGRPCRouterReply(t, err, trailer, codes.Unavailable, chainlib.RouterReplyNoProviders)
			require.Equal(t, "requested cross-validation maxParticipants exceeds available candidate endpoints", status.Convert(err).Message())
			require.Equal(t, []string{"failed"}, trailer.Get(common.CROSS_VALIDATION_STATUS_HEADER_NAME))
			require.Equal(t, []string{common.CrossValidationReasonInsufficientCapacity}, trailer.Get(common.CROSS_VALIDATION_FAILURE_REASON_HEADER))
			require.Empty(t, trailer.Get(common.PROVIDER_ADDRESS_HEADER_NAME), "no provider was asked")
		})
	}
}

// A call whose method is in an add-on collection no provider of the router serves is refused with
// the add-on refusal's sentence alone, without the fields the router logs beside it. It is MAG-5131's
// ticket test 6: no provider is configured for the method, so the router answers UNAVAILABLE,
// NO_PROVIDERS, and nothing is sent.
func TestGRPCListener_AnAddOnNoProviderServesIsAnsweredWithItsSentence(t *testing.T) {
	const addOnMethod = "test.v1.Node/Trace"
	var calls atomic.Int32
	node := startStalledReflectionNodeAnswering(t, func(string, []byte) ([]byte, error) {
		calls.Add(1)
		return []byte{0x08, 0x01}, nil
	})
	client := startGRPCRouterWithCollections(t, "GRPCTEST",
		grpcTestCollection("", `{"name": "`+relayEndGRPCMethod+`", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 0}}`)+","+
			grpcTestCollection("debug", `{"name": "`+addOnMethod+`", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 0}}`),
		node)

	trailer, err := callGRPCRouter(t, client, addOnMethod)

	requireGRPCRouterReply(t, err, trailer, codes.Unavailable, chainlib.RouterReplyNoProviders)
	require.Equal(t, "No Providers For Addon", status.Convert(err).Message())
	require.Empty(t, trailer.Get(common.PROVIDER_ADDRESS_HEADER_NAME), "no provider was asked")
	require.Zero(t, calls.Load(), "nothing was sent")
}

// A cross-validation header the router cannot use is the caller's to fix: the call is refused
// INVALID_ARGUMENT, REQUEST_REFUSED, with the parser's sentence alone and the request id, before
// any provider is asked. Masked builds answer it the same way.
func TestGRPCListener_ACrossValidationHeaderTheRouterCannotUseIsAnsweredInvalidArgument(t *testing.T) {
	client := startRelayEndGRPCRouter(t, `{"name": "`+relayEndGRPCMethod+`", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 0}}`, startStalledReflectionNode(t))

	for _, tc := range []struct {
		masked                                        bool
		maxParticipants, agreementThreshold, sentence string
	}{
		{false, "0", "1", "invalid cross-validation max-participants: must be a positive integer"},
		{false, "1", "2", "cross-validation agreement-threshold cannot be greater than max-participants"},
		{true, "0", "1", "invalid cross-validation max-participants: must be a positive integer"},
	} {
		t.Run(fmt.Sprintf("masked=%t/%s", tc.masked, tc.sentence), func(t *testing.T) {
			if tc.masked {
				previous := metrics.ReturnMaskedErrors
				metrics.ReturnMaskedErrors = "true"
				t.Cleanup(func() { metrics.ReturnMaskedErrors = previous })
			}
			trailer, err := callGRPCRouter(t, client, relayEndGRPCMethod,
				common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS, tc.maxParticipants,
				common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD, tc.agreementThreshold)

			requireGRPCRouterReply(t, err, trailer, codes.InvalidArgument, chainlib.RouterReplyRequestRefused)
			require.Equal(t, tc.sentence, status.Convert(err).Message())
			require.Empty(t, trailer.Get(common.PROVIDER_ADDRESS_HEADER_NAME), "no provider was asked")
		})
	}
}

// A cross-validated call whose providers gave too few successful answers is answered with the
// router's verdict sentence, and the trailers keep the structured failure reason. No answer it can
// pass on: UNAVAILABLE, NO_PROVIDER_ANSWER (MAG-5131).
func TestGRPCListener_ACrossValidationWithTooFewAnswersIsAnsweredWithItsSentence(t *testing.T) {
	node := startStalledReflectionNodeAnswering(t, func(string, []byte) ([]byte, error) {
		return nil, status.Error(codes.FailedPrecondition, "the node refused the call")
	})
	client := startRelayEndGRPCRouter(t, `{"name": "`+relayEndGRPCMethod+`", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 0}}`, node)

	trailer, err := callGRPCRouter(t, client, relayEndGRPCMethod,
		common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS, "1",
		common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD, "1")

	requireGRPCRouterReply(t, err, trailer, codes.Unavailable, chainlib.RouterReplyNoProviderAnswer)
	require.Equal(t, "cross-validation failed: insufficient successful responses", status.Convert(err).Message())
	require.Equal(t, []string{"failed"}, trailer.Get(common.CROSS_VALIDATION_STATUS_HEADER_NAME))
	require.Equal(t, []string{common.CrossValidationReasonInsufficientResponses}, trailer.Get(common.CROSS_VALIDATION_FAILURE_REASON_HEADER))
}
