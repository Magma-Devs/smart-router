package chainlib

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// callGRPCListenerWith makes one unary call through a gRPC listener whose relay ends with result
// and err, and returns the client's status and trailer.
func callGRPCListenerWith(t *testing.T, result *common.RelayResult, relayErr error) (*status.Status, metadata.MD) {
	t.Helper()
	sender := newGrpcRelay()
	sender.send = answeringWith(result, relayErr)
	conn, err := grpc.NewClient(startTestGrpcListener(t, sender), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var reply []byte
	var trailer metadata.MD
	err = conn.Invoke(ctx, "/"+unaryApiName, []byte("{}"), &reply, grpc.ForceCodec(grpcproxy.RawBytesCodec{}), grpc.WaitForReady(true), grpc.Trailer(&trailer))
	require.Error(t, err)
	st, ok := status.FromError(err)
	require.True(t, ok, "a gRPC status: %v", err)
	return st, trailer
}

// A relay that fails for a reason the listener has no reply of its own for (not a refusal, not an
// unserved call, not a request that was not sent, and not one no provider answered) is answered
// with the status of the router error it reads from the failure (MAG-5131), the router error in
// Router-Error and in an ErrorInfo detail, and the request id in router-guid. A failure no rule reads
// is the router's own, INTERNAL, ROUTER_FAULT, unless a provider was asked: then no provider gave an
// answer the router passes on, UNAVAILABLE, NO_PROVIDER_ANSWER. A refusal the router
// made itself is answered with its own sentence alone (common.RouterSentence), the outermost when
// there are several, with each address in it withheld, and every other failure with the router's
// fixed sentence: the log line has the error under the request id. A refusal of a value the caller
// must fix is answered INVALID_ARGUMENT. The router's own refusals are driven through a real router
// in protocol/rpcsmartrouter; the errors here have their shapes. The call's failure line, under the
// request id, holds in its response field what the client got.
func TestGrpcChainListener_AFailedRelayIsAnsweredWithItsKindsSentence(t *testing.T) {
	utils.EnableDebugLogBuffer(1000)
	t.Cleanup(utils.DisableDebugLogBuffer)
	crossValidationReply := func(reason string) *common.RelayResult {
		return &common.RelayResult{CrossValidationFailureReason: reason, Reply: &pairingtypes.RelayReply{Metadata: []pairingtypes.Metadata{
			{Name: common.CROSS_VALIDATION_STATUS_HEADER_NAME, Value: "failed"},
			{Name: common.CROSS_VALIDATION_FAILURE_REASON_HEADER, Value: reason},
		}}}
	}

	for _, tc := range []struct {
		name        string
		result      *common.RelayResult
		err         error
		code        codes.Code
		routerError RouterReplyCode
		message     string
		trailers    map[string]string
	}{
		{
			name:        "an error no rule reads",
			err:         errors.New("failed relay, insufficient results ErrMsg: write tcp 10.0.0.7:9090: write: broken pipe"),
			code:        codes.Internal,
			routerError: RouterReplyRouterFault,
			message:     grpcRelayFailedMessage,
		},
		{
			name:        "an error no rule reads, after a provider was asked",
			result:      replyHeaders(common.PROVIDER_ADDRESS_HEADER_NAME, "node-a"),
			err:         errors.New("failed relay, insufficient results ErrMsg: write tcp 10.0.0.7:9090: write: broken pipe"),
			code:        codes.Unavailable,
			routerError: RouterReplyNoProviderAnswer,
			message:     grpcRelayFailedMessage,
		},
		{
			name:        "no provider to ask",
			err:         utils.FormatErrorSilent("failed relay, insufficient results", routersession.PairingListEmptyError, utils.LogAttr("GUID", 1)),
			code:        codes.Unavailable,
			routerError: RouterReplyNoProviders,
			message:     routersession.PairingListEmptyError.Error(),
		},
		{
			name: "a refusal's own sentence around a sentinel's",
			err: fmt.Errorf("failed relay, insufficient results ErrMsg: %w", common.WithRouterSentence("the refusal's sentence",
				utils.FormatErrorSilent("the refusal's sentence", routersession.PairingListEmptyError, utils.LogAttr("GUID", 1)))),
			code:        codes.Unavailable,
			routerError: RouterReplyNoProviders,
			message:     "the refusal's sentence",
		},
		{
			name:        "a sentence of the router's inside other text",
			err:         fmt.Errorf("failed processing responses ErrMsg: %w", common.NewRouterSentence("the router's sentence")),
			code:        codes.Internal,
			routerError: RouterReplyRouterFault,
			message:     "the router's sentence",
		},
		{
			name:        "a sentence of the router's that holds an address",
			err:         common.NewRouterSentence("the request named http://10.0.0.7:8545/path?key=value and 10.0.0.8:9090"),
			code:        codes.Internal,
			routerError: RouterReplyRouterFault,
			message:     "the request named [address] and [address]",
		},
		{
			name:        "a value the caller must fix",
			err:         fmt.Errorf("invalid cross-validation headers ErrMsg: %w", common.NewCallerRefusal("the value the caller sent cannot be used")),
			code:        codes.InvalidArgument,
			routerError: RouterReplyRequestRefused,
			message:     "the value the caller sent cannot be used",
		},
		{
			name:   "a cross-validation failure keeps its headers",
			result: crossValidationReply(common.CrossValidationReasonInsufficientResponses),
			err: common.WithRouterSentence("cross-validation failed: insufficient successful responses",
				utils.FormatErrorSilent("cross-validation failed: insufficient successful responses", nil, utils.LogAttr("GUID", 1))),
			code:        codes.Unavailable,
			routerError: RouterReplyNoProviderAnswer,
			message:     "cross-validation failed: insufficient successful responses",
			trailers: map[string]string{
				common.CROSS_VALIDATION_STATUS_HEADER_NAME:    "failed",
				common.CROSS_VALIDATION_FAILURE_REASON_HEADER: common.CrossValidationReasonInsufficientResponses,
			},
		},
		{
			name:   "a cross-validation the providers cannot staff",
			result: crossValidationReply(common.CrossValidationReasonInsufficientGroups),
			err: common.WithRouterSentence("cross-validation minGroups exceeds available distinct candidate provider groups",
				utils.FormatErrorSilent("cross-validation minGroups exceeds available distinct candidate provider groups", nil, utils.LogAttr("GUID", 1))),
			code:        codes.Unavailable,
			routerError: RouterReplyNoProviders,
			message:     "cross-validation minGroups exceeds available distinct candidate provider groups",
			trailers: map[string]string{
				common.CROSS_VALIDATION_FAILURE_REASON_HEADER: common.CrossValidationReasonInsufficientGroups,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, trailer := callGRPCListenerWith(t, tc.result, tc.err)

			requireGRPCRouterReply(t, st, trailer, tc.code, tc.routerError)
			require.Equal(t, tc.message, st.Message())
			for name, value := range tc.trailers {
				require.Equal(t, []string{value}, trailer.Get(name), "the relay's reply headers still reach the client")
			}
			lines := requireLinesOfGUID(t, trailer.Get(common.GUID_HEADER_NAME)[0])
			require.Contains(t, lines, "grpc in/out", "the call's failure line")
			require.Equal(t, st.Message(), lines["grpc in/out"]["response"], "the failure line's response field is what the client got")
		})
	}
}

// Masked mode keeps its masked reply for the same failure: the request id, and no error text. A
// router sentence that is not a caller refusal is masked too. The request id is in router-guid as
// well, the id the masked message carries, also for a failure that came with no relay result; the
// masked reply names no router error, in neither a Router-Error trailer nor a detail. A value the
// caller must fix keeps its refusal, as the listener's other refusals do: INVALID_ARGUMENT with the
// sentence and router-guid.
func TestGrpcChainListener_AFailedRelayKeepsTheMaskedReply(t *testing.T) {
	previous := metrics.ReturnMaskedErrors
	metrics.ReturnMaskedErrors = "true"
	t.Cleanup(func() { metrics.ReturnMaskedErrors = previous })

	maskedReply := regexp.MustCompile(`^Failed to SendRelay ErrMsg: \{"Error_GUID":"([0-9]+)"\}$`)
	for _, relayErr := range []error{
		errors.New("failed relay, insufficient results ErrMsg: write tcp 10.0.0.7:9090: write: broken pipe"),
		utils.FormatErrorSilent("failed relay, insufficient results", routersession.PairingListEmptyError, utils.LogAttr("GUID", 1)),
		common.WithRouterSentence("the refusal's sentence", errors.New("the refusal's sentence {GUID:1}")),
	} {
		st, trailer := callGRPCListenerWith(t, nil, relayErr)

		require.Equal(t, codes.Unknown, st.Code(), "%s", st.Message())
		guid := maskedReply.FindStringSubmatch(st.Message())
		require.Len(t, guid, 2, "the masked reply: %s", st.Message())
		require.Equal(t, []string{guid[1]}, trailer.Get(common.GUID_HEADER_NAME), "the reply carries the request id in router-guid, the one the masked message names")
		require.Empty(t, trailer.Get(common.ROUTER_ERROR_HEADER_NAME), "the masked reply names no router error")
		require.Empty(t, st.Details(), "the masked reply names no router error")
	}

	st, trailer := callGRPCListenerWith(t, nil, fmt.Errorf("invalid cross-validation headers ErrMsg: %w", common.NewCallerRefusal("the value the caller sent cannot be used")))
	require.Equal(t, codes.InvalidArgument, st.Code(), "%s", st.Message())
	require.Equal(t, "the value the caller sent cannot be used", st.Message())
	require.Len(t, trailer.Get(common.GUID_HEADER_NAME), 1, "the reply carries the request id")
	require.NotEmpty(t, trailer.Get(common.GUID_HEADER_NAME)[0])
}
