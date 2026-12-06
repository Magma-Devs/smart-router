package chainlib

import (
	"context"
	"errors"
	"fmt"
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
// UNKNOWN, with the request id in router-guid. A refusal the router made itself is answered with
// its own sentence alone (common.RouterSentence), and every other failure with the router's fixed
// sentence: the log line has the error under the request id.
func TestGrpcChainListener_AFailedRelayIsAnsweredWithItsKindsSentence(t *testing.T) {
	crossValidationReply := &common.RelayResult{Reply: &pairingtypes.RelayReply{Metadata: []pairingtypes.Metadata{
		{Name: common.CROSS_VALIDATION_STATUS_HEADER_NAME, Value: "failed"},
		{Name: common.CROSS_VALIDATION_FAILURE_REASON_HEADER, Value: common.CrossValidationReasonInsufficientResponses},
	}}}

	for _, tc := range []struct {
		name     string
		result   *common.RelayResult
		err      error
		message  string
		trailers map[string]string
	}{
		{
			name:    "an error no rule reads",
			err:     errors.New("failed relay, insufficient results ErrMsg: write tcp 10.0.0.7:9090: write: broken pipe"),
			message: grpcRelayFailedMessage,
		},
		{
			name:    "no provider to ask",
			err:     utils.FormatErrorSilent("failed relay, insufficient results", routersession.PairingListEmptyError, utils.LogAttr("GUID", 1)),
			message: routersession.PairingListEmptyError.Error(),
		},
		{
			name:    "a pinned provider that cannot take the request",
			err:     utils.FormatErrorSilent("Selected provider not available", routersession.SelectedProviderUnavailableError, utils.LogAttr("GUID", 1)),
			message: routersession.SelectedProviderUnavailableError.Error(),
		},
		{
			name:    "a pinned provider that already failed the request",
			err:     utils.FormatErrorSilent("Selected provider cannot be retried", routersession.SelectedProviderAlreadyFailedError, utils.LogAttr("GUID", 1)),
			message: routersession.SelectedProviderAlreadyFailedError.Error(),
		},
		{
			name:    "every endpoint behind the chain tip",
			err:     fmt.Errorf("%s: %w", "all endpoints failed consistency pre-validation", routersession.ConsistencyPreValidationError),
			message: routersession.ConsistencyPreValidationError.Error(),
		},
		{
			name:    "a sentence of the router's inside other text",
			err:     fmt.Errorf("failed processing responses ErrMsg: %w", common.NewRouterSentence("the router's sentence")),
			message: "the router's sentence",
		},
		{
			name:    "a cross-validation failure keeps its headers",
			result:  crossValidationReply,
			err:     errors.New("cross-validation failed: insufficient successful responses"),
			message: grpcRelayFailedMessage,
			trailers: map[string]string{
				common.CROSS_VALIDATION_STATUS_HEADER_NAME:    "failed",
				common.CROSS_VALIDATION_FAILURE_REASON_HEADER: common.CrossValidationReasonInsufficientResponses,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, trailer := callGRPCListenerWith(t, tc.result, tc.err)

			require.Equal(t, codes.Unknown, st.Code(), "%s", st.Message())
			require.Equal(t, tc.message, st.Message())
			require.Empty(t, st.Details())
			require.Len(t, trailer.Get(common.GUID_HEADER_NAME), 1, "the reply carries the request id")
			require.NotEmpty(t, trailer.Get(common.GUID_HEADER_NAME)[0])
			for name, value := range tc.trailers {
				require.Equal(t, []string{value}, trailer.Get(name), "the relay's reply headers still reach the client")
			}
		})
	}
}

// Masked mode keeps its masked reply for the same failure: the request id, and no error text.
func TestGrpcChainListener_AFailedRelayKeepsTheMaskedReply(t *testing.T) {
	previous := metrics.ReturnMaskedErrors
	metrics.ReturnMaskedErrors = "true"
	t.Cleanup(func() { metrics.ReturnMaskedErrors = previous })

	for _, relayErr := range []error{
		errors.New("failed relay, insufficient results ErrMsg: write tcp 10.0.0.7:9090: write: broken pipe"),
		utils.FormatErrorSilent("failed relay, insufficient results", routersession.PairingListEmptyError, utils.LogAttr("GUID", 1)),
	} {
		st, _ := callGRPCListenerWith(t, nil, relayErr)

		require.Equal(t, codes.Unknown, st.Code(), "%s", st.Message())
		require.Regexp(t, `^Failed to SendRelay ErrMsg: \{"Error_GUID":"[0-9]+"\}$`, st.Message())
	}
}
