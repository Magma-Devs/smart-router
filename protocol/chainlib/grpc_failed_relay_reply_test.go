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
// with the router's one sentence, UNKNOWN, and the request id in router-guid. None of the error's
// text reaches the client: the router's log line has it under that id.
func TestGrpcChainListener_AFailedRelayIsAnsweredWithTheRoutersSentence(t *testing.T) {
	unclassifiedTransportError := errors.New(`failed processing responses from RPC endpoints ErrMsg: failed relay, insufficient results ErrMsg: gRPC call failed: rpc error: code = Unavailable desc = connection error: desc = "transport: authentication handshake failed: tls: failed to verify certificate: x509: certificate is valid for other.example.net, not node.example.com" {endpoint:node.example.com:9090,address:10.0.0.7:9090}`)
	pinnedProviderUnusable := fmt.Errorf("Selected provider not available ErrMsg: %w {selectedProvider:node-y,validProviders:node-a,node-b,addon:,extensions:}", routersession.SelectedProviderUnavailableError)
	crossValidationFailed := errors.New("cross-validation failed: insufficient successful responses {successCount:1,agreementThreshold:2,nodeErrorCount:0,maxParticipants:3}")
	crossValidationReply := &common.RelayResult{Reply: &pairingtypes.RelayReply{Metadata: []pairingtypes.Metadata{
		{Name: common.CROSS_VALIDATION_STATUS_HEADER_NAME, Value: "failed"},
		{Name: common.CROSS_VALIDATION_FAILURE_REASON_HEADER, Value: common.CrossValidationReasonInsufficientResponses},
	}}}

	for _, tc := range []struct {
		name     string
		result   *common.RelayResult
		err      error
		absent   []string
		trailers map[string]string
	}{
		{
			name:   "a transport error no row reads, naming the node",
			err:    unclassifiedTransportError,
			absent: []string{"node.example.com", "other.example.net", "10.0.0.7", "9090", "x509", "failed processing responses", "insufficient results"},
		},
		{
			name:   "a pinned provider the router cannot use",
			err:    pinnedProviderUnusable,
			absent: []string{"node-y", "node-a", "node-b", "validProviders", "Header-selected provider"},
		},
		{
			name:   "a cross-validation failure keeps its headers",
			result: crossValidationReply,
			err:    crossValidationFailed,
			absent: []string{"cross-validation failed", "successCount", "agreementThreshold"},
			trailers: map[string]string{
				common.CROSS_VALIDATION_STATUS_HEADER_NAME:    "failed",
				common.CROSS_VALIDATION_FAILURE_REASON_HEADER: common.CrossValidationReasonInsufficientResponses,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, trailer := callGRPCListenerWith(t, tc.result, tc.err)

			require.Equal(t, codes.Unknown, st.Code(), "%s", st.Message())
			require.Equal(t, grpcRelayFailedMessage, st.Message())
			require.Empty(t, st.Details())
			require.Len(t, trailer.Get(common.GUID_HEADER_NAME), 1, "the reply carries the request id")
			require.NotEmpty(t, trailer.Get(common.GUID_HEADER_NAME)[0])
			for _, text := range tc.absent {
				require.NotContains(t, st.Message(), text, "the reply carries none of the error's text")
			}
			for name, value := range tc.trailers {
				require.Equal(t, []string{value}, trailer.Get(name), "the relay's reply headers still reach the client")
			}
		})
	}
}

// routerSentenceError is a relay error whose text the router wrote for the caller (RouterSentence).
type routerSentenceError struct{}

func (routerSentenceError) Error() string          { return "the router's sentence for the caller" }
func (routerSentenceError) RouterSentence() string { return "the router's sentence for the caller" }

// A relay error that carries the router's sentence for the caller (RouterSentence) is answered with
// that sentence alone, UNKNOWN, and the request id in router-guid: the text wrapped around it is not.
func TestGrpcChainListener_AFailedRelayKeepsTheRoutersSentenceForTheCaller(t *testing.T) {
	relayErr := fmt.Errorf("failed relay, insufficient results ErrMsg: dial tcp 10.0.0.7:9090: %w", routerSentenceError{})

	st, trailer := callGRPCListenerWith(t, nil, relayErr)

	require.Equal(t, codes.Unknown, st.Code(), "%s", st.Message())
	require.Equal(t, "the router's sentence for the caller", st.Message())
	require.NotEmpty(t, trailer.Get(common.GUID_HEADER_NAME), "the reply carries the request id")
}

// Masked mode keeps its masked reply for the same failure: the request id, and no error text.
func TestGrpcChainListener_AFailedRelayKeepsTheMaskedReply(t *testing.T) {
	previous := metrics.ReturnMaskedErrors
	metrics.ReturnMaskedErrors = "true"
	t.Cleanup(func() { metrics.ReturnMaskedErrors = previous })

	st, _ := callGRPCListenerWith(t, nil, errors.New("failed relay, insufficient results ErrMsg: dial tcp 10.0.0.7:9090: write: broken pipe"))

	require.Equal(t, codes.Unknown, st.Code(), "%s", st.Message())
	require.Contains(t, st.Message(), "Error_GUID")
	require.NotContains(t, st.Message(), "10.0.0.7")
	require.NotContains(t, st.Message(), "broken pipe")
}
