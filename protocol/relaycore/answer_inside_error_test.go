package relaycore

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// answerInside5xx is a node's answer inside a JSON-RPC 5xx, as its sender hands it over beside the
// 5xx's error (RelayResponse.AnswerInsideError): the 2xx's status and the verdict's flags.
func answerInside5xx(verdict *common.RouterError) *AnswerInsideError {
	answer := &AnswerInsideError{Result: common.RelayResult{StatusCode: http.StatusOK, IsNodeError: true}, Verdict: verdict}
	answer.Result.ApplyRouterErrorClassification(verdict)
	return answer
}

// MAG-5674: the node error handleResponse meters for a response, and the verdict and reply it is
// metered by.
func TestMeteredNodeError(t *testing.T) {
	statusError := &routersession.HTTPStatusError{StatusCode: http.StatusInternalServerError, Body: []byte(`{"error":{"code":-3}}`)}
	nodeVerdict := common.RouterErrorChainBlockNotFound
	nodeError := &classifiedNodeError{error: errors.New("block not found"), verdict: nodeVerdict}
	nodeReply := common.RelayResult{StatusCode: http.StatusOK, IsNodeError: true}
	answer := answerInside5xx(common.RouterErrorChainBitcoinTypeError)

	for _, tc := range []struct {
		name        string
		response    *RelayResponse
		nodeError   error
		wantVerdict *common.RouterError
		wantResult  common.RelayResult
		wantMetered error
	}{
		{"no response", nil, nil, nil, common.RelayResult{}, nil},
		{"a result", &RelayResponse{RelayResult: common.RelayResult{StatusCode: http.StatusOK}}, nil, nil, common.RelayResult{StatusCode: http.StatusOK}, nil},
		{"a node error inside a 2xx", &RelayResponse{RelayResult: nodeReply}, nodeError, nodeVerdict, nodeReply, nodeError},
		{"a failed attempt with no answer", &RelayResponse{Err: statusError}, nil, nil, common.RelayResult{}, nil},
		{"a failed attempt carrying an answer", &RelayResponse{Err: statusError, AnswerInsideError: answer}, nil, answer.Verdict, answer.Result, statusError},
		{"an answer with no failed attempt", &RelayResponse{RelayResult: nodeReply, AnswerInsideError: answer}, nil, nil, nodeReply, nil},
		{"the results manager's node error first", &RelayResponse{RelayResult: nodeReply, Err: statusError, AnswerInsideError: answer}, nodeError, nodeVerdict, nodeReply, nodeError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			verdict, result, metered := meteredNodeError(tc.response, tc.nodeError)
			require.True(t, tc.wantVerdict == verdict, "the verdict: want %v, got %v", tc.wantVerdict, verdict)
			require.Equal(t, tc.wantResult, result, "the reply")
			require.Equal(t, tc.wantMetered, metered, "the node error metered")
		})
	}
}

// MAG-5674: an attempt that failed with a JSON-RPC 5xx whose answer its sender hands over
// (RelayResponse.AnswerInsideError) is metered as the same reply inside a 2xx: a node error on
// smartrouter_node_errors_total and the router's tally, unless it is the caller's mistake (Part I
// R-0.3). A failed attempt with no answer moves neither, as before.
func TestRelayProcessor_AnAnswerInsideA5xxIsMeteredAsInsideA2xx(t *testing.T) {
	for _, tc := range []struct {
		name    string
		answer  *AnswerInsideError
		counted bool
	}{
		{"a data answer (Bitcoin -3)", answerInside5xx(common.RouterErrorChainBitcoinTypeError), true},
		{"a method the node lacks", answerInside5xx(common.RouterErrorNodeMethodNotFound), true},
		{"a limit on what the request asks", answerInside5xx(common.RouterErrorNodeLimitExceeded), true},
		{"the caller's mistake (Bitcoin -22)", answerInside5xx(common.RouterErrorChainBitcoinDeserializationError), false},
		{"no answer", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
			chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "COSMOSHUB", spectypes.APIInterfaceRest, handler, nil, "../../", nil)
			if closeServer != nil {
				defer closeServer()
			}
			require.NoError(t, err)
			chainMsg, err := chainParser.ParseMsg("/cosmos/base/tendermint/v1beta1/blocks/17", nil, http.MethodGet, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
			require.NoError(t, err)
			protocolMessage := chainlib.NewProtocolMessage(chainMsg, nil, nil, "", "")
			usedProviders := routersession.NewUsedProviders(nil)
			tally := NewRelayErrorTally()
			metered := &nodeErrorMetricCounter{}
			relayProcessor := NewRelayProcessor(ctx, nil, metered, tallyingGetter{tally},
				newMockRelayStateMachineWithSelection(protocolMessage, usedProviders, Stateless))

			lockCtx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
			defer cancel()
			require.Nil(t, usedProviders.TryLockSelection(lockCtx))
			usedProviders.AddUsed(routersession.ConsumerSessionsMap{"provider@test1": &routersession.SessionInfo{}}, nil)

			relayProcessor.SetResponse(&RelayResponse{
				RelayResult:       common.RelayResult{ProviderInfo: common.ProviderInfo{ProviderAddress: "provider@test1"}},
				Err:               &routersession.HTTPStatusError{StatusCode: http.StatusInternalServerError, Body: []byte(`{"error":{}}`)},
				AnswerInsideError: tc.answer,
			})
			waitCtx, waitCancel := context.WithTimeout(ctx, 200*time.Millisecond)
			defer waitCancel()
			require.NoError(t, relayProcessor.WaitForResults(waitCtx))

			if !tc.counted {
				require.Zero(t, metered.nodeErrors.Load(), "smartrouter_node_errors_total")
				require.Empty(t, tally.Counts(), "the router's node-error tally")
				return
			}
			require.Equal(t, int32(1), metered.nodeErrors.Load(), "smartrouter_node_errors_total")
			require.Len(t, tally.Counts(), 1, "the router's node-error tally")
			require.Equal(t, uint64(1), tally.Counts()[0].NodeErrors)
			require.Zero(t, tally.Counts()[0].ProtocolErrors)
		})
	}
}

// MAG-5674: the debug answer record files an attempt whose 5xx carries an answer its sender hands
// over as a node error, as the node-error tally counts it, and an attempt whose 5xx carries none as
// a protocol error, as before. Both keep the 5xx's status.
func TestRelayAnswers_AnAnswerInsideA5xxIsANodeError(t *testing.T) {
	useRelayAnswerRing(t, 16)
	const guid = 503
	relayProcessor := newRecordedWriteProcessor(t, guid, "answered@test", "gateway@test")

	relayProcessor.SetResponse(&RelayResponse{
		RelayResult:       common.RelayResult{ProviderInfo: common.ProviderInfo{ProviderAddress: "answered@test"}},
		Err:               &routersession.HTTPStatusError{StatusCode: http.StatusInternalServerError, Body: []byte(`{"error":{}}`)},
		AnswerInsideError: answerInside5xx(common.RouterErrorChainBitcoinTypeError),
	})
	relayProcessor.SetResponse(&RelayResponse{
		RelayResult: common.RelayResult{ProviderInfo: common.ProviderInfo{ProviderAddress: "gateway@test"}},
		Err:         &routersession.HTTPStatusError{StatusCode: http.StatusServiceUnavailable},
	})
	waitCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.NoError(t, relayProcessor.WaitForResults(waitCtx))

	answers, _, _ := ReadRelayAnswers(strconv.FormatUint(guid, 10), 0)
	require.Len(t, answers, 2)
	requireAnswer(t, answers[0], "answered@test", http.StatusInternalServerError, RelayAnswerNodeError)
	requireAnswer(t, answers[1], "gateway@test", http.StatusServiceUnavailable, RelayAnswerProtocolError)
}
