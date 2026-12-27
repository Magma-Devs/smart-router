package rpcsmartrouter

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

const (
	blockTraceNonceMessage = "tracing failed: nonce too high: address 0x0000000000000000000000000000000000000001, tx: 7 state: 0"
	blockTraceNonceReply   = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"` + blockTraceNonceMessage + `"}}`
	blockTraceRequest      = `{"jsonrpc":"2.0","method":"debug_traceBlockByNumber","params":["0x10",{"tracer":"callTracer"}],"id":1}`
)

// Exercise the real sender, session selection and relay state machine. A canonical block's
// transactions came from the node, so this nonce rejection describes its replay state, not a
// nonce the caller submitted. The next endpoint may have a usable state for the same block.
func TestBlockTraceNonceFailureTriesAnotherEndpoint(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	chainParser := ethJsonRPCParser(t)
	for _, bothFail := range []bool{false, true} {
		t.Run(fmt.Sprintf("both_fail_%v", bothFail), func(t *testing.T) {
			peer := refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":1,"result":[]}`}
			if bothFail {
				peer.body = blockTraceNonceReply
			}
			hits, server, _ := newRefusalTestServerForChain(t, "ETH1", chainParser, logs,
				refusalReply{http.StatusOK, blockTraceNonceReply}, peer, "debug")
			callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			processor, err := server.ProcessRelaySend(callCtx, refusalTestProtocolMessage(t, ctx, chainParser, []byte(blockTraceRequest)), nil)
			require.Equal(t, [2]int64{1, 1}, loadRefusalHits(hits), "each endpoint is asked once; the failing node cannot end the first attempt")
			// The results manager files each failed attempt as its sender read it: the node's fault,
			// not the caller's mistake the nonce words alone would make it (C2), which the success
			// rate and the provider failure metrics read.
			_, nodeErrors, _ := processor.GetResultsDetail()
			wantFailed := 1
			if bothFail {
				wantFailed = 2
			}
			require.Len(t, nodeErrors, wantFailed)
			for _, nodeError := range nodeErrors {
				attempt := nodeError.Response.RelayResult
				require.Equal(t, common.RouterErrorNodeInternalError, nodeError.RouterError)
				require.Equal(t, relaycore.AnswerClassProviderFault, relaycore.ClassOfAnswer(attempt.StatusCode, nodeError.RouterError, attempt))
			}
			if bothFail {
				require.ErrorContains(t, err, "No pairings available", "existing exhaustion behavior remains bounded")
				return
			}
			require.NoError(t, err)
			result, err := processor.ProcessingResult()
			require.NoError(t, err)
			require.False(t, result.IsNodeError)
			require.JSONEq(t, peer.body, string(result.Reply.Data))
			require.Equal(t, "Success", processor.GetStopReason())
		})
	}
}

func TestBlockTraceNonceVerdictIsMethodScoped(t *testing.T) {
	for _, tc := range []struct {
		method string
		retry  bool
	}{
		{"debug_traceBlockByNumber", true},
		{"debug_traceBlockByHash", true},
		{"eth_sendRawTransaction", false},
		{"debug_traceCall", false},
		{"debug_traceBlock", false}, // caller-supplied block bytes
		{"eth_getBalance", false},
	} {
		t.Run(tc.method, func(t *testing.T) {
			server := &RPCSmartRouterServer{listenEndpoint: &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC}}
			message := &mockChainMessage{api: &spectypes.Api{Name: tc.method}, checkResponseError: func([]byte, int) (bool, string) { return true, blockTraceNonceMessage }}
			// The cached and live paths must use the same method-aware classifier.
			result := &common.RelayResult{IsNodeError: true, Reply: &pairingtypes.RelayReply{Data: []byte(blockTraceNonceReply)}}
			protocolMessage := chainlib.NewProtocolMessage(message, nil, &pairingtypes.RelayPrivateData{}, "dapp", "127.0.0.1")
			server.classifyCachedNodeError(protocolMessage, result, http.StatusOK)
			require.Equal(t, !tc.retry, result.IsNonRetryable)
			if tc.retry {
				require.True(t, result.IsNodeAtFault)
			}
			require.Equal(t, blockTraceNonceReply, string(result.Reply.Data))
		})
	}
}

func TestBlockTraceNonceDoesNotOverrideOtherRefusals(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		code    int
		message string
	}{
		{"HTTP request too large", http.StatusRequestEntityTooLarge, -32000, blockTraceNonceMessage},
		{"invalid parameters", http.StatusOK, -32602, blockTraceNonceMessage},
		{"unwrapped nonce rejection", http.StatusOK, -32000, "nonce too high"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := []byte(fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"error":{"code":%d,"message":%q}}`, tc.code, tc.message))
			result := &common.RelayResult{IsNodeError: true, Reply: &pairingtypes.RelayReply{Data: body}}
			classifyJSONRPCNodeErrorWithSpecRows(result, common.FamilyScope(common.ChainFamilyEVM), specRowsRequest{ctx: common.ReplyContext{Method: "debug_traceBlockByNumber"}}, tc.status, body, tc.message)
			require.True(t, result.IsNonRetryable)
			require.Equal(t, body, result.Reply.Data)
		})
	}
}
