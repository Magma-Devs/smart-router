package rpcsmartrouter

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// TestGethWriteRefusal_TheClientGetsItAndTheEndpointIsNotStruck_MAG5268 sends a write to an ETH1
// upstream that refuses it in geth's words, one refusal for each verdict the geth write rows give.
// The client gets the node's reply, the relay ends on it, and the endpoint is not struck. Before the
// rows each was -32000's NODE_SERVER_ERROR, which strikes the endpoint, as the control's reply, which
// the rows leave to -32000, still does.
func TestGethWriteRefusal_TheClientGetsItAndTheEndpointIsNotStruck_MAG5268(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	write := rywSendRawTx(rywGethVectors[4].raw) // an EIP-1559 transaction
	for _, tc := range []struct {
		message string
		verdict *common.RouterError
		struck  bool
	}{
		{"rlp: expected input list for types.LegacyTx", common.RouterErrorChainTxRejected, false},
		{"invalid sender: invalid chain id for signer: have 17000 want 560048", common.RouterErrorChainInvalidSignature, false},
		{"transaction gas limit too high (cap: 16777216, tx: 20000000)", common.RouterErrorChainGasLimitExceeded, false},
		{"insufficient gas for floor data gas cost: have 21000, want 25000", common.RouterErrorChainGasTooLow, false},
		{"transaction gas price below minimum: blob fee cap 0, minimum needed 1", common.RouterErrorChainTxUnderpriced, false},
		// Control: the node's own fee cap, which the rows leave to -32000 (MAG-5268 decision 2).
		{"tx fee (1.83 ether) exceeds the configured cap (1.00 ether)", common.RouterErrorNodeServerError, true},
	} {
		t.Run(tc.verdict.Name, func(t *testing.T) {
			benchAfter(t, 1) // one strike would disable the endpoint
			require.Equal(t, tc.verdict.Name, common.ClassifyReply(common.ChainFamilyEVM, "jsonrpc", -32000, tc.message).Name,
				"setup: the refusal's verdict")
			reply := `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"` + tc.message + `"}}`
			server, endpoint := alreadyKnownTestServer(t, "ETH1", chainParser, reply)

			callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			result, err := server.SendParsedRelay(callCtx, nil, ethProtocolMessage(t, chainParser, write, 0))
			require.NoError(t, err, "a node's answer is relayed to the client")
			require.JSONEq(t, reply, string(result.GetReply().GetData()), "the client gets the node's reply")
			require.Equal(t, !tc.struck, result.IsNonRetryable, "the relay ends on the refusal")
			require.Equal(t, tc.struck, result.IsNodeAtFault, "the node's fault")
			if tc.struck {
				require.Positive(t, endpoint.ConnectionRefusals, "control: the endpoint is struck")
				require.False(t, endpoint.IsEnabled(), "control: one strike disables it")
				return
			}
			require.Zero(t, endpoint.ConnectionRefusals, "the endpoint is not struck")
			require.True(t, endpoint.IsEnabled())
		})
	}
}

// TestGethWriteRefusalUnderAStatus_TheClientGetsTheNodesAnswer_MAG5268: both copies of a write answer
// geth's refusal under a status whose body the router reads (a 500, a 400). The rows read it as the
// caller's mistake, which a write passes on as the node sent it: its status and body, with no
// Router-Write-Outcome. Before the rows it was -32000's NODE_SERVER_ERROR, a copy that may have run,
// so the client got the router's unknown outcome, as it still does for the node's own fee cap, which
// the rows leave to -32000, and under a 502, which is read by its status whatever its body says.
func TestGethWriteRefusalUnderAStatus_TheClientGetsTheNodesAnswer_MAG5268(t *testing.T) {
	rand.InitRandomSeed()
	chainParser := eth1WriteParser(t)
	write := rywGethVectors[4] // an EIP-1559 transaction
	const rlpRefusal = "rlp: expected input list for types.LegacyTx"
	for _, tc := range []struct {
		name     string
		status   int
		message  string
		answered bool
	}{
		{"a row's refusal under a 500", http.StatusInternalServerError, rlpRefusal, true},
		{"a row's refusal under a 400", http.StatusBadRequest, rlpRefusal, true},
		{"a row's refusal under a 502", http.StatusBadGateway, rlpRefusal, false},
		{"control: the node's fee cap under a 500", http.StatusInternalServerError, "tx fee (1.83 ether) exceeds the configured cap (1.00 ether)", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wc := writeInterfaceCase{
				name: "jsonrpc", chainID: "ETH1", apiInterface: spectypes.APIInterfaceJsonRPC,
				method: http.MethodPost, body: rywSendRawTx(write.raw),
				success: `{"jsonrpc":"2.0","id":1,"result":"` + write.hash + `"}`,
			}
			reply := `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"` + tc.message + `"}}`
			upstream := func(name string) writeUpstream {
				return writeUpstream{name: name + "-" + t.Name(), status: tc.status, body: reply}
			}
			server := newWriteServer(t, wc, chainParser, []writeUpstream{upstream("a"), upstream("b")}, nil, make([]int64, 2))
			result, err := sendWrite(t, wc, chainParser, server)
			require.NotNil(t, result, "a reply for the client: %v", err)
			if !tc.answered {
				requireUnknownWriteResult(t, result)
				return
			}
			status, body := clientReply(result)
			require.Equal(t, tc.status, status, "the node's status")
			require.JSONEq(t, reply, body, "the node's body")
			require.Empty(t, writeOutcomeHeader(t, result), "no Router-Write-Outcome")
		})
	}
}
