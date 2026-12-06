package relaycore

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

const nullBlockReceiptsReply = `{"jsonrpc":"2.0","id":7,"result":null}`

// nullBlockResponse is a JSON-RPC null for a block named by its number as the direct
// dispatcher hands it over (MAG-5933): clean bytes the sender filed as a node error that is a
// not-found answer, verdict NODE_DATA_NOT_HELD.
func nullBlockResponse() *RelayResponse {
	result := common.RelayResult{
		Reply:        &pairingtypes.RelayReply{Data: []byte(nullBlockReceiptsReply)},
		StatusCode:   http.StatusOK,
		IsNodeError:  true,
		ProviderInfo: common.ProviderInfo{ProviderAddress: "provider-a"},
	}
	result.IsNotFoundAnswer = true
	result.ApplyRouterErrorClassification(common.RouterErrorNodeDataNotHeld)
	return &RelayResponse{RelayResult: result}
}

func ethReceiptsProtocolMessage(t *testing.T) chainlib.ProtocolMessage {
	t.Helper()
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(context.Background(), "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	chainMessage, err := chainParser.ParseMsg("", []byte(`{"jsonrpc":"2.0","id":7,"method":"eth_getBlockReceipts","params":["0x3e4"]}`),
		http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 1000})
	require.NoError(t, err)
	return chainlib.NewProtocolMessage(chainMessage, nil, &pairingtypes.RelayPrivateData{}, "dapp", "127.0.0.1")
}

// TestResultsManager_NullBlockIsANotFoundAnswer (MAG-5933): the bytes are clean, so only the flag
// makes the null a node error for a read that asks one provider at a time, filed as the provider not
// holding the block and logged as the node's answer, not its fault. Under cross-validation it is an
// answer, served without a node-error header and never cached.
func TestResultsManager_NullBlockIsANotFoundAnswer(t *testing.T) {
	protocolMessage := ethReceiptsProtocolMessage(t)
	hasError, _ := protocolMessage.CheckResponseError([]byte(nullBlockReceiptsReply), http.StatusOK)
	require.False(t, hasError, "setup: the null is clean bytes, so the flag is what files it")

	t.Run("one provider at a time: a node error the provider does not hold", func(t *testing.T) {
		resultsManager := newResultsManager(1, "ETH1", common.ErrorSourceClient, false)
		var setErr error
		levels, metricNames := captureNodeErrorReplies(t, func() {
			setErr = resultsManager.SetResponse(nullBlockResponse(), protocolMessage)
		})
		require.Error(t, setErr)
		successes, nodeErrors, _ := resultsManager.GetResultsData()
		require.Empty(t, successes)
		require.Len(t, nodeErrors, 1)
		require.Len(t, resultsManager.nodeResponseErrors.RelayErrors, 1)
		require.Same(t, common.RouterErrorNodeDataNotHeld, resultsManager.nodeResponseErrors.RelayErrors[0].RouterError)
		require.Equal(t, []string{common.RouterErrorNodeDataNotHeld.Name}, metricNames)
		for _, level := range levels {
			require.NotEqual(t, "error", level, "the node's answer, not its fault")
		}
	})

	t.Run("cross-validation: an answer", func(t *testing.T) {
		resultsManager := newResultsManager(1, "ETH1", common.ErrorSourceClient, true)
		require.NoError(t, resultsManager.SetResponse(nullBlockResponse(), protocolMessage))
		successes, nodeErrors, _ := resultsManager.GetResultsData()
		require.Empty(t, nodeErrors)
		require.Len(t, successes, 1)
		require.False(t, successes[0].IsNodeError, "served without a node-error header")
		require.True(t, successes[0].IsNotFoundAnswer, "and still never cached")
	})

	t.Run("an unflagged null is an ordinary answer", func(t *testing.T) {
		resultsManager := newResultsManager(1, "ETH1", common.ErrorSourceClient, false)
		response := nullBlockResponse()
		response.RelayResult.IsNotFoundAnswer = false
		response.RelayResult.IsNodeError = false
		require.NoError(t, resultsManager.SetResponse(response, protocolMessage))
		successes, _, _ := resultsManager.GetResultsData()
		require.Len(t, successes, 1)
	})
}
