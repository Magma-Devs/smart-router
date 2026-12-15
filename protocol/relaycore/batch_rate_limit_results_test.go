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

// The results manager files a batch reply every element of which is a rate limit by its own code and
// message as that rate limit, as the sender flags it (common.JSONRPCBatchRateLimit, MAG-5487): the
// batch's joined text keeps no element's code, so the rows alone read it as no rate limit. The
// verdict is what relay_end and the node error's log line name.
func TestResultsManager_ABatchOfRateLimitsIsOne(t *testing.T) {
	ctx := context.Background()
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	chainMessage, err := chainParser.ParseMsg("", []byte(`[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_chainId","params":[]}]`),
		http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	protocolMessage := chainlib.NewProtocolMessage(chainMessage, nil, nil, "dapp", "127.0.0.1")

	fileNodeError := func(t *testing.T, body string) *common.RouterError {
		t.Helper()
		rm := NewResultsManager(1, "ETH1")
		require.Error(t, rm.SetResponse(&RelayResponse{RelayResult: common.RelayResult{
			Reply: &pairingtypes.RelayReply{Data: []byte(body)}, StatusCode: http.StatusOK, IsNodeError: true, Finalized: true,
		}}, protocolMessage))
		inst, ok := rm.(*ResultsManagerInst)
		require.True(t, ok)
		require.Len(t, inst.nodeResponseErrors.RelayErrors, 1)
		return inst.nodeResponseErrors.RelayErrors[0].RouterError
	}
	// No element says the words the wording rows read, so only the batch rule reads a rate limit.
	require.Same(t, common.RouterErrorNodeRateLimited, fileNodeError(t,
		`[{"jsonrpc":"2.0","id":1,"error":{"code":429,"message":"Your app has exceeded its capacity"}},{"jsonrpc":"2.0","id":2,"error":{"code":-32007,"message":"50/second request limit reached"}}]`))
	require.False(t, fileNodeError(t,
		`[{"jsonrpc":"2.0","id":1,"error":{"code":429,"message":"Your app has exceeded its capacity"}},{"jsonrpc":"2.0","id":2,"error":{"code":-32601,"message":"method not found"}}]`).IsRateLimited(),
		"a batch with another error in it is no rate limit")
}
