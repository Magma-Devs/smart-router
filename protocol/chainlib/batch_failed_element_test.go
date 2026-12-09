package chainlib

import (
	"context"
	"net/http"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	specutils "github.com/magma-Devs/smart-router/utils/keeper"
	"github.com/stretchr/testify/require"
)

// MAG-5061 item 3: the batch a parser builds carries its chain's failed-element check, and a
// ProtocolMessage around it answers through it, so the router can tell a batch with a failed element
// beside a success from a clean one. A single request is never such a batch.
func TestCheckBatchResponse_TheParsersWireTheChainsRule(t *testing.T) {
	// The masking asserted below is --batch-node-error-on-any=false's, main's default until ticket
	// 5248 (#956) makes it true. The failed-element answer holds under either value.
	saved := rpcInterfaceMessages.BatchNodeErrorOnAny
	t.Cleanup(func() { rpcInterfaceMessages.BatchNodeErrorOnAny = saved })
	rpcInterfaceMessages.BatchNodeErrorOnAny = false
	failedElement := func(msg ChainMessage, reply string) bool {
		_, _, hasFailedElement, _ := CheckBatchResponse(msg, []byte(reply), http.StatusOK)
		return hasFailedElement
	}
	const mixedJSONRPC = `[{"jsonrpc":"2.0","id":1,"result":"0x1"},{"jsonrpc":"2.0","id":2,"error":{"code":-32603,"message":"internal error"}}]`
	const cleanJSONRPC = `[{"jsonrpc":"2.0","id":1,"result":"0x1"},{"jsonrpc":"2.0","id":2,"result":"0x2"}]`

	ethParser, _, _, closeServer, _, err := CreateChainLibMocks(context.Background(), "ETH1", spectypes.APIInterfaceJsonRPC, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	batch, err := ethParser.ParseMsg("", []byte(`[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_chainId","params":[]}]`), http.MethodPost, nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	require.True(t, failedElement(batch, mixedJSONRPC))
	require.False(t, failedElement(batch, cleanJSONRPC))
	hasErr, _ := batch.CheckResponseError([]byte(mixedJSONRPC), http.StatusOK)
	require.False(t, hasErr, "the batch is still not a node error: the answer masks the failed element")

	wrapped := NewProtocolMessage(batch, nil, nil, "dapp", "127.0.0.1")
	require.True(t, failedElement(wrapped, mixedJSONRPC), "read through the ProtocolMessage the router holds")

	// One walk gives the sender both answers: CheckResponseError's verdict and the failed element.
	for _, reply := range []string{mixedJSONRPC, cleanJSONRPC, `[{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"internal error"}}]`, `[{"jsonrpc"`} {
		hasErr, msg, _, isBatch := CheckBatchResponse(wrapped, []byte(reply), http.StatusOK)
		require.True(t, isBatch)
		wantErr, wantMsg := wrapped.CheckResponseError([]byte(reply), http.StatusOK)
		require.Equal(t, wantErr, hasErr, reply)
		require.Equal(t, wantMsg, msg, reply)
	}

	single, err := ethParser.ParseMsg("", []byte(`{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`), http.MethodPost, nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	require.False(t, failedElement(single, mixedJSONRPC), "a single request is not a batch")
	require.False(t, failedElement(nil, mixedJSONRPC))
	_, _, _, isBatch := CheckBatchResponse(single, []byte(mixedJSONRPC), http.StatusOK)
	require.False(t, isBatch, "a single request's reply is left to CheckResponseError")

	spec, err := specutils.GetSpecFromLocalDirs([]string{"../../specs/"}, "COSMOSHUB")
	require.NoError(t, err)
	tmParser, err := NewChainParser(spectypes.APIInterfaceTendermintRPC)
	require.NoError(t, err)
	tmParser.SetSpec(spec)
	tmBatch, err := tmParser.ParseMsg("", []byte(`[{"jsonrpc":"2.0","id":1,"method":"abci_query","params":{"path":"/cosmos.auth.v1beta1.Query/Account","data":"0a"}},{"jsonrpc":"2.0","id":2,"method":"status","params":{}}]`), "", nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	appError := `{"jsonrpc":"2.0","id":1,"result":{"response":{"code":22,"log":"account not found"}}}`
	clean := `{"jsonrpc":"2.0","id":2,"result":{"response":{"code":0,"value":"AQ=="}}}`
	require.True(t, failedElement(tmBatch, "["+appError+","+clean+"]"), "the Tendermint rule reads the app error")
	require.False(t, failedElement(tmBatch, "["+clean+","+clean+"]"))
}
