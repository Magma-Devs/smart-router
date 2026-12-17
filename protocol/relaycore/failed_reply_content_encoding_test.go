package relaycore

import (
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// jsonRPCReplyChainMessage is a JSON-RPC request whose replies its own interface reads.
type jsonRPCReplyChainMessage struct{ grpcChainMessage }

func (jsonRPCReplyChainMessage) CheckResponseError(data []byte, httpStatusCode int) (bool, string) {
	return rpcInterfaceMessages.JsonrpcMessage{}.CheckResponseError(data, httpStatusCode)
}

func (jsonRPCReplyChainMessage) GetApiCollection() *spectypes.ApiCollection {
	return &spectypes.ApiCollection{CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceJsonRPC}}
}

func (jsonRPCReplyChainMessage) GetApi() *spectypes.Api {
	return &spectypes.Api{Name: "eth_getBalance"}
}

// TestResultsManager_AFailedReplyIsReadDecoded (MAG-6466): the results manager reads a node's failed
// reply decoded from the Content-Encoding its headers name, as its sender does, so the reply is filed
// under the verdict the same reply has in no coding, and the record (relay_end, the error counter)
// names the node's own code. The reply keeps its bytes as they came.
func TestResultsManager_AFailedReplyIsReadDecoded(t *testing.T) {
	body := []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"invalid argument 0: hex string without 0x prefix"}}`)
	verdictOf := func(t *testing.T, data []byte, metadata []pairingtypes.Metadata) RelayError {
		rm := NewResultsManager(1, "ETH1")
		message := chainlib.NewProtocolMessage(jsonRPCReplyChainMessage{}, nil, &pairingtypes.RelayPrivateData{}, "dapp", "127.0.0.1")
		reply := &pairingtypes.RelayReply{Data: data, Metadata: metadata}
		require.Error(t, rm.SetResponse(&RelayResponse{RelayResult: common.RelayResult{
			Reply: reply, StatusCode: 400, IsNodeError: true, ProviderInfo: common.ProviderInfo{ProviderAddress: "provider-a"},
		}}, message))
		require.Equal(t, data, reply.Data, "the reply keeps its bytes as they came")
		return rm.GetBestNodeErrorMessageForUser()
	}
	plain := verdictOf(t, body, nil)
	require.NotNil(t, plain.RouterError)
	require.NotEqual(t, common.RouterErrorUnknown.Name, plain.RouterError.Name, "the reply in no coding names a verdict")
	encoded := verdictOf(t, fasthttp.AppendBrotliBytes(nil, body), []pairingtypes.Metadata{{Name: "Content-Encoding", Value: "br"}})
	require.Equal(t, plain.RouterError.Name, encoded.RouterError.Name)
	require.Equal(t, plain.RouterError.Code, encoded.RouterError.Code)
}
