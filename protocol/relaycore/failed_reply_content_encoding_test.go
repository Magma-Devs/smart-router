package relaycore

import (
	"fmt"
	"net/http"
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

// TestResultsManager_AFailedReplyIsReadDecoded (MAG-6466): the results manager reads a node's reply
// under a 5xx other than a 501 decoded from the Content-Encoding its headers name, as its sender does,
// so the reply is filed under the verdict the same reply has in no coding, and the record (relay_end,
// the error counter) names the node's own code. Under a 4xx other than a 429, or a 501, it reads the
// bytes as they came, as its sender does and as before: the verdict is the one the same bytes get
// with no coding named. The reply keeps its bytes as they came either way.
func TestResultsManager_AFailedReplyIsReadDecoded(t *testing.T) {
	body := []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"invalid argument 0: hex string without 0x prefix"}}`)
	coded := fasthttp.AppendBrotliBytes(nil, body)
	br := []pairingtypes.Metadata{{Name: "Content-Encoding", Value: "br"}}
	verdictOf := func(t *testing.T, status int, data []byte, metadata []pairingtypes.Metadata) *common.RouterError {
		rm := NewResultsManager(1, "ETH1")
		message := chainlib.NewProtocolMessage(jsonRPCReplyChainMessage{}, nil, &pairingtypes.RelayPrivateData{}, "dapp", "127.0.0.1")
		reply := &pairingtypes.RelayReply{Data: data, Metadata: metadata}
		require.Error(t, rm.SetResponse(&RelayResponse{RelayResult: common.RelayResult{
			Reply: reply, StatusCode: status, IsNodeError: true, ProviderInfo: common.ProviderInfo{ProviderAddress: "provider-a"},
		}}, message))
		require.Equal(t, data, reply.Data, "the reply keeps its bytes as they came")
		verdict := rm.GetBestNodeErrorMessageForUser().RouterError
		require.NotNil(t, verdict)
		return verdict
	}
	t.Run("a 503 is read decoded", func(t *testing.T) {
		plain := verdictOf(t, http.StatusServiceUnavailable, body, nil)
		require.NotEqual(t, common.RouterErrorUnknown.Name, plain.Name, "the reply in no coding names a verdict")
		encoded := verdictOf(t, http.StatusServiceUnavailable, coded, br)
		require.Equal(t, plain.Name, encoded.Name)
		require.Equal(t, plain.Code, encoded.Code)
	})
	for _, status := range []int{http.StatusBadRequest, http.StatusNotImplemented} {
		t.Run(fmt.Sprintf("a %d is read as it came", status), func(t *testing.T) {
			asItCame := verdictOf(t, status, coded, nil)
			encoded := verdictOf(t, status, coded, br)
			require.Equal(t, asItCame.Name, encoded.Name)
			require.Equal(t, asItCame.Code, encoded.Code)
		})
	}
}
