package chainlib

import (
	"context"
	"errors"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// A chain proxy's error handler reads a node's error in its chain's scope, as the router's direct
// senders do (common.ChainScopeOf): a chain of another family whose spec enables
// eth_sendRawTransaction, such as Sei on the Cosmos SDK family, reads the EVM node software's rows,
// its transaction words (MAG-5854) and its "already known" (MAG-5489). Keyed by family alone, they
// read nothing there.
func TestHandleAndClassify_ReadsTheEVMNodeSoftwareRowsOnAChainWhoseSpecServesEVMJSONRPC(t *testing.T) {
	const chainID = "HANDLERSCOPESEI"
	common.RegisterEVMJSONRPCChain(spectypes.Spec{
		Index:   chainID,
		Enabled: true,
		ApiCollections: []*spectypes.ApiCollection{{
			Enabled:        true,
			CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceJsonRPC, Type: "POST"},
			Apis:           []*spectypes.Api{{Name: "eth_sendRawTransaction", Enabled: true}},
		}},
	})
	cases := []struct {
		text string
		want *common.RouterError
	}{
		{"nonce too low", common.RouterErrorChainNonceTooLow},
		{"replacement transaction underpriced", common.RouterErrorChainTxReplacementUnderpriced},
		{"txpool is full", common.RouterErrorChainMempoolFull},
		{"already known", common.RouterErrorChainTxAlreadyKnown},
	}
	for _, tc := range cases {
		t.Run(tc.text, func(t *testing.T) {
			handler := &nodeErrorHandler{transport: common.TransportJsonRPC, chainFamily: common.ChainFamilyCosmosSDK, chainID: chainID, apiInterface: spectypes.APIInterfaceJsonRPC}

			result := handler.HandleNodeError(context.Background(), errors.New(tc.text))

			require.True(t, errors.Is(result, tc.want), "%q on a chain whose spec serves EVM JSON-RPC: %v", tc.text, result)
		})
	}

	t.Run("a chain of the same family whose spec does not", func(t *testing.T) {
		handler := &nodeErrorHandler{transport: common.TransportJsonRPC, chainFamily: common.ChainFamilyCosmosSDK, chainID: "HANDLERSCOPECOSMOS", apiInterface: spectypes.APIInterfaceJsonRPC}

		result := handler.HandleNodeError(context.Background(), errors.New("nonce too low"))

		require.False(t, errors.Is(result, common.RouterErrorChainNonceTooLow), "geth's words are not this chain's: %v", result)
	})
}
