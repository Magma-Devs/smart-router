package rpcsmartrouter

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	specutils "github.com/magma-Devs/smart-router/utils/keeper"
)

// replyFlags are the policy flags a classification leaves on a relay result.
type replyFlags struct {
	nonRetryable, unsupportedMethod, rateLimited, dataScope, capability, atFault bool
	unscored                                                                     common.UnscoredReply
}

func replyFlagsOf(result *common.RelayResult) replyFlags {
	return replyFlags{
		nonRetryable: result.IsNonRetryable, unsupportedMethod: result.IsUnsupportedMethod, rateLimited: result.IsRateLimited,
		dataScope: result.IsDataScope, capability: result.IsNodeCapability, atFault: result.IsNodeAtFault, unscored: result.Unscored,
	}
}

// verdictFlags are the flags verdict alone gives a relay result.
func verdictFlags(verdict *common.RouterError) replyFlags {
	result := &common.RelayResult{}
	result.ApplyRouterErrorClassification(verdict)
	return replyFlagsOf(result)
}

// TestClassifyJSONRPCNodeError_TheStatusAddsNoFlagToABodyARowReads_MAG5248: the JSON-RPC and
// Tendermint RPC sender decides a reply in the chapter's order (rulebook Part I, "Which decides the
// class"): a 401, 402 or 403 by its status whatever the body, a body a row reads by that row whatever
// the status, and only a body no row reads by its status. The verdict decides every flag: the status
// adds none to a row's verdict. Until MAG-5248 round 5 the sender's status pass added the status's
// node-capability flag to it, so a 400, 409 or 422 whose body a row reads as the node's fault was the
// node's capability and its fault at once.
func TestClassifyJSONRPCNodeError_TheStatusAddsNoFlagToABodyARowReads_MAG5248(t *testing.T) {
	// The router reads a chain's family from the catalog it loaded, as it does in production. Without
	// it a chain that imports its family's root, as COSMOSHUB does, has none when this test runs alone.
	catalog, err := specutils.GetAllSpecsFromLocalDir("../../specs/")
	require.NoError(t, err)
	common.RegisterChainFamilies(catalog)
	families := map[string]common.ChainFamily{"ETH1": common.ChainFamilyEVM, "COSMOSHUB": common.ChainFamilyCosmosSDK, "SOLANA": common.ChainFamilySolana}
	for chainID, family := range families {
		require.Equal(t, family, common.ChainScopeOf(chainID).Family, "setup: %s's family", chainID)
	}

	type body struct {
		code    int
		message string
	}
	bodies := []body{
		{-32603, "internal error"},
		{-32700, "Parse error"},
		{-32600, "Invalid Request"},
		{-32601, "the method does not exist/is not available"},
		{-32602, "invalid argument 0: hex string without 0x prefix"},
		{-32000, "zzz unexplained failure"},
		{-32000, "header not found"},
		{-32000, "nonce too low"},
		{-32005, "limit exceeded"},
		{3, "execution reverted"},
	}
	statuses := []int{200, 301, 400, 401, 402, 403, 404, 405, 408, 409, 413, 422, 429, 451, 500, 502, 503, 504}

	for _, chainID := range []string{"ETH1", "COSMOSHUB", "SOLANA"} {
		scope := common.ChainScopeOf(chainID)
		for _, status := range statuses {
			for _, b := range bodies {
				name := fmt.Sprintf("%s/%d/%d %s", chainID, status, b.code, b.message)
				reply := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"error":{"code":%d,"message":%q}}`, b.code, b.message)
				result := &common.RelayResult{}
				classifyJSONRPCNodeError(result, scope, status, []byte(reply), b.message)
				got := replyFlagsOf(result)

				require.False(t, got.capability && got.atFault, "%s: the node's capability and its fault at once", name)

				rowsVerdict := common.ClassifyErrorIn(nil, scope, common.TransportJsonRPC, b.code, b.message)
				readByARow := rowsVerdict != nil && rowsVerdict != common.RouterErrorUnknown
				switch {
				case common.RESTStatusRefusesRouter(status):
					require.Equal(t, verdictFlags(common.JSONRPCRefusalVerdict(status)), got, "%s: a refusal of the router, whatever the body", name)
				case status < 400 || status == 429:
					// A 2xx, a 3xx (unknown whatever the body) and a 429 (failed on its status by the
					// sender) are not what this test is about.
				case readByARow:
					want := verdictFlags(rowsVerdict)
					// The MAG-1870 pass may make a 4xx or a 5xx terminal, and changes nothing else.
					require.True(t, got.nonRetryable || !want.nonRetryable, "%s: a terminal row made retryable", name)
					got.nonRetryable, want.nonRetryable = false, false
					require.Equal(t, want, got, "%s: a body a row reads keeps the row's flags", name)
				default:
					byStatus := common.ClassifyErrorIn(nil, scope, common.TransportJsonRPC, status, fmt.Sprintf("HTTP %d: %s", status, b.message))
					require.Equal(t, verdictFlags(byStatus), got, "%s: a body no row reads is decided by its status", name)
				}
			}
		}
	}

	// The defect's own rows, stated plainly.
	for _, status := range []int{400, 409, 422} {
		result := &common.RelayResult{}
		classifyJSONRPCNodeError(result, common.ChainScopeOf("ETH1"), status, []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"internal error"}}`), "internal error")
		require.Equal(t, verdictFlags(common.RouterErrorNodeInternalError), replyFlagsOf(result), "%d with -32603: the node's fault, scored", status)
	}
	bare := &common.RelayResult{}
	classifyJSONRPCNodeError(bare, common.ChainScopeOf("ETH1"), 400, []byte(`bad`), "bad")
	require.Equal(t, verdictFlags(common.RouterErrorNodeUnrecognizedError), replyFlagsOf(bare), "a bare 400: C3, not scored")
	refused := &common.RelayResult{}
	classifyJSONRPCNodeError(refused, common.ChainScopeOf("ETH1"), 403, []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"nonce too low"}}`), "nonce too low")
	require.Equal(t, verdictFlags(common.RouterErrorNodeAccessDenied), replyFlagsOf(refused), "a 403 is a refusal, not made terminal by its body")
}
