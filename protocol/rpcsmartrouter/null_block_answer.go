package rpcsmartrouter

import (
	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// nullForNamedBlock reports whether result is a JSON-RPC reply of "result": null to a single read
// that names a block by its number. Such a null is a not-found answer (MAG-5933): one more provider is
// asked, and when that one does not hold the block either, the null is served as the answer and never
// cached (common.RelayResult.IsNotFoundAnswer).
//
// A provider whose pool answers from nodes that are not all at the head answers eth_getBlockByNumber
// and eth_getBlockReceipts with null for a block the chain has. The router's own tip cannot tell such a
// miss from the truth: a caller that reads the head from the provider that is furthest ahead names a
// block one or two past the router's tip (its polls run behind that provider's head), and the router
// has no fresh tip at all while its polls are stale. So every height is asked of one more provider. The
// cost is one extra call for a null that is the truth, such as a block not produced yet; never more.
// A tag (latest, safe, finalized) or a request that names no block is served at once.
//
// Only a 2xx reply the sender did not already file as a node error, to a request that is not a write,
// a batch or a subscription. A write is a stateful broadcast with its own rules, and a batch is one
// reply for many reads.
func nullForNamedBlock(apiInterface string, chainMessage chainlib.ChainMessage, result *common.RelayResult) bool {
	if apiInterface != spectypes.APIInterfaceJsonRPC || chainMessage == nil {
		return false
	}
	if result == nil || result.IsNodeError || result.Reply == nil || result.StatusCode < 200 || result.StatusCode >= 300 {
		return false
	}
	if chainMessage.IsBatch() || chainlib.GetStateful(chainMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS ||
		chainlib.IsFunctionTagOfType(chainMessage, spectypes.FUNCTION_TAG_SUBSCRIBE) {
		return false
	}
	if requestedBlock, _ := chainMessage.RequestedBlock(); requestedBlock < 0 {
		return false
	}
	return emptyResult(result.Reply.Data) == "null"
}

// markNullBlockNotFound files result as a not-found answer that this provider does not hold the block:
// a node error for as long as the request is in flight, so one more provider is asked, scored as data
// scope (NODE_DATA_NOT_HELD), so the endpoint is neither blamed nor rewarded.
func markNullBlockNotFound(result *common.RelayResult) {
	result.IsNodeError = true
	result.IsNotFoundAnswer = true
	result.ApplyRouterErrorClassification(common.RouterErrorNodeDataNotHeld)
}
