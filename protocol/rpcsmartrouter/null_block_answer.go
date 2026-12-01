package rpcsmartrouter

import (
	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// nullForBlockAtOrBelowTip reports whether result is a JSON-RPC reply of "result": null to a single
// read that names a concrete block at or below tip, the router's fresh tip (getLatestBlock). Such a
// null is a not-found answer (MAG-5933): one more provider is asked, and when that one does not hold
// the block either, the null is served as the answer and never cached (common.RelayResult.IsNotFoundAnswer).
//
// The block exists, because the tip is a head a node reported and the router accepted, so the null says
// only that the node that answered does not hold it: a load-balanced vendor whose nodes are not all at
// the head answers eth_getBlockByNumber and eth_getBlockReceipts for a block its own head poll reports.
// A null above the tip may be the truth (the block is not produced yet), and with no fresh tip (tip 0)
// nothing is known about the block; both are served at once, as before. A tag (latest, safe, finalized)
// or a request that names no block has no height to compare.
//
// Only a 2xx reply the sender did not already file as a node error, to a request that is not a write,
// a batch or a subscription. A write is a stateful broadcast with its own rules, and a batch is one
// reply for many reads.
func nullForBlockAtOrBelowTip(apiInterface string, chainMessage chainlib.ChainMessage, tip int64, result *common.RelayResult) bool {
	if apiInterface != spectypes.APIInterfaceJsonRPC || tip <= 0 || chainMessage == nil {
		return false
	}
	if result == nil || result.IsNodeError || result.Reply == nil || result.StatusCode < 200 || result.StatusCode >= 300 {
		return false
	}
	if chainMessage.IsBatch() || chainlib.GetStateful(chainMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS ||
		chainlib.IsFunctionTagOfType(chainMessage, spectypes.FUNCTION_TAG_SUBSCRIBE) {
		return false
	}
	requestedBlock, _ := chainMessage.RequestedBlock()
	if requestedBlock < 0 || requestedBlock > tip {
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
