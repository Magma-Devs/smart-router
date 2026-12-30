package rpcsmartrouter

import (
	"net/http"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// An EVM transaction send on JSON-RPC is accepted when a copy shows that the node holds the
// transaction (MAG-5242; Part I R-L point 4: accepted > unknown > rejected > not_sent; Part IV
// section 5). Two copies show it:
//
//   - a copy that served the write: its result, the transaction's hash (the EVM success row);
//   - a copy that answered under a 2xx that it already holds this transaction, read as
//     CHAIN_TX_ALREADY_KNOWN: by the EVM node software's rows (geth's and Erigon's -32000 "already
//     known", Nethermind's "AlreadyKnown", Besu's "Known transaction"), or by the chain's duplicate
//     spec row where its rows act (the duplicate row).
//
// Accepted beats every other copy: a "nonce too low" that came back first (this very transaction
// may hold the slot), a 5xx, a 429, a timeout, a copy that never answered. The client gets the
// accepting copy's reply as the node sent it, with Router-Write-Outcome: accepted and
// Router-Tx-Hash. An already-known reply goes back as the node's answer, not as a node error, as a
// Cosmos BroadcastTx code 19 does on gRPC (grpcAcceptedCopy). The fan-out ends on the first copy
// that served the write, as it does today, and an already-known copy does not end it, so a copy that
// served the write wins over an already-known one when both come back.
//
// Scope: one raw-transaction submit (evmRawTxMethods) on JSON-RPC, not in a batch. Only a chain that
// serves EVM JSON-RPC offers one, and the EVM node software's rows are read there
// (common.ChainScope.ServesEVMJSONRPC). Everything else keeps its handling (write_outcome.go). An
// already-known reply under any other status is read by that status, so the copy may have run.
// Every other chain's duplicate verdict is its own: Solana's "already been processed", for one, also
// covers a transaction that ran and failed, so it is not read as accepted.

// readsEVMWriteAcceptance reports whether protocolMessage is a write whose acceptance this file
// reads: a single EVM raw-transaction submit on JSON-RPC. A chain whose spec enables one serves EVM
// JSON-RPC (common.RegisterEVMJSONRPCChain), so its copies are read with the EVM node software's
// rows.
func readsEVMWriteAcceptance(protocolMessage chainlib.ProtocolMessage) bool {
	if !statesWriteOutcome(protocolMessage) || protocolMessage.IsBatch() {
		return false
	}
	if protocolMessage.GetApiCollection().CollectionData.ApiInterface != spectypes.APIInterfaceJsonRPC {
		return false
	}
	api := protocolMessage.GetApi()
	if api == nil {
		return false
	}
	_, rawTx := evmRawTxMethods[api.Name]
	return rawTx
}

// evmCopyAlreadyKnown reports whether a node error is the node saying it already holds the
// transaction: a JSON-RPC error object under a 2xx whose verdict, as the relay read the copy, is
// CHAIN_TX_ALREADY_KNOWN. That verdict is the one the results manager records, so it follows the
// order every other reading of the copy follows: the chain's spec rows where the switch lets them
// act (MAG-5609; a duplicate row names this verdict), then the router's own rows.
func evmCopyAlreadyKnown(nodeError relaycore.RelayError) bool {
	if nodeError.RouterError != common.RouterErrorChainTxAlreadyKnown || nodeError.Response == nil {
		return false
	}
	result := nodeError.Response.RelayResult
	return result.StatusCode >= http.StatusOK && result.StatusCode < http.StatusMultipleChoices &&
		result.Reply != nil && rpcInterfaceMessages.IsJsonrpcReply(result.Reply.Data)
}

// evmAcceptedCopy is the reply to an EVM write that a copy shows the node holds. It is chosen
// before the request's headers are built, so they describe the copy the client gets:
//
//   - the relay's own result when a copy served the write with a JSON-RPC reply: ProcessingResult
//     returns the first success, with no error;
//   - otherwise the first copy that answered "already known" (evmCopyAlreadyKnown), as the node's
//     answer. The copy is new, but its reply is the stored one, as for any node error the relay
//     returns, so relay_end knows which attempt the client got.
//
// ok is false when no copy shows it.
func evmAcceptedCopy(relayProcessor *relaycore.RelayProcessor, result *common.RelayResult, err error) (accepted *common.RelayResult, ok bool) {
	if relayProcessor == nil {
		return nil, false
	}
	successes, nodeErrors, _ := relayProcessor.GetResultsDetail()
	if len(successes) > 0 {
		// A send as a notification is served by an empty 2xx, which shows nothing: only a JSON-RPC
		// reply says the node took the transaction.
		return result, err == nil && result != nil && result.Reply != nil && rpcInterfaceMessages.IsJsonrpcReply(result.Reply.Data)
	}
	for _, nodeError := range nodeErrors {
		if evmCopyAlreadyKnown(nodeError) {
			candidate := nodeError.Response.RelayResult
			candidate.IsNodeError = false
			return &candidate, true
		}
	}
	return nil, false
}

// evmAcceptedTxHash is Router-Tx-Hash on an accepted EVM write: the hash computed from the request
// (writeTxHash, handed the reply the client gets, which only a REST submit reads), or else the hash
// a served copy's result holds. That covers a ZKsync EIP-712 transaction, whose hash the router does
// not compute (zkSyncEIP712TxType). It is "" when neither exists.
func (rpcss *RPCSmartRouterServer) evmAcceptedTxHash(protocolMessage chainlib.ProtocolMessage, result *common.RelayResult) string {
	if hash := rpcss.writeTxHash(protocolMessage, result.GetReply().GetData()); hash != "" {
		return hash
	}
	if result == nil || result.Reply == nil {
		return ""
	}
	return rywReplyTxHash(result.Reply.Data)
}
