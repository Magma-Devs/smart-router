package rpcsmartrouter

import (
	"bytes"
	"encoding/json"
	"fmt"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/tidwall/gjson"
)

// uncachedReplyReason names why a JSON-RPC or Tendermint RPC reply is never written to the cache, and
// never served from it, or returns "" when neither rule refuses it. The first rule: the reply answers
// with nothing. Such a reply is never written to the cache, and one already there is
// never served (MAG-5249; rulebook Part IV sections 3.4 and 6, Part I rule R-F). Read on those two
// interfaces only: REST has noAnswerForBlockAtOrBelowTip, GraphQL has graphQLReplyCacheExclusion.
//
// A result of null or [] can come from a node that has not seen the data yet. A lagging node
// answers eth_getBlockByNumber(N) with null for a block the chain has (MAG-4124),
// eth_getTransactionReceipt with null for a transaction it has not indexed, eth_getLogs with [] over
// blocks whose logs it has not written. Each is a 200 that passes every other gate, and each, written,
// hands every later caller one node's miss as the chain's answer, on every replica sharing the cache,
// for the entry's lifetime. The caller that drew it still gets it; only the replay is refused, on any
// block: the cache cannot tell a lagging node's null from the truth, so a null above the tip, below
// it, for a tag or with no tip known is refused alike. A caller who has just sent a write and reads
// "no such transaction" from the cache signs again (MAG-5201).
//
// The cost is a null or [] that IS the answer, such as eth_getLogs over blocks with no logs: fetched
// from a node on every request instead of from the cache. That direction costs a cache hit; the other
// hands every caller a gap the chain does not have. One [] is kept: a single read's list of a block's
// traces, for a block the request names (emptyBlockAnswerKept).
//
// A batch is judged element by element: the batch is one entry under one key, so one element that
// answers with nothing would be replayed to every caller of the batch. Only the result member is
// read. An error reply is not an answer either, but the node-error gate refuses it first.
//
// The second rule holds a batch's reply to its request: a batch reply whose element count differs from the request's is never written to the cache, and one already there
// is never served (MAG-5061; Part I R-O: "a batch reply with fewer or more elements than the request,
// or foreign ids, is C5", and a batch is "cached only if every element is a non-null C1"). The count is
// taken on the walk that reads the empty results, so it costs no second read.
//
// This gate is defence in depth at the cache. The sender decides what such a reply is and does: a
// batch reply whose element count or ids do not match the batch sent is NODE_MALFORMED_REPLY, a node
// error that is never cached (ticket 5248; common.JSONRPCBatchReplyMismatch). Only the count is read
// here: a reply with the right count under foreign ids is left to the sender. A reply that is not an
// array, a server's refusal of the whole batch, is left to the node-error gate. The count is the
// request's whole, so a batch holding a notification, which a node answers with no element, is not
// cached either: that costs a cache hit, never a wrong reply.
//
// chainMessage is the request the reply answers; one that is no batch, or nil, is held to the first
// rule only.
func uncachedReplyReason(chainMessage chainlib.ChainMessage, apiInterface string, data []byte) string {
	requested := -1
	if elements, isBatch := chainlib.BatchElements(chainMessage); isBatch {
		requested = len(elements)
	}
	what := replyCacheRefusal(apiInterface, data, requested)
	if what == emptyListRefusal && requested < 0 && emptyBlockAnswerKept(chainMessage, apiInterface) {
		return ""
	}
	return what
}

// emptyListRefusal is replyCacheRefusal's answer for a single reply whose result is [].
const emptyListRefusal = "the result is " + emptyListResult

// blockTraceMethods are the EVM reads that run one block again and answer with one element for each
// of its transactions, so a block with no transactions answers []. A node that lacks the block, or the
// state to run it on, has nothing to run and answers an error: go-ethereum, BSC, Bor, core-geth, Erigon,
// Nethermind and Reth.
//
// Two reads whose [] looks the same are not here, because a node looks their answer up in a table it
// can lack while it holds the block. eth_getBlockReceipts: Reth before v2.5.0 answers [] for a block
// with transactions whose receipts it pruned (paradigmxyz/reth#25186). eth_getLogs: a node that has not
// written the block's logs yet says that no log matched.
var blockTraceMethods = map[string]struct{}{
	"debug_traceBlockByNumber": {},
	"debug_traceBlockByHash":   {},
}

// emptyBlockAnswerKept reports whether a [] that answers chainMessage is about a block with no
// transactions, and so is kept like any other answer of its method. The request has to name its
// block: by number, or by the hash debug_traceBlockByHash takes. For a tag it does not say which
// block the [] is about, and the reply carries no number to tell: a node behind the router's tip
// would have its older block's [] filed under the tip.
func emptyBlockAnswerKept(chainMessage chainlib.ChainMessage, apiInterface string) bool {
	if chainMessage == nil || apiInterface != spectypes.APIInterfaceJsonRPC {
		return false
	}
	method := chainMessage.GetApi().GetName()
	if _, blockTrace := blockTraceMethods[method]; !blockTrace {
		return false
	}
	if heldByHash(method) {
		return true
	}
	requestedBlock, _ := chainMessage.RequestedBlock()
	return requestedBlock >= 0
}

// replyCacheRefusal is uncachedReplyReason's one read of data. requested is the
// batch request's element count, or negative when the request is no batch or is not known.
func replyCacheRefusal(apiInterface string, data []byte, requested int) string {
	switch apiInterface {
	case spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC:
	default:
		return ""
	}
	trimmed := bytes.TrimLeft(data, " \t\r\n")
	if len(trimmed) == 0 {
		return ""
	}
	if trimmed[0] == '[' {
		return batchReplyRefusal(trimmed, requested)
	}
	if what := emptyResult(trimmed); what != "" {
		return "the result is " + what
	}
	return ""
}

// batchReplyRefusal walks a batch reply element by element and names the first one whose result is
// null or [], then, when requested is not negative, a count of elements other than requested. It
// returns "" when every element carries an answer and the count is right. The walk skips each element
// in place (SkipJSONValue), so a batch of block-sized replies is read once and copied never. A batch
// that is not well-formed JSON is left to the restorable-reply check, which refuses it.
func batchReplyRefusal(batch []byte, requested int) string {
	i := rpcInterfaceMessages.SkipJSONWhitespace(batch, 1)
	elements := 0
	for i < len(batch) && batch[i] != ']' {
		end, err := rpcInterfaceMessages.SkipJSONValue(batch, i)
		if err != nil {
			return ""
		}
		elements++
		if what := emptyResult(batch[i:end]); what != "" {
			return fmt.Sprintf("element %d's result is %s", elements, what)
		}
		i = rpcInterfaceMessages.SkipJSONWhitespace(batch, end)
		if i < len(batch) && batch[i] == ',' {
			i = rpcInterfaceMessages.SkipJSONWhitespace(batch, i+1)
		}
	}
	if i >= len(batch) {
		return "" // truncated: no closing bracket, so no count to trust
	}
	if requested >= 0 && elements != requested {
		return fmt.Sprintf("the batch reply holds %d elements for %d requests", elements, requested)
	}
	return ""
}

// emptyListResult is emptyResult's name for a result of [].
const emptyListResult = "an empty list"

// emptyResult reports whether obj is a single JSON-RPC reply whose top-level result member is null
// ("null") or an empty list ("an empty list"), and "" for every other value. It reads only the members
// in front of result (resultValueIndex) and the first bytes of the value, so a block-sized reply
// costs no more than a small one. A result of "null" (a string), {}, or a list with one element,
// null included, is an answer.
//
// resultValueIndex steps over scalar members only. When a member in front of result holds an object
// or a list, or has an escaped name, it cannot tell, and the result member is found by the full
// read, as its other caller does (extractSolanaContextSlot). Without that read such a reply would
// count as an answer, and its null or [] would be written and served.
func emptyResult(obj []byte) string {
	trimmed := bytes.TrimLeft(obj, " \t\r\n")
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return ""
	}
	var value []byte
	if i := resultValueIndex(trimmed); i >= 0 {
		value = trimmed[i:]
	} else {
		result := gjson.GetBytes(trimmed, "result")
		if !result.Exists() {
			return ""
		}
		value = []byte(result.Raw)
	}
	switch value[0] {
	case 'n':
		if bytes.HasPrefix(value, []byte("null")) {
			return "null"
		}
	case '[':
		if j := rpcInterfaceMessages.SkipJSONWhitespace(value, 1); j < len(value) && value[j] == ']' {
			return emptyListResult
		}
	}
	return ""
}

// noAnswerForBlockAtOrBelowTip reports whether a REST reply says nothing about a block the router
// knows exists: the request names a concrete height, that height is at or below the router's tip, and
// the body answers nothing (restReplySaysNothing). Such a reply is never written to the cache
// (MAG-5307). The JSON-RPC form of this rule, a null for such a block (MAG-4124), is now a case of
// uncachedReplyReason, which refuses a null or [] result on any block.
//
// A REST chain that answers every request with a 2xx says "not found" in its own words. java-tron
// answers POST /wallet/getblockbynum {"num": N} for a block it does not have with 200 {}, and
// /wallet/getblockbalance on a node without balance history with 200 {"Error": "... This block
// does not exist"}. Those requests name their block in the body, so since MAG-5307 they parse a
// concrete height and reach this check, where before they were NOT_APPLICABLE and never written.
// At or below the tip the block exists, because the tip is a head a node reported and the router
// accepted, so no answer there says only that the node that answered does not have it. Above the tip
// it may be the truth (the block is not produced yet), and with no fresh tip (getLatestBlock reads
// 0) nothing is known about N; both are written as before.
//
// Only those. java-tron's {"count": 0} and {"block": []} read the same for an empty block as for a
// missing one, and are written. A tag (LATEST, EARLIEST, PENDING, SAFE, FINALIZED) or NOT_APPLICABLE
// names no height to compare.
func noAnswerForBlockAtOrBelowTip(requestedBlock, tip int64, replyData []byte) bool {
	if requestedBlock < 0 || tip <= 0 || requestedBlock > tip {
		return false
	}
	return restReplySaysNothing(replyData)
}

// restReplySaysNothing reports whether data is a JSON body that answers nothing: null, an empty
// object, or an object whose one member is an error ("Error" in java-tron's spelling, any case). A
// JSON-RPC reply is never one of these: it carries jsonrpc and id beside its result or error.
//
// Only a body whose first member is the error is decoded whole, so a block-sized reply is passed
// over at its first key and costs no more than a small one.
func restReplySaysNothing(data []byte) bool {
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		return true
	}
	if len(trimmed) < 2 || trimmed[0] != '{' {
		return false
	}
	inner := bytes.TrimLeft(trimmed[1:], " \t\r\n")
	if inner[0] == '}' {
		return len(inner) == 1
	}
	if !bytes.HasPrefix(bytes.ToLower(inner[:min(len(inner), len(`"error"`))]), []byte(`"error"`)) {
		return false
	}
	var members map[string]json.RawMessage
	return json.Unmarshal(trimmed, &members) == nil && len(members) == 1
}
