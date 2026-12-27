package rpcsmartrouter

import (
	"bytes"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// evmByHashMethods are the EVM methods that name their object by hash and carry no block
// argument: the answer is a property of that object, and once the object's block is final
// it can never come back different. Listed by name, like the EVM harvest in
// extractBlockHeightFromEVMResponse and for the same reason: the spec's block parsing
// resolves these to LATEST by default, which says nothing about what they return. The
// trace and debug by-hash methods are not listed: a trace's shape depends on the client
// implementation that produced it, so an identity-keyed trace kept for the finalized
// lifetime would pin one implementation's answer on every caller. evmHeldByHashMethods has
// the one that is kept for a short time instead; the others stay tip-keyed.
var evmByHashMethods = map[string]struct{}{
	"eth_getTransactionByHash":                 {},
	"eth_getRawTransactionByHash":              {},
	"eth_getTransactionReceipt":                {},
	"eth_getBlockByHash":                       {},
	"eth_getBlockTransactionCountByHash":       {},
	"eth_getTransactionByBlockHashAndIndex":    {},
	"eth_getRawTransactionByBlockHashAndIndex": {},
	"eth_getUncleByBlockHashAndIndex":          {},
	"eth_getUncleCountByBlockHash":             {},
}

// evmHeldByHashMethods are the by-hash methods whose answer names no block, so no height can
// settle it, and whose object fixes it all the same: a block's hash commits to its transactions
// and to the state they run on. Their entry is identity-keyed like the ones above and is held for
// byHashHold instead of being filed as final, which bounds how long one node's trace shape is
// served to every caller. debug_traceTransaction is not listed: a transaction's hash does not say
// which block it ran in, so a reorg changes its trace.
var evmHeldByHashMethods = map[string]struct{}{
	"debug_traceBlockByHash": {},
}

// byHashHold is how long an answer of evmHeldByHashMethods is kept. Readers that follow one chain
// each trace a new block within seconds of one another, up to about 40 s apart in production. The
// hold covers that spread, and a store holds at most two minutes of traces, which run to megabytes.
const byHashHold = 2 * time.Minute

// identityKeyBlock is the constant block an identity-keyed entry lives under. Zero is
// safe: a by-hash method never parses a numeric block, so no entry of the same method
// can land there by any other route, and the cache server's seen-block floor is
// min(seen, requested), which zero never trips. That floor is therefore inert for these
// entries: a lookup's SeenBlock does nothing here, and the finalization decision at the
// write (byHashFinalized) is the only freshness control they have.
const identityKeyBlock = int64(0)

// identityKeyed reports whether this request's answer is identified by the request
// itself rather than by the chain tip: LATEST by default value (the request named no
// block) on one of the EVM by-hash methods, held ones included. Keyed under the tip, such an entry was
// missed as soon as the tip moved and refetched every block, although the answer, once
// its block is final, can never change (MAG-3462). Keyed under identityKeyBlock on both
// ends, it is found for as long as its store keeps it: the temp store while the
// object's block is within the finalization distance, the finalized store after that
// (byHashFinalized), or the temp store for byHashHold (byHashKeepFor). The method check is load-bearing: eth_blockNumber and eth_gasPrice
// also parse to LATEST by default, and their answers change every block.
//
// A starknet_getEvents request that starts at a fixed block is the one other case: only its
// settled pages are written (starknetEventsPageSettled), so an entry under its key never changes.
func identityKeyed(protocolMessage chainlib.ProtocolMessage) bool {
	reqBlock, _ := protocolMessage.RequestedBlock()
	if reqBlock != spectypes.LATEST_BLOCK || !protocolMessage.GetUsedDefaultValue() {
		return false
	}
	method := protocolMessage.GetApi().Name
	if method == starknetEventsMethod {
		_, fixed := starknetEventsStart(protocolMessage)
		return fixed
	}
	_, byHash := evmByHashMethods[method]
	return byHash || heldByHash(method)
}

// heldByHash reports whether method is one of evmHeldByHashMethods.
func heldByHash(method string) bool {
	_, held := evmHeldByHashMethods[method]
	return held
}

// byHashFinalized decides the store for an identity-keyed entry from the block its
// answer is about (a transaction's or receipt's blockNumber, a block's number) against
// the gated tip. An answer that carries no block is never finalized: a pending or
// unknown transaction answers null, a count carries nothing, and IsFinalizedBlock would
// take the zero for the genesis block and file such an answer in the long store.
func byHashFinalized(answerBlock, trackedLatestBlock, finalizationDistance int64) bool {
	if answerBlock <= 0 {
		return false
	}
	return isFinalizedForCacheWrite(answerBlock, answerBlock, trackedLatestBlock, finalizationDistance)
}

// byHashKeepFor is the lifetime the write asks for an identity-keyed entry of a held method:
// byHashHold for a whole block trace, and 0, the chain's short lifetime, for any other reply.
func byHashKeepFor(method string, reply []byte) time.Duration {
	if !heldByHash(method) || !blockTraceIsWhole(reply) {
		return 0
	}
	return byHashHold
}

// blockTraceIsWhole reports whether reply is a JSON-RPC block trace that answers for every
// transaction: its result is a list, and each element is an object with a result that is not null
// and no error of its own. The empty list is the whole trace of a block with no transactions
// (emptyBlockAnswerKept). geth's element is {txHash, result}, or
// {txHash, error} for a transaction this node could not trace, which another node can. Only an
// element's own members are read: a call that reverted carries an error inside its result, and that
// is the trace. A reply it cannot read is not whole.
func blockTraceIsWhole(reply []byte) bool {
	reply = bytes.TrimLeft(reply, " \t\r\n")
	if len(reply) == 0 || reply[0] != '{' {
		return false
	}
	i := resultValueIndex(reply)
	if i < 0 || reply[i] != '[' {
		return false
	}
	i = rpcInterfaceMessages.SkipJSONWhitespace(reply, i+1)
	if i < len(reply) && reply[i] == ']' {
		return true
	}
	for {
		end, traced := tracedElement(reply, i)
		if !traced {
			return false
		}
		i = rpcInterfaceMessages.SkipJSONWhitespace(reply, end)
		if i >= len(reply) {
			return false
		}
		switch reply[i] {
		case ']':
			return true
		case ',':
			i = rpcInterfaceMessages.SkipJSONWhitespace(reply, i+1)
		default:
			return false
		}
	}
}

// tracedElement reads the block-trace element that starts at reply[i] and returns the index just
// past it. traced is false when the element carries no trace, and when it cannot be read: a member
// name with an escape in it could spell error.
func tracedElement(reply []byte, i int) (end int, traced bool) {
	if i >= len(reply) || reply[i] != '{' {
		return 0, false
	}
	i = rpcInterfaceMessages.SkipJSONWhitespace(reply, i+1)
	for i < len(reply) && reply[i] == '"' {
		nameEnd := bytes.IndexByte(reply[i+1:], '"')
		if nameEnd < 0 {
			return 0, false
		}
		name := reply[i+1 : i+1+nameEnd]
		if bytes.IndexByte(name, '\\') >= 0 {
			return 0, false
		}
		i = rpcInterfaceMessages.SkipJSONWhitespace(reply, i+nameEnd+2)
		if i >= len(reply) || reply[i] != ':' {
			return 0, false
		}
		i = rpcInterfaceMessages.SkipJSONWhitespace(reply, i+1)
		valueEnd, err := rpcInterfaceMessages.SkipJSONValue(reply, i)
		if err != nil {
			return 0, false
		}
		isNull := string(reply[i:valueEnd]) == "null"
		switch string(name) {
		case "result":
			traced = !isNull
		case "error":
			if !isNull {
				return 0, false
			}
		}
		i = rpcInterfaceMessages.SkipJSONWhitespace(reply, valueEnd)
		if i >= len(reply) {
			return 0, false
		}
		if reply[i] == '}' {
			return i + 1, traced
		}
		if reply[i] != ',' {
			return 0, false
		}
		i = rpcInterfaceMessages.SkipJSONWhitespace(reply, i+1)
	}
	return 0, false
}
