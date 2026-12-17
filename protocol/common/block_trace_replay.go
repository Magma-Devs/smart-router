package common

import (
	"net/http"
	"strings"
)

// blockTraceReplayNoncePrefix is how geth's tracer words a failure to replay a block's own
// transactions on a nonce: "tracing failed: " around core.ErrNonceTooHigh and its detail.
const blockTraceReplayNoncePrefix = "tracing failed: nonce too high:"

// BlockTraceReplayVerdict is the verdict on an EVM node's JSON-RPC error reply that says the node
// could not replay a block it fetched itself (MAG-6020), or nil for any other reply. It is an HTTP
// 200, code -32000 reply to debug_traceBlockByNumber or debug_traceBlockByHash whose message begins
// "tracing failed: nonce too high:". That block's transactions are the chain's, not the caller's, so
// the nonce words describe this node's state, not the request: NODE_INTERNAL_ERROR, asked of
// another provider that may replay the block, within the existing retry budget, and counted against
// this one. Every other reply keeps the rows' verdict (CHAIN_NONCE_TOO_HIGH for the nonce words): a
// write, debug_traceCall, debug_traceBlock (the caller's own block bytes), a batch, another nonce
// message and any other status or code.
//
// The JSON-RPC sender and the results manager both read a reply through it, so the attempt is
// retried and filed under one verdict. A chain's acting spec row still decides over it.
func BlockTraceReplayVerdict(scope ChainScope, method string, status, code int, message string) *RouterError {
	if status != http.StatusOK || code != -32000 || !scope.ServesEVMJSONRPC {
		return nil
	}
	if method != "debug_traceBlockByNumber" && method != "debug_traceBlockByHash" {
		return nil
	}
	if !strings.HasPrefix(message, blockTraceReplayNoncePrefix) {
		return nil
	}
	return RouterErrorNodeInternalError
}
