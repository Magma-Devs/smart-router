package common

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBlockTraceReplayVerdict(t *testing.T) {
	const message = "tracing failed: nonce too high: address 0x0000000000000000000000000000000000000001, tx: 7 state: 0"
	evm := FamilyScope(ChainFamilyEVM)
	for _, tc := range []struct {
		name    string
		scope   ChainScope
		method  string
		status  int
		code    int
		message string
		want    *RouterError
	}{
		{"by number", evm, "debug_traceBlockByNumber", http.StatusOK, -32000, message, RouterErrorNodeInternalError},
		{"by hash", evm, "debug_traceBlockByHash", http.StatusOK, -32000, message, RouterErrorNodeInternalError},
		{"a chain that does not serve EVM JSON-RPC", FamilyScope(ChainFamilySolana), "debug_traceBlockByNumber", http.StatusOK, -32000, message, nil},
		{"the caller's block bytes", evm, "debug_traceBlock", http.StatusOK, -32000, message, nil},
		{"a trace call", evm, "debug_traceCall", http.StatusOK, -32000, message, nil},
		{"a write", evm, "eth_sendRawTransaction", http.StatusOK, -32000, message, nil},
		{"another status", evm, "debug_traceBlockByNumber", http.StatusInternalServerError, -32000, message, nil},
		{"another code", evm, "debug_traceBlockByNumber", http.StatusOK, -32602, message, nil},
		{"the nonce words alone", evm, "debug_traceBlockByNumber", http.StatusOK, -32000, "nonce too high", nil},
		{"another tracing failure", evm, "debug_traceBlockByNumber", http.StatusOK, -32000, "tracing failed: insufficient funds for gas * price + value", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, BlockTraceReplayVerdict(tc.scope, tc.method, tc.status, tc.code, tc.message))
		})
	}
}
