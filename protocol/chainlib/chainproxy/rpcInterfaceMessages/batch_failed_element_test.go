package rpcInterfaceMessages

import (
	"net/http"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/require"
)

// MAG-5061 item 3: a batch whose elements did not all fail is not a node error by default, since a
// success masks its siblings, but it is not a clean answer either. The failed-element check reads
// each element with the same rule as the batch check does, ignores the masking, and says whether
// any element failed. It never changes what the batch check says.
func TestBatchFailedElement_ReadsEachElementByTheChainsRule(t *testing.T) {
	const ok = `{"jsonrpc":"2.0","id":1,"result":"0x1"}`
	const internalError = `{"jsonrpc":"2.0","id":2,"error":{"code":-32603,"message":"internal error"}}`
	cases := []struct {
		name       string
		family     common.ChainFamily
		reply      string
		wantFailed bool
		wantMasked bool // the batch check reads it as no node error
	}{
		{"one failed element beside two answers", common.ChainFamilyUnknown, "[" + ok + "," + internalError + `,{"jsonrpc":"2.0","id":3,"result":null}]`, true, true},
		{"every element answers", common.ChainFamilyUnknown, "[" + ok + `,{"jsonrpc":"2.0","id":2,"result":"0x0"}]`, false, true},
		{"an element with neither result nor error", common.ChainFamilyUnknown, "[" + ok + `,{"jsonrpc":"2.0","id":2}]`, true, true},
		{"an empty batch", common.ChainFamilyUnknown, `[]`, false, true},
		{"every element failed", common.ChainFamilyUnknown, "[" + internalError + "]", true, false},
		{"not a batch array", common.ChainFamilyUnknown, `[` + ok, true, false},
		// MAG-5049: on an XRP Ledger chain an element whose result says "status":"error" failed.
		{"an XRP element whose result says error", common.ChainFamilyXRP, `[{"result":{"account_data":{},"status":"success"}},{"result":{"error":"actNotFound","status":"error"}}]`, true, true},
		{"XRP elements that all succeed", common.ChainFamilyXRP, `[{"result":{"account_data":{},"status":"success"}},{"result":{"ledger_index":1,"status":"success"}}]`, false, true},
		{"a NEAR element naming its cause", common.ChainFamilyNEAR, "[" + ok + `,{"jsonrpc":"2.0","id":2,"error":{"name":"HANDLER_ERROR","cause":{"name":"UNKNOWN_BLOCK"},"code":-32000,"message":"Server error"}}]`, true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.wantFailed, JsonrpcBatchFailedElementChecker(tc.family)([]byte(tc.reply), http.StatusOK))
			hasErr, _ := JsonrpcBatchResponseErrorChecker(tc.family)([]byte(tc.reply), http.StatusOK)
			require.Equal(t, tc.wantMasked, !hasErr, "the batch check is unchanged")
		})
	}
}

// A Tendermint RPC batch is read element by element with the single-reply Tendermint rule, so an
// abci_query app error beside an answer is a failed element.
func TestTendermintBatchFailedElement_ReadsTheAppError(t *testing.T) {
	const appError = `{"jsonrpc":"2.0","id":1,"result":{"response":{"code":22,"log":"account not found"}}}`
	const clean = `{"jsonrpc":"2.0","id":2,"result":{"response":{"code":0,"value":"AQ=="}}}`
	require.True(t, TendermintBatchHasFailedElement([]byte("["+appError+","+clean+"]"), http.StatusOK))
	require.False(t, TendermintBatchHasFailedElement([]byte("["+clean+","+clean+"]"), http.StatusOK))
	hasErr, _ := CheckResponseErrorForTendermintBatch([]byte("["+appError+","+clean+"]"), http.StatusOK)
	require.False(t, hasErr, "the batch check still lets the answer mask the app error")
}

// --batch-node-error-on-any makes the batch check itself report the failed element; the failed-element
// check reports it either way.
func TestBatchFailedElement_IndependentOfBatchNodeErrorOnAny(t *testing.T) {
	reply := []byte(`[{"jsonrpc":"2.0","id":1,"result":"0x1"},{"jsonrpc":"2.0","id":2,"error":{"code":-32603,"message":"internal error"}}]`)
	saved := BatchNodeErrorOnAny
	t.Cleanup(func() { BatchNodeErrorOnAny = saved })
	for _, onAny := range []bool{false, true} {
		BatchNodeErrorOnAny = onAny
		require.True(t, JsonrpcBatchFailedElementChecker(common.ChainFamilyUnknown)(reply, http.StatusOK))
		hasErr, msg := CheckResponseErrorForJsonRpcBatch(reply, http.StatusOK)
		require.Equal(t, onAny, hasErr)
		if onAny {
			require.Contains(t, msg, "internal error")
		}
	}
}
