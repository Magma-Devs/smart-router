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
	// wantMasked is --batch-node-error-on-any=false's verdict, main's default until ticket 5248 (#956)
	// makes it true; TestBatchFailedElement_IndependentOfBatchNodeErrorOnAny covers both values.
	saved := BatchNodeErrorOnAny
	t.Cleanup(func() { BatchNodeErrorOnAny = saved })
	BatchNodeErrorOnAny = false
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
		// No element to fail, so clean here, but only as an empty request's reply: this layer reads the
		// elements a reply holds and knows nothing of the request. Against a request with elements, []
		// is a count mismatch (C5, Part I R-O), which the cache gate refuses (rpcsmartrouter
		// uncachedReplyReason); which element answers which request is ticket 5279's id pairing (#957).
		{"an empty batch, as an empty request's reply", common.ChainFamilyUnknown, `[]`, false, true},
		{"every element failed", common.ChainFamilyUnknown, "[" + internalError + "]", true, false},
		{"not a batch array", common.ChainFamilyUnknown, `[` + ok, true, false},
		// MAG-5049: on an XRP Ledger chain an element whose result says "status":"error" failed.
		{"an XRP element whose result says error", common.ChainFamilyXRP, `[{"result":{"account_data":{},"status":"success"}},{"result":{"error":"actNotFound","status":"error"}}]`, true, true},
		{"XRP elements that all succeed", common.ChainFamilyXRP, `[{"result":{"account_data":{},"status":"success"}},{"result":{"ledger_index":1,"status":"success"}}]`, false, true},
		{"a NEAR element naming its cause", common.ChainFamilyNEAR, "[" + ok + `,{"jsonrpc":"2.0","id":2,"error":{"name":"HANDLER_ERROR","cause":{"name":"UNKNOWN_BLOCK"},"code":-32000,"message":"Server error"}}]`, true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hasErr, msg, failed := JsonrpcBatchResponseChecker(tc.family)([]byte(tc.reply), http.StatusOK)
			require.Equal(t, tc.wantFailed, failed)
			wantErr, wantMsg := JsonrpcBatchResponseErrorChecker(tc.family)([]byte(tc.reply), http.StatusOK)
			require.Equal(t, tc.wantMasked, !wantErr, "the batch check is unchanged")
			require.Equal(t, wantErr, hasErr, "one walk gives the batch check's verdict")
			require.Equal(t, wantMsg, msg)
		})
	}
}

// A Tendermint RPC batch is read element by element with the single-reply Tendermint rule, so an
// abci_query app error beside an answer is a failed element.
func TestTendermintBatchFailedElement_ReadsTheAppError(t *testing.T) {
	saved := BatchNodeErrorOnAny // the masking asserted below is --batch-node-error-on-any=false's
	t.Cleanup(func() { BatchNodeErrorOnAny = saved })
	BatchNodeErrorOnAny = false
	const appError = `{"jsonrpc":"2.0","id":1,"result":{"response":{"code":22,"log":"account not found"}}}`
	const clean = `{"jsonrpc":"2.0","id":2,"result":{"response":{"code":0,"value":"AQ=="}}}`
	hasErr, _, failed := CheckTendermintBatchResponse([]byte("["+appError+","+clean+"]"), http.StatusOK)
	require.True(t, failed)
	require.False(t, hasErr, "the answer still masks the app error")
	_, _, failed = CheckTendermintBatchResponse([]byte("["+clean+","+clean+"]"), http.StatusOK)
	require.False(t, failed)
	wantErr, _ := CheckResponseErrorForTendermintBatch([]byte("["+appError+","+clean+"]"), http.StatusOK)
	require.False(t, wantErr, "the batch check still lets the answer mask the app error")
}

// --batch-node-error-on-any makes the batch check itself report the failed element; the failed-element
// check reports it either way.
func TestBatchFailedElement_IndependentOfBatchNodeErrorOnAny(t *testing.T) {
	reply := []byte(`[{"jsonrpc":"2.0","id":1,"result":"0x1"},{"jsonrpc":"2.0","id":2,"error":{"code":-32603,"message":"internal error"}}]`)
	saved := BatchNodeErrorOnAny
	t.Cleanup(func() { BatchNodeErrorOnAny = saved })
	for _, onAny := range []bool{false, true} {
		BatchNodeErrorOnAny = onAny
		oneWalkErr, oneWalkMsg, failed := JsonrpcBatchResponseChecker(common.ChainFamilyUnknown)(reply, http.StatusOK)
		require.True(t, failed)
		hasErr, msg := CheckResponseErrorForJsonRpcBatch(reply, http.StatusOK)
		require.Equal(t, onAny, hasErr)
		require.Equal(t, hasErr, oneWalkErr)
		require.Equal(t, msg, oneWalkMsg)
		if onAny {
			require.Contains(t, msg, "internal error")
		}
	}
}
