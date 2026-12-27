package rpcInterfaceMessages

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
)

// nearcore's replies, in the shape nearcore 2.14.1 writes them (chain/jsonrpc-primitives: each
// error's name, info and data text). The first is a NEAR testnet node's own answer to a read of
// height 272739140, which NEAR skipped: HTTP 422 from a node on nearcore 2.14, HTTP 200 from an
// older one. The chunk hash, shard id and internal error's detail are examples.
const (
	nearUnknownBlockReply  = `{"jsonrpc":"2.0","error":{"name":"HANDLER_ERROR","cause":{"info":{},"name":"UNKNOWN_BLOCK"},"code":-32000,"message":"Server error","data":"DB Not Found Error: BLOCK HEIGHT: 272739140 \n Cause: Unknown"},"id":"1"}`
	nearUnknownChunkReply  = `{"jsonrpc":"2.0","error":{"name":"HANDLER_ERROR","cause":{"info":{"chunk_hash":"EBM2qg5cGr47EjMPtH88uvmXHDHqmWPzKaQadbWhdw22"},"name":"UNKNOWN_CHUNK"},"code":-32000,"message":"Server error","data":"Chunk Missing (unavailable on the node): ChunkHash(` + "`EBM2qg5cGr47EjMPtH88uvmXHDHqmWPzKaQadbWhdw22`" + `) \n Cause: Unknown"},"id":"1"}`
	nearInvalidShardReply  = `{"jsonrpc":"2.0","error":{"name":"HANDLER_ERROR","cause":{"info":{"shard_id":99},"name":"INVALID_SHARD_ID"},"code":-32000,"message":"Server error","data":"Shard id 99 does not exist"},"id":"1"}`
	nearNotSyncedYetReply  = `{"jsonrpc":"2.0","error":{"name":"HANDLER_ERROR","cause":{"name":"NOT_SYNCED_YET"},"code":-32000,"message":"Server error","data":"There are no fully synchronized blocks yet"},"id":"1"}`
	nearInternalErrorReply = `{"jsonrpc":"2.0","error":{"name":"INTERNAL_ERROR","cause":{"info":{"error_message":"mailbox closed"},"name":"INTERNAL_ERROR"},"code":-32000,"message":"Server error","data":"The node reached its limits. Try again later. More details: mailbox closed"},"id":"1"}`
	nearParseErrorReply    = `{"jsonrpc":"2.0","error":{"name":"REQUEST_VALIDATION_ERROR","cause":{"info":{"error_message":"Failed parsing args: missing field block_id"},"name":"PARSE_ERROR"},"code":-32700,"message":"Parse error","data":"Failed parsing args: missing field block_id"},"id":"1"}`
)

// The NEAR checker gives the classifier nearcore's error name after the message, so each NEAR row
// reads its own error. Without the name every reply below was "Server error", the generic -32000.
func TestNEARCheckerNamesTheError(t *testing.T) {
	checker := JsonrpcResponseErrorChecker(common.ChainFamilyNEAR, &JsonrpcMessage{})
	for _, tc := range []struct {
		name     string
		reply    string
		status   int
		wantText string
		wantRow  *common.RouterError
	}{
		{"UNKNOWN_BLOCK under 200", nearUnknownBlockReply, http.StatusOK, "Server error: UNKNOWN_BLOCK", common.RouterErrorChainNEARUnknownBlock},
		{"UNKNOWN_BLOCK under 422", nearUnknownBlockReply, http.StatusUnprocessableEntity, "Server error: UNKNOWN_BLOCK", common.RouterErrorChainNEARUnknownBlock},
		{"UNKNOWN_CHUNK", nearUnknownChunkReply, http.StatusOK, "Server error: UNKNOWN_CHUNK", common.RouterErrorChainNEARUnknownChunk},
		{"INVALID_SHARD_ID", nearInvalidShardReply, http.StatusOK, "Server error: INVALID_SHARD_ID", common.RouterErrorChainNEARInvalidShardID},
		{"NOT_SYNCED_YET, a unit variant with no info", nearNotSyncedYetReply, http.StatusOK, "Server error: NOT_SYNCED_YET", common.RouterErrorChainNEARNotSyncedYet},
		{"INTERNAL_ERROR", nearInternalErrorReply, http.StatusInternalServerError, "Server error", common.RouterErrorUnknown},
		// A node's -32700 is not the caller's (MAG-5248 item 4).
		{"PARSE_ERROR, a request validation error", nearParseErrorReply, http.StatusBadRequest, "Parse error", common.RouterErrorNodeParseError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := []byte(tc.reply)
			hasError, text := checker(body, tc.status)
			require.True(t, hasError)
			require.Equal(t, tc.wantText, text)
			require.Equal(t, tc.wantRow, common.ClassifyError(nil, common.ChainFamilyNEAR, common.TransportJsonRPC, common.ExtractJSONRPCErrorCode(body), text))
		})
	}
}

// A malformed envelope or one without a recognized cause keeps the generic checker's verdict.
func TestNEARCheckerKeepsTheEnvelopeWithoutAName(t *testing.T) {
	checker := JsonrpcResponseErrorChecker(common.ChainFamilyNEAR, &JsonrpcMessage{})
	envelope := (&JsonrpcMessage{}).CheckResponseError
	for _, tc := range []struct {
		name  string
		reply string
	}{
		{"no cause", `{"jsonrpc":"2.0","error":{"code":-32000,"message":"Server error","data":"DB Not Found Error: BLOCK HEIGHT: 272739140 \n Cause: Unknown"},"id":"1"}`},
		{"cause is a string", `{"jsonrpc":"2.0","error":{"name":"HANDLER_ERROR","cause":"UNKNOWN_BLOCK","code":-32000,"message":"Server error"},"id":"1"}`},
		{"name is not a string", `{"jsonrpc":"2.0","error":{"name":"HANDLER_ERROR","cause":{"name":7},"code":-32000,"message":"Server error"},"id":"1"}`},
		{"name is empty", `{"jsonrpc":"2.0","error":{"name":"HANDLER_ERROR","cause":{"name":""},"code":-32000,"message":"Server error"},"id":"1"}`},
		{"name is free text", `{"jsonrpc":"2.0","error":{"name":"HANDLER_ERROR","cause":{"name":"rate limit exceeded"},"code":-32000,"message":"Server error"},"id":"1"}`},
		{"name in lower case", `{"jsonrpc":"2.0","error":{"name":"HANDLER_ERROR","cause":{"name":"unknown_block"},"code":-32000,"message":"Server error"},"id":"1"}`},
		{"malformed message with a known cause", `{"jsonrpc":"2.0","error":{"message":{},"cause":{"name":"NOT_SYNCED_YET"}},"id":1}`},
		{"missing error field", `{"jsonrpc":"2.0","Error":{"message":"Server error","cause":{"name":"UNKNOWN_BLOCK"}},"id":1}`},
		{"not JSON", `<html>502 Bad Gateway</html>`},
		{"an error that is not an object", `{"jsonrpc":"2.0","error":"UNKNOWN_BLOCK","id":"1"}`},
		{"a batch", `[` + nearUnknownBlockReply + `]`},
		{"an answer", `{"jsonrpc":"2.0","result":{"header":{"height":272739141}},"id":"1"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantError, wantText := envelope([]byte(tc.reply), http.StatusOK)
			hasError, text := checker([]byte(tc.reply), http.StatusOK)
			require.Equal(t, wantError, hasError)
			require.Equal(t, wantText, text)
		})
	}
}

// Only the NEAR family reads the name: another chain's checker keeps the message alone.
func TestOnlyNEARReadsTheCauseName(t *testing.T) {
	for _, family := range []common.ChainFamily{common.ChainFamilyUnknown, common.ChainFamilyEVM, common.ChainFamilySolana, common.ChainFamilyBitcoin} {
		hasError, text := JsonrpcResponseErrorChecker(family, &JsonrpcMessage{})([]byte(nearUnknownBlockReply), http.StatusOK)
		require.True(t, hasError, family)
		require.Equal(t, "Server error", text, family)
	}
}

func TestNEARUnrecognizedCauseKeepsTheEnvelopeClassification(t *testing.T) {
	checker := JsonrpcResponseErrorChecker(common.ChainFamilyNEAR, &JsonrpcMessage{})
	for _, cause := range []string{"ENHANCE_YOUR_CALM", "UNKNOWN_BLOCK_VERSION"} {
		t.Run(cause, func(t *testing.T) {
			reply := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"Server error","cause":{"name":%q}}}`, cause)
			found, message := checker([]byte(reply), http.StatusOK)
			require.True(t, found)
			require.Equal(t, common.RouterErrorUnknown, common.ClassifyError(nil, common.ChainFamilyNEAR, common.TransportJsonRPC, -32000, message))
		})
	}
}

func TestNEARBatchCombinesElementVerdicts(t *testing.T) {
	original := BatchNodeErrorOnAny
	t.Cleanup(func() { BatchNodeErrorOnAny = original })
	check := JsonrpcBatchResponseErrorChecker(common.ChainFamilyNEAR)
	mixed := []byte(`[{"jsonrpc":"2.0","id":2,"result":null},` + nearUnknownBlockReply + "]")
	BatchNodeErrorOnAny = false
	found, message := check(mixed, http.StatusOK)
	require.False(t, found)
	require.Empty(t, message)

	BatchNodeErrorOnAny = true
	found, message = check(mixed, http.StatusOK)
	require.True(t, found)
	require.Equal(t, "Server error: UNKNOWN_BLOCK", message)

	checkOtherFamily := JsonrpcBatchResponseErrorChecker(common.ChainFamilyEVM)
	found, message = checkOtherFamily(mixed, http.StatusOK)
	require.True(t, found)
	require.Equal(t, "Server error", message)
}
