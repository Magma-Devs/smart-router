package chainlib

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// nearSpecRows are lava-specs' own NEAR rows, as near.json writes them: the four on lava-specs main
// and three that a NEAR spec update adds. Every one matches the error's name.
const nearSpecRows = `[
	{"id":"near.unknown_block","interface":"jsonrpc","contains":"UNKNOWN_BLOCK","error":"CHAIN_NEAR_UNKNOWN_BLOCK","class":"C3","reason":"not_found","source":"https://github.com/near/nearcore/blob/2.3.0/chain/jsonrpc-primitives/src/types/blocks.rs"},
	{"id":"near.unknown_chunk","interface":"jsonrpc","contains":"UNKNOWN_CHUNK","error":"CHAIN_NEAR_UNKNOWN_CHUNK","class":"C3","reason":"not_found","source":"https://github.com/near/nearcore/blob/2.3.0/chain/jsonrpc-primitives/src/types/chunks.rs"},
	{"id":"near.invalid_shard_id","interface":"jsonrpc","contains":"INVALID_SHARD_ID","error":"CHAIN_NEAR_INVALID_SHARD_ID","class":"C2","source":"https://github.com/near/nearcore/blob/2.3.0/chain/jsonrpc-primitives/src/types/chunks.rs"},
	{"id":"near.not_synced_yet","interface":"jsonrpc","contains":"NOT_SYNCED_YET","error":"CHAIN_NEAR_NOT_SYNCED_YET","class":"C5","source":"https://github.com/near/nearcore/blob/2.3.0/chain/jsonrpc-primitives/src/types/blocks.rs"},
	{"id":"near.garbage_collected_block","interface":"jsonrpc","methods":["query"],"contains":"GARBAGE_COLLECTED_BLOCK","error":"CHAIN_NEAR_UNKNOWN_BLOCK","class":"C3","reason":"not_found","source":"https://github.com/near/nearcore/blob/2.15.1/chain/jsonrpc-primitives/src/types/query.rs#L22-L28"},
	{"id":"near.unknown_account","interface":"jsonrpc","methods":["query","EXPERIMENTAL_view_account"],"contains":"UNKNOWN_ACCOUNT","error":"CHAIN_ACCOUNT_NOT_FOUND","source":"https://github.com/near/nearcore/blob/2.15.1/chain/jsonrpc-primitives/src/types/query.rs#L39-L44"},
	{"id":"near.unknown_transaction","interface":"jsonrpc","methods":["tx","EXPERIMENTAL_tx_status","tx_status"],"contains":"UNKNOWN_TRANSACTION","error":"CHAIN_TX_NOT_FOUND","source":"https://github.com/near/nearcore/blob/2.15.1/chain/jsonrpc-primitives/src/types/transactions.rs#L131-L132"}
]`

// NEAR's spec rows read nearcore's real replies (MAG-6509). nearcore names its error in
// error.cause.name and writes "Server error" in error.message, so a row that matches the name reads
// a reply only when the record carries the name. Each reply below is real: nearcore 2.15.1 at
// free.rpc.fastnear.com, 20 Dec 2026. The side by side then compares NEAR: a row the router's family
// table has too agrees with it, and a row it lacks is spec_only.
func TestNEARSpecRowsReadNearcoreReplies(t *testing.T) {
	var rows []*spectypes.ErrorRow
	require.NoError(t, json.Unmarshal([]byte(nearSpecRows), &rows))
	section := &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: rows}
	policy := common.NewChainErrorPolicy("NEAR", section, false)
	scope := common.FamilyScope(common.ChainFamilyNEAR)

	for _, reply := range []struct {
		name, method, body, row, kind string
	}{
		{
			name: "UNKNOWN_BLOCK", method: "block", row: "near.unknown_block", kind: "",
			body: `{"jsonrpc":"2.0","error":{"name":"HANDLER_ERROR","cause":{"info":{},"name":"UNKNOWN_BLOCK"},"code":-32000,"message":"Server error","data":"DB Not Found Error: BLOCK: 6zgh2u9DqHHiXzdy9ouTP7oGky2T4nugqzqt9wJZwNFm \n Cause: Unknown"},"id":1}`,
		},
		{
			name: "UNKNOWN_CHUNK", method: "chunk", row: "near.unknown_chunk", kind: "",
			body: `{"jsonrpc":"2.0","error":{"name":"HANDLER_ERROR","cause":{"info":{"chunk_hash":"6zgh2u9DqHHiXzdy9ouTP7oGky2T4nugqzqt9wJZwNFm"},"name":"UNKNOWN_CHUNK"},"code":-32000,"message":"Server error","data":"Chunk Missing (unavailable on the node): ChunkHash(` + "`6zgh2u9DqHHiXzdy9ouTP7oGky2T4nugqzqt9wJZwNFm`" + `) \n Cause: Unknown"},"id":1}`,
		},
		{
			name: "INVALID_SHARD_ID", method: "chunk", row: "near.invalid_shard_id", kind: "",
			body: `{"jsonrpc":"2.0","error":{"name":"HANDLER_ERROR","cause":{"info":{"shard_id":999},"name":"INVALID_SHARD_ID"},"code":-32000,"message":"Server error","data":"Shard id 999 does not exist"},"id":1}`,
		},
		{
			name: "GARBAGE_COLLECTED_BLOCK", method: "query", row: "near.garbage_collected_block", kind: common.SpecRowsSpecOnly,
			body: `{"jsonrpc":"2.0","error":{"name":"HANDLER_ERROR","cause":{"info":{"block_hash":"11111111111111111111111111111111","block_height":100000000},"name":"GARBAGE_COLLECTED_BLOCK"},"code":-32000,"message":"Server error","data":"The data for block #100000000 is garbage collected on this node, use an archival node to fetch historical data"},"id":1}`,
		},
		{
			name: "UNKNOWN_ACCOUNT", method: "query", row: "near.unknown_account", kind: common.SpecRowsSpecOnly,
			body: `{"jsonrpc":"2.0","error":{"name":"HANDLER_ERROR","cause":{"info":{"block_hash":"HiuDm7NiXNqFyFmeJQg5ZFqTS4RUCzBxr5sktBKJFFtp","block_height":229869483,"requested_account_id":"no-such-account-mag-test.near"},"name":"UNKNOWN_ACCOUNT"},"code":-32000,"message":"Server error","data":"account no-such-account-mag-test.near does not exist while viewing"},"id":1}`,
		},
		{
			name: "UNKNOWN_TRANSACTION", method: "tx", row: "near.unknown_transaction", kind: common.SpecRowsSpecOnly,
			body: `{"jsonrpc":"2.0","error":{"name":"HANDLER_ERROR","cause":{"info":{"requested_transaction_hash":"6zgh2u9DqHHiXzdy9ouTP7oGky2T4nugqzqt9wJZwNFm"},"name":"UNKNOWN_TRANSACTION"},"code":-32000,"message":"Server error","data":"Transaction 6zgh2u9DqHHiXzdy9ouTP7oGky2T4nugqzqt9wJZwNFm doesn't exist"},"id":1}`,
		},
	} {
		t.Run(reply.name, func(t *testing.T) {
			// The checker's text, as the live sender passes it: "Server error", with the name only
			// for the four names the router's own NEAR rows read.
			_, checkerText := rpcInterfaceMessages.JsonrpcMessage{}.CheckNEARResponseError([]byte(reply.body), 200)
			records := RecordsFromReply(section, spectypes.APIInterfaceJsonRPC, reply.method, 200, []byte(reply.body), checkerText)
			require.Len(t, records, 1)
			record := records[0]
			require.Equal(t, "Server error: "+reply.name, record.Text)

			row, ok := common.MatchErrorRow(section.Rows, record, reply.method, false)
			require.True(t, ok, "no NEAR row reads %q", record.Text)
			require.Equal(t, reply.row, row.ID)

			ctx := common.ReplyContext{Method: reply.method}
			verdict := common.ClassifyInOrder(section, common.ChainFamilyNEAR, record, ctx)
			require.Equal(t, common.StageSpecRow, verdict.Stage, "the spec row decides where rows act")
			require.Equal(t, reply.row, verdict.Row.ID)

			comparison, compared := policy.CompareAtFamilyStage(scope, record, ctx)
			require.True(t, compared, "the side by side counts the reply")
			require.Equal(t, reply.row, comparison.Row.ID)
			require.Equal(t, reply.kind, comparison.Kind, "spec %s, family %q", comparison.SpecError, comparison.CodeError)
		})
	}
}
