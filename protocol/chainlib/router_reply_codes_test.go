package chainlib

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// The published code table (MAG-5247 Step 1, MAG-5232): one code per router error, every one inside
// -32090 to -32099, none twice, and never -32000, which clients read as a node's error.
func TestRouterReplyCodes_ArePublishedOnce(t *testing.T) {
	codes, names := map[int]string{}, map[string]int{}
	for _, code := range RouterReplyCodes {
		require.GreaterOrEqual(t, code.Code, -32099, code.Name)
		require.LessOrEqual(t, code.Code, -32090, code.Name)
		require.NotContains(t, codes, code.Code, "code %d is %s and %s", code.Code, codes[code.Code], code.Name)
		require.NotContains(t, names, code.Name)
		codes[code.Code], names[code.Name] = code.Name, code.Code
	}
	require.Len(t, RouterReplyCodes, 7, "MAG-5247 Step 1 names seven router errors")
	require.Equal(t, -32096, RouterReplyOutcomeUnknown.Code)
	require.Equal(t, -32093, RouterReplyNoProviderAnswer.Code)
}

// routerReplyObject is one object of the router's reply, as a client reads it.
type routerReplyObject struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Error   struct {
		Code    int               `json:"code"`
		Message string            `json:"message"`
		Data    map[string]string `json:"data"`
	} `json:"error"`
}

// The router's reply carries the caller's id: the body's own, null for a body with none, and -1 for a
// Tendermint GET, which has no body (Part I R-C).
func TestConvertToJsonRpcRouterError(t *testing.T) {
	for _, c := range []struct {
		name, body, id string
	}{
		{"number id", `{"jsonrpc":"2.0","id":77,"method":"eth_sendRawTransaction","params":["0x01"]}`, `77`},
		{"string id", `{"jsonrpc":"2.0","id":"a-1","method":"eth_sendRawTransaction"}`, `"a-1"`},
		{"no id", `{"jsonrpc":"2.0","method":"eth_sendRawTransaction"}`, `null`},
		{"tendermint GET", ``, `-1`},
	} {
		t.Run(c.name, func(t *testing.T) {
			body := ConvertToJsonRpcRouterError([]byte(c.body), RouterReplyOutcomeUnknown, "Status unknown", map[string]string{
				"write_outcome": "unknown", "tx_hash": "", "guid": "123",
			})
			var reply routerReplyObject
			require.NoError(t, json.Unmarshal(body, &reply), string(body))
			require.Equal(t, "2.0", reply.JSONRPC)
			require.JSONEq(t, c.id, string(reply.ID))
			require.Equal(t, -32096, reply.Error.Code)
			require.Equal(t, "Status unknown", reply.Error.Message)
			require.Equal(t, map[string]string{"router_error": "OUTCOME_UNKNOWN", "write_outcome": "unknown", "guid": "123"}, reply.Error.Data,
				"an empty field is left out")
		})
	}
}

// A batch gets a batch reply (JSON-RPC 2.0, section 6): an array with the router's object once for
// each request that has an id, under its id and in the batch's order, null included. A notification
// gets none. One object with id null was no reply to a batch a client can read.
func TestConvertToJsonRpcRouterError_ABatchGetsABatchReply(t *testing.T) {
	for _, c := range []struct {
		name, body string
		ids        []string
	}{
		{"every request has an id", `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber"},{"jsonrpc":"2.0","id":"w","method":"eth_sendRawTransaction"}]`, []string{`1`, `"w"`}},
		{"a notification among them", `[{"jsonrpc":"2.0","method":"eth_blockNumber"},{"jsonrpc":"2.0","id":2,"method":"eth_sendRawTransaction"}]`, []string{`2`}},
		{"a null id", ` [{"jsonrpc":"2.0","id":null,"method":"eth_sendRawTransaction"}]`, []string{`null`}},
	} {
		t.Run(c.name, func(t *testing.T) {
			body := ConvertToJsonRpcRouterError([]byte(c.body), RouterReplyOutcomeUnknown, "Status unknown", map[string]string{"write_outcome": "unknown", "guid": "123"})
			var replies []routerReplyObject
			require.NoError(t, json.Unmarshal(body, &replies), string(body))
			require.Len(t, replies, len(c.ids))
			for i, reply := range replies {
				require.Equal(t, "2.0", reply.JSONRPC)
				require.JSONEq(t, c.ids[i], string(reply.ID))
				require.Equal(t, -32096, reply.Error.Code)
				require.Equal(t, "Status unknown", reply.Error.Message)
				require.Equal(t, map[string]string{"router_error": "OUTCOME_UNKNOWN", "write_outcome": "unknown", "guid": "123"}, reply.Error.Data)
			}
		})
	}
}

// Each request of a batch gets the error its kind calls for (JSON-RPC 2.0, section 6), told apart by
// its index in the batch: here a write the router's unknown reply, and a read a no-answer error that
// says nothing about a transaction. A notification gets none but keeps its index, a batch of
// notifications gets no reply at all, and a batch that does not parse gets one object with id null,
// built for index -1.
func TestConvertToJsonRpcRouterBatchReply_EachRequestByItsKind(t *testing.T) {
	write := RouterReplyElement{Code: RouterReplyOutcomeUnknown, Message: "Status unknown", Fields: map[string]string{"write_outcome": "unknown", "guid": "9"}}
	read := RouterReplyElement{Code: RouterReplyNoProviderAnswer, Message: "No provider answered this request.", Fields: map[string]string{"guid": "9"}}
	var asked []int
	replyFor := func(index int) RouterReplyElement {
		asked = append(asked, index)
		if index == 2 || index < 0 {
			return write
		}
		return read
	}

	body := ConvertToJsonRpcRouterBatchReply([]byte(`[{"jsonrpc":"2.0","id":7,"method":"eth_blockNumber"},{"jsonrpc":"2.0","method":"eth_chainId"},{"jsonrpc":"2.0","id":"w","method":"eth_sendRawTransaction"}]`), replyFor)
	var replies []routerReplyObject
	require.NoError(t, json.Unmarshal(body, &replies), string(body))
	require.Len(t, replies, 2, "the notification gets no reply")
	require.JSONEq(t, `7`, string(replies[0].ID))
	require.Equal(t, -32093, replies[0].Error.Code)
	require.Equal(t, "No provider answered this request.", replies[0].Error.Message)
	require.Equal(t, map[string]string{"router_error": "NO_PROVIDER_ANSWER", "guid": "9"}, replies[0].Error.Data)
	require.JSONEq(t, `"w"`, string(replies[1].ID))
	require.Equal(t, -32096, replies[1].Error.Code)
	require.Equal(t, map[string]string{"router_error": "OUTCOME_UNKNOWN", "write_outcome": "unknown", "guid": "9"}, replies[1].Error.Data)
	require.Equal(t, []int{0, 2}, asked, "each request with an id, by its index in the batch")

	require.Nil(t, ConvertToJsonRpcRouterBatchReply([]byte(`[{"jsonrpc":"2.0","method":"eth_sendRawTransaction"}]`), replyFor),
		"a batch of notifications gets no reply")

	var unparsed routerReplyObject
	require.NoError(t, json.Unmarshal(ConvertToJsonRpcRouterBatchReply([]byte(`[{"jsonrpc":`), replyFor), &unparsed))
	require.JSONEq(t, `null`, string(unparsed.ID), "a batch that does not parse gets one object")
	require.Equal(t, -32096, unparsed.Error.Code, "built for index -1")
}

// A batch the router answers as a whole gets one error object with id null, whatever the batch held,
// with the code, the sentence and the fields.
func TestConvertToJsonRpcRouterBatchError_OneObjectWithIDNull(t *testing.T) {
	body := ConvertToJsonRpcRouterBatchError(RouterReplyNoProviderAnswer, "No provider answered - this transaction was not sent.",
		map[string]string{"write_outcome": "not_sent", "tx_hash": "", "guid": "9"})
	var reply routerReplyObject
	require.NoError(t, json.Unmarshal(body, &reply), string(body))
	require.JSONEq(t, `null`, string(reply.ID))
	require.Equal(t, -32093, reply.Error.Code)
	require.Equal(t, "No provider answered - this transaction was not sent.", reply.Error.Message)
	require.Equal(t, map[string]string{"router_error": "NO_PROVIDER_ANSWER", "write_outcome": "not_sent", "guid": "9"}, reply.Error.Data, "an empty field is left out")
}

// The router's own reply answers a batch request by request up to --max-batch-request-size when it is
// set, and otherwise up to the batch limit of the interface's node software at its default config:
// go-ethereum's 1,000 on JSON-RPC, CometBFT's 10 on Tendermint RPC.
func TestRouterBatchReplyLimit(t *testing.T) {
	originalLimit := MaxBatchRequestSize
	t.Cleanup(func() { MaxBatchRequestSize = originalLimit })

	MaxBatchRequestSize = 0
	require.Equal(t, 1000, RouterBatchReplyLimit(spectypes.APIInterfaceJsonRPC))
	require.Equal(t, 10, RouterBatchReplyLimit(spectypes.APIInterfaceTendermintRPC))

	MaxBatchRequestSize = 3
	require.Equal(t, 3, RouterBatchReplyLimit(spectypes.APIInterfaceJsonRPC))
	require.Equal(t, 3, RouterBatchReplyLimit(spectypes.APIInterfaceTendermintRPC))
}

// A body is read the way the parser reads it: a UTF-8 byte order mark in front of a batch or of a
// single request is dropped, so each request is answered under its own id, and a null member of a
// batch, which the parser keeps and which has no id, gets no reply.
func TestConvertToJsonRpcRouterError_ReadsABatchAsTheParserDoes(t *testing.T) {
	reply := func(body string) []byte {
		return ConvertToJsonRpcRouterError([]byte(body), RouterReplyNoProviderAnswer, "No provider answered this request.", nil)
	}
	const bom = "\xef\xbb\xbf"
	var replies []struct {
		ID json.RawMessage `json:"id"`
	}
	require.NoError(t, json.Unmarshal(reply(bom+`[{"jsonrpc":"2.0","id":"w1","method":"eth_sendRawTransaction","params":["0x01"]},{"jsonrpc":"2.0","id":7,"method":"eth_blockNumber","params":[]}]`), &replies))
	require.Len(t, replies, 2)
	require.JSONEq(t, `"w1"`, string(replies[0].ID))
	require.JSONEq(t, `7`, string(replies[1].ID))

	var single struct {
		ID json.RawMessage `json:"id"`
	}
	require.NoError(t, json.Unmarshal(reply(bom+`{"jsonrpc":"2.0","id":9,"method":"eth_blockNumber","params":[]}`), &single))
	require.JSONEq(t, `9`, string(single.ID))

	replies = nil
	require.NoError(t, json.Unmarshal(reply(`[{"jsonrpc":"2.0","id":"w1","method":"eth_sendRawTransaction","params":["0x01"]},null]`), &replies))
	require.Len(t, replies, 1, "the null member has no id")
	require.JSONEq(t, `"w1"`, string(replies[0].ID))
}
