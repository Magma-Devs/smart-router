package chainlib

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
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
	require.Len(t, RouterReplyCodes, 8, "MAG-5247 Step 1 names seven router errors; Part I R-O adds NODE_REPLY_UNFRAMED (Q227)")
	require.Equal(t, -32096, RouterReplyOutcomeUnknown.Code)
	require.Equal(t, -32097, RouterReplyNodeReplyUnframed.Code, "the next free code: a published code never changes meaning")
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

// Each request of a batch that holds a write gets the error its kind calls for (JSON-RPC 2.0, section
// 6), under the id the parser recorded for it, in the batch's order: each write the write's object,
// and each read the read's, each with router_error in data beside the fields it was given. A
// notification gets none, and a batch of notifications gets no reply at all.
func TestConvertToJsonRpcRouterBatchReply_EachRequestByItsKind(t *testing.T) {
	write := RouterReplyElement{Code: RouterReplyOutcomeUnknown, Message: "Status unknown", Fields: map[string]string{"write_outcome": "unknown", "tx_hash": "", "guid": "9"}}
	read := RouterReplyElement{Code: RouterReplyNoProviderAnswer, Message: "No provider answered this request."}
	elements := []BatchElement{
		{ID: json.RawMessage(`7`)},
		{},
		{Write: true, ID: json.RawMessage(`"w1"`)},
		{AddOn: "debug", ID: json.RawMessage(`"r"`)},
		{Write: true},
		{Write: true, ID: json.RawMessage(`"w2"`)},
		{ID: json.RawMessage(`null`)},
	}
	const fullWrite = `{"code":-32096,"message":"Status unknown","data":{"router_error":"OUTCOME_UNKNOWN","write_outcome":"unknown","guid":"9"}}`
	requireReplies := func(t *testing.T, body []byte, compactRead string) {
		t.Helper()
		var replies []json.RawMessage
		require.NoError(t, json.Unmarshal(body, &replies), string(body))
		want := []struct{ id, errorObject string }{
			{`7`, compactRead},
			{`"w1"`, fullWrite},
			{`"r"`, compactRead},
			{`"w2"`, fullWrite},
			{`null`, compactRead},
		}
		require.Len(t, replies, len(want), "each request with an id, and no notification: %s", body)
		for i, w := range want {
			require.JSONEq(t, `{"jsonrpc":"2.0","id":`+w.id+`,"error":`+w.errorObject+`}`, string(replies[i]), "request %d", i)
		}
	}

	t.Run("a read given no fields carries router_error alone", func(t *testing.T) {
		requireReplies(t, ConvertToJsonRpcRouterBatchReply(elements, write, read),
			`{"code":-32093,"message":"No provider answered this request.","data":{"router_error":"NO_PROVIDER_ANSWER"}}`)
	})
	t.Run("a read given the guid carries it beside router_error", func(t *testing.T) {
		withGUID := read
		withGUID.Fields = map[string]string{"guid": "9"}
		requireReplies(t, ConvertToJsonRpcRouterBatchReply(elements, write, withGUID),
			`{"code":-32093,"message":"No provider answered this request.","data":{"router_error":"NO_PROVIDER_ANSWER","guid":"9"}}`)
	})
	require.Nil(t, ConvertToJsonRpcRouterBatchReply([]BatchElement{{Write: true}, {}}, write, read), "a batch of notifications gets no reply")
}

// A body is read the way the parser reads it: a UTF-8 byte order mark in front of a batch or of a
// single request is dropped, so each request is answered under its own id. A null member of a batch
// has no id and gets no reply, nor does an object member with no id: the parser relays such a batch
// beside a request that names a method (rulebook Part I R-A), and the router's own reply to it
// answers that request alone.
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

	for _, member := range []string{"null", "{}"} {
		replies = nil
		require.NoError(t, json.Unmarshal(reply(`[{"jsonrpc":"2.0","id":"w1","method":"eth_sendRawTransaction","params":["0x01"]},`+member+`]`), &replies))
		require.Len(t, replies, 1, "a %s member has no id", member)
		require.JSONEq(t, `"w1"`, string(replies[0].ID))
	}
}
