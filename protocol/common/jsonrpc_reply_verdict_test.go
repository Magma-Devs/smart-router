package common

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// MAG-5248: a JSON-RPC or Tendermint RPC reply, read in the chapter's order on top of the rows.
func TestJSONRPCReplyVerdict(t *testing.T) {
	for _, tc := range []struct {
		name   string
		rows   *RouterError
		status int
		want   *RouterError
	}{
		// Item 1: 401, 402, 403 refuse the router whatever the rows made of the body.
		{"401 over a rows verdict", RouterErrorNodeServerError, 401, RouterErrorNodeUnauthorized},
		{"402 over a rows verdict", RouterErrorNodeRateLimited, 402, RouterErrorNodeAccessDenied},
		{"403 over a caller's mistake", RouterErrorUserInvalidParams, 403, RouterErrorNodeAccessDenied},
		{"403 with no row", RouterErrorUnknown, 403, RouterErrorNodeAccessDenied},
		// Items 2 and 3: unknown under a 2xx is retried and not blamed.
		{"unknown under a 200", RouterErrorUnknown, 200, RouterErrorNodeUnrecognizedError},
		{"no verdict under a 200", nil, 200, RouterErrorNodeUnrecognizedError},
		// Item 2: unknown under any other status: the status decides.
		{"unknown under a 400", RouterErrorUnknown, 400, RouterErrorNodeUnrecognizedError},
		{"unknown under a 413", RouterErrorUnknown, 413, RouterErrorNodeRefusedRequest},
		{"unknown under a 408", RouterErrorUnknown, 408, RouterErrorNodeServiceUnavailable},
		{"unknown under a 500", RouterErrorUnknown, 500, RouterErrorNodeInternalError},
		{"unknown under a 503", RouterErrorUnknown, 503, RouterErrorNodeServiceUnavailable},
		{"unknown under a 505", RouterErrorUnknown, 505, RouterErrorNodeUnlistedServerError},
		{"unknown under a 522", RouterErrorUnknown, 522, RouterErrorNodeUnlistedServerError},
		// A 1xx or a 3xx is unknown whatever the rows made of its body (rulebook R-A; round 2).
		{"a row's verdict under a 307", RouterErrorNodeMethodNotFound, 307, RouterErrorNodeUnrecognizedError},
		{"unknown under a 301", RouterErrorUnknown, 301, RouterErrorNodeUnrecognizedError},
		{"no verdict under a 308", nil, 308, RouterErrorNodeUnrecognizedError},
		// A row's verdict stands.
		{"a row's verdict under a 200", RouterErrorChainExecutionReverted, 200, RouterErrorChainExecutionReverted},
		{"a row's verdict under a 500", RouterErrorNodeMethodNotFound, 500, RouterErrorNodeMethodNotFound},
	} {
		got := JSONRPCReplyVerdict(tc.rows, tc.status)
		require.Same(t, tc.want, got, tc.name)
	}
	for _, status := range []int{401, 402, 403} {
		verdict := JSONRPCReplyVerdict(RouterErrorUnknown, status)
		require.True(t, verdict.Retryable, "%d: another provider is asked", status)
		require.False(t, verdict.EndpointAtFault(), "%d: the refusing provider is not blamed", status)
		require.True(t, verdict.SubCategory.IsNodeCapability(), "%d: not scored", status)
	}
	unknown := JSONRPCReplyVerdict(RouterErrorUnknown, 200)
	require.True(t, unknown.Retryable, "an unknown reply is asked of another provider")
	require.False(t, unknown.EndpointAtFault(), "and not blamed")
	require.True(t, unknown.SubCategory.IsNodeCapability(), "and not scored by the availability gate")
}

// Item 6: a JSON-RPC 4xx or 5xx no code or text row reads, by its status class.
func TestJSONRPCStatusRows(t *testing.T) {
	for status := 400; status <= 599; status++ {
		got := ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, status, fmt.Sprintf("HTTP %d: <html>gateway page</html>", status))
		require.NotSame(t, RouterErrorUnknown, got, "%d is decided by its status", status)
		switch {
		case status == 429:
			require.True(t, got.IsRateLimited(), "429")
		case status == 408 || status >= 500 && status != 501:
			require.True(t, got.EndpointAtFault(), "%d: a provider fault (C5)", status)
			require.True(t, got.Retryable, "%d", status)
		default:
			require.False(t, got.EndpointAtFault(), "%d: cannot serve here or refuses us, never blamed", status)
			require.True(t, got.Retryable, "%d: another provider is asked", status)
		}
	}
	// A status inside the node's own text is not one the router wrote.
	require.Same(t, RouterErrorUnknown, ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, 200, "upstream said HTTP 503"))
	require.Same(t, RouterErrorUnknown, ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, 200, "500uatom is not enough"))
	// REST keeps its own rows.
	require.Same(t, RouterErrorUserRequestTooLarge, ClassifyError(nil, ChainFamilyEVM, TransportREST, 413, ""))
}

func TestHTTPStatusInRange(t *testing.T) {
	matcher := HTTPStatusInRange(400, 499)
	for _, message := range []string{"HTTP 400", "HTTP 418: teapot", "http 499 something", "HTTP status 404", "404 Not Found: body"} {
		require.True(t, matcher.Matches(0, message), message)
	}
	for _, message := range []string{"HTTP 500", "HTTP 4000", "HTTP 40", "HTTP 4x0", "node says HTTP 404", "404abc", "HTTP +40"} {
		require.False(t, matcher.Matches(0, message), message)
	}
}

// Item 6: a 2xx that holds no JSON-RPC reply to a request owed one.
func TestJSONRPCReplyMissing(t *testing.T) {
	const request = `{"jsonrpc":"2.0","id":7,"method":"eth_blockNumber","params":[]}`
	for _, body := range []string{"", "  \n", "{}", `{"jsonrpc":"2.0","id":7}`} {
		require.True(t, JSONRPCReplyMissing([]byte(request), []byte(body)), "%q", body)
	}
	for _, body := range []string{`{"jsonrpc":"2.0","id":7,"result":null}`, `{"jsonrpc":"2.0","id":7,"error":{"code":-32601,"message":"x"}}`, `{"result":"0x1","error":null,"id":7}`, `[]`, `"text"`} {
		require.False(t, JSONRPCReplyMissing([]byte(request), []byte(body)), "%q", body)
	}
	require.False(t, JSONRPCReplyMissing([]byte(`{"jsonrpc":"2.0","method":"eth_subscribe"}`), nil), "a notification is owed no reply")
	require.False(t, JSONRPCReplyMissing([]byte(`[{"jsonrpc":"2.0","id":1,"method":"a"}]`), nil), "a batch is checked element by element")
}

// Item 8: a batch reply whose element count or ids do not match the batch sent.
// A batch a node may answer under ids the router does not read from it is not paired
// (batchIDsReadOtherwise): Go's encoding/json, which go-ethereum and Erigon use, takes the last of two
// "id" members and matches "ID" or "Id" as "id", and go-ethereum answers nothing to an element with an
// id and no method, which it reads as a response. Each reply below is the node's to such a batch, and
// is no reply to another batch. The same reply to the batch without that element's ambiguity is not
// the batch's shape.
func TestJSONRPCBatchReplyMismatch_ABatchANodeMayReadOtherwiseIsNotPaired(t *testing.T) {
	const second = `{"jsonrpc":"2.0","id":3,"method":"eth_chainId","params":[]}`
	for _, tc := range []struct {
		name, element, plain, reply string
	}{
		{
			"two id members", `{"jsonrpc":"2.0","id":1,"id":2,"method":"eth_blockNumber","params":[]}`, `{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`,
			`[{"jsonrpc":"2.0","id":2,"result":"0x1"},{"jsonrpc":"2.0","id":3,"result":"0x1"}]`,
		},
		{
			"an ID member beside id", `{"jsonrpc":"2.0","id":1,"ID":2,"method":"eth_blockNumber","params":[]}`, `{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`,
			`[{"jsonrpc":"2.0","id":2,"result":"0x1"},{"jsonrpc":"2.0","id":3,"result":"0x1"}]`,
		},
		{
			"an Id member alone", `{"jsonrpc":"2.0","Id":2,"method":"eth_blockNumber","params":[]}`, `{"jsonrpc":"2.0","method":"eth_blockNumber","params":[]}`,
			`[{"jsonrpc":"2.0","id":2,"result":"0x1"},{"jsonrpc":"2.0","id":3,"result":"0x1"}]`,
		},
		{
			"an element with an id and no method", `{"jsonrpc":"2.0","id":1,"result":"0x1"}`, `{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`,
			`[{"jsonrpc":"2.0","id":3,"result":"0x1"}]`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.False(t, JSONRPCBatchReplyMismatch([]byte("["+tc.element+","+second+"]"), []byte(tc.reply)), "the reply is not paired")
			require.True(t, JSONRPCBatchReplyMismatch([]byte("["+tc.plain+","+second+"]"), []byte(tc.reply)), "setup: to the plain batch the reply is not the batch's shape")
		})
	}
}

func TestJSONRPCBatchReplyMismatch(t *testing.T) {
	const request = `[{"jsonrpc":"2.0","id":1,"method":"a"},{"jsonrpc":"2.0","id":"b","method":"b"}]`
	for _, tc := range []struct {
		body     string
		mismatch bool
	}{
		{`[{"id":1,"result":1},{"id":"b","result":2}]`, false},
		{`[{"id":"b","result":2},{"id":1,"result":1}]`, false},
		{`[{"id":1,"result":1}]`, true},
		{`[{"id":1,"result":1},{"id":"b","result":2},{"id":3,"result":3}]`, true},
		{`[{"id":1,"result":1},{"id":"c","result":2}]`, true},
		{`[{"id":1,"result":1},{"id":1,"result":1}]`, true},
		{`[{"id":"1","result":1},{"id":"b","result":2}]`, true},
		// A null reply id is counted and not checked, as a missing one is: a node answers an element
		// it could not read under id null (round 2).
		{`[{"id":1,"result":1},{"id":null,"error":{"code":-32600,"message":"x"}}]`, false},
		{`[{"id":null,"error":{"code":-32600,"message":"x"}},{"id":null,"error":{"code":-32600,"message":"y"}}]`, false},
		{`[{"id":null,"error":{"code":-32600,"message":"x"}},{"id":null,"error":{"code":-32600,"message":"y"}},{"id":null,"result":3}]`, true},
		// An array of one error answering a batch of two calls: geth's answer to a batch over its
		// limit, one -32600 under the first call's id (rpc/handler.go respondWithBatchTooLarge), or
		// under null. Rulebook Part I R-O: "a batch reply with fewer or more elements than the request
		// ... is not the protocol's shape: C5 at once"; only a single error object, not an array, is
		// one reply read by its code.
		{`[{"jsonrpc":"2.0","id":1,"error":{"code":-32600,"message":"batch too large"}}]`, true},
		{`[{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"batch too large"}}]`, true},
		{`[{"jsonrpc":"2.0","id":"b","error":{"code":-32600,"message":"batch too large"}}]`, true},
		{`[{"jsonrpc":"2.0","id":3,"error":{"code":-32600,"message":"batch too large"}}]`, true},
		{`[]`, true},
		{`[{"result":1},{"result":2}]`, false},
		{`{"id":null,"error":{"code":-32600,"message":"batch not supported"}}`, false},
	} {
		require.Equal(t, tc.mismatch, JSONRPCBatchReplyMismatch([]byte(request), []byte(tc.body)), tc.body)
	}
	// A request element with no id: a JSON-RPC 2.0 node answers none of those, rippled answers each,
	// so the reply may not be longer than the request, and its ids must still be the request's.
	const withNotification = `[{"jsonrpc":"2.0","id":1,"method":"a"},{"method":"submit","params":[{}]}]`
	require.False(t, JSONRPCBatchReplyMismatch([]byte(withNotification), []byte(`[{"id":1,"result":1}]`)))
	require.False(t, JSONRPCBatchReplyMismatch([]byte(withNotification), []byte(`[{"result":{}},{"result":{}}]`)))
	require.True(t, JSONRPCBatchReplyMismatch([]byte(withNotification), []byte(`[{"result":{}},{"result":{}},{"result":{}}]`)))
	require.True(t, JSONRPCBatchReplyMismatch([]byte(withNotification), []byte(`[{"id":2,"result":1}]`)))
	require.False(t, JSONRPCBatchReplyMismatch([]byte(`{"jsonrpc":"2.0","id":1,"method":"a"}`), []byte(`[{"id":2}]`)), "a single request is no batch")
	// A batch with a null member (round 2): the node answers the member it cannot read under id null.
	const withNullMember = `[{"jsonrpc":"2.0","id":1,"method":"a"},null]`
	require.False(t, JSONRPCBatchReplyMismatch([]byte(withNullMember), []byte(`[{"id":1,"result":1},{"id":null,"error":{"code":-32600,"message":"invalid request"}}]`)))
	// One call beside a notification is owed one reply, which may be an error: that error is the
	// call's own, read as an element.
	require.False(t, JSONRPCBatchReplyMismatch([]byte(withNotification), []byte(`[{"id":1,"error":{"code":-32602,"message":"invalid params"}}]`)))
}

// 956-13: the node refusing a whole batch with one error element, as geth refuses a batch over its
// limit (rpc/handler.go respondWithBatchTooLarge), which the sender reads, for a write batch, as the
// node's error reply.
func TestJSONRPCBatchRefusedWhole(t *testing.T) {
	const batch = `[{"jsonrpc":"2.0","id":"w1","method":"a"},{"jsonrpc":"2.0","id":2,"method":"b"}]`
	for _, tc := range []struct {
		name, request, body string
		refused             bool
	}{
		{"geth's reply, under the first call's id", batch, `[{"jsonrpc":"2.0","id":"w1","error":{"code":-32600,"message":"batch too large"}}]`, true},
		{"under another call's id", batch, `[{"jsonrpc":"2.0","id":2,"error":{"code":-32600,"message":"batch too large"}}]`, true},
		{"under id null", batch, `[{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"batch too large"}}]`, true},
		{"with no id", batch, `[{"jsonrpc":"2.0","error":{"code":-32600,"message":"batch too large"}}]`, true},
		{"beside a null result", batch, `[{"jsonrpc":"2.0","id":"w1","result":null,"error":{"code":-32600,"message":"batch too large"}}]`, true},
		{"after leading whitespace", " \n" + batch, "\r\n" + `[{"id":"w1","error":{"code":-32600,"message":"batch too large"}}]`, true},
		// Not this shape.
		{"under an id the batch did not send", batch, `[{"jsonrpc":"2.0","id":"w9","error":{"code":-32600,"message":"batch too large"}}]`, false},
		{"under the first call's id as another JSON type", batch, `[{"jsonrpc":"2.0","id":"2","error":{"code":-32600,"message":"batch too large"}}]`, false},
		{"two error elements", batch, `[{"id":"w1","error":{"code":-32600,"message":"x"}},{"id":2,"error":{"code":-32600,"message":"y"}}]`, false},
		{"one result element", batch, `[{"jsonrpc":"2.0","id":"w1","result":"0x1"}]`, false},
		{"one element with a result and an error", batch, `[{"jsonrpc":"2.0","id":"w1","result":"0x1","error":{"code":-32600,"message":"x"}}]`, false},
		{"one element whose error is a string", batch, `[{"jsonrpc":"2.0","id":"w1","error":"batch too large"}]`, false},
		{"one element whose error has no code", batch, `[{"jsonrpc":"2.0","id":"w1","error":{"message":"batch too large"}}]`, false},
		{"one element whose error code is a string", batch, `[{"jsonrpc":"2.0","id":"w1","error":{"code":"-32600","message":"batch too large"}}]`, false},
		{"one element whose error code is not an integer", batch, `[{"jsonrpc":"2.0","id":"w1","error":{"code":-32600.5,"message":"batch too large"}}]`, false},
		{"one element that is not an object", batch, `["batch too large"]`, false},
		{"an empty array", batch, `[]`, false},
		{"a single error object, not an array", batch, `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"batch too large"}}`, false},
		{"a batch of one call", `[{"jsonrpc":"2.0","id":"w1","method":"a"}]`, `[{"jsonrpc":"2.0","id":"w1","error":{"code":-32600,"message":"x"}}]`, false},
		{"one call beside a notification", `[{"jsonrpc":"2.0","id":"w1","method":"a"},{"jsonrpc":"2.0","method":"b"}]`, `[{"jsonrpc":"2.0","id":"w1","error":{"code":-32602,"message":"x"}}]`, false},
		{"a request that is not a batch", `{"jsonrpc":"2.0","id":"w1","method":"a"}`, `[{"jsonrpc":"2.0","id":"w1","error":{"code":-32600,"message":"x"}}]`, false},
	} {
		require.Equal(t, tc.refused, JSONRPCBatchRefusedWhole([]byte(tc.request), []byte(tc.body)), tc.name)
	}
}

// Item 5: the chain's own rows, read apart from the generic table.
func TestChainRowVerdictIn(t *testing.T) {
	require.Same(t, RouterErrorChainBitcoinAlreadyInChain, ChainRowVerdictIn(FamilyScope(ChainFamilyBitcoin), -27, "Transaction already in block chain"))
	require.Nil(t, ChainRowVerdictIn(FamilyScope(ChainFamilyEVM), -32602, "invalid params"), "a generic row is no chain row")
	require.Nil(t, ChainRowVerdictIn(FamilyScope(ChainFamilyUnknown), -27, "Transaction already in block chain"))
}
