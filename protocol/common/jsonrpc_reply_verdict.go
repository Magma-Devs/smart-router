package common

import (
	"bytes"
	"fmt"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/tidwall/gjson"
)

// JSON-RPC and Tendermint RPC replies, read in the chapter's order of checks (rulebook Part IV,
// sections 3.1 to 3.6; MAG-5248). The rows decide what they read; this file holds what the chapter
// puts around them.

// JSONRPCReplyVerdict is the verdict of a JSON-RPC or Tendermint RPC node's error reply under HTTP
// status status, whose rows gave rowsVerdict (nil or RouterErrorUnknown when no row read it). In
// order:
//
//   - 401, 402, 403: the provider refuses the router (C6), whatever a row made of the body (item 1).
//     Another provider is asked; this one is not blamed, and the refusal is counted
//     (smartrouter_errors_total under NODE_UNAUTHORIZED or NODE_ACCESS_DENIED), which the refusal
//     alert reads;
//   - a 1xx or a 3xx: unknown, whatever a row made of the body (rulebook R-A; round 2). A redirect is
//     never followed, and it is the node's reply, never an answer: NODE_UNRECOGNIZED_ERROR, asked of
//     another provider and not counted against this one;
//   - a reply no row reads, under a non-2xx: the status decides (item 2), by the JSON-RPC table's
//     status rows (jsonRPCStatusMessageMappings);
//   - a reply no row reads, under a 2xx: unknown (items 2 and 3). It is asked of another provider and
//     not counted against this one: NODE_UNRECOGNIZED_ERROR, as GraphQL's and a REST read's unknown
//     replies are. UNKNOWN_ERROR could not carry that, since the availability gate counts it.
//
// Every other verdict is the rows'. A 429 never comes here as unknown: the prefix reads it as a rate
// limit first (ClassifyPrefix), and the JSON-RPC sender fails such an attempt on its status.
func JSONRPCReplyVerdict(rowsVerdict *RouterError, status int) *RouterError {
	switch {
	case RESTStatusRefusesRouter(status):
		return JSONRPCRefusalVerdict(status)
	case (status >= 100 && status < 200) || (status >= 300 && status < 400):
		return RouterErrorNodeUnrecognizedError
	case rowsVerdict != nil && rowsVerdict != RouterErrorUnknown:
		return rowsVerdict
	case status >= 200 && status < 300:
		return RouterErrorNodeUnrecognizedError
	}
	if byStatus := ClassifyErrorIn(nil, FamilyScope(ChainFamilyUnknown), TransportJsonRPC, 0, fmt.Sprintf("HTTP %d", status)); byStatus != RouterErrorUnknown {
		return byStatus
	}
	return RouterErrorNodeUnrecognizedError
}

// JSONRPCRefusalVerdict is the verdict of a JSON-RPC or Tendermint RPC reply under 401, 402 or 403:
// the provider refuses the router (C6). 401 keeps its own name, NODE_UNAUTHORIZED; 402 and 403 are
// NODE_ACCESS_DENIED, as on REST. Both are retried on another provider and never blamed.
func JSONRPCRefusalVerdict(status int) *RouterError {
	if status == 401 {
		return RouterErrorNodeUnauthorized
	}
	return RouterErrorNodeAccessDenied
}

// JSONRPCReplyOnTop is verdict as the router finally reads a JSON-RPC or Tendermint RPC error reply:
// where no spec row decided it, the chapter's order on top of the router's rows (JSONRPCReplyVerdict),
// as the JSON-RPC sender and the results manager apply it. A reply a spec row decided keeps that
// row's verdict, as an acting row does (ChainErrorPolicy.ActingVerdict). The prediction tools read
// their verdicts through it, so they predict what the router does.
func JSONRPCReplyOnTop(verdict Verdict, record ErrorRecord) Verdict {
	if verdict.Row != nil || (record.Interface != spectypes.APIInterfaceJsonRPC && record.Interface != spectypes.APIInterfaceTendermintRPC) {
		return verdict
	}
	verdict.RouterError = JSONRPCReplyVerdict(verdict.RouterError, record.Status)
	return verdict
}

// JSONRPCReplyMissing reports whether body, a 2xx reply to a JSON-RPC request, holds no JSON-RPC
// reply when one is owed (MAG-5248 item 6): the request is a single object with an id, and the reply
// is empty, {} or an object with neither result nor error. A notification (no id) is owed no reply,
// and a batch is checked element by element (JSONRPCBatchReplyMismatch). A body that is not JSON is
// not read here: the JSON-RPC sender files it as a transport failure first.
func JSONRPCReplyMissing(request, body []byte) bool {
	trimmedRequest := bytes.TrimLeft(request, " \t\r\n")
	if len(trimmedRequest) == 0 || trimmedRequest[0] != '{' || !gjson.GetBytes(trimmedRequest, "id").Exists() {
		return false
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return true
	}
	if trimmed[0] != '{' {
		return false
	}
	reply := gjson.ParseBytes(trimmed)
	return !reply.Get("result").Exists() && !reply.Get("error").Exists()
}

// JSONRPCBatchReplyMismatch reports whether body, a reply to the JSON-RPC batch request, answers
// another batch (MAG-5248 item 8, rulebook Part IV Appendix C row 41): a reply array that holds an
// element whose id the request does not carry (or carries fewer times), or whose element count is not
// the request's. The count is owed exactly when every request element carries an id; when some do
// not, a JSON-RPC 2.0 node answers none of those (notifications) and some chains' nodes answer each
// (rippled), so the reply may only not be longer than the request. A reply element with no id (a
// JSON-RPC 1.0 or rippled reply) or with id null is counted, its id not checked: JSON-RPC 2.0 answers
// an element the node could not read (a null member, an object with no method) under id null. Ids are
// compared as JSON values, so 1 and "1" differ. One error for the whole batch is not read here, the
// rows read it: a reply that is not an array, or an array holding just that error
// (JSONRPCBatchRefusedWhole, geth's answer to a batch over its limit).
func JSONRPCBatchReplyMismatch(request, body []byte) bool {
	trimmedRequest := bytes.TrimLeft(request, " \t\r\n")
	trimmed := bytes.TrimLeft(body, " \t\r\n")
	if len(trimmedRequest) == 0 || trimmedRequest[0] != '[' || len(trimmed) == 0 || trimmed[0] != '[' {
		return false
	}
	if _, _, whole := JSONRPCBatchRefusedWhole(request, body); whole {
		return false
	}
	owed := map[string]int{}
	requested, withID := 0, 0
	gjson.ParseBytes(trimmedRequest).ForEach(func(_, element gjson.Result) bool {
		requested++
		if id := element.Get("id"); id.Exists() {
			withID++
			owed[jsonRPCIDKey(id)]++
		}
		return true
	})
	answered := 0
	mismatch := false
	gjson.ParseBytes(trimmed).ForEach(func(_, element gjson.Result) bool {
		answered++
		id := element.Get("id")
		if !id.Exists() || id.Type == gjson.Null {
			return true
		}
		key := jsonRPCIDKey(id)
		if owed[key] == 0 {
			mismatch = true
			return false
		}
		owed[key]--
		return true
	})
	if mismatch {
		return true
	}
	if withID == requested {
		return answered != requested
	}
	return answered > requested
}

// JSONRPCBatchRefusedWhole reports whether body, a 2xx reply to the JSON-RPC batch request, is one
// error for the whole batch in an array, and gives that error's code and message: the batch holds two
// calls or more (elements with an id), and the reply is an array of exactly one element, which holds
// an error and no result, under id null, no id, or the first call's id. geth answers a batch over its
// limit so, a -32600 "batch too large" under the first call's id (go-ethereum rpc/handler.go,
// respondWithBatchTooLarge). It is read by its own code and message, as a single reply's error is
// and as one error object for the whole batch is (MAG-5248 round 2), not as a reply whose element
// count is wrong: geth's -32600 is the node refusing the request, cannot serve here, asked of another
// provider and blamed on none. A batch of one call, or of one call beside notifications, is owed one
// reply, which may be that call's own error: it is read as an element, as before.
func JSONRPCBatchRefusedWhole(request, body []byte) (code int, message string, whole bool) {
	trimmedRequest := bytes.TrimLeft(request, " \t\r\n")
	trimmed := bytes.TrimLeft(body, " \t\r\n")
	if len(trimmedRequest) == 0 || trimmedRequest[0] != '[' || len(trimmed) == 0 || trimmed[0] != '[' {
		return 0, "", false
	}
	calls := 0
	var firstCallID gjson.Result
	gjson.ParseBytes(trimmedRequest).ForEach(func(_, element gjson.Result) bool {
		if id := element.Get("id"); id.Exists() {
			if calls == 0 {
				firstCallID = id
			}
			calls++
		}
		return true
	})
	reply := gjson.ParseBytes(trimmed).Array()
	if calls < 2 || len(reply) != 1 {
		return 0, "", false
	}
	only := reply[0]
	replyError := only.Get("error")
	if !replyError.IsObject() || only.Get("result").Exists() {
		return 0, "", false
	}
	if id := only.Get("id"); id.Exists() && id.Type != gjson.Null && jsonRPCIDKey(id) != jsonRPCIDKey(firstCallID) {
		return 0, "", false
	}
	return int(replyError.Get("code").Int()), replyError.Get("message").String(), true
}

// jsonRPCIDKey is an id as a JSON value: its type and its text, so 1 and "1" differ and 1 and 1.0
// do not matter here (a node echoes the id it was sent).
func jsonRPCIDKey(id gjson.Result) string {
	return fmt.Sprintf("%d:%s", id.Type, id.String())
}
