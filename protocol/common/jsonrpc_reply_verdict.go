package common

import (
	"bytes"
	"encoding/json/jsontext"
	"fmt"
	"strconv"
	"strings"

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
	return !holdsResultOrError(trimmed)
}

// holdsResultOrError reports whether object, a JSON object, has a top-level "result" or "error"
// member, whatever its value. It stops at the first of the two names and does not read the value
// after it, so a reply of megabytes costs what its first members cost. An object it cannot read as
// far as that is asked of gjson, which reads a broken one leniently.
func holdsResultOrError(object []byte) bool {
	decoder := jsontext.NewDecoder(bytes.NewReader(object), jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true))
	if _, err := decoder.ReadToken(); err != nil {
		return gjsonHoldsResultOrError(object)
	}
	for decoder.PeekKind() == '"' {
		name, err := decoder.ReadToken()
		if err != nil {
			return gjsonHoldsResultOrError(object)
		}
		if member := name.String(); member == "result" || member == "error" {
			return true
		}
		if err := decoder.SkipValue(); err != nil {
			return gjsonHoldsResultOrError(object)
		}
	}
	if _, err := decoder.ReadToken(); err != nil {
		return gjsonHoldsResultOrError(object)
	}
	return false
}

func gjsonHoldsResultOrError(object []byte) bool {
	reply := gjson.ParseBytes(object)
	return reply.Get("result").Exists() || reply.Get("error").Exists()
}

// JSONRPCBatchReplyMismatch reports whether body, a node's reply to the JSON-RPC batch sentRequest,
// answers another batch (MAG-5248 item 8, rulebook Part IV Appendix C row 41): a reply array that
// holds an element whose id the request does not carry (or carries fewer times), or whose element
// count is not the request's.
//
// sentRequest must be the bytes that went upstream, and body the reply exactly as the node sent it.
// Once the router sends its own ids in place of the client's (MAG-5279 item 2), the client's bytes
// carry other ids than the node answers, and comparing them finds every batch reply mismatched: each
// would be filed NODE_MALFORMED_REPLY and blame its provider. Comparing the client's bytes with the
// reply after the client's ids are put back is no substitute: a node that answered under a client's
// id the router never sent would pass. The count is owed exactly when every request element carries an id; when some do
// not, a JSON-RPC 2.0 node answers none of those (notifications) and some chains' nodes answer each
// (rippled), so the reply may only not be longer than the request. A reply element with no id (a
// JSON-RPC 1.0 or rippled reply) or with id null is counted, its id not checked: JSON-RPC 2.0 answers
// an element the node could not read (a null member, an object with no method) under id null. Ids are
// compared as JSON values, so 1 and "1" differ. A batch a node may answer under ids the router does
// not read from it (batchIDsReadOtherwise) is not paired: its reply is read as main reads it, since a
// reply under an id the node read otherwise is no reply to another batch. One error object for the
// whole batch, a reply that is not an array, is not read here: the rows read it by its code (rulebook Part I R-O: "a batch
// answered with a single well-formed JSON-RPC error object is one reply classified by its code under
// §1 step 2 (for a batch the router parsed, -32600 is C3); it is not the short-array case"). An array
// of one error answering a batch of two calls or more is that short-array case, whatever it says:
// geth answers a batch over its limit so, a -32600 "batch too large" under the first call's id
// (go-ethereum rpc/handler.go, respondWithBatchTooLarge), and R-O reads "a batch reply with fewer or
// more elements than the request" as not the protocol's shape, C5 at once (Part I §1's bare table and
// the protocol-shape glossary, Q142). The JSON-RPC sender reads that one shape otherwise for a write
// batch: an array of one error element answering the whole batch is the node refusing it
// (JSONRPCBatchRefusedWhole), read as the node's error reply, as main reads it (MAG-5248, 956-13).
func JSONRPCBatchReplyMismatch(sentRequest, body []byte) bool {
	trimmedRequest := bytes.TrimLeft(sentRequest, " \t\r\n")
	trimmed := bytes.TrimLeft(body, " \t\r\n")
	if len(trimmedRequest) == 0 || trimmedRequest[0] != '[' || len(trimmed) == 0 || trimmed[0] != '[' {
		return false
	}
	request := gjson.ParseBytes(trimmedRequest)
	if batchIDsReadOtherwise(request) {
		return false
	}
	owed := map[string]int{}
	requested, withID := 0, 0
	request.ForEach(func(_, element gjson.Result) bool {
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

// batchIDsReadOtherwise reports whether request, a JSON-RPC batch, holds an element whose reply a node
// may send under another id than the one read here, or not send at all, so that its reply cannot be
// paired with the batch: an element with more than one member named "id" in any case, or one so named
// in another case ("ID", "Id"), which Go's encoding/json (go-ethereum, Erigon) matches without regard
// to case, keeping the last; or an element that carries an id and names no method, which go-ethereum
// reads as a response to a call of its own and answers with nothing (rpc/handler.go,
// handleResponses). JSONRPCBatchReplyMismatch does not pair the reply to such a batch: it is read as
// main reads it.
func batchIDsReadOtherwise(request gjson.Result) bool {
	readOtherwise := false
	request.ForEach(func(_, element gjson.Result) bool {
		if !element.IsObject() {
			return true
		}
		idLike, exact := 0, 0
		element.ForEach(func(key, _ gjson.Result) bool {
			if strings.EqualFold(key.Str, "id") {
				idLike++
				if key.Str == "id" {
					exact++
				}
			}
			return true
		})
		method := element.Get("method")
		readOtherwise = idLike > 1 || idLike != exact || (idLike > 0 && (method.Type != gjson.String || method.Str == ""))
		return !readOtherwise
	})
	return readOtherwise
}

// JSONRPCBatchRefusedWhole reports whether body, a node's reply to the JSON-RPC batch sentRequest, is
// the node refusing the whole batch: an array of exactly one element, a well-formed error (an error
// object with an integer code, as the reply reader reads one) with no result (a null result reads as
// none), under id null, no id, or an id the batch sent, answering a batch of
// two calls or more (elements with an id). go-ethereum answers a batch over its limit so, before it
// runs any call in it: one -32600 "batch too large" under the first call's id (rpc/handler.go,
// respondWithBatchTooLarge). A batch of one call, alone or beside notifications, is owed one reply,
// which may be that call's own error.
//
// JSONRPCBatchReplyMismatch finds such a reply short. The JSON-RPC sender reads it, for a write batch
// only, as the node's error reply, as main does: it is read as any failed write batch's reply is, and
// the client gets the node's reply (MAG-5248, 956-13). A read batch's such reply stays a mismatch,
// whose fault is held as a read's error document is. An error element under an id the batch did not
// send is a reply to another batch, and an array of one result is no error document: neither is this
// shape.
func JSONRPCBatchRefusedWhole(sentRequest, body []byte) bool {
	trimmedRequest := bytes.TrimLeft(sentRequest, " \t\r\n")
	trimmed := bytes.TrimLeft(body, " \t\r\n")
	if len(trimmedRequest) == 0 || trimmedRequest[0] != '[' || len(trimmed) == 0 || trimmed[0] != '[' {
		return false
	}
	request := gjson.ParseBytes(trimmedRequest)
	calls := 0
	request.ForEach(func(_, call gjson.Result) bool {
		if call.Get("id").Exists() {
			calls++
		}
		return true
	})
	elements := gjson.ParseBytes(trimmed).Array()
	if len(elements) != 1 || calls < 2 {
		return false
	}
	element := elements[0]
	if !element.IsObject() || !element.Get("error").IsObject() {
		return false
	}
	if code := element.Get("error.code"); code.Type != gjson.Number {
		return false
	} else if _, err := strconv.ParseInt(code.Raw, 10, 64); err != nil {
		return false
	}
	if result := element.Get("result"); result.Exists() && result.Type != gjson.Null {
		return false
	}
	id := element.Get("id")
	if !id.Exists() || id.Type == gjson.Null {
		return true
	}
	key := jsonRPCIDKey(id)
	sent := false
	request.ForEach(func(_, call gjson.Result) bool {
		if callID := call.Get("id"); callID.Exists() && jsonRPCIDKey(callID) == key {
			sent = true
			return false
		}
		return true
	})
	return sent
}

// jsonRPCIDKey is an id as a JSON value: its type and its text, so 1 and "1" differ and 1 and 1.0
// do not matter here (a node echoes the id it was sent).
func jsonRPCIDKey(id gjson.Result) string {
	return fmt.Sprintf("%d:%s", id.Type, id.String())
}
