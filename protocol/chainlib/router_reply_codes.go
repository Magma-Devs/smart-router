package chainlib

import (
	"bytes"
	"encoding/json"

	"github.com/gofiber/fiber/v2"
)

// RouterReplyCode is one of the router's own errors on JSON-RPC and Tendermint RPC: its name, which
// the reply carries in error.data.router_error, and its JSON-RPC code.
//
// The codes are the router's own (MAG-5247 Step 1, published with MAG-5232): one fixed code per
// router error, inside -32090 to -32099. Never -32000, which clients read as a node's error, and
// never Tendermint's 555. They are published: a client may key on them, so a code never changes
// meaning and a new router error takes the next free code.
//
// Four are sent today, on a JSON-RPC or Tendermint RPC write that no provider served:
// OUTCOME_UNKNOWN, NO_PROVIDER_ANSWER, NO_PROVIDERS and PROVIDER_UNAVAILABLE. The reads of a batch that
// holds such a write get the last three too, one per read (ConvertToJsonRpcRouterBatchReply). REQUEST_REFUSED,
// ROUTER_FAULT and CLIENT_RATE_LIMITED are reserved for the router's other replies (MAG-5247): they
// keep their code, and no reply carries them yet.
type RouterReplyCode struct {
	Name string
	Code int
}

var (
	// RouterReplyRequestRefused: the router refused the request itself. Reserved: today each such
	// refusal is the listener's own, with a code of its own: an unknown named provider is an HTTP 400
	// with -32000 ("Selected provider is not configured"), a batch over the size limit a 429 with code
	// 429, a batch the chain cannot take a 400 with -32600, a disabled method a 500 with -32000, and a
	// method the spec does not declare -32601. The -32000 ones answer a batch once for each of its
	// requests that has an id (perRequestReply); the two refusals of a batch answer it with one object.
	RouterReplyRequestRefused = RouterReplyCode{Name: "REQUEST_REFUSED", Code: -32090}
	// RouterReplyProviderUnavailable: the provider the request named cannot be asked.
	RouterReplyProviderUnavailable = RouterReplyCode{Name: "PROVIDER_UNAVAILABLE", Code: -32091}
	// RouterReplyNoProviders: no provider can serve the request.
	RouterReplyNoProviders = RouterReplyCode{Name: "NO_PROVIDERS", Code: -32092}
	// RouterReplyNoProviderAnswer: the request was sent and no provider answered it.
	RouterReplyNoProviderAnswer = RouterReplyCode{Name: "NO_PROVIDER_ANSWER", Code: -32093}
	// RouterReplyRouterFault: the router itself failed. Reserved; only ConvertToJsonRpcRouterError's
	// own fallback, for a reply it could not encode, uses the code.
	RouterReplyRouterFault = RouterReplyCode{Name: "ROUTER_FAULT", Code: -32094}
	// RouterReplyClientRateLimited: the caller is over the router's own rate limit. Reserved.
	RouterReplyClientRateLimited = RouterReplyCode{Name: "CLIENT_RATE_LIMITED", Code: -32095}
	// RouterReplyOutcomeUnknown: a write may have run and no provider said it did.
	RouterReplyOutcomeUnknown = RouterReplyCode{Name: "OUTCOME_UNKNOWN", Code: -32096}
)

// RouterReplyCodes lists every RouterReplyCode, in code order.
var RouterReplyCodes = []RouterReplyCode{
	RouterReplyRequestRefused,
	RouterReplyProviderUnavailable,
	RouterReplyNoProviders,
	RouterReplyNoProviderAnswer,
	RouterReplyRouterFault,
	RouterReplyClientRateLimited,
	RouterReplyOutcomeUnknown,
}

// RouterReplyElement is the router's own error for one request: code, the sentence, and the fields
// error.data carries beside router_error (code's name). An empty field is left out.
type RouterReplyElement struct {
	Code    RouterReplyCode
	Message string
	Fields  map[string]string
}

// errorObject is the JSON-RPC 2.0 error object of e.
func (e RouterReplyElement) errorObject() fiber.Map {
	data := make(map[string]string, len(e.Fields)+1)
	for name, value := range e.Fields {
		if value != "" {
			data[name] = value
		}
	}
	data["router_error"] = e.Code.Name
	return fiber.Map{"code": e.Code.Code, "message": e.Message, "data": data}
}

// routerReplyMarshalFailed is every router reply's fallback, for a reply it could not encode.
const routerReplyMarshalFailed = `{"jsonrpc":"2.0","id":null,"error":{"code":-32094,"message":"Failed to marshal error response"}}`

// ConvertToJsonRpcRouterError is the router's own reply on JSON-RPC and Tendermint RPC: a JSON-RPC
// 2.0 error object with code's code, message, and data carrying router_error (code's name) and
// fields. The id is the caller's: requestBody's id, null for a body with none, and -1 for a
// Tendermint GET, which has no body and no id (Part I R-C). A batch gets the same error once for each
// of its requests (jsonRPCReplyTo); ConvertToJsonRpcRouterBatchReply answers each one by its kind.
func ConvertToJsonRpcRouterError(requestBody []byte, code RouterReplyCode, message string, fields map[string]string) []byte {
	element := RouterReplyElement{Code: code, Message: message, Fields: fields}
	return jsonRPCReplyTo(requestBody, func([]byte) any { return element.errorObject() }, routerReplyMarshalFailed)
}

// ConvertToJsonRpcRouterBatchReply is the router's own reply to a JSON-RPC or Tendermint RPC batch:
// the error replyFor gives each request of the batch that has an id, under that id, in the batch's
// order (jsonRPCReplyTo). A batch of notifications gets no reply: nil.
func ConvertToJsonRpcRouterBatchReply(requestBody []byte, replyFor func(request []byte) RouterReplyElement) []byte {
	return jsonRPCReplyTo(requestBody, func(request []byte) any { return replyFor(request).errorObject() }, routerReplyMarshalFailed)
}

// jsonRPCReplyTo is the JSON-RPC 2.0 reply to requestBody that carries the error object errorFor
// gives: one object under the request's id (routerReplyID), or, for a batch, a batch reply (section
// 6): an array with one object for each request in the batch that has an id, under that id, in the
// batch's order. A notification, a request with no id, gets none (section 4.1), and a batch of
// notifications gets no reply at all: nil. A body that is no batch of requests (batchMembers) but
// opens an array gets one object with id null.
func jsonRPCReplyTo(requestBody []byte, errorFor func(request []byte) any, fallback string) []byte {
	trimmed := bytes.TrimSpace(requestBody)
	members, isBatch := batchMembers(trimmed)
	if !isBatch {
		if len(trimmed) > 0 && trimmed[0] == '[' {
			return marshalOr(fiber.Map{"jsonrpc": "2.0", "id": json.RawMessage("null"), "error": errorFor(nil)}, fallback)
		}
		return marshalOr(fiber.Map{"jsonrpc": "2.0", "id": routerReplyID(requestBody), "error": errorFor(trimmed)}, fallback)
	}
	replies := make([]fiber.Map, 0, len(members))
	for _, member := range members {
		if id, hasID := requestID(member); hasID {
			replies = append(replies, fiber.Map{"jsonrpc": "2.0", "id": id, "error": errorFor(member)})
		}
	}
	if len(replies) == 0 {
		return nil
	}
	return marshalOr(replies, fallback)
}

// batchMembers is a JSON-RPC 2.0 batch's requests (section 6): the members of an array of one or
// more JSON objects. ok is false for any other body, which gets one reply, not a batch reply: a
// single request, an empty array, one that does not parse, and one with a member that is not an
// object.
func batchMembers(requestBody []byte) (members []json.RawMessage, ok bool) {
	trimmed := bytes.TrimSpace(requestBody)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return nil, false
	}
	if json.Unmarshal(trimmed, &members) != nil || len(members) == 0 {
		return nil, false
	}
	for _, member := range members {
		if opening := bytes.TrimSpace(member); len(opening) == 0 || opening[0] != '{' {
			return nil, false
		}
	}
	return members, true
}

// requestID is a batch member's id, and whether it has one: a request, not a notification.
func requestID(member []byte) (json.RawMessage, bool) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(member, &fields) != nil {
		return nil, false
	}
	id, hasID := fields["id"]
	return id, hasID
}

// routerReplyID is the id of the router's own reply to a single request: -1 when there is no body (a
// Tendermint GET), the body's own id, or null when it has none.
func routerReplyID(requestBody []byte) json.RawMessage {
	trimmed := bytes.TrimSpace(requestBody)
	if len(trimmed) == 0 {
		return json.RawMessage("-1")
	}
	return requestIDOrNull(trimmed)
}
