package chainlib

import (
	"bytes"
	"encoding/json"

	"github.com/gofiber/fiber/v2"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// RouterReplyCode is one of the router's own errors on JSON-RPC and Tendermint RPC: its name, which
// the reply carries in error.data.router_error, and its JSON-RPC code.
//
// The codes are the router's own (MAG-5247 Step 1, published with MAG-5232): one fixed code per
// router error, inside -32090 to -32099. Never -32000, which clients read as a node's error, and
// never Tendermint's 555. They are published: a client may key on them, so a code never changes
// meaning and a new router error takes the next free code.
//
// Five are sent today, on a JSON-RPC or Tendermint RPC write that no provider served:
// OUTCOME_UNKNOWN, NO_PROVIDER_ANSWER, NO_PROVIDERS and PROVIDER_UNAVAILABLE, and REQUEST_REFUSED for a
// batch that holds a write and a request that needs an add-on no write in it needs. The reads of a
// batch that holds such a write get the last four too, one per read, in a batch within
// RouterBatchReplyLimit (ConvertToJsonRpcRouterBatchReply). ROUTER_FAULT and CLIENT_RATE_LIMITED are
// reserved for the router's other replies (MAG-5247): they keep their code, and no reply carries them
// yet.
type RouterReplyCode struct {
	Name string
	Code int
}

var (
	// RouterReplyRequestRefused: the router refused the request itself. It answers a batch that holds a
	// write and a request that needs an add-on no write in it needs, refused before anything is sent
	// (MAG-5953). The router's other refusals are the listener's own, with a code of their own: an
	// unknown named provider is an HTTP 400
	// with -32000 ("Selected provider is not configured"), a batch over the size limit a 429 with code
	// 429, a batch the chain cannot take a 400 with -32600, a disabled method a 500 with -32000, and a
	// method the spec does not declare -32601.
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
// of its requests with an id (jsonRPCReplyTo). The router's reply to a batch that holds a write is
// ConvertToJsonRpcRouterBatchReply instead, which answers each request by its kind, up to
// RouterBatchReplyLimit, and ConvertToJsonRpcRouterBatchReplyToOne past it.
func ConvertToJsonRpcRouterError(requestBody []byte, code RouterReplyCode, message string, fields map[string]string) []byte {
	element := RouterReplyElement{Code: code, Message: message, Fields: fields}
	return jsonRPCReplyTo(requestBody, func([]byte) any { return element.errorObject() }, routerReplyMarshalFailed)
}

// ConvertToJsonRpcRouterBatchReply is the router's own reply to a JSON-RPC or Tendermint RPC batch
// whose requests the parser recorded as elements (BatchElements): an array with the error replyFor
// gives each request that has an id, under that id, in the batch's order. replyFor is given the
// request's index in elements. A batch with no request that has an id gets no reply at all: nil. The
// caller answers a batch request by request only up to RouterBatchReplyLimit, and a larger one with
// ConvertToJsonRpcRouterBatchReplyToOne.
func ConvertToJsonRpcRouterBatchReply(elements []BatchElement, replyFor func(index int) RouterReplyElement) []byte {
	replies := make([]fiber.Map, 0, len(elements))
	for index, element := range elements {
		if element.ID != nil {
			replies = append(replies, fiber.Map{"jsonrpc": "2.0", "id": element.ID, "error": replyFor(index).errorObject()})
		}
	}
	if len(replies) == 0 {
		return nil
	}
	return marshalOr(replies, routerReplyMarshalFailed)
}

// ConvertToJsonRpcRouterBatchReplyToOne is the router's own reply to a JSON-RPC or Tendermint RPC batch
// it answers with one error, reply, under the id of the request at index in elements: an array of
// that one object, as go-ethereum answers a batch over its batch limit with one error under the id of
// its first call. nil when that request has no id.
func ConvertToJsonRpcRouterBatchReplyToOne(elements []BatchElement, index int, reply RouterReplyElement) []byte {
	if index < 0 || index >= len(elements) || elements[index].ID == nil {
		return nil
	}
	return marshalOr([]fiber.Map{{"jsonrpc": "2.0", "id": elements[index].ID, "error": reply.errorObject()}}, routerReplyMarshalFailed)
}

// UnreadBatchElements is a batch's requests read from requestBody alone, for a batch the parser
// recorded nothing for: each member the way the parser reads a batch (batchMembers), with its id, and
// each counted as a write, whose reply tells the caller to look the transaction up rather than that
// nothing happened. nil for a body that is no batch.
func UnreadBatchElements(requestBody []byte) []BatchElement {
	members, isBatch := batchMembers(bytes.TrimSpace(rpcInterfaceMessages.TrimUTF8BOM(requestBody)))
	if !isBatch {
		return nil
	}
	elements := make([]BatchElement, len(members))
	for index, member := range members {
		elements[index].Write = true
		if id, hasID := requestID(member); hasID {
			elements[index].ID = id
		}
	}
	return elements
}

// The most requests the node software behind each interface takes in one batch at its default
// config: it answers a larger batch as a whole, with one error of its own.
const (
	// jsonRPCNodeBatchLimit is go-ethereum's --rpc.batch-request-limit default.
	jsonRPCNodeBatchLimit = 1000
	// tendermintRPCNodeBatchLimit is CometBFT's [rpc] max_request_batch_size default, from CometBFT
	// v0.38 on; earlier releases take a batch of any size.
	tendermintRPCNodeBatchLimit = 10
)

// RouterBatchReplyLimit is the most requests of a JSON-RPC or Tendermint RPC batch the router's own
// reply answers one by one (ConvertToJsonRpcRouterBatchReply); a larger batch gets one error
// (ConvertToJsonRpcRouterBatchReplyToOne). It is --max-batch-request-size when that is set, which the
// parser already holds every batch to, and otherwise the batch limit of apiInterface's node software
// at its default config: 1,000 on JSON-RPC (go-ethereum) and 10 on Tendermint RPC (CometBFT v0.38 on).
// --max-batch-request-size is the one way to raise it, and it refuses a larger batch too.
func RouterBatchReplyLimit(apiInterface string) int {
	if MaxBatchRequestSize > 0 {
		return MaxBatchRequestSize
	}
	if apiInterface == spectypes.APIInterfaceTendermintRPC {
		return tendermintRPCNodeBatchLimit
	}
	return jsonRPCNodeBatchLimit
}

// jsonRPCReplyTo is the JSON-RPC reply to requestBody that carries the error object errorFor gives:
// one object under the request's id (routerReplyID), or, for a batch the parser reads as one
// (batchMembers), an array with one object for each of its requests that has an id, under that id,
// in the batch's order. A request with no id gets none, and a batch with no such request gets no
// reply at all: nil. Any other body that opens an array gets one object with id null.
func jsonRPCReplyTo(requestBody []byte, errorFor func(request []byte) any, fallback string) []byte {
	trimmed := bytes.TrimSpace(rpcInterfaceMessages.TrimUTF8BOM(requestBody))
	members, isBatch := batchMembers(trimmed)
	if !isBatch {
		if len(trimmed) > 0 && trimmed[0] == '[' {
			return marshalOr(fiber.Map{"jsonrpc": "2.0", "id": json.RawMessage("null"), "error": errorFor(nil)}, fallback)
		}
		return marshalOr(fiber.Map{"jsonrpc": "2.0", "id": routerReplyID(trimmed), "error": errorFor(trimmed)}, fallback)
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

// batchMembers is a batch's members the way the parser reads a batch
// (rpcInterfaceMessages.ParseJsonRPCMsgWithBatchFlag): a UTF-8 byte order mark dropped, and every
// member of a non-empty array the parser accepts, in order, a null one included. ok is false for any
// other body: a single request, an empty array, and one the parser refuses.
func batchMembers(requestBody []byte) (members []json.RawMessage, ok bool) {
	parsed, isBatch, err := rpcInterfaceMessages.ParseJsonRPCMsgWithBatchFlag(requestBody)
	if err != nil || !isBatch || len(parsed) == 0 {
		return nil, false
	}
	if json.Unmarshal(rpcInterfaceMessages.TrimUTF8BOM(requestBody), &members) != nil || len(members) != len(parsed) {
		return nil, false
	}
	return members, true
}

// requestID is a batch member's id, and whether it has one: a null member has none.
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
