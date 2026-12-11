package chainlib

import (
	"bytes"
	"encoding/json"

	"github.com/gofiber/fiber/v2"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
)

// RouterReplyCode is one of the router's own errors: its name, which the reply carries in
// error.data.router_error, and its JSON-RPC code. A read's compact object in a batch that holds a
// write carries both too (ConvertToJsonRpcRouterBatchReply): a node can send a code of this range
// for an error of its own, which the name tells apart.
//
// The codes are the router's own (MAG-5247 Step 1, published with MAG-5232): one fixed code per
// router error, inside -32090 to -32099. Never -32000, which clients read as a node's error, and
// never Tendermint's 555. They are published: a client may key on them, so a code never changes
// meaning and a new router error takes the next free code.
//
// On JSON-RPC and Tendermint RPC, six are sent today, on a write that no provider served:
// OUTCOME_UNKNOWN, NO_PROVIDER_ANSWER, NO_PROVIDERS and PROVIDER_UNAVAILABLE, REQUEST_REFUSED for a
// batch that holds a write and a request that needs an add-on no write in it needs, and
// NODE_REPLY_UNFRAMED for a write of a split batch that a node rejected with no element for it. The
// reads of a batch that holds such a write get NO_PROVIDER_ANSWER, NO_PROVIDERS and
// PROVIDER_UNAVAILABLE too, one per read (ConvertToJsonRpcRouterBatchReply). ROUTER_FAULT and
// CLIENT_RATE_LIMITED are reserved there for the router's other replies (MAG-5247): they keep their
// code.
//
// On REST every reply the router writes itself carries one, by name, in error.code and
// error.data.router_error (ConvertToRestRouterError, restRouterReply). CLIENT_RATE_LIMITED is not
// sent: REST has no per-client limit.
//
// On gRPC the router's replies to a call (a unary call, a server stream that cannot start) carry
// one, by name, in the Router-Error trailer and as the reason of a google.rpc.ErrorInfo detail
// (grpcRouterReply, MAG-5131): all but CLIENT_RATE_LIMITED, which is not sent, since gRPC has no
// per-client limit. An open server stream the router ends itself, masked builds' fallback reply and
// the health service's NOT_FOUND for an unknown service name carry none (grpcproxy.RouterReplyError
// lists them). The numeric code does not travel there.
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
	// method the spec does not declare -32601. On gRPC it names every refusal the listener makes
	// itself (MAG-5131).
	RouterReplyRequestRefused = RouterReplyCode{Name: "REQUEST_REFUSED", Code: -32090}
	// RouterReplyProviderUnavailable: the provider the request named cannot be asked.
	RouterReplyProviderUnavailable = RouterReplyCode{Name: "PROVIDER_UNAVAILABLE", Code: -32091}
	// RouterReplyNoProviders: no provider can serve the request.
	RouterReplyNoProviders = RouterReplyCode{Name: "NO_PROVIDERS", Code: -32092}
	// RouterReplyNoProviderAnswer: the request was sent and no provider answered it, or the request's
	// time ran out before an attempt came back.
	RouterReplyNoProviderAnswer = RouterReplyCode{Name: "NO_PROVIDER_ANSWER", Code: -32093}
	// RouterReplyRouterFault: the router itself failed. On JSON-RPC and Tendermint RPC it is reserved:
	// only ConvertToJsonRpcRouterError's own fallback, for a reply it could not encode, uses the code.
	// On gRPC it answers the router's own failure, and a read that failed for a reason no other router
	// error names (MAG-5131).
	RouterReplyRouterFault = RouterReplyCode{Name: "ROUTER_FAULT", Code: -32094}
	// RouterReplyClientRateLimited: the caller is over the router's own rate limit. Reserved.
	RouterReplyClientRateLimited = RouterReplyCode{Name: "CLIENT_RATE_LIMITED", Code: -32095}
	// RouterReplyOutcomeUnknown: a write may have run and no provider said it did.
	RouterReplyOutcomeUnknown = RouterReplyCode{Name: "OUTCOME_UNKNOWN", Code: -32096}
	// RouterReplyNodeReplyUnframed: in a batch put back together, a write a node rejected with a reply
	// that has no element for it, so the node's reply cannot sit in the batch's reply: a bare 401, 402
	// or 403 (no JSON-RPC object), or one JSON-RPC error object under one that names another request,
	// or the write itself as one object, not an array (a copy under a 401, 402 or 403 is judged by its
	// status alone, Part I R-L, and one object is no array element; a well-formed array element under
	// the write's own id under such a status is forwarded instead, rejected: "when a copy did return
	// such an element, that node element is forwarded", R-O);
	// and, in a part of two or more writes, one JSON-RPC error object (not an array) that names no
	// request (under null, no id or an id the router did not send), under a 401, 402 or 403, or under a
	// 2xx when the registry flags it as the node's refusal and it does not say the transaction's slot is
	// used ("insufficient funds", a -32600 under null). Under any other status a copy is read by its
	// status alone (Part I R-L: "A non-2xx copy is judged by its status alone until the chain's Layer 2
	// chapter ships, whatever its body says"): it may have run. A part of one write takes such an object
	// under a 2xx as the lone write takes the same reply ("A copy's non-array reply follows the
	// single-write rules", R-O): as that write's element when its part stated it accepted, or no
	// verdict and no copy took the write or may have run, and this element only for a 401, 402 or 403.
	// An object of an array that names no write, a slot-used answer in a part of two or more writes
	// ("nonce too low") and one that may have run (a timeout) leave the write OUTCOME_UNKNOWN. Every
	// copy of the write's part is read so: the write is rejected only when no copy may have run and one
	// refused it, whichever copy was forwarded (R-O: "Each write element gets its R-L outcome across
	// every copy"). Its element
	// carries write_outcome rejected and the forwarded reply's HTTP status in node_status (Part I R-O
	// and R-C, Q227). It is only ever an element of a batch. Part I's example also names a bare 429,
	// but a write a node answered with 429 may have run (ticket 5232's ruling): its element is
	// OUTCOME_UNKNOWN.
	RouterReplyNodeReplyUnframed = RouterReplyCode{Name: "NODE_REPLY_UNFRAMED", Code: -32097}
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
	RouterReplyNodeReplyUnframed,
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
	return fiber.Map{"code": e.Code.Code, "message": e.Message, "data": e.data()}
}

// restErrorObject is e as REST's error object (Part I's envelope): the router error's name as the
// code, since a REST reply has no numeric error space of its own.
func (e RouterReplyElement) restErrorObject() fiber.Map {
	return fiber.Map{"code": e.Code.Name, "message": e.Message, "data": e.data()}
}

// data is e's error.data: router_error (the code's name) and every field that is not empty.
func (e RouterReplyElement) data() map[string]string {
	data := make(map[string]string, len(e.Fields)+1)
	for name, value := range e.Fields {
		if value != "" {
			data[name] = value
		}
	}
	data["router_error"] = e.Code.Name
	return data
}

// routerReplyMarshalFailed is every router reply's fallback, for a reply it could not encode.
const routerReplyMarshalFailed = `{"jsonrpc":"2.0","id":null,"error":{"code":-32094,"message":"Failed to marshal error response"}}`

// restRouterReplyMarshalFailed is the REST router reply's fallback, for a reply it could not encode.
const restRouterReplyMarshalFailed = `{"error":{"code":"ROUTER_FAULT","message":"Failed to marshal error response","data":{"router_error":"ROUTER_FAULT"}}}`

// ConvertToRestRouterError is the router's own reply body on REST (Part I's envelope, MAG-5255):
// {"error":{"code":"<router error>","message":"<one sentence>","data":{"router_error":"<router
// error>",…fields}}}. The listener puts the request's guid in fields, the value Router-Guid carries.
// GraphQL and a Tendermint GET answer in their own shapes.
func ConvertToRestRouterError(code RouterReplyCode, message string, fields map[string]string) []byte {
	element := RouterReplyElement{Code: code, Message: message, Fields: fields}
	return marshalOr(fiber.Map{"error": element.restErrorObject()}, restRouterReplyMarshalFailed)
}

// UnknownWriteMessage is Part I's sentence for a write whose outcome is unknown: it names the hash
// when the router computed it, and otherwise tells the client how to get it.
func UnknownWriteMessage(txHash string) string {
	const status = "Status unknown - this transaction may have been broadcast. "
	if txHash == "" {
		return status + "Look up this transaction by the hash of your signed bytes before signing anything new."
	}
	return status + "Look up " + txHash + " before signing anything new."
}

// ConvertToJsonRpcRouterError is the router's own reply on JSON-RPC and Tendermint RPC: a JSON-RPC
// 2.0 error object with code's code, message, and data carrying router_error (code's name) and
// fields. The id is the caller's: requestBody's id, null for a body with none, and -1 for a
// Tendermint GET, which has no body and no id (Part I R-C). A batch gets the same error once for each
// of its requests with an id (jsonRPCReplyTo). The router's reply to a batch that holds a write is
// ConvertToJsonRpcRouterBatchReply instead, which answers each request by its kind.
func ConvertToJsonRpcRouterError(requestBody []byte, code RouterReplyCode, message string, fields map[string]string) []byte {
	element := RouterReplyElement{Code: code, Message: message, Fields: fields}
	return jsonRPCReplyTo(requestBody, func([]byte) any { return element.errorObject() }, routerReplyMarshalFailed)
}

// ConvertToJsonRpcRouterBatchReply is the router's own reply to a JSON-RPC or Tendermint RPC batch
// that holds a write, whose requests the parser recorded as elements (BatchElements): an array with
// one object for each request that has an id, under that id, in the batch's order. Each write gets
// write's error object and each read read's, each with its fields and router_error in data: the
// caller keeps a read's compact by giving it only the fields it needs. A batch with no request that
// has an id gets no reply at all: nil.
func ConvertToJsonRpcRouterBatchReply(elements []BatchElement, write, read RouterReplyElement) []byte {
	writeObject, readObject := write.errorObject(), read.errorObject()
	replies := make([]fiber.Map, 0, len(elements))
	for _, element := range elements {
		if element.ID == nil {
			continue
		}
		errorObject := readObject
		if element.Write {
			errorObject = writeObject
		}
		replies = append(replies, fiber.Map{"jsonrpc": "2.0", "id": element.ID, "error": errorObject})
	}
	if len(replies) == 0 {
		return nil
	}
	return marshalOr(replies, routerReplyMarshalFailed)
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
