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
// OUTCOME_UNKNOWN, NO_PROVIDER_ANSWER, NO_PROVIDERS and PROVIDER_UNAVAILABLE. REQUEST_REFUSED,
// ROUTER_FAULT and CLIENT_RATE_LIMITED are reserved for the router's other replies (MAG-5247): they
// keep their code, and no reply carries them yet.
type RouterReplyCode struct {
	Name string
	Code int
}

var (
	// RouterReplyRequestRefused: the router refused the request itself (its shape, a batch limit,
	// a disabled method, an unknown named provider). Reserved: today such a refusal is the
	// listener's, an HTTP 400 with -32000 (an unknown named provider: "Selected provider is not
	// configured").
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

// ConvertToJsonRpcRouterError is the router's own reply on JSON-RPC and Tendermint RPC: a JSON-RPC
// 2.0 error object with code's code, message, and data carrying router_error (code's name) and
// fields. The id is the caller's: requestBody's id, null for a body with none, and -1 for a
// Tendermint GET, which has no body and no id (Part I R-C). A batch gets a batch reply: an array
// holding that object once for each request in the batch that has an id, under its id, in the
// batch's order (batchReplyIDs).
func ConvertToJsonRpcRouterError(requestBody []byte, code RouterReplyCode, message string, fields map[string]string) []byte {
	data := make(map[string]string, len(fields)+1)
	for name, value := range fields {
		if value != "" {
			data[name] = value
		}
	}
	data["router_error"] = code.Name
	errorObject := fiber.Map{
		"code":    code.Code,
		"message": message,
		"data":    data,
	}
	const marshalFailed = `{"jsonrpc":"2.0","id":null,"error":{"code":-32094,"message":"Failed to marshal error response"}}`
	if ids, isBatch := batchReplyIDs(requestBody); isBatch && len(ids) > 0 {
		replies := make([]fiber.Map, 0, len(ids))
		for _, id := range ids {
			replies = append(replies, fiber.Map{"jsonrpc": "2.0", "id": id, "error": errorObject})
		}
		return marshalOr(replies, marshalFailed)
	}
	return marshalOr(fiber.Map{
		"jsonrpc": "2.0",
		"id":      routerReplyID(requestBody),
		"error":   errorObject,
	}, marshalFailed)
}

// batchReplyIDs reports whether requestBody is a batch and, when it is, the ids its batch reply
// answers, in the batch's order: the id of every request in it that has one, null included. A
// notification, a request with no id, gets no reply (JSON-RPC 2.0, sections 4.1 and 6).
func batchReplyIDs(requestBody []byte) (ids []json.RawMessage, isBatch bool) {
	trimmed := bytes.TrimSpace(requestBody)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return nil, false
	}
	var requests []map[string]json.RawMessage
	if json.Unmarshal(trimmed, &requests) != nil {
		return nil, true
	}
	for _, request := range requests {
		if id, hasID := request["id"]; hasID {
			ids = append(ids, id)
		}
	}
	return ids, true
}

// routerReplyID is the id of the router's own reply to requestBody when that reply is one object: -1
// when there is no body (a Tendermint GET), the body's own id, or null when it has none. A batch gets
// one object only when no request in it has an id, or it does not parse, and then null.
func routerReplyID(requestBody []byte) json.RawMessage {
	trimmed := bytes.TrimSpace(requestBody)
	if len(trimmed) == 0 {
		return json.RawMessage("-1")
	}
	if trimmed[0] == '[' {
		return json.RawMessage("null")
	}
	return requestIDOrNull(trimmed)
}
