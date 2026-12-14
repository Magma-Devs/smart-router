package common

import (
	"encoding/json"

	"github.com/tidwall/gjson"
)

// #######
// JsonRPC
// #######

type JsonRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    string `json:"data"`
}

type JsonRPCErrorMessage struct {
	JsonRPC string       `json:"jsonrpc"`
	Id      int          `json:"id"`
	Error   JsonRPCError `json:"error"`
}

var JsonRpcMethodNotFoundError = JsonRPCErrorMessage{
	JsonRPC: "2.0",
	Id:      1,
	Error: JsonRPCError{
		Code:    -32601,
		Message: "Method not found",
	},
}

var JsonRpcRateLimitError = JsonRPCErrorMessage{
	JsonRPC: "2.0",
	Id:      1,
	Error: JsonRPCError{
		Code:    429,
		Message: "Too Many Requests",
	},
}

var JsonRpcBatchSizeExceededError = JsonRPCErrorMessage{
	JsonRPC: "2.0",
	Id:      1,
	Error: JsonRPCError{
		Code:    429,
		Message: "Batch request size exceeded",
	},
}

var JsonRpcInvalidRequestError = JsonRPCErrorMessage{
	JsonRPC: "2.0",
	Id:      1,
	Error: JsonRPCError{
		Code:    -32600,
		Message: "Invalid Request",
	},
}

var JsonRpcParseError = JsonRPCErrorMessage{
	JsonRPC: "2.0",
	Id:      -1,
	Error: JsonRPCError{
		Code:    -32700,
		Message: "Parse error",
		Data:    "Failed to parse the request body as JSON",
	},
}

var JsonRpcSubscriptionNotFoundError = JsonRPCErrorMessage{
	JsonRPC: "2.0",
	Id:      1,
	Error: JsonRPCError{
		Code:    -32603,
		Message: "Internal error",
		Data:    "subscription not found",
	},
}

// MarshalJsonRPCErrorWithRequestID returns the marshaled error response with the JSON-RPC id
// taken from requestBytes (so the response echoes the caller's id per JSON-RPC 2.0 §4.2).
// When requestBytes does not contain a parseable id, the template's hardcoded Id is preserved.
// Supports string ids (e.g. UUIDs), numeric ids, and null.
func MarshalJsonRPCErrorWithRequestID(template JsonRPCErrorMessage, requestBytes []byte) ([]byte, error) {
	baseline, err := json.Marshal(template)
	if err != nil {
		return nil, err
	}
	if len(requestBytes) == 0 {
		return baseline, nil
	}
	idResult := gjson.GetBytes(requestBytes, "id")
	if !idResult.Exists() {
		return baseline, nil
	}
	// idResult.Raw is the verbatim JSON for the id (e.g. `"client-uuid-1"`, `42`, `null`).
	// Substituting it as raw JSON preserves the caller's exact type.
	return setJSONFieldRaw(baseline, "id", []byte(idResult.Raw))
}

// setJSONFieldRaw replaces a top-level field with raw JSON without going through Go's typed
// marshaling — needed because string-typed ids must round-trip exactly.
func setJSONFieldRaw(data []byte, field string, rawValue []byte) ([]byte, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(data, &obj); err != nil {
		return data, err
	}
	obj[field] = json.RawMessage(rawValue)
	return json.Marshal(obj)
}
