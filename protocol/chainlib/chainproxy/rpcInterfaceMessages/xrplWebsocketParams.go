package rpcInterfaceMessages

// FlattenXRPLWebSocketParams extracts rippled's one params object so its fields can be sent at
// the request's top level instead of nested under "params". rippled's WebSocket API reads a
// request's fields from the top level under "command". Gateways can reject "method",
// and ignore "params" entirely, so a field nested there (e.g. GET_BLOCKNUM's
// ledger_index) never reaches the node over wss:// (MAG-5452).
//
// Every XRP Ledger RPC method takes exactly one params object, matching the HTTP JSON-RPC shape
// `{"method":"...","params":[{...}]}`. No-argument commands also use the native
// command envelope; malformed multi-object or positional parameters are not flattened.
func FlattenXRPLWebSocketParams(params interface{}) (fields map[string]interface{}, ok bool) {
	if params == nil {
		return map[string]interface{}{}, true
	}
	arr, ok := params.([]interface{})
	if ok && len(arr) == 0 {
		return map[string]interface{}{}, true
	}
	if !ok || len(arr) != 1 {
		return nil, false
	}
	fields, ok = arr[0].(map[string]interface{})
	return fields, ok
}
