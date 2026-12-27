package rpcInterfaceMessages

import "encoding/json"

// CheckNEARResponseError is CheckResponseError on a chain of the NEAR family (MAG-4253). nearcore
// names its error in error.cause.name and writes only the error's kind in error.message: "Server
// error" for every handler and internal error, under -32000.
//
//	{"error":{"name":"HANDLER_ERROR","cause":{"info":{},"name":"UNKNOWN_BLOCK"},"code":-32000,"message":"Server error","data":"DB Not Found Error: BLOCK HEIGHT: 272739140 \n Cause: Unknown"}}
//
// Read by the message alone, the NEAR rows never matched, and each such reply took the generic
// verdict for an unmatched -32000 instead of its own: a read of a height NEAR skipped, which every
// node answers with UNKNOWN_BLOCK, was never read as the node not holding the block, and a node not
// synced yet was never blamed for it. The NEAR rows match the name, so the text is the message with
// the name after it: "Server error: UNKNOWN_BLOCK". nearcore sends the same body under HTTP 200,
// and under 422 for a height below its head; both reach this checker.
//
// This text is what the router's own NEAR rows (chainErrorMappings) read. The chain's spec rows read
// the error record instead, and the JSON-RPC reader writes every cause name into it the same way
// (common.ReadJSONRPCReply, MAG-6509), so a spec row's name needs no entry here.
func (jm JsonrpcMessage) CheckNEARResponseError(data []byte, _ int) (bool, string) {
	scan, err := scanJsonrpcEnvelope(data)
	return classifyNEAREnvelope(scan, err, data, "JSON-RPC")
}

// nearBatchElement reads one element of a batch reply on a chain of the NEAR family.
func nearBatchElement(scan jsonrpcScanResult, scanErr error, element []byte) (bool, string) {
	return classifyNEAREnvelope(scan, scanErr, element, "JSON-RPC batch element")
}

func classifyNEAREnvelope(scan jsonrpcScanResult, scanErr error, data []byte, kind string) (bool, string) {
	found, message, _ := classifyJsonrpcEnvelope(scan, scanErr, data, kind)
	if !found || scanErr != nil || !scan.hasError {
		return found, message
	}
	var rpcError struct {
		Message string `json:"message"`
		Cause   struct {
			Name string `json:"name"`
		} `json:"cause"`
	}
	if err := json.Unmarshal(scan.errorBytes, &rpcError); err != nil || rpcError.Message == "" {
		return true, message
	}

	// Only these exact cause names have router NEAR rows. Other identifiers can match unrelated
	// text rules, including the HTTP/2 rate-limit signal ENHANCE_YOUR_CALM.
	switch rpcError.Cause.Name {
	case "UNKNOWN_BLOCK", "UNKNOWN_CHUNK", "INVALID_SHARD_ID", "NOT_SYNCED_YET":
		return true, message + ": " + rpcError.Cause.Name
	}
	return true, message
}
