package rpcInterfaceMessages

import (
	"encoding/json"
	"regexp"
)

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
// Only a name in nearcore's form (upper case letters, digits and underscores) is added. A
// provider's free text in that field never reaches the text rows: a rate-limit row, for one,
// would hold every provider off.
func (jm JsonrpcMessage) CheckNEARResponseError(data []byte, httpStatusCode int) (hasError bool, errorMessage string) {
	hasError, errorMessage = jm.CheckResponseError(data, httpStatusCode)
	if !hasError {
		return false, errorMessage
	}
	if name := nearErrorCauseName(data); name != "" {
		errorMessage += ": " + name
	}
	return true, errorMessage
}

// nearErrorName is the form of nearcore's error names (UNKNOWN_BLOCK, NOT_SYNCED_YET).
var nearErrorName = regexp.MustCompile(`^[A-Z][A-Z0-9_]*$`)

// nearErrorCauseName is the reply's error.cause.name when it is one of nearcore's names, "" when the
// reply has none: not a single JSON object, no error or cause object, or a name that is not a
// string in that form.
func nearErrorCauseName(data []byte) string {
	var reply struct {
		Error struct {
			Cause struct {
				Name string `json:"name"`
			} `json:"cause"`
		} `json:"error"`
	}
	if err := json.Unmarshal(data, &reply); err != nil {
		return ""
	}
	if name := reply.Error.Cause.Name; nearErrorName.MatchString(name) {
		return name
	}
	return ""
}
