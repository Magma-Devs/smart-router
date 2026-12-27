package rpcsmartrouter

import (
	"bytes"
	"fmt"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/tidwall/gjson"
)

// fileBatchReplyByElements files a 2xx JSON-RPC or Tendermint RPC batch reply that its chain's rule
// read as a node error (an element failed, rpcInterfaceMessages.BatchNodeErrorOnAny) by its elements,
// each read by its own verdict (readJSONRPCBatchReply), instead of by the elements' joined text under
// the batch's status (rulebook Part I R-O; Part IV §3.6 and T18; MAG-5248 item 8):
//
//   - The worst element, in R-O's order (common.RankBatchElement), is the attempt's kind: result's
//     flags are its verdict, and result.BatchReading carries the reading, so the results manager files
//     the reply under the same verdict and the other elements' classes add their side effects once.
//   - A batch whose failed elements are all answers when read alone (a Tendermint abci_query's
//     application no, Part I's Tendermint RPC line) is the answer it is, never cached.
//   - The client gets the node's batch reply as it came either way, and a batch is not sent again,
//     as before (R-O), unless every element is a rate limit (common.BatchReading.Mixed).
//
// A batch that holds a write keeps main's rule, a node error only when no element succeeded, read by
// its joined text: its copies are read by the write path's rules (R-L), which split batches are
// ticket 5279's.
//
// It returns the reading, nil when the reply is not a 2xx batch array answering a batch, so the
// sender marks a batch it files as an answer from the same reading (markFailedBatchElement).
func fileBatchReplyByElements(result *common.RelayResult, chainMessage chainlib.ChainMessage, scope common.ChainScope, rows specRowsRequest, statusCode int, requestData, body []byte) *common.BatchReading {
	reading, anyElementSucceeded := readJSONRPCBatchReply(chainMessage, scope, rows, statusCode, requestData, body)
	if reading == nil {
		return nil
	}
	switch {
	case rows.ctx.IsWrite:
		if anyElementSucceeded {
			markBatchAnAnswer(result, false)
		}
	case reading.Worst == nil:
		markBatchAnAnswer(result, reading.NeverCached)
	default:
		result.ApplyRouterErrorClassification(reading.Worst)
		result.BatchReading = reading
	}
	return reading
}

// markBatchAnAnswer files a batch reply as an answer: no node error, and recorded as checked, so the
// results manager takes it as the answer the sender read it as (MAG-5810), as answerFailedABCIQuery
// does for one reply.
func markBatchAnAnswer(result *common.RelayResult, neverCached bool) {
	result.IsNodeError = false
	result.ApplyRouterErrorClassification(nil)
	result.NeverCached = result.NeverCached || neverCached
	result.MarkReplyCheckedClean()
}

// readJSONRPCBatchReply reads a 2xx reply to a JSON-RPC or Tendermint RPC batch element by element,
// each as the sender reads one reply forwarded alone (classifyJSONRPCNodeErrorWithSpecRows on a 2xx):
// the chain's rule for an element (chainMessage's checker), then the router's rows by the element's
// code and message in the chapter's order (common.JSONRPCReplyVerdict), then the chain's spec rows
// where the switch lets them act, matched under the element's own method. On top:
//
//   - An element that is not an object, or holds neither result nor error, is not the protocol's
//     shape: NODE_MALFORMED_REPLY, C5 (Part I §1).
//   - An element answered under id null with -32600 or -32700 is C2 (Part I, the C5 row;
//     common.JSONRPCNullIDElementVerdict).
//   - A Tendermint abci_query element whose result.response.code is not 0 is an answer, never
//     cached, unless a row reads it as data this node does not hold (Part I's Tendermint RPC line;
//     Part IV Appendix F row F2), as answerFailedABCIQuery reads one reply.
//
// anyElementSucceeded is whether the chain's rule read an element as succeeded. reading is nil when
// the reply is not a 2xx batch array answering a batch.
func readJSONRPCBatchReply(chainMessage chainlib.ChainMessage, scope common.ChainScope, rows specRowsRequest, statusCode int, requestData, body []byte) (reading *common.BatchReading, anyElementSucceeded bool) {
	trimmedRequest := bytes.TrimLeft(requestData, " \t\r\n")
	trimmed := bytes.TrimLeft(body, " \t\r\n")
	if statusCode < 200 || statusCode >= 300 || len(trimmedRequest) == 0 || trimmedRequest[0] != '[' || len(trimmed) == 0 || trimmed[0] != '[' {
		return nil, false
	}
	methods := map[string]string{}
	gjson.ParseBytes(trimmedRequest).ForEach(func(_, element gjson.Result) bool {
		if id := element.Get("id"); id.Exists() && id.Type != gjson.Null {
			methods[batchElementIDKey(id)] = element.Get("method").String()
		}
		return true
	})
	tendermint := rows.apiInterface == spectypes.APIInterfaceTendermintRPC
	reading = &common.BatchReading{}
	gjson.ParseBytes(trimmed).ForEach(func(_, element gjson.Result) bool {
		raw := []byte(element.Raw)
		if !element.IsObject() || (!element.Get("result").Exists() && !element.Get("error").Exists()) {
			reading.Add(scope.Family, 0, common.RouterErrorNodeMalformedReply)
			return true
		}
		failed, message := chainMessage.CheckResponseError(append(append([]byte{'['}, raw...), ']'), statusCode)
		if !failed {
			anyElementSucceeded = true
			reading.Add(scope.Family, 0, nil)
			return true
		}
		id := element.Get("id")
		method := ""
		if id.Exists() && id.Type != gjson.Null {
			method = methods[batchElementIDKey(id)]
		}
		code := common.ExtractJSONRPCErrorCode(raw)
		verdict := batchElementVerdict(scope, rows, statusCode, raw, message, method, code, id)
		if tendermint && verdict != nil && !verdict.SubCategory.IsDataScope() {
			if abciMessage, abciFailed := rpcInterfaceMessages.ABCIQueryFailure(method, raw); abciFailed && abciMessage == message {
				reading.NeverCached = true
				verdict = nil
			}
		}
		reading.Add(scope.Family, code, verdict)
		return true
	})
	return reading, anyElementSucceeded
}

// batchElementVerdict is one failed element's verdict as readJSONRPCBatchReply reads it. code is the
// element's JSON-RPC error code, 0 for none, and message what the chain's rule found.
func batchElementVerdict(scope common.ChainScope, rows specRowsRequest, statusCode int, element []byte, message, method string, code int, id gjson.Result) *common.RouterError {
	if id.Exists() && id.Type == gjson.Null {
		if verdict := common.JSONRPCNullIDElementVerdict(code); verdict != nil {
			return verdict
		}
	}
	errorCode := statusCode
	if code != 0 {
		errorCode = code
	}
	verdict := common.JSONRPCReplyVerdict(common.ClassifyErrorIn(nil, scope, common.TransportJsonRPC, errorCode, message), statusCode)
	elementRows := rows
	elementRows.ctx.Method = common.ErrorRowMethod(rows.apiInterface, "", method)
	if rowVerdict, acts := specRowsVerdict(elementRows, statusCode, element, message); acts {
		verdict = rowVerdict
	}
	return verdict
}

// batchElementIDKey is a JSON-RPC id as a JSON value, its type and text, so 1 and "1" differ, as the
// batch-shape check compares them (common.JSONRPCBatchReplyMismatch).
func batchElementIDKey(id gjson.Result) string {
	return fmt.Sprintf("%d:%s", id.Type, id.String())
}
