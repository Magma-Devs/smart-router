package rpcInterfaceMessages

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/goccy/go-json"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/parser"
	"github.com/magma-Devs/smart-router/utils"
)

var ErrFailedToConvertMessage = errors.New("failed to convert a message")

// BatchNodeErrorOnAny controls batch request error detection:
//   - true (default): a batch is an error if ANY sub-request failed. Rulebook Part I R-O reads a batch
//     reply element by element and its worst element decides the attempt's kind (Part IV §3.6, T18:
//     "A batch of 3; one element fails with a provider fault → The attempt counts as a provider
//     fault"), so a failed element is never masked by a sibling's answer (MAG-5248 item 8). The
//     senders then read each element by its own verdict.
//   - false: a batch is an error only if ALL sub-requests failed, main's rule before MAG-5248 (Part
//     IV Appendix C row 29), kept as --batch-node-error-on-any=false.
var BatchNodeErrorOnAny = true

type JsonrpcMessage struct {
	Version                string               `json:"jsonrpc,omitempty"`
	ID                     json.RawMessage      `json:"id,omitempty"`
	Method                 string               `json:"method,omitempty"`
	Params                 interface{}          `json:"params,omitempty"`
	Error                  *rpcclient.JsonError `json:"error,omitempty"`
	Result                 json.RawMessage      `json:"result,omitempty"`
	chainproxy.BaseMessage `json:"-"`
}

// get msg hash byte array containing all the relevant information for a unique request. (headers / api / params)
func (jm *JsonrpcMessage) GetRawRequestHash() ([]byte, error) {
	return jm.rawRequestHashWithParams(jm.Method)
}

// rawRequestHashWithParams hashes a request whose body is its params; Tendermint adds its path to
// the identity.
func (jm *JsonrpcMessage) rawRequestHashWithParams(identity string) ([]byte, error) {
	paramsByteArray, err := json.Marshal(jm.Params)
	if err != nil {
		utils.FormatError("Failed marshalling params on jsonRpc message", err, utils.LogAttr("headers", jm.Params))
		return []byte{}, err
	}
	return rawRequestHash("jsonRpc", jm.GetHeaders(), identity, paramsByteArray)
}

// isJSONNull reports whether data is the JSON literal `null`. Scanner output
// for value bytes already has surrounding whitespace stripped, so a direct
// length+content check is correct without TrimSpace overhead.
func isJSONNull(data []byte) bool {
	return len(data) == 4 && string(data) == "null"
}

// isZeroErrorCode reports whether an error object's code is absent, null or 0.
// Together with an empty message that is the zero value of both members JSON-RPC
// requires of an error object: the object states no failure at all.
func isZeroErrorCode(code json.RawMessage) bool {
	return len(code) == 0 || isJSONNull(code) || string(code) == "0"
}

// maxLoggedBodyBytes caps the size of the malformed-response body included in
// warning logs. A persistently flaky upstream returning megabyte-scale garbage
// would otherwise saturate the log pipeline.
const maxLoggedBodyBytes = 2048

// truncateForLog is a malformed reply as the warning carries it: its first maxLoggedBodyBytes bytes,
// redacted before the cut so no part of a secret survives it (utils.CutHeadRedacted). A shorter one
// is left to the log layer to redact.
func truncateForLog(data []byte) string {
	if len(data) <= maxLoggedBodyBytes {
		return string(data)
	}
	return utils.CutHeadRedacted(string(data), maxLoggedBodyBytes, "...[truncated]")
}

// checkJsonrpcEnvelope runs the JSON-RPC envelope shape check shared by both
// JsonrpcMessage and TendermintrpcMessage. It distinguishes two outcomes:
//
//   - hasError=true with a non-empty message → caller propagates as a
//     node-error verdict (scanner parse failure, schema violation, or a
//     real error object on the wire)
//   - hasError=false, resultBytes != nil    → envelope success. Caller may
//     inspect resultBytes for protocol-specific inner errors (e.g.
//     Tendermint's response.code/log)
//
// The message is never empty on an error verdict. An error object without
// message text is still the node failing the request (MAG-3991), so it gets a
// synthetic message: CheckResponseErrorForJsonRpcBatch reads an empty aggregate
// as "no faults", and the relay pipeline's classifiers match on the text. That
// text holds no digits and no phrase a classifier matches, so the error's code
// alone decides its class, as it would with no message at all.
//
// kind is woven into synthetic error messages — "JSON-RPC" or "Tendermint RPC".
//
// Edge cases: "error": null is treated as if the error key were absent, since
// JSON-RPC clients can't act on a null error. A response that has neither a
// result nor a real error is still flagged as a schema violation. A zero-value
// error object ({"code":0,"message":""}, or {}) beside a result reads as that
// result, like error:null: it is how an encoder whose error field is a struct
// rather than a pointer writes "no error". With no result beside it, it is an
// error object like any other.
func checkJsonrpcEnvelope(data []byte, kind string) (hasError bool, errorMessage string, resultBytes []byte) {
	scan, err := scanJsonrpcEnvelope(data)
	return classifyJsonrpcEnvelope(scan, err, data, kind)
}

// classifyJsonrpcEnvelope is checkJsonrpcEnvelope's verdict for an envelope that is already
// scanned: scan and err are what scanJsonrpcEnvelope returned for data. The batch walk scans
// each element as it finds its end, and hands the scan here.
func classifyJsonrpcEnvelope(scan jsonrpcScanResult, err error, data []byte, kind string) (hasError bool, errorMessage string, resultBytes []byte) {
	if err != nil {
		utils.FormatWarning("malformed "+kind+" response", err, utils.LogAttr("data", truncateForLog(data)))
		return true, fmt.Sprintf("malformed %s response: %v", kind, err), nil
	}
	hasErr := scan.hasError && !isJSONNull(scan.errorBytes)
	if !scan.hasResult && !hasErr {
		return true, fmt.Sprintf("malformed %s response: missing both 'result' and 'error' fields", kind), nil
	}
	if !hasErr {
		return false, "", scan.resultBytes
	}
	// Code stays raw: only whether it is zero or -32603 is read, so an off-spec
	// type (a string, a float) cannot turn a readable message into a decode
	// failure. Data is any JSON value for the same reason.
	var je struct {
		Code    json.RawMessage `json:"code"`
		Message string          `json:"message"`
		Data    any             `json:"data"`
	}
	if err := json.Unmarshal(scan.errorBytes, &je); err != nil {
		return true, fmt.Sprintf("malformed %s response: error field is not a valid object", kind), nil
	}
	if je.Message != "" {
		// CometBFT's reason for an internal error is in data (MAG-5325).
		code, _ := strconv.Atoi(string(je.Code))
		return true, common.JSONRPCErrorText(code, je.Message, je.Data), nil
	}
	if scan.hasResult && isZeroErrorCode(je.Code) {
		return false, "", scan.resultBytes
	}
	return true, fmt.Sprintf("%s error with an empty message", kind), nil
}

// CheckResponseError classifies a JSON-RPC response body for the smart-router
// retry pipeline. See checkJsonrpcEnvelope for the verdict rules; this method
// is a thin wrapper since JsonrpcMessage has no protocol-specific inner-error
// inspection (Tendermint does).
//
// Direct callers in direct_rpc_relay.go short-circuit truncated wire-level
// failures via json.Valid before reaching here; this method's parse-failure
// branch remains as a backstop for callers that bypass that check.
func (jm JsonrpcMessage) CheckResponseError(data []byte, httpStatusCode int) (hasError bool, errorMessage string) {
	hasErr, msg, _ := checkJsonrpcEnvelope(data, "JSON-RPC")
	return hasErr, msg
}

func ConvertJsonRPCMsg(rpcMsg *rpcclient.JsonrpcMessage) (*JsonrpcMessage, error) {
	// Return an error if the message was not sent
	if rpcMsg == nil {
		return nil, ErrFailedToConvertMessage
	}

	msg := &JsonrpcMessage{
		Version: rpcMsg.Version,
		ID:      rpcMsg.ID,
		Method:  rpcMsg.Method,
		Error:   rpcMsg.Error,
		Result:  rpcMsg.Result,
	}

	if rpcMsg.Params != nil {
		msg.Params = rpcMsg.Params
	}

	// Clear the large Result field from source after conversion
	rpcMsg.Result = nil

	return msg, nil
}

func ConvertBatchElement(batchElement rpcclient.BatchElemWithId) (JsonrpcMessage, error) {
	var JsonError *rpcclient.JsonError
	var ok bool
	if batchElement.Error != nil {
		JsonError, ok = batchElement.Error.(*rpcclient.JsonError)
		if !ok {
			return JsonrpcMessage{}, batchElement.Error
		}
	}
	var result json.RawMessage
	if batchElement.Result != nil {
		resultRef, ok := batchElement.Result.(*json.RawMessage)
		if !ok {
			return JsonrpcMessage{}, batchElement.Error
		}
		result = *resultRef
	}
	msg := JsonrpcMessage{
		Version: rpcclient.Vsn,
		ID:      batchElement.ID,
		Error:   JsonError,
		Result:  result,
	}

	return msg, nil
}

// NewParsableRPCInput writes no line for a reply that is not JSON: its one caller,
// chainlib.FormatResponseForParsing, writes the ERROR line that carries this error.
func (jm JsonrpcMessage) NewParsableRPCInput(input json.RawMessage) (parser.RPCInput, error) {
	msg := &JsonrpcMessage{}
	err := json.Unmarshal(input, msg)
	if err != nil {
		return nil, utils.FormatErrorSilent("failed unmarshaling JsonrpcMessage", err, utils.Attribute{Key: "input", Value: parser.CapStringLen(string(input))})
	}

	return ParsableRPCInput{Result: msg.Result, Error: msg.Error}, nil
}

func (jm JsonrpcMessage) GetParams() interface{} {
	return jm.Params
}

func (jm JsonrpcMessage) GetMethod() string {
	return jm.Method
}

func (jm JsonrpcMessage) GetResult() json.RawMessage {
	if jm.Error != nil {
		utils.FormatWarning("GetResult() Request got an error from the node", nil, utils.Attribute{Key: "error", Value: jm.Error})
	}
	return jm.Result
}

func (jm JsonrpcMessage) GetID() json.RawMessage {
	return jm.ID
}

func (jm JsonrpcMessage) GetError() *rpcclient.JsonError {
	return jm.Error
}

// ParseJsonRPCMsgWithBatchFlag parses JSON-RPC message(s) and returns whether the input
// was a batch request (JSON array). This distinction matters for single-element batches
// like [{"id":1,"method":"getblockhash","params":[100]}] which must be treated as batch
// requests and receive array responses per the JSON-RPC spec.
func ParseJsonRPCMsgWithBatchFlag(data []byte) (msgRet []JsonrpcMessage, isBatch bool, err error) {
	data = TrimUTF8BOM(data)

	// Check if the data is a JSON array (batch request) by looking at the first non-whitespace byte.
	// This must be done before unmarshaling because json.Unmarshal into a single struct may
	// silently succeed on a single-element array, losing the batch context.
	firstByte := firstNonWhitespaceByte(data)
	isBatch = firstByte == '['
	if isBatch {
		var batch []JsonrpcMessage
		err = json.Unmarshal(data, &batch)
		if err != nil {
			return nil, true, err
		}
		return batch, true, nil
	}

	var msg JsonrpcMessage
	err = json.Unmarshal(data, &msg)
	if err != nil {
		// Single-object unmarshal failed — try batch as a fallback in case our
		// first-byte heuristic was wrong (e.g. unexpected leading bytes).
		var batch []JsonrpcMessage
		if errBatch := json.Unmarshal(data, &batch); errBatch == nil {
			return batch, true, nil
		}
		return nil, false, err
	}
	if msg.ID == nil {
		msg.ID = []byte("null")
	}
	return []JsonrpcMessage{msg}, false, nil
}

// TrimUTF8BOM drops a UTF-8 byte order mark at the start of data, which some clients and proxies
// prepend to a request.
func TrimUTF8BOM(data []byte) []byte {
	if len(data) >= 3 && data[0] == 0xEF && data[1] == 0xBB && data[2] == 0xBF {
		return data[3:]
	}
	return data
}

// firstNonWhitespaceByte returns the first byte in data that is not
// a JSON whitespace character (space, tab, newline, carriage return).
// Returns 0 if data is empty or all whitespace.
func firstNonWhitespaceByte(data []byte) byte {
	for _, b := range data {
		switch b {
		case ' ', '\t', '\n', '\r':
			continue
		default:
			return b
		}
	}
	return 0
}

type JsonrpcBatchMessage struct {
	batch []rpcclient.BatchElemWithId
	chainproxy.BaseMessage
}

// on batches we don't want to calculate the batch hash as its impossible to get the args
// we will just return false so retry wont trigger.
func (jbm JsonrpcBatchMessage) GetRawRequestHash() ([]byte, error) {
	return nil, WontCalculateBatchHash
}

func (jbm *JsonrpcBatchMessage) GetBatch() []rpcclient.BatchElemWithId {
	return jbm.batch
}

func (jbm JsonrpcBatchMessage) GetParams() interface{} {
	return [][]byte{}
}

func NewBatchMessage(msgs []JsonrpcMessage) (JsonrpcBatchMessage, error) {
	batch := make([]rpcclient.BatchElemWithId, len(msgs))
	for idx, msg := range msgs {
		switch params := msg.Params.(type) {
		case []interface{}, map[string]interface{}, nil:
		default:
			return JsonrpcBatchMessage{}, fmt.Errorf("invalid params in batch, batching only supports empty, ordered or dictionary arguments  %s %+v", msg.Method, params)
		}
		element, err := rpcclient.NewBatchElementWithId(msg.Method, msg.Params, &json.RawMessage{}, msg.ID)
		if err != nil {
			return JsonrpcBatchMessage{}, err
		}
		batch[idx] = element
	}
	return JsonrpcBatchMessage{batch: batch}, nil
}

// CheckResponseErrorForJsonRpcBatch classifies a JSON-RPC batch response body.
// Aggregation is controlled by BatchNodeErrorOnAny:
//   - true (default): the batch is an error whenever any sub-request was faulty
//   - false: the batch is an error only when no sub-request succeeded
//     AND at least one was faulty (had an error or was malformed)
//
// A malformed sub-element (unparseable, or missing both 'result' and 'error')
// is treated as a faulty element. A malformed top-level array (truncated, not
// an array) is itself classified as a wrong-data verdict so the relay pipeline
// can retry against another provider. Sub-element classification reuses
// classifyJsonrpcEnvelope, the verdict of checkJsonrpcEnvelope, so the rules
// stay in lockstep with the single path, including the error:null edge case.
func CheckResponseErrorForJsonRpcBatch(data []byte, httpStatusCode int) (hasError bool, errorMessage string) {
	return checkResponseErrorForBatch(data, jsonrpcBatchElement)
}

// jsonrpcBatchElement reads one element of a JSON-RPC batch reply with the single-reply envelope rule.
func jsonrpcBatchElement(scan jsonrpcScanResult, scanErr error, element []byte) (bool, string) {
	elemHasErr, elemMsg, _ := classifyJsonrpcEnvelope(scan, scanErr, element, "JSON-RPC batch element")
	return elemHasErr, elemMsg
}

// CheckResponseErrorForTendermintBatch classifies each element with the single-reply Tendermint
// rule (the JSON-RPC envelope, then the embedded result.response.{code,log}), so an application
// error inside a batched abci_query is a node error in a batch exactly as it is on its own. The
// JSON-RPC walker above only reads the envelope, which is right for EVM-shaped replies and wrong
// for Tendermint's 200-with-app-error shape.
func CheckResponseErrorForTendermintBatch(data []byte, httpStatusCode int) (hasError bool, errorMessage string) {
	return checkResponseErrorForBatch(data, TendermintrpcMessage{}.checkScannedResponse)
}

// CheckTendermintBatchResponse is CheckResponseErrorForTendermintBatch's verdict together with whether
// the reply holds an element that rule reads as failed, a sibling's success masking it or not, from one
// walk of the reply (checkBatchResponse).
func CheckTendermintBatchResponse(data []byte, _ int) (hasError bool, errorMessage string, hasFailedElement bool) {
	return checkBatchResponse(data, TendermintrpcMessage{}.checkScannedResponse)
}

// batchElementCheck reads one element of a batch reply, given the envelope scan the walk made of it,
// and reports whether the element failed and why.
type batchElementCheck func(scan jsonrpcScanResult, scanErr error, element []byte) (bool, string)

// batchElementFaults is what one walk over a batch reply found.
type batchElementFaults struct {
	anySuccess bool
	faults     int
	// messages joins the failed elements' messages, in order, with a separator no node writes.
	messages string
}

// walkBatchElements walks a batch reply once and reads every element with elementCheck, which gets
// the element's envelope scan from the walk and does not scan it again. walkErr is set when the reply
// is not a batch array at all (truncated, or not an array).
func walkBatchElements(data []byte, elementCheck batchElementCheck) (found batchElementFaults, walkErr error) {
	var aggregated strings.Builder
	walkErr = scanJsonrpcBatchEnvelopes(data, func(scan jsonrpcScanResult, scanErr error, element []byte) bool {
		elemHasErr, elemMsg := elementCheck(scan, scanErr, element)
		if !elemHasErr {
			// Envelope success — element has a result (possibly null).
			found.anySuccess = true
			return true
		}
		found.faults++
		if aggregated.Len() > 0 {
			aggregated.WriteString(",-,") // unique separator between sub-messages
		}
		aggregated.WriteString(elemMsg)
		return true
	})
	found.messages = aggregated.String()
	return found, walkErr
}

// checkResponseErrorForBatch walks a batch reply and classifies every element with elementCheck.
// By default any faulty element makes the batch an error; BatchNodeErrorOnAny=false lets a single
// success mask its siblings' faults.
func checkResponseErrorForBatch(data []byte, elementCheck batchElementCheck) (hasError bool, errorMessage string) {
	hasError, errorMessage, _ = checkBatchResponse(data, elementCheck)
	return hasError, errorMessage
}

// checkBatchResponse walks a batch reply once and gives both answers the router needs of it: the
// batch's node-error verdict (checkResponseErrorForBatch) and whether it holds at least one element
// elementCheck reads as failed, a success beside it or not, or is not a batch array at all.
//
// The verdict lets a success mask its siblings only with BatchNodeErrorOnAny off. The failed-element
// answer is the other half of the rule (MAG-5061 item 3, Part I R-O): such a batch is still not a
// clean answer, so it is never cached, and it carries the node-error header unless the sender reads
// every failed element as an answer (a Tendermint abci_query's application error). Neither answer
// applies a failed element's per-class side effect to its provider (Part I R-O), which the sender's
// batch reading does (ticket 5248). Both come from the one walk, so a batch reply is read once however
// large it is (MAG-5810).
func checkBatchResponse(data []byte, elementCheck batchElementCheck) (hasError bool, errorMessage string, hasFailedElement bool) {
	found, walkErr := walkBatchElements(data, elementCheck)
	if walkErr != nil {
		utils.FormatWarning("malformed JSON-RPC batch response", walkErr, utils.LogAttr("data", truncateForLog(data)))
		return true, fmt.Sprintf("malformed JSON-RPC batch response: %v", walkErr), true
	}
	hasFailedElement = found.faults > 0

	// --batch-node-error-on-any=false: a single success masks any sibling faults.
	if !BatchNodeErrorOnAny && found.anySuccess {
		return false, "", hasFailedElement
	}
	if len(found.messages) == 0 {
		// No successes and no faults — typically the empty-batch case.
		return false, "", hasFailedElement
	}
	return true, found.messages, hasFailedElement
}
