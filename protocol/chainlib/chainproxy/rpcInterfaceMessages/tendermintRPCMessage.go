package rpcInterfaceMessages

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/goccy/go-json"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/tidwall/gjson"
)

type TendermintrpcMessage struct {
	JsonrpcMessage
	Path string
	// FromURI says the client sent the request as a GET URI, Path being its own path and query.
	// It goes to the node as that GET, not rewritten into a JSON-RPC POST (MAG-5267). The router's
	// own crafted requests set Path too, but never this.
	FromURI bool `json:"-"`
}

// URIRequest returns the client's own path and query when the request came as a GET URI, without
// the lone "?" the listener adds when the query is empty.
func (tm *TendermintrpcMessage) URIRequest() (string, bool) {
	if tm == nil || !tm.FromURI {
		return "", false
	}
	return strings.TrimSuffix(tm.Path, "?"), true
}

// get msg hash byte array containing all the relevant information for a unique request. (headers / api / params)
func (tm *TendermintrpcMessage) GetRawRequestHash() ([]byte, error) {
	return tm.rawRequestHashWithParams(tm.Method + tm.Path)
}

type TendermintMessageResponseBody struct {
	Code      int    `json:"code,omitempty"`
	Log       string `json:"log,omitempty"`
	Codespace string `json:"codespace,omitempty"`
}

type TendermintMessageResponse struct {
	Response TendermintMessageResponseBody `json:"response,omitempty"`
}

// CheckResponseError classifies a Tendermint JSON-RPC response. The envelope
// shape check (malformed bytes, missing-both-fields, error:null normalisation,
// top-level error extraction) is delegated to classifyJsonrpcEnvelope; this
// method adds the Tendermint-specific success-path inspection of the embedded
// `{"response": {"code": N, "log": M}}` payload that Tendermint nodes use to
// signal application-level errors over an otherwise-200 envelope.
//
// A broadcast_tx_sync or broadcast_tx_commit result also says whether the node took the
// transaction, in result.code and result.check_tx.code; a refusal there is a node error too
// (checkTendermintBroadcast, MAG-5323). A batch is read by CheckResponseErrorForTendermintBatch,
// which knows no element's method, so a refusal inside one keeps the batch rule.
//
// A failed abci_query is written as common.ABCIQueryFailureMessage, so its log, the application's
// own text, is read as such and never as the node's words.
func (jm TendermintrpcMessage) CheckResponseError(data []byte, httpStatusCode int) (hasError bool, errorMessage string) {
	scan, err := scanJsonrpcEnvelope(data)
	return jm.checkScannedResponse(scan, err, data)
}

// checkScannedResponse is CheckResponseError for a reply whose envelope is already scanned: scan
// and scanErr are what scanJsonrpcEnvelope returned for data. The batch walk calls it per element.
func (jm TendermintrpcMessage) checkScannedResponse(scan jsonrpcScanResult, scanErr error, data []byte) (hasError bool, errorMessage string) {
	hasErr, msg, resultBytes := classifyJsonrpcEnvelope(scan, scanErr, data, "Tendermint RPC")
	if hasErr || resultBytes == nil {
		return hasErr, msg
	}
	if refused, refusal := checkTendermintBroadcast(jm.Method, resultBytes); refused {
		return true, refusal
	}
	var inner TendermintMessageResponse
	if err := json.Unmarshal(resultBytes, &inner); err == nil {
		if inner.Response.Code != 0 && inner.Response.Log != "" {
			return true, common.ABCIQueryFailureMessage(inner.Response.Codespace, inner.Response.Code, inner.Response.Log)
		}
	}
	return false, ""
}

// ABCIQueryMethod is CometBFT's abci_query, whose result.response carries the application's code.
const ABCIQueryMethod = "abci_query"

// ABCIQueryFailure returns the message a failed abci_query is read by (common.ABCIQueryFailureMessage)
// when data, a reply to method, is abci_query's answer with a result.response.code other than 0, and
// false for any other reply. Such an answer is the application's no, an answer (rulebook Part IV,
// Appendix F row F2; MAG-5248 item 10), unless a chain row marks it not found or behind: the JSON-RPC
// sender reads it through the rows (CheckResponseError still files it as a failure, so the rows see
// it) and serves it as an answer, never cached, when no row says the node lacks the data.
func ABCIQueryFailure(method string, data []byte) (string, bool) {
	if method != ABCIQueryMethod {
		return "", false
	}
	response := gjson.GetBytes(data, "result.response")
	code := response.Get("code").Int()
	if !response.Exists() || code == 0 {
		return "", false
	}
	return common.ABCIQueryFailureMessage(response.Get("codespace").String(), int(code), response.Get("log").String()), true
}

// RPCError is the error object of a Tendermint JSON-RPC response, in the shape CometBFT's
// rpc/jsonrpc/types.RPCError has (the only thing the router used that module for).
type RPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    string `json:"data,omitempty"`
}

func (err RPCError) Error() string {
	const baseFormat = "RPC error %v - %s"
	if err.Data != "" {
		return fmt.Sprintf(baseFormat+": %s", err.Code, err.Message, err.Data)
	}
	return fmt.Sprintf(baseFormat, err.Code, err.Message)
}

func GetTendermintRPCError(jsonError *rpcclient.JsonError) (*RPCError, error) {
	// Guard that the jsonError exists
	//nolint
	if jsonError == nil {
		return nil, nil
	}

	var rpcError *RPCError

	errData := ""
	var ok bool

	// Make sure jsonError.Data exists
	if jsonError.Data != nil {
		errData, ok = jsonError.Data.(string)
		if !ok {
			return nil, utils.FormatError("(rpcMsg.Error.Data).(string) conversion failed", nil, utils.Attribute{Key: "data", Value: jsonError.Data})
		}
	}

	rpcError = &RPCError{
		Code:    jsonError.Code,
		Message: jsonError.Message,
		Data:    errData,
	}
	return rpcError, nil
}

func ConvertErrorToRPCError(errString string, code int) *RPCError {
	var rpcError *RPCError
	unmarshalError := json.Unmarshal([]byte(errString), &rpcError)
	if unmarshalError != nil || (rpcError.Data == "" && rpcError.Message == "") {
		utils.FormatWarning("Failed unmarshalling error tendermintrpc", unmarshalError, utils.Attribute{Key: "err", Value: errString})
		rpcError = &RPCError{
			Code:    code,
			Message: "Rpc Error",
			Data:    errString,
		}
	}
	return rpcError
}

type jsonrpcId interface {
	isJSONRPCID()
}

// JSONRPCStringID a wrapper for JSON-RPC string IDs
type JSONRPCStringID string

func (JSONRPCStringID) isJSONRPCID()      {}
func (id JSONRPCStringID) String() string { return string(id) }

// JSONRPCIntID a wrapper for JSON-RPC integer IDs
type JSONRPCIntID int

func (JSONRPCIntID) isJSONRPCID()      {}
func (id JSONRPCIntID) String() string { return fmt.Sprintf("%d", id) }

func IdFromRawMessage(rawID json.RawMessage) (jsonrpcId, error) {
	var idInterface interface{}
	err := json.Unmarshal(rawID, &idInterface)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal id from response: %w (id: %s)", err, string(rawID))
	}

	switch id := idInterface.(type) {
	case string:
		return JSONRPCStringID(id), nil
	case float64:
		// json.Unmarshal uses float64 for all numbers
		return JSONRPCIntID(int(id)), nil
	case nil:
		return jsonrpcId(nil), nil
	default:
		typ := reflect.TypeOf(id)
		return nil, fmt.Errorf("failed to unmarshal id not a string or float (id: %s, type: %v)", string(rawID), typ)
	}
}

type RPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      jsonrpcId       `json:"id,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

func ConvertTendermintMsg(rpcMsg *rpcclient.JsonrpcMessage) (*RPCResponse, error) {
	// Return an error if the message was not sent
	if rpcMsg == nil {
		return nil, ErrFailedToConvertMessage
	}
	rpcError, err := GetTendermintRPCError(rpcMsg.Error)
	if err != nil {
		return nil, err
	}

	jsonid, err := IdFromRawMessage(rpcMsg.ID)
	if err != nil {
		return nil, err
	}
	msg := &RPCResponse{
		JSONRPC: rpcMsg.Version,
		ID:      jsonid,
		Result:  rpcMsg.Result,
		Error:   rpcError,
	}

	return msg, nil
}

func ConvertToTendermintError(errString string, inputInfo []byte) string {
	var msg JsonrpcMessage
	err := json.Unmarshal(inputInfo, &msg)
	if err == nil {
		id, errId := IdFromRawMessage(msg.ID)
		if errId != nil {
			utils.FormatError("error idFromRawMessage", errId)
			return chainproxy.InternalErrorString
		}
		res, merr := json.Marshal(&RPCResponse{
			JSONRPC: msg.Version,
			ID:      id,
			Error:   ConvertErrorToRPCError(errString, chainproxy.RouterErrorCode),
		})
		if merr != nil {
			utils.FormatError("convertToTendermintError json.Marshal", merr)
			return chainproxy.InternalErrorString
		}
		return string(res)
	}
	utils.FormatError("error convertToTendermintError", err)
	return chainproxy.InternalErrorString
}
