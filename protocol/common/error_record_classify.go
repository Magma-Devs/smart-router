package common

import (
	"bytes"
	"fmt"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// ClassifyReply is ClassifyError with the api's interface in place of the transport: the five
// interfaces reach the classifier as themselves (PRD §3.1), and the router's rows, which are kept per
// transport today, read the transport the interface folds into (ApiInterfaceToTransport). A row
// written for one interface can then be kept from another's replies without a second table.
func ClassifyReply(family ChainFamily, apiInterface string, errorCode int, message string) *RouterError {
	return ClassifyError(nil, family, ApiInterfaceToTransport(apiInterface), errorCode, message)
}

// ClassifyNodeErrorForInterface is ClassifyNodeErrorForRetry keyed by the api's interface.
func ClassifyNodeErrorForInterface(family ChainFamily, apiInterface string, errorCode int, message string) NodeErrorClassification {
	return nodeErrorClassificationOf(ClassifyReply(family, apiInterface, errorCode, message))
}

// ApplyNodeErrorClassificationForInterface is ApplyNodeErrorClassification keyed by the api's
// interface, and records the reply the flags were derived from.
func (rr *RelayResult) ApplyNodeErrorClassificationForInterface(family ChainFamily, apiInterface string, errorCode int, message string) {
	if rr == nil {
		return
	}
	rr.applyClassification(ClassifyNodeErrorForInterface(family, apiInterface, errorCode, message))
}

// ClassifyRecord classifies an error record through the router's own rows, giving them the inputs
// they read today (PRD §3.1: "router rows keep the inputs they read today"), so a reply classified
// through its record keeps its verdict:
//
//   - JSON-RPC and Tendermint RPC rows read the body's error code when it is an integer, else the
//     HTTP status, and the text as the readers write it (JSONRPCErrorText: an internal error's string
//     data after its message) with the status put back ahead of it under a non-2xx ("HTTP 503: "),
//     as the direct sender writes it for the status rows (classifyJSONRPCNodeError, MAG-1666). The
//     record itself keeps the text clean: the status is its own field (§3.2);
//   - REST and gRPC rows read the status (the HTTP status; the gRPC status code, GRPCCode, also
//     under a gateway's HTTP status) as the code and the text as is: a REST body's code reaches only
//     the chain's spec rows;
//   - GraphQL rows read the HTTP status; the interface's own rows (OwnClassification, MAG-5121)
//     decide before this is asked, as today.
func ClassifyRecord(family ChainFamily, record ErrorRecord) *RouterError {
	return ClassifyRecordIn(FamilyScope(family), record)
}

// ClassifyRecordIn is ClassifyRecord in the chain's scope, as ClassifyErrorIn is ClassifyError's: a
// caller that knows the chain passes ChainScopeOf, so a chain of another family that serves EVM
// JSON-RPC reads the EVM node software's rows.
func ClassifyRecordIn(scope ChainScope, record ErrorRecord) *RouterError {
	transport, code, message := routerRowInputs(record)
	return ClassifyErrorIn(nil, scope, transport, code, message)
}

// routerRowInputs are the transport, code and message the router's own rows read from record, as
// ClassifyRecord describes.
func routerRowInputs(record ErrorRecord) (TransportType, int, string) {
	transport := ApiInterfaceToTransport(record.Interface)
	code := record.Status
	if transport == TransportGRPC && record.GRPCCode != 0 {
		code = record.GRPCCode
	}
	message := record.Text
	if transport == TransportJsonRPC {
		if bodyCode, ok := record.IntCode(); ok {
			if bodyCode != 0 {
				code = bodyCode
			}
			// The rows read an error object's text as the JSON-RPC readers write it: CometBFT's
			// reason for an internal error, a string error.data, after the message (#794).
			if detail, ok := DecodeJSONDocument(record.Detail); ok {
				message = JSONRPCErrorText(bodyCode, message, detail)
			}
		}
		if record.Status != 0 && !IsSuccessStatus(record.Status) {
			message = fmt.Sprintf("HTTP %d: %s", record.Status, message)
		}
	}
	return transport, code, message
}

// JSONRPCBatchRateLimit is the rate limit a JSON-RPC batch reply stands for when every element of it
// is one: an error that, read on its own by its own code and message (ClassifyRecord), is a retryable
// rate limit. It returns that verdict, or nil for a reply that is no batch, an empty batch, and a
// batch with an answer, an element with no integer code or an element that is no rate limit in it.
//
// A batch reply carries no one code for the rows to read: ExtractJSONRPCErrorCode reads none from an
// array, and the readers join the elements' messages with their codes dropped. A gateway over its
// limit refuses every element of a batch, with a 429 mirrored into each or a code of its own (Ankr's
// -32090), and those codes decide a rate limit, not the words (MAG-5487). A batch one of whose
// elements was answered or failed otherwise is no proof the upstream refused it, and keeps the
// verdict its joined text gets.
func JSONRPCBatchRateLimit(family ChainFamily, apiInterface string, status int, body []byte) *RouterError {
	trimmed := bytes.TrimLeft(body, " \t\r\n")
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return nil
	}
	doc, ok := DecodeJSONDocument(body)
	if !ok {
		return nil
	}
	elements, _ := doc.([]any)
	var verdict *RouterError
	for _, element := range elements {
		object, isObject := element.(map[string]any)
		if !isObject {
			return nil
		}
		record, isError := jsonRPCErrorRecord(apiInterface, status, object)
		if !isError {
			return nil
		}
		classified := ClassifyRecord(family, record)
		if classified == nil || !classified.Retryable || !classified.SubCategory.IsRateLimit() {
			return nil
		}
		if verdict == nil {
			verdict = classified
		}
	}
	return verdict
}

// RecordInterfaceOf is the api interface a classifier transport stands for when a reader knows only
// the transport: jsonrpc for TransportJsonRPC, rest for TransportREST, grpc for TransportGRPC. The
// legacy fixtures and a few readers (the subscription managers) carry the transport only.
func RecordInterfaceOf(transport TransportType) string {
	switch transport {
	case TransportREST:
		return spectypes.APIInterfaceRest
	case TransportGRPC:
		return spectypes.APIInterfaceGrpc
	default:
		return spectypes.APIInterfaceJsonRPC
	}
}
