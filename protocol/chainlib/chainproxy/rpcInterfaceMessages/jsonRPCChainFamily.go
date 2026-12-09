package rpcInterfaceMessages

import (
	"errors"

	"github.com/magma-Devs/smart-router/protocol/common"
)

// ErrJsonrpcBatchRefused is returned for a JSON-RPC batch the chain cannot take. Its text is what the
// client is told.
var ErrJsonrpcBatchRefused = errors.New("this chain does not accept that request inside a JSON-RPC batch; send it as a single request")

// jsonrpcChainFamilyRules is what a chain family changes about reading a JSON-RPC exchange, keyed by
// the families the error registry uses, so the JSON-RPC parser stays chain-agnostic. A family
// without an entry gets the envelope rule and accepts any batch.
var jsonrpcChainFamilyRules = map[common.ChainFamily]struct {
	responseErrorChecker func(msg *JsonrpcMessage) func(data []byte, httpStatusCode int) (hasError bool, errorMessage string)
	// batchElement reads one element of a batch reply; nil means the envelope rule.
	batchElement batchElementCheck
	checkBatch   func(msgs []JsonrpcMessage) error
}{
	common.ChainFamilyXRP: {
		responseErrorChecker: func(msg *JsonrpcMessage) func(data []byte, httpStatusCode int) (bool, string) {
			return msg.CheckXRPLResponseError
		},
		batchElement: xrplBatchElement,
		checkBatch:   checkXRPLBatch,
	},
	common.ChainFamilyStellar: {
		responseErrorChecker: func(msg *JsonrpcMessage) func(data []byte, httpStatusCode int) (bool, string) {
			return msg.CheckStellarResponseError
		},
	},
	common.ChainFamilyNEAR: {
		responseErrorChecker: func(msg *JsonrpcMessage) func(data []byte, httpStatusCode int) (bool, string) {
			return msg.CheckNEARResponseError
		},
		batchElement: nearBatchElement,
	},
}

// JsonrpcResponseErrorChecker returns the classifier for a single JSON-RPC reply on a chain of the
// given family.
func JsonrpcResponseErrorChecker(family common.ChainFamily, msg *JsonrpcMessage) func(data []byte, httpStatusCode int) (hasError bool, errorMessage string) {
	if rules, ok := jsonrpcChainFamilyRules[family]; ok && rules.responseErrorChecker != nil {
		return rules.responseErrorChecker(msg)
	}
	return msg.CheckResponseError
}

// JsonrpcBatchResponseErrorChecker selects the family's element semantics for batch replies.
func JsonrpcBatchResponseErrorChecker(family common.ChainFamily) func([]byte, int) (bool, string) {
	element := jsonrpcBatchElementCheck(family)
	return func(data []byte, _ int) (bool, string) {
		return checkResponseErrorForBatch(data, element)
	}
}

// JsonrpcBatchResponseChecker is JsonrpcBatchResponseErrorChecker's verdict together with whether the
// reply holds an element the family's rule reads as failed, a sibling's success masking it or not, from
// one walk of the reply (checkBatchResponse).
func JsonrpcBatchResponseChecker(family common.ChainFamily) func([]byte, int) (hasError bool, errorMessage string, hasFailedElement bool) {
	element := jsonrpcBatchElementCheck(family)
	return func(data []byte, _ int) (bool, string, bool) {
		return checkBatchResponse(data, element)
	}
}

func jsonrpcBatchElementCheck(family common.ChainFamily) batchElementCheck {
	if element := jsonrpcChainFamilyRules[family].batchElement; element != nil {
		return element
	}
	return jsonrpcBatchElement
}

// CheckJsonrpcBatch returns an error wrapping ErrJsonrpcBatchRefused when a chain of the given family
// cannot take this batch.
func CheckJsonrpcBatch(family common.ChainFamily, msgs []JsonrpcMessage) error {
	if rules, ok := jsonrpcChainFamilyRules[family]; ok && rules.checkBatch != nil {
		return rules.checkBatch(msgs)
	}
	return nil
}
