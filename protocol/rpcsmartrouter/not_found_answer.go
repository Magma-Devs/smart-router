package rpcsmartrouter

import (
	"bytes"
	"errors"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// notFoundAnswerInStatusError returns the upstream's status error when err is a stateless single
// read's failure on a JSON-RPC 5xx whose body is a not-found the not-found rule treats as the answer
// (rulebook R-F), and nil for anything else: one of bitcoind's -5 transaction and block not-founds
// (common.IsNotFoundAnswer, MAG-4448), or a not-found row (common.IsNotFoundRow, MAG-5279), such as
// Solana's -32009. A well-formed JSON-RPC error is read by its code and message whatever the
// HTTP status (rulebook Part I section 1, "Which decides the class"), and bitcoind answers every
// error to a JSON-RPC 1.0 request with HTTP 500; the same reply inside a 200 (bitcoind 28 and later,
// to a JSON-RPC 2.0 request) already reaches the processor as the node's reply. A body with no
// JSON-RPC error code is not one: a gateway's page under a 5xx is decided by its status. The verdict
// err carries is the body's: every not-found verdict is retryable (retryVerdict).
func notFoundAnswerInStatusError(err error, family common.ChainFamily, selection relaycore.Selection, chainMessage chainlib.ChainMessage) *routersession.HTTPStatusError {
	if err == nil || selection != relaycore.Stateless || chainMessage == nil || chainMessage.IsBatch() {
		return nil
	}
	var httpErr *routersession.HTTPStatusError
	if !errors.As(err, &httpErr) || httpErr == nil || len(httpErr.Body) == 0 {
		return nil
	}
	code, verdict := common.ExtractJSONRPCErrorCode(httpErr.Body), common.AsRouterError(err)
	if code == 0 || !(common.IsNotFoundAnswer(family, code, verdict) || common.IsNotFoundRow(verdict)) {
		return nil
	}
	return httpErr
}

// notFoundNodeReply is result carrying the node's not-found reply that httpErr holds, as the direct
// sender files a node error inside a 2xx: the body with its secrets withheld (MAG-4863), the status,
// the upstream's content type, and the verdict's flags. The relay processor then reads it as the
// node's answer, so the client gets that status and body when no provider has the data, and the
// request counts as a success.
func notFoundNodeReply(result common.RelayResult, httpErr *routersession.HTTPStatusError, verdict *common.RouterError, connection routersession.DirectRPCConnection) *common.RelayResult {
	reply := &pairingtypes.RelayReply{Data: bytes.Clone(httpErr.Body)}
	redactNodeReply(reply)
	if httpErr.ContentType != "" {
		reply.Metadata = append(reply.Metadata, pairingtypes.Metadata{Name: "Content-Type", Value: httpErr.ContentType})
	}
	if connection != nil {
		reply.Metadata = append(reply.Metadata, pairingtypes.Metadata{Name: common.RELAY_PROTOCOL_HEADER_NAME, Value: string(connection.GetProtocol())})
	}
	result.Reply = reply
	result.StatusCode = httpErr.StatusCode
	result.IsNodeError = true
	result.ApplyRouterErrorClassification(verdict)
	return &result
}

// notFoundAnswered reports whether an attempt of a stateless read ended on a not-found the not-found
// rule treats as the answer (rulebook R-F): one of the answers the relay processor counts in
// relaycore.ResultsSummary.NotFoundAnswers, read here from the attempt's own reply. Such an answer
// settles the faults held for the read's other providers, as an answer with data does
// (readFaultHolder.answer, MAG-6332): the read ends on it or on a later answer, either way answered.
//
//   - a not-found an upstream's 5xx carried (inStatusError, notFoundAnswerInStatusError);
//   - a node error its sender marked a not-found answer (common.RelayResult.IsNotFoundAnswer: a null
//     Sui transaction looked up by its digest, a JSON-RPC null for a block named by its number);
//   - a JSON-RPC or Tendermint RPC node error that is a not-found row or one of bitcoind's -5
//     not-founds (common.JSONRPCErrorNotFound), or, for a batch, every element of which is one
//     (common.JSONRPCBatchNotFound).
//
// A not-found that declares no not-found reason (NODE_DATA_NOT_HELD, CHAIN_BLOCK_NOT_FOUND outside
// bitcoind's -5, a C3 behind or pruned row) is not one: that provider could not serve the read, which
// goes on to another, as a fault's does.
func notFoundAnswered(scope common.ChainScope, apiInterface string, selection relaycore.Selection, chainMessage chainlib.ChainMessage, err error, inStatusError *routersession.HTTPStatusError, result *common.RelayResult) bool {
	if selection != relaycore.Stateless || !isReadRequest(chainMessage) {
		return false
	}
	if inStatusError != nil {
		return true
	}
	if err != nil || result == nil || !result.IsNodeError || result.Reply == nil {
		return false
	}
	if result.IsNotFoundAnswer {
		return true
	}
	if apiInterface != spectypes.APIInterfaceJsonRPC && apiInterface != spectypes.APIInterfaceTendermintRPC {
		return false
	}
	if chainMessage.IsBatch() {
		return common.JSONRPCBatchNotFound(scope, apiInterface, result.StatusCode, result.Reply.Data)
	}
	return common.JSONRPCErrorNotFound(scope, apiInterface, result.StatusCode, result.Reply.Data)
}
