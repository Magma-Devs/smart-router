package rpcsmartrouter

import (
	"bytes"
	"errors"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
)

// notFoundAnswerInStatusError returns the upstream's status error when err is a stateless single
// read's failure on a JSON-RPC 5xx whose body is a not-found the not-found rule treats as the answer
// (common.IsNotFoundAnswer; rulebook R-F, MAG-4448), and nil for anything else. bitcoind answers a
// JSON-RPC 1.0 request's not-found with HTTP 500, and the same reply inside a 200 (bitcoind 28 and
// later, to a JSON-RPC 2.0 request) already reaches the processor as the node's reply. The verdict
// err carries is the body's: every not-found verdict is retryable (retryVerdict).
func notFoundAnswerInStatusError(err error, family common.ChainFamily, selection relaycore.Selection, chainMessage chainlib.ChainMessage) *routersession.HTTPStatusError {
	if err == nil || selection != relaycore.Stateless || chainMessage == nil || chainMessage.IsBatch() {
		return nil
	}
	var httpErr *routersession.HTTPStatusError
	if !errors.As(err, &httpErr) || httpErr == nil || len(httpErr.Body) == 0 {
		return nil
	}
	if !common.IsNotFoundAnswer(family, common.ExtractJSONRPCErrorCode(httpErr.Body), common.AsRouterError(err)) {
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
