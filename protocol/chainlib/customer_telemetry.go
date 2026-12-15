package chainlib

import (
	"bytes"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
)

// Summarize only the returned batch. Each listener reports the same outcome
// regardless of the retry policy used to select that response.
func observeCustomerReply(data *metrics.RelayMetrics, reply *common.RelayResult) {
	if data == nil || data.Customer == nil || reply == nil {
		return
	}
	var batchError *common.RouterError
	var partial bool
	if reply.Reply != nil && (data.APIType == "jsonrpc" || data.APIType == "tendermintrpc") {
		body := bytes.TrimSpace(reply.Reply.Data)
		if len(body) > 0 && body[0] == '[' {
			successes, failures, code, message := rpcInterfaceMessages.SummarizeJSONRPCBatch(body, data.APIType == "tendermintrpc")
			if failures > 0 {
				batchError = common.ClassifyErrorIn(nil, common.ChainScopeOf(data.ChainID), common.TransportJsonRPC, code, message)
				partial = successes > 0
			}
		}
	}
	data.ObserveCustomerReply(reply, batchError, partial)
}
