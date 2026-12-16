package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/common"
)

// A subscribe the node refuses, and an error frame it sends on an open subscription, are node
// errors the router counts like any other (PRD §5.7; MAG-5598): each builds an error record,
// takes its verdict through the classification order (§3.2), and is counted in
// smartrouter_errors_total with source="subscription" and in relay_end. Each endpoint a failover
// walk asks that refuses is counted once; relay_end names the walk's last attempt, the one its
// upstream record keeps. Nothing else about the subscription changes: selection, retry, restore,
// teardown and the url's health stay as they were (noteSubscribeFailure scores a refusal by its
// verdict; an error frame ends the subscription with no score). Connect, upgrade and transport
// failures keep the connection rules and are not counted here.

// subscriptionNodeErrorVerdict is the order's verdict on nodeErr: the JSON-RPC error a node answered
// a subscription request with, or pushed on an open subscription. The record is the one the
// JSON-RPC reader builds from that error as a reply; the chain's policy is nil until spec rows act
// (MAG-5606).
func subscriptionNodeErrorVerdict(chainID, apiInterface, method string, isWrite bool, nodeErr *rpcclient.JsonError) *common.RouterError {
	record := common.ErrorRecord{Interface: apiInterface, Status: http.StatusOK, Text: nodeErr.Message}
	body, err := json.Marshal(struct {
		JSONRPC string               `json:"jsonrpc"`
		ID      int                  `json:"id"`
		Error   *rpcclient.JsonError `json:"error"`
	}{JSONRPC: "2.0", ID: 1, Error: nodeErr})
	if err == nil {
		if _, records := common.ReadJSONRPCReply(apiInterface, http.StatusOK, body); len(records) > 0 {
			record = records[0]
		}
	}
	verdict := common.ClassifyInOrderIn(nil, common.ChainScopeOf(chainID), record, common.ReplyContext{Method: method, IsWrite: isWrite})
	return verdict.Classified()
}

// countSubscriptionNodeError counts nodeErr in smartrouter_errors_total with source="subscription"
// and returns its verdict, for relay_end to write the same name.
func countSubscriptionNodeError(chainID, apiInterface, method string, isWrite bool, nodeErr *rpcclient.JsonError) *common.RouterError {
	routerError := subscriptionNodeErrorVerdict(chainID, apiInterface, method, isWrite, nodeErr)
	common.EmitErrorMetric(routerError, chainID, common.ErrorOrigin{APIInterface: apiInterface, Source: common.ErrorSourceSubscription})
	return routerError
}

// subscriptionRefusalObserver reads a failed subscription attempt of the node at url for a refusal of
// the router (HTTP 401, 402 or 403 on the WebSocket upgrade, gRPC 7 or 16 on a stream): the
// server's refusal path, source subscription (MAG-6269). It ignores any other error.
type subscriptionRefusalObserver func(url string, err error)

// subscriptionErrorFrameReporter writes the relay_end of an error frame a node sent on an open
// subscription: method is the subscribe method, upstream the subscription's provider.
type subscriptionErrorFrameReporter func(method, upstream string, nodeErr *rpcclient.JsonError, routerError *common.RouterError)

// setWSSubscriptionManager is the server's WebSocket subscription manager. A direct manager is
// handed the server's error-frame reporter in the same step, so a server never holds one that
// counts an error frame without writing its relay_end.
func (rpcss *RPCSmartRouterServer) setWSSubscriptionManager(manager chainlib.WSSubscriptionManager) {
	rpcss.wsSubscriptionManager = manager
	if direct, ok := manager.(*DirectWSSubscriptionManager); ok {
		// An error frame on an open subscription answers no request in flight: the manager
		// hands it here for its relay_end (MAG-5598).
		direct.SetErrorFrameReporter(rpcss.reportSubscriptionErrorFrame)
		// A refused upgrade is a refusal of the router (MAG-6269).
		direct.SetRefusalObserver(rpcss.observeSubscriptionRefusal)
	}
}

// observeSubscriptionRefusal is the server's subscriptionRefusalObserver: it reads the refusal path
// when called, so a manager wired before ServeRPCRequests builds the path reads it too.
func (rpcss *RPCSmartRouterServer) observeSubscriptionRefusal(url string, err error) {
	rpcss.refusals.observeSubscription(url, err)
}

// wireGRPCSubscriptionRefusals hands the server's gRPC subscription manager, when it has one, the
// refusal observer (MAG-6269).
func (rpcss *RPCSmartRouterServer) wireGRPCSubscriptionRefusals() {
	if rpcss.grpcSubscriptionManager != nil {
		rpcss.grpcSubscriptionManager.SetRefusalObserver(rpcss.observeSubscriptionRefusal)
	}
}

// reportSubscriptionErrorFrame is the server's subscriptionErrorFrameReporter. The frame answers no
// request in flight, so the event names no GUID: it is the subscription's provider ending it with a
// node error, one attempt that reached the client as the subscription's end.
func (rpcss *RPCSmartRouterServer) reportSubscriptionErrorFrame(method, upstream string, nodeErr *rpcclient.JsonError, routerError *common.RouterError) {
	emitRelayEnd(rpcss.buildSubscriptionErrorFrameRelayEnd(method, upstream, nodeErr, routerError))
}

func (rpcss *RPCSmartRouterServer) buildSubscriptionErrorFrameRelayEnd(method, upstream string, nodeErr *rpcclient.JsonError, routerError *common.RouterError) *relayEnd {
	end := rpcss.newRelayEnd(context.Background(), nil, time.Now(), nodeErr)
	end.selection = relayEndSelectionSubscription
	end.method = relayEndMethod(method, false)
	end.outcome = relayOutcomeNodeError
	end.servedBy = upstream
	end.errorCode = relayEndCode(routerError)
	// The text a refused subscribe's attempt writes (subscriptionAttempt): a CometBFT -32603 names
	// its reason in data.
	text := relayEndText(common.JSONRPCErrorText(nodeErr.Code, nodeErr.Message, nodeErr.Data))
	end.errorText = text
	end.attempts = relayEndAttempts{{
		upstream:         upstream,
		outcome:          attemptOutcomeNodeError,
		errorCode:        relayEndCode(routerError),
		message:          text,
		nodeCode:         nodeErr.Code,
		returnedToClient: true,
		routerError:      routerError,
	}}
	return end
}
