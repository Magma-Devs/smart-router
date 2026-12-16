package chainlib

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/goccy/go-json"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/websocket/v2"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

const (
	SEP = "&"
	// ethCallArchiveBlockDepth: an eth_call targeting a block deeper than this many blocks
	// behind the head is routed to archive (most full nodes prune state past ~128 blocks).
	ethCallArchiveBlockDepth = 126
)

var MaximumNumberOfParallelWebsocketConnectionsPerIp int64 = 0

type JsonRPCChainParser struct {
	BaseChainParser
}

// NewJrpcChainParser creates a new instance of JsonRPCChainParser
func NewJrpcChainParser() (chainParser *JsonRPCChainParser, err error) {
	parser := &JsonRPCChainParser{}
	parser.skipWebsocketVerification = SkipWebsocketVerificationDefault
	return parser, nil
}

func (apip *JsonRPCChainParser) getApiCollection(connectionType, internalPath, addon string) (*spectypes.ApiCollection, error) {
	if apip == nil {
		return nil, errors.New("ChainParser not defined")
	}
	return apip.BaseChainParser.getApiCollection(connectionType, internalPath, addon)
}

func (apip *JsonRPCChainParser) getSupportedApi(name, connectionType string, internalPath string) (*ApiContainer, error) {
	// Guard that the JsonRPCChainParser instance exists
	if apip == nil {
		return nil, errors.New("ChainParser not defined")
	}
	apiKey := ApiKey{Name: name, ConnectionType: connectionType, InternalPath: internalPath}
	return apip.BaseChainParser.getSupportedApi(apiKey)
}

func (apip *JsonRPCChainParser) CraftMessage(parsing *spectypes.ParseDirective, connectionType string, craftData *CraftData, metadata []pairingtypes.Metadata) (ChainMessageForSend, error) {
	if craftData != nil {
		return parseCraftedJsonrpcMessage(apip, craftData, metadata)
	}

	msg := newCraftedJsonrpcMessage(parsing.ApiName, metadata)
	apiCont, err := apip.getSupportedApi(parsing.ApiName, connectionType, "")
	if err != nil {
		return nil, err
	}
	apiCollection, err := apip.getApiCollection(connectionType, apiCont.collectionKey.InternalPath, apiCont.collectionKey.Addon)
	if err != nil {
		return nil, err
	}
	return apip.newChainMessage(apiCont.api, spectypes.NOT_APPLICABLE, nil, &msg, apiCollection, false), nil
}

// this func parses message data into chain message object
func (apip *JsonRPCChainParser) ParseMsg(url string, data []byte, connectionType string, metadata []pairingtypes.Metadata, extensionInfo extensionslib.ExtensionInfo) (ChainMessage, error) {
	// Guard that the JsonRPCChainParser instance exists
	if apip == nil {
		return nil, errors.New("JsonRPCChainParser not defined")
	}

	// connectionType is currently only used in rest API.
	// Unmarshal request
	// A body that is JSON but no request, an empty batch, a request with no method and a batch no
	// request of which names one are refused here, before any provider is asked (parseJsonRPCRequests,
	// MAG-5247). An element that names no method beside one that does is relayed (Part I R-A).
	msgs, isBatch, err := parseJsonRPCRequests(data)
	internalPath := ""
	if apip.isValidInternalPath(url) {
		internalPath = url
	} else if !apip.hasRootBaseCollection(connectionType) {
		// A request on no path of a spec that serves one internal path and no root goes to that path
		// (Part I R-C: "a one-path spec forwards it to that path"). A method the spec lists already
		// went there; a method it does not list now does too, as a read (section 1, "Unknown methods").
		if served := apip.baseCollectionPaths(connectionType); len(served) == 1 {
			internalPath = served[0]
		}
	}
	if err != nil {
		// A refused body still states the outcome of each write it names (parseJsonRPCRequests).
		return nil, apip.withRequestWrites(err, msgs, connectionType, internalPath)
	}
	// Check batch size limit
	if MaxBatchRequestSize > 0 && len(msgs) > MaxBatchRequestSize {
		return nil, apip.withRequestWrites(utils.FormatWarning("batch request size exceeded", ErrBatchRequestSizeExceeded,
			utils.LogAttr("batchSize", len(msgs)),
			utils.LogAttr("maxAllowed", MaxBatchRequestSize),
		), msgs, connectionType, internalPath)
	}
	if isBatch {
		if err := rpcInterfaceMessages.CheckJsonrpcBatch(apip.chainFamily(), msgs); err != nil {
			return nil, apip.withRequestWrites(utils.FormatWarning("JSON-RPC batch refused", err, utils.LogAttr("batchSize", len(msgs))), msgs, connectionType, internalPath)
		}
	}
	walk, err := apip.BaseChainParser.walkRPCMessages(msgs, connectionType, internalPath, metadata, isBatch, true, &extensionInfo)
	if err != nil {
		if errors.Is(err, common.APINotSupportedError) {
			// A method the spec does not list is relayed as a Default- api on any path a collection
			// serves (Part I section 1, "Unknown methods"), so the walk only misses a collection for one
			// sent on no path of a spec whose collections sit on more than one: it matches no single
			// internal path, refused with the paths that are served (R-C).
			return nil, &JSONRPCPathNotServedError{Served: apip.baseCollectionPaths(connectionType), err: err}
		}
		return nil, err
	}
	api, apiCollection := walk.api, walk.collection
	latestRequestedBlock, earliestRequestedBlock := walk.latest, walk.earliest
	blockHashes, parsedDefault := walk.hashes, walk.usedDefault

	var nodeMsg *baseChainMessageContainer
	if len(msgs) == 1 && !isBatch {
		nodeMsg = apip.newChainMessage(api, latestRequestedBlock, blockHashes, &msgs[0], apiCollection, parsedDefault)
		// A single request has no earliest of its own unless its parsers read a range lower bound
		// (trace_filter's fromBlock); then the archive rule must judge the range on it.
		if earliestRequestedBlock != latestRequestedBlock {
			nodeMsg.earliestRequestedBlock = earliestRequestedBlock
		}
	} else {
		nodeMsg, err = apip.newBatchChainMessage(api, latestRequestedBlock, earliestRequestedBlock, blockHashes, msgs, apiCollection, parsedDefault, apip.jsonrpcBatchBaseMessage(metadata, apiCollection))
		if err != nil {
			return nil, err
		}
	}
	// The cache never writes the request as final when the fold left an element out (MAG-4650).
	nodeMsg.blocklessElement = walk.blockless
	nodeMsg.batchElements = walk.elements
	apip.BaseChainParser.ExtensionParsing(apiCollection.CollectionData.AddOn, nodeMsg, extensionInfo)
	return nodeMsg, nil
}

func (apip *JsonRPCChainParser) newBatchChainMessage(serviceApi *spectypes.Api, requestedBlock int64, earliestRequestedBlock int64, requestedBlockHashes []string, msgs []rpcInterfaceMessages.JsonrpcMessage, apiCollection *spectypes.ApiCollection, usedDefaultValue bool, baseMessage chainproxy.BaseMessage) (*baseChainMessageContainer, error) {
	return newRPCBatchChainMessage(serviceApi, requestedBlock, earliestRequestedBlock, requestedBlockHashes, msgs, apiCollection, usedDefaultValue, baseMessage, rpcInterfaceMessages.JsonrpcBatchResponseErrorChecker(apip.chainFamily()), rpcInterfaceMessages.JsonrpcBatchResponseChecker(apip.chainFamily()), nil)
}

func (apip *JsonRPCChainParser) newChainMessage(serviceApi *spectypes.Api, requestedBlock int64, requestedBlockHashes []string, msg *rpcInterfaceMessages.JsonrpcMessage, apiCollection *spectypes.ApiCollection, usedDefaultValue bool) *baseChainMessageContainer {
	return newSingleChainMessage(serviceApi, apiCollection, requestedBlock, requestedBlockHashes, msg, rpcInterfaceMessages.JsonrpcResponseErrorChecker(apip.chainFamily(), msg), usedDefaultValue)
}

// jsonrpcBatchBaseMessage is the header part of a JSON-RPC or Tendermint batch, which goes to the
// node as one request: the request's headers as the spec lets them through for the batch's
// collection (MAG-3079). NewBatchMessage keeps only each element's method, params and id, so the
// batch carries headers only if they are set on it.
func (bcp *BaseChainParser) jsonrpcBatchBaseMessage(metadata []pairingtypes.Metadata, apiCollection *spectypes.ApiCollection) chainproxy.BaseMessage {
	headers, _, _ := bcp.HandleHeaders(metadata, apiCollection, spectypes.Header_pass_send)
	settingHeaderDirective, _, _ := bcp.GetParsingByTag(spectypes.FUNCTION_TAG_SET_LATEST_IN_METADATA)
	return jsonrpcBaseMessage(headers, settingHeaderDirective)
}

// jsonrpcBaseMessage is the header part of a JSON-RPC or Tendermint request: the headers the spec
// lets through (HandleHeaders) and its latest-block header directive. An empty header list is kept
// nil, which is what every JSON-RPC and Tendermint request carried before MAG-3079: the cache key
// marshals nil and empty differently ("null" against "[]"), so an empty list would move the key of
// every request on a chain whose spec declares no header, which is every chain today.
func jsonrpcBaseMessage(headers []pairingtypes.Metadata, latestBlockHeaderSetter *spectypes.ParseDirective) chainproxy.BaseMessage {
	if len(headers) == 0 {
		headers = nil
	}
	return chainproxy.BaseMessage{Headers: headers, LatestBlockHeaderSetter: latestBlockHeaderSetter}
}

// SetSpec sets the spec for the JsonRPCChainParser
func (apip *JsonRPCChainParser) SetSpec(spec spectypes.Spec) {
	// Guard that the JsonRPCChainParser instance exists
	if apip == nil {
		return
	}

	// Add a read-write lock to ensure thread safety
	apip.rwLock.Lock()
	defer apip.rwLock.Unlock()

	// extract server and tagged apis from spec
	internalPaths, serverApis, taggedApis, apiCollections, headers, verifications := getServiceApis(spec, spectypes.APIInterfaceJsonRPC)
	apip.BaseChainParser.Construct(spec, internalPaths, taggedApis, serverApis, apiCollections, headers, verifications)
}

// ChainBlockStats returns block stats from spec
// (spec.AllowedBlockLagForQosSync, spec.AverageBlockTime, spec.BlockDistanceForFinalizedData)
func (apip *JsonRPCChainParser) ChainBlockStats() (allowedBlockLagForQosSync int64, averageBlockTime time.Duration, blockDistanceForFinalizedData, blocksInFinalizationProof uint32) {
	// Guard that the JsonRPCChainParser instance exists
	if apip == nil {
		return 0, 0, 0, 0
	}

	// Acquire read lock
	apip.rwLock.RLock()
	defer apip.rwLock.RUnlock()

	// Convert average block time from int64 -> time.Duration
	averageBlockTime = time.Duration(apip.spec.AverageBlockTime) * time.Millisecond

	// Return allowedBlockLagForQosSync, averageBlockTime, blockDistanceForFinalizedData from spec
	return apip.spec.AllowedBlockLagForQosSync, averageBlockTime, apip.spec.BlockDistanceForFinalizedData, apip.spec.BlocksInFinalizationProof
}

type JsonRPCChainListener struct {
	chainListenerBase
	wsListenerBase
}

// NewJrpcChainListener creates a new instance of JsonRPCChainListener
func NewJrpcChainListener(ctx context.Context, listenEndpoint *routersession.RPCEndpoint,
	relaySender RelaySender, healthReporter HealthReporter,
	rpcConsumerLogs *metrics.RPCConsumerLogs,
	refererData *RefererData,
	wsSubscriptionManager WSSubscriptionManager,
) (chainListener *JsonRPCChainListener) {
	return &JsonRPCChainListener{
		chainListenerBase: chainListenerBase{
			endpoint:       listenEndpoint,
			relaySender:    relaySender,
			healthReporter: healthReporter,
			logger:         rpcConsumerLogs,
		},
		wsListenerBase: newWSListenerBase(refererData, wsSubscriptionManager),
	}
}

// Serve http server for JsonRPCChainListener
func (apil *JsonRPCChainListener) Serve(ctx context.Context, cmdFlags common.ConsumerCmdFlags) {
	// Guard that the JsonRPCChainListener instance exists
	if apil == nil {
		return
	}
	// Setup HTTP Server
	// true: this listener registers a GET catch-all that upgrades, so the health
	// route may hand an upgrade on its own path past the health handler.
	// A DELETE goes on to this listener's own refusal below (MAG-4524). What the web framework
	// refuses, and the 405s below, are answered with the router's JSON-RPC error (MAG-5247).
	app := createAndSetupBaseAppListener(cmdFlags, apil.endpoint.HealthCheckPath, apil.healthReporter, true, jsonRPCListenerOptions(cmdFlags, apil.endpoint.ChainID))
	refuseUnknownMethodsJSONRPC(app, cmdFlags, apil.endpoint.ChainID, jsonRPCServedMethods)
	refuseOtherFaviconMethodsJSONRPC(app)

	// ConnectionType POST: ParseMsg needs it to find the subscription method in the spec.
	wsUpgradeMiddleware, websocketCallbackWithDappID := apil.websocketRoutes(ctx, app, &apil.chainListenerBase, cmdFlags, "jsonrpc", fiber.MethodPost, jsonRPCServedMethods, jsonRPCFailedRelay)

	chainID := apil.endpoint.ChainID
	app.Post("/*", apil.relayHTTP(httpRelaySpec{
		testMode:    common.IsTestMode(ctx),
		debugRelays: cmdFlags.DebugRelays,
		request: func(fiberCtx *fiber.Ctx) httpRelayRequest {
			path := "/" + fiberCtx.Params("*")
			return httpRelayRequest{
				path: path, url: path, body: string(fiberCtx.Body()), connectionType: http.MethodPost,
				logMethod: "POST", logPath: fiberCtx.Request().URI().String(),
			}
		},
		logReceived: func(ctx context.Context, guid uint64, msgSeed, dappID string, req httpRelayRequest, headers []pairingtypes.Metadata) {
			utils.FormatDebug("Consumer received a new JSON-RPC request", receivedAttrs(ctx, guid,
				utils.LogAttr("path", req.path),
				utils.LogAttr("seed", msgSeed),
				utils.LogAttr("body", req.loggedBody),
				utils.LogAttr("dappID", dappID),
				utils.LogAttr("headers", common.RedactMetadata(headers)),
			)...)
		},
		logModule: "jsonrpc http",
		failed:    jsonRPCFailedRelay,
		replyBody: func(data []byte) []byte {
			return checkUTXOResponseAndFixReply(chainID, data)
		},
	}))
	// A caller that guesses the bare endpoint URL (wss://host/) sends a GET
	// carrying the upgrade headers — the ws/wss scheme never reaches the server,
	// so that header is the only signal. Serve any such GET from the handler
	// /ws and /websocket already use; a GET without it still answers 405.
	app.Get("/*", func(fiberCtx *fiber.Ctx) error {
		if !websocket.IsWebSocketUpgrade(fiberCtx) {
			// Registering a GET route means fiber stops reaching its own
			// method-mismatch path, and that path is what used to attach Allow to
			// the 405. RFC 9110 §15.5.6 requires the header on a 405, so set it
			// here or the answer silently loses it. POST is the value fiber
			// produced before: it is the only non-upgrade method this listener
			// serves on /*, registered directly above.
			fiberCtx.Set(fiber.HeaderAllow, fiber.MethodPost)
			return fiber.ErrMethodNotAllowed
		}
		return fiberCtx.Next()
	}, wsUpgradeMiddleware, websocketCallbackWithDappID)
	// A DELETE, a PUT, a PATCH, a TRACE and a CONNECT are refused the way a GET without an upgrade
	// is: 405 and Allow: POST, the only method this listener serves outside the upgrade, at any path
	// (MAG-4524; rulebook Part IV, section 1). Left to fiber, they got an Allow of every method with a
	// route (GET, HEAD, POST), and a GET is served only as an upgrade. It is a Use handler,
	// not routes for these methods: fiber builds a 405's Allow from the routes of the other methods,
	// so such routes would show up in each other's Allow, and Use handlers are left out of it.
	app.Use("/*", func(fiberCtx *fiber.Ctx) error {
		switch fiberCtx.Method() {
		case fiber.MethodDelete, fiber.MethodPut, fiber.MethodPatch, fiber.MethodTrace, fiber.MethodConnect:
			fiberCtx.Set(fiber.HeaderAllow, fiber.MethodPost)
			return fiber.ErrMethodNotAllowed
		}
		return fiberCtx.Next()
	})

	apil.listen(ctx, app)
}

type JrpcChainProxy struct {
	BaseChainProxy
	conn *chainproxy.Connector
	// flattenXRPLParams is set for an XRP Ledger node over a WebSocket url. rippled and Clio read a
	// WebSocket request's fields from its top level and ignore a nested "params", so a call sends
	// its one params object as top-level fields, as WebSocketDirectRPCConnection does (MAG-5452).
	// Boot and epoch verification reach a node through this proxy, not through that connection.
	flattenXRPLParams bool
}

func NewJrpcChainProxy(ctx context.Context, nConns uint, rpcProviderEndpoint routersession.RPCProviderEndpoint, chainParser ChainParser) (ChainProxy, error) {
	if err := requireNodeUrl(rpcProviderEndpoint); err != nil {
		return nil, err
	}
	_, averageBlockTime, _, _ := chainParser.ChainBlockStats()

	// look for the first node url that has no internal path, otherwise take first node url
	nodeUrl := rpcProviderEndpoint.NodeUrls[0]

	cp := &JrpcChainProxy{
		BaseChainProxy: BaseChainProxy{
			averageBlockTime: averageBlockTime,
			NodeUrl:          nodeUrl,
			ErrorHandler:     newNodeErrorHandler(common.TransportJsonRPC, rpcProviderEndpoint.ChainID, rpcProviderEndpoint.ApiInterface).forNode(rpcProviderEndpoint.Name, rpcProviderEndpoint.NodeUrls[0].Url),
			ChainID:          rpcProviderEndpoint.ChainID,
		},
		conn:              nil,
		flattenXRPLParams: common.GetChainFamilyOrDefault(rpcProviderEndpoint.ChainID) == common.ChainFamilyXRP && IsWebSocketURL(nodeUrl.Url),
	}

	validateEndpoints(rpcProviderEndpoint.NodeUrls, spectypes.APIInterfaceJsonRPC)

	return cp, cp.start(ctx, nConns, nodeUrl)
}

func (cp *JrpcChainProxy) start(ctx context.Context, nConns uint, nodeUrl common.NodeUrl) error {
	conn, err := chainproxy.NewConnector(ctx, nConns, nodeUrl)
	if err != nil {
		isWs, parseErr := IsUrlWebSocket(nodeUrl.Url)
		if parseErr == nil && isWs {
			newUrl := strings.TrimSuffix(nodeUrl.Url, "/") + "/ws"
			originalUrl := nodeUrl.Url
			utils.FormatWarning("Failed creating connector for ws, trying to create with /ws path", metrics.NodeError(err, "", nodeUrl.Url),
				utils.LogAttr("endpoint", metrics.NodeLogName("", nodeUrl.Url)), utils.LogAttr("newEndpoint", metrics.NodeLogName("", newUrl)))
			nodeUrl.Url = newUrl
			conn, newConnErr := chainproxy.NewConnector(ctx, nConns, nodeUrl)
			if newConnErr == nil {
				cp.conn = conn
				return nil
			}
			nodeUrl.Url = originalUrl
		}
		return err
	}

	cp.conn = conn
	return nil
}

// callContext sends one call over rpc. On an XRP Ledger WebSocket url (flattenXRPLParams) a call
// with one params object sends that object's fields at the top level of the message; every other
// call goes out as CallContext builds it.
func (cp *JrpcChainProxy) callContext(ctx context.Context, rpc *rpcclient.Client, id []byte, method string, params interface{}, isJsonRPC, strict bool) (*rpcclient.JsonrpcMessage, error) {
	if cp.flattenXRPLParams {
		if fields, ok := rpcInterfaceMessages.FlattenXRPLWebSocketParams(params); ok {
			return rpc.CallContextFlat(ctx, id, method, fields)
		}
	}
	return rpc.CallContext(ctx, id, method, params, isJsonRPC, strict)
}

func (cp *JrpcChainProxy) sendBatchMessage(ctx context.Context, nodeMessage *rpcInterfaceMessages.JsonrpcBatchMessage, chainMessage ChainMessageForSend) (relayReply *RelayReplyWrapper, err error) {
	rpc, err := cp.conn.GetRpc(ctx, true)
	if err != nil {
		return nil, err
	}
	defer cp.conn.ReturnRpc(rpc)
	defer applyRPCHeaders(rpc, nodeMessage.GetHeaders())()
	// set context with timeout
	connectCtx, cancel := cp.CapTimeoutForSend(ctx, chainMessage)
	defer cancel()

	cp.NodeUrl.SetIpForwardingIfNecessary(ctx, rpc.SetHeader)
	batch := nodeMessage.GetBatch()
	err = rpc.BatchCallContext(connectCtx, batch, nodeMessage.GetDisableErrorHandling())
	if err != nil {
		// Validate if the error is related to the provider connection to the node or it is a valid error
		// in case the error is valid (e.g. bad input parameters) the error will return in the form of a valid error reply
		if parsedError := cp.HandleNodeError(ctx, err); parsedError != nil {
			return nil, parsedError
		}
		return nil, err
	}

	// Convert and release memory immediately to prevent OOM on large responses
	// keeping all responses in batch[].Result causes 4x memory duplication:
	//   1. HTTP response buffer
	//   2. Decoded JsonrpcMessage.Result (RawMessage)
	//   3. batch[].Result (stored reference)
	//   4. Final marshaled output
	// By releasing batch[].Result immediately after conversion, we reduce peak memory usage.
	replyMsgs := make([]rpcInterfaceMessages.JsonrpcMessage, len(batch))
	for idx := range batch {
		// convert them because batch elements can't be marshaled back to the user, they are missing tags and fields
		replyMsgs[idx], err = rpcInterfaceMessages.ConvertBatchElement(batch[idx])
		if err != nil {
			return nil, err
		}
		// Release the large Result field immediately after conversion to allow GC
		batch[idx].Result = nil
	}

	retData, err := json.Marshal(replyMsgs)
	if err != nil {
		return nil, err
	}
	// Clear replyMsgs Result fields after successful marshaling to release memory
	for idx := range replyMsgs {
		replyMsgs[idx].Result = nil
	}

	reply := &RelayReplyWrapper{
		StatusCode: http.StatusOK, // status code is used only for rest at the moment

		RelayReply: &pairingtypes.RelayReply{
			Data: retData,
		},
	}
	return reply, nil
}

func (cp *JrpcChainProxy) SendNodeMsg(ctx context.Context, chainMessage ChainMessageForSend) (relayReply *RelayReplyWrapper, err error) {
	rpcInputMessage := chainMessage.GetRPCMessage()
	nodeMessage, ok := rpcInputMessage.(*rpcInterfaceMessages.JsonrpcMessage)
	if !ok {
		// this could be a batch message
		batchMessage, ok := rpcInputMessage.(*rpcInterfaceMessages.JsonrpcBatchMessage)
		if !ok {
			return nil, utils.FormatError("invalid message type in jsonrpc failed to cast JsonrpcMessage or JsonrpcBatchMessage from chainMessage", nil, traceAttrs(ctx, utils.Attribute{Key: "rpcMessage", Value: rpcInputMessage})...)
		}
		return cp.sendBatchMessage(ctx, batchMessage, chainMessage)
	}

	rpcMessage, err := cp.callNodeRPC(ctx, chainMessage, nodeMessage.ID, nodeMessage.Method, nodeMessage.Params, nodeMessage.GetHeaders(), true, nodeMessage.GetDisableErrorHandling(),
		utils.LogAttr("endpoint", metrics.NodeLogName("", cp.NodeUrl.Url)))
	if err != nil {
		return nil, err
	}

	var replyMsg *rpcInterfaceMessages.JsonrpcMessage
	replyMsg, err = rpcInterfaceMessages.ConvertJsonRPCMsg(rpcMessage)
	if err != nil {
		return nil, utils.FormatError("jsonRPC error", err, traceAttrs(ctx)...)
	}

	err = cp.ValidateRequestAndResponseIds(nodeMessage.ID, replyMsg.ID)
	if err != nil {
		// When there's a response error (e.g., "Apikey is expired"), the node may return
		// an empty/invalid ID, causing ID mismatch. Include the response error to clarify the root cause.
		responseError := ""
		if replyMsg.Error != nil {
			responseError = replyMsg.Error.Message
		}
		return nil, utils.FormatError("jsonRPC ID mismatch error", err, traceAttrs(ctx,
			utils.Attribute{Key: "nodeMessageRequestId", Value: nodeMessage.ID},
			utils.Attribute{Key: "responseId", Value: rpcMessage.ID},
			utils.Attribute{Key: "responseError", Value: responseError},
			utils.Attribute{Key: "reply", Value: replyMsg},
			utils.Attribute{Key: "request", Value: nodeMessage},
		)...)
	}

	// Release rpcMessage's Result after all references to it are complete
	rpcMessage.Result = nil

	retData, err := json.Marshal(replyMsg)
	if err != nil {
		return nil, err
	}

	reply := &RelayReplyWrapper{
		StatusCode: http.StatusOK, // status code is used only for rest at the moment

		RelayReply: &pairingtypes.RelayReply{
			Data: retData,
		},
	}

	// Clear replyMsg's Result after all references to it are complete
	replyMsg.Result = nil

	return reply, err
}

// Shutdown stops accepting new connections, drains in-flight HTTP requests,
// and then waits for active WebSocket goroutines to finish. See
// drainHTTPThenWS for the full rationale on the ordering of HTTP-then-WS.
func (apil *JsonRPCChainListener) Shutdown(ctx context.Context) error {
	if apil == nil {
		return nil
	}
	return drainHTTPThenWS(ctx, &apil.gate, &apil.wsWG, "JSONRPC")
}
