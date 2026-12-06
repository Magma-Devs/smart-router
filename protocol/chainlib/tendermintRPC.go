package chainlib

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/goccy/go-json"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/websocket/v2"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type TendermintChainParser struct {
	BaseChainParser
}

// NewTendermintRpcChainParser creates a new instance of TendermintChainParser
func NewTendermintRpcChainParser() (chainParser *TendermintChainParser, err error) {
	parser := &TendermintChainParser{}
	parser.skipWebsocketVerification = SkipWebsocketVerificationDefault
	return parser, nil
}

func (apip *TendermintChainParser) getApiCollection(connectionType, internalPath, addon string) (*spectypes.ApiCollection, error) {
	if apip == nil {
		return nil, errors.New("ChainParser not defined")
	}
	return apip.BaseChainParser.getApiCollection(connectionType, internalPath, addon)
}

func (apip *TendermintChainParser) getSupportedApi(name, connectionType string) (*ApiContainer, error) {
	// Guard that the TendermintChainParser instance exists
	if apip == nil {
		return nil, errors.New("ChainParser not defined")
	}
	apiKey := ApiKey{Name: name, ConnectionType: connectionType}
	return apip.BaseChainParser.getSupportedApi(apiKey)
}

func (apip *TendermintChainParser) CraftMessage(parsing *spectypes.ParseDirective, connectionType string, craftData *CraftData, metadata []pairingtypes.Metadata) (ChainMessageForSend, error) {
	if craftData != nil {
		return parseCraftedJsonrpcMessage(apip, craftData, metadata)
	}

	msg := newCraftedJsonrpcMessage(parsing.ApiName, metadata)

	apiCont, err := apip.getSupportedApi(parsing.ApiName, connectionType)
	if err != nil {
		return nil, err
	}
	apiCollection, err := apip.getApiCollection(connectionType, apiCont.collectionKey.InternalPath, apiCont.collectionKey.Addon)
	if err != nil {
		return nil, err
	}
	tenderMsg := rpcInterfaceMessages.TendermintrpcMessage{JsonrpcMessage: msg, Path: parsing.ApiName}
	return apip.newChainMessage(apiCont.api, spectypes.NOT_APPLICABLE, nil, &tenderMsg, apiCollection, false), nil
}

// ErrTendermintURINamesNoMethod refuses a URI request whose path names no method: a GET of the root,
// or of a path whose dot segments resolve to it ("/./", "/x/..", "/%2e"), with or without a query,
// or a request with no body, which is how a POST without one parses.
// CometBFT answers one with its HTML list of endpoints, whose links name the host the router called
// the node by: no reply the router can pass on, and an attempt that fails and is charged to the
// endpoint. So the router answers the request itself, before asking any provider, as it answers an
// API the spec does not declare: with JSON-RPC's method-not-found (MAG-5267).
var ErrTendermintURINamesNoMethod = fmt.Errorf("the request names no method: %w", common.APINotSupportedError)

// ParseMsg parses message data into chain message object
func (apip *TendermintChainParser) ParseMsg(urlPath string, data []byte, connectionType string, metadata []pairingtypes.Metadata, extensionInfo extensionslib.ExtensionInfo) (ChainMessage, error) {
	utils.FormatTrace("[Archive Debug] TendermintChainParser.ParseMsg called", utils.LogAttr("urlPath", urlPath), utils.LogAttr("extensionInfo", extensionInfo))
	// Guard that the TendermintChainParser instance exists
	if apip == nil {
		return nil, errors.New("TendermintChainParser not defined")
	}

	// connectionType is currently only used in rest api
	// Unmarshal request
	var msgs []rpcInterfaceMessages.JsonrpcMessage
	var isBatch bool
	isJsonrpc := string(data) != ""
	if isJsonrpc {
		// Fetch pointer to message and error
		var err error
		msgs, isBatch, err = rpcInterfaceMessages.ParseJsonRPCMsgWithBatchFlag(data)
		if err != nil {
			return nil, err
		}
	} else {
		// assuming URI
		urlObj, err := url.Parse(urlPath)
		if err != nil {
			return nil, err
		}
		// The sender joins the client's path to the node url with its dot segments resolved, plain or
		// percent-encoded (common.JoinURLPath), so the node is asked for the resolved path. The method,
		// the root check below and the path the message carries are read off that same path, with no
		// leading "/" as the listener hands a path over: "x/../block" is the block method, "//block"
		// too, and "./" or "%2e" is the root (MAG-5267).
		if clean := strings.TrimLeft(common.ResolveDotSegments(urlObj.Path), "/"); clean != urlObj.Path {
			urlObj.Path, urlObj.RawPath = clean, ""
			urlPath = urlObj.String()
		}
		if strings.Trim(urlObj.Path, "/") == "" { // the root, however many slashes the client sent
			return nil, ErrTendermintURINamesNoMethod
		}
		urlObj.Query()

		msg := rpcInterfaceMessages.JsonrpcMessage{
			ID:      []byte("1"),
			Version: "2.0",
			Method:  urlObj.Path,
		}
		params := make(map[string]interface{})
		queryValues := urlObj.Query()
		for key, values := range queryValues {
			params[key] = strings.Join(values, ",")
		}
		msg.Params = params
		msgs = []rpcInterfaceMessages.JsonrpcMessage{msg}
	}

	msgsLength := len(msgs)

	if msgsLength == 0 {
		return nil, errors.New("empty unmarshaled json")
	}
	// Check batch size limit
	if MaxBatchRequestSize > 0 && msgsLength > MaxBatchRequestSize {
		return nil, utils.FormatWarning("batch request size exceeded", ErrBatchRequestSizeExceeded,
			utils.LogAttr("batchSize", msgsLength),
			utils.LogAttr("maxAllowed", MaxBatchRequestSize),
		)
	}

	walk, err := apip.BaseChainParser.walkRPCMessages(msgs, connectionType, "", metadata, isBatch, false, &extensionInfo)
	if err != nil {
		return nil, err
	}
	api, apiCollection := walk.api, walk.collection
	latestRequestedBlock, earliestRequestedBlock := walk.latest, walk.earliest
	blockHashes, parsedDefault := walk.hashes, walk.usedDefault

	var nodeMsg *baseChainMessageContainer
	if msgsLength == 1 && !isBatch {
		tenderMsg := rpcInterfaceMessages.TendermintrpcMessage{JsonrpcMessage: msgs[0], Path: ""}
		if !isJsonrpc {
			tenderMsg.Path = urlPath // add path
			tenderMsg.FromURI = true
			api = uriNamedUnlistedApi(api)
		}
		nodeMsg = apip.newChainMessage(api, latestRequestedBlock, blockHashes, &tenderMsg, apiCollection, parsedDefault)
		// A single request has no earliest of its own unless its parsers read a range lower bound;
		// then the archive rule must judge the range on it.
		if earliestRequestedBlock != latestRequestedBlock {
			nodeMsg.earliestRequestedBlock = earliestRequestedBlock
		}
	} else {
		var err error
		nodeMsg, err = apip.newBatchChainMessage(api, latestRequestedBlock, earliestRequestedBlock, blockHashes, msgs, apiCollection, parsedDefault, apip.jsonrpcBatchBaseMessage(metadata, apiCollection))
		if err != nil {
			return nil, err
		}
	}

	// The cache never writes the request as final when the fold left an element out (MAG-4650).
	nodeMsg.blocklessElement = walk.blockless
	utils.FormatTrace("[Archive Debug] TendermintRPC ParseMsg calling ExtensionParsing", utils.LogAttr("addon", apiCollection.CollectionData.AddOn), utils.LogAttr("extensionInfo", extensionInfo), utils.LogAttr("urlPath", urlPath))
	apip.BaseChainParser.ExtensionParsing(apiCollection.CollectionData.AddOn, nodeMsg, extensionInfo)
	return nodeMsg, nil
}

func (*TendermintChainParser) newBatchChainMessage(serviceApi *spectypes.Api, requestedBlock int64, earliestRequestedBlock int64, requestedHashes []string, msgs []rpcInterfaceMessages.JsonrpcMessage, apiCollection *spectypes.ApiCollection, usedDefaultValue bool, baseMessage chainproxy.BaseMessage) (*baseChainMessageContainer, error) {
	return newRPCBatchChainMessage(serviceApi, requestedBlock, earliestRequestedBlock, requestedHashes, msgs, apiCollection, usedDefaultValue, baseMessage, rpcInterfaceMessages.CheckResponseErrorForTendermintBatch, GetParseDirective(serviceApi, apiCollection))
}

func (*TendermintChainParser) newChainMessage(serviceApi *spectypes.Api, requestedBlock int64, requestedHashes []string, msg *rpcInterfaceMessages.TendermintrpcMessage, apiCollection *spectypes.ApiCollection, usedDefaultValue bool) *baseChainMessageContainer {
	return newSingleChainMessage(serviceApi, apiCollection, requestedBlock, requestedHashes, msg, msg.CheckResponseError, usedDefaultValue)
}

// SetSpec sets the spec for the TendermintChainParser
func (apip *TendermintChainParser) SetSpec(spec spectypes.Spec) {
	// Guard that the TendermintChainParser instance exists
	if apip == nil {
		return
	}

	// Add a read-write lock to ensure thread safety
	apip.rwLock.Lock()
	defer apip.rwLock.Unlock()

	// extract server and tagged apis from spec
	internalPaths, serverApis, taggedApis, apiCollections, headers, verifications := getServiceApis(spec, spectypes.APIInterfaceTendermintRPC)
	apip.BaseChainParser.Construct(spec, internalPaths, taggedApis, serverApis, apiCollections, headers, verifications)
}

// ChainBlockStats returns block stats from spec
// (spec.AllowedBlockLagForQosSync, spec.AverageBlockTime, spec.BlockDistanceForFinalizedData, spec.BlocksInFinalizationProof)
func (apip *TendermintChainParser) ChainBlockStats() (allowedBlockLagForQosSync int64, averageBlockTime time.Duration, blockDistanceForFinalizedData, blocksInFinalizationProof uint32) {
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

type TendermintRpcChainListener struct {
	chainListenerBase
	wsListenerBase
}

// NewTendermintRpcChainListener creates a new instance of TendermintRpcChainListener
func NewTendermintRpcChainListener(ctx context.Context, listenEndpoint *routersession.RPCEndpoint,
	relaySender RelaySender, healthReporter HealthReporter,
	rpcConsumerLogs *metrics.RPCConsumerLogs,
	refererData *RefererData,
	wsSubscriptionManager WSSubscriptionManager,
) (chainListener *TendermintRpcChainListener) {
	return &TendermintRpcChainListener{
		chainListenerBase: chainListenerBase{
			endpoint:       listenEndpoint,
			relaySender:    relaySender,
			healthReporter: healthReporter,
			logger:         rpcConsumerLogs,
		},
		wsListenerBase: newWSListenerBase(refererData, wsSubscriptionManager),
	}
}

// Serve http server for TendermintRpcChainListener
func (apil *TendermintRpcChainListener) Serve(ctx context.Context, cmdFlags common.ConsumerCmdFlags) {
	// Guard that the TendermintChainParser instance exists
	if apil == nil {
		return
	}

	// Setup HTTP Server
	// true: this listener registers a GET catch-all that upgrades, so the health
	// route may hand an upgrade on its own path past the health handler.
	// true: a DELETE goes on to the routes, which serve none, so fiber refuses it as it refuses a
	// PUT: 405, with an Allow of the methods this listener does serve (GET and POST), instead of the
	// shared 204 that told the caller it was done (MAG-4524).
	app := createAndSetupBaseAppListener(cmdFlags, apil.endpoint.HealthCheckPath, apil.healthReporter, true, true)

	// ConnectionType "": ParseMsg looks a Tendermint subscription method up without one.
	wsUpgradeMiddleware, websocketCallbackWithDappID := apil.websocketRoutes(ctx, app, &apil.chainListenerBase, cmdFlags, "tendermintrpc", "", tendermintRPCFailedRelay)

	testMode := common.IsTestMode(ctx)
	handlerPost := apil.relayHTTP(httpRelaySpec{
		testMode:    testMode,
		debugRelays: cmdFlags.DebugRelays,
		request: func(fiberCtx *fiber.Ctx) httpRelayRequest {
			return httpRelayRequest{body: string(fiberCtx.Body()), logMethod: "POST", logPath: fiberCtx.Request().URI().String()}
		},
		logReceived: func(ctx context.Context, guid uint64, msgSeed, dappID string, req httpRelayRequest, headers []pairingtypes.Metadata) {
			utils.FormatDebug("in <<<", traceAttrs(ctx,
				utils.LogAttr("seed", msgSeed),
				utils.LogAttr("_msg", req.loggedBody),
				utils.LogAttr("dappID", dappID),
				utils.LogAttr("headers", common.RedactMetadata(headers)),
			)...)
		},
		logModule: "tendermint http in/out",
		failed:    tendermintRPCFailedRelay,
	})

	handlerGet := apil.relayHTTP(httpRelaySpec{
		testMode:    testMode,
		debugRelays: cmdFlags.DebugRelays,
		request: func(fiberCtx *fiber.Ctx) httpRelayRequest {
			path := fiberCtx.Params("*")
			query := "?" + string(fiberCtx.Request().URI().QueryString())
			return httpRelayRequest{path: path, url: path + query, logMethod: "GET", logPath: fiberCtx.Request().URI().String()}
		},
		logReceived: func(ctx context.Context, _ uint64, _, dappID string, req httpRelayRequest, headers []pairingtypes.Metadata) {
			utils.FormatDebug("urirpc in <<<", traceAttrs(ctx,
				utils.LogAttr("_msg", req.path),
				utils.LogAttr("dappID", dappID),
				utils.LogAttr("headers", common.RedactMetadata(headers)),
			)...)
		},
		logModule: "tendermint http in/out",
		failed: failedRelayShape{
			// A GET that names no method is refused before any provider is asked
			// (ErrTendermintURINamesNoMethod), and answered with the method-not-found the POST handler
			// gives an API the spec does not declare.
			requestError: func(err error) (int, []byte, bool) {
				if !errors.Is(err, ErrTendermintURINamesNoMethod) {
					return 0, nil, false
				}
				return jsonRPCMethodNotFound(err)
			},
			noAnswer: noAnswerJsonError,
			errorBody: func(errMasking string, requestBody []byte) []byte {
				if len(requestBody) != 0 {
					errMasking = addAttributeToError("recommendation", "For jsonRPC use POST", errMasking)
				}
				return convertToJsonError(errMasking)
			},
		},
	})

	app.Post("/*", handlerPost)
	// A caller that guesses the bare endpoint URL (wss://host/) sends a GET
	// carrying the upgrade headers — the ws/wss scheme never reaches the server,
	// so that header is the only signal. Serve any such GET from the handler
	// /ws and /websocket already use; every other GET is a URI-style query.
	app.Get("/*", func(fiberCtx *fiber.Ctx) error {
		if !websocket.IsWebSocketUpgrade(fiberCtx) {
			return handlerGet(fiberCtx)
		}
		return fiberCtx.Next()
	}, wsUpgradeMiddleware, websocketCallbackWithDappID)

	apil.listen(ctx, app)
}

type tendermintRpcChainProxy struct {
	// embedding the jrpc chain proxy because the only diff is on parse message
	JrpcChainProxy
}

func NewtendermintRpcChainProxy(ctx context.Context, nConns uint, rpcProviderEndpoint routersession.RPCProviderEndpoint, chainParser ChainParser) (ChainProxy, error) {
	if err := requireNodeUrl(rpcProviderEndpoint); err != nil {
		return nil, err
	}
	_, averageBlockTime, _, _ := chainParser.ChainBlockStats()

	validateEndpoints(rpcProviderEndpoint.NodeUrls, spectypes.APIInterfaceTendermintRPC)

	nodeUrl := rpcProviderEndpoint.NodeUrls[0]
	cp := &tendermintRpcChainProxy{
		JrpcChainProxy: JrpcChainProxy{
			BaseChainProxy: BaseChainProxy{
				averageBlockTime: averageBlockTime,
				NodeUrl:          nodeUrl,
				ErrorHandler:     newNodeErrorHandler(common.TransportJsonRPC, rpcProviderEndpoint.ChainID, rpcProviderEndpoint.ApiInterface).forNode(rpcProviderEndpoint.Name, rpcProviderEndpoint.NodeUrls[0].Url),
				ChainID:          rpcProviderEndpoint.ChainID,
			},
			conn: nil,
		},
	}

	return cp, cp.start(ctx, nConns, nodeUrl)
}

func (cp *tendermintRpcChainProxy) SendNodeMsg(ctx context.Context, chainMessage ChainMessageForSend) (relayReply *RelayReplyWrapper, err error) {
	rpcInputMessage := chainMessage.GetRPCMessage()
	nodeMessage, ok := rpcInputMessage.(*rpcInterfaceMessages.TendermintrpcMessage)
	if !ok {
		batchMessage, ok := rpcInputMessage.(*rpcInterfaceMessages.JsonrpcBatchMessage)
		if !ok {
			return nil, utils.FormatError("invalid message type in tendermintrpc failed to cast RPCInput from chainMessage", nil, utils.Attribute{Key: "rpcMessage", Value: rpcInputMessage}, utils.Attribute{Key: "ptrCast", Value: ok})
		}
		return cp.sendBatchMessage(ctx, batchMessage, chainMessage)
	}
	if nodeMessage.Path != "" {
		return cp.SendURI(ctx, nodeMessage, chainMessage)
	}

	// Else do RPC call
	return cp.SendRPC(ctx, nodeMessage, chainMessage)
}

func (cp *tendermintRpcChainProxy) SendURI(ctx context.Context, nodeMessage *rpcInterfaceMessages.TendermintrpcMessage, chainMessage ChainMessageForSend) (relayReply *RelayReplyWrapper, err error) {
	// appending hashed url
	grpc.SetTrailer(ctx, metadata.Pairs(RPCProviderNodeAddressHash, cp.conn.GetUrlHash()))

	// construct the url by concatenating the node url with the path variable
	url := cp.NodeUrl.Url + "/" + nodeMessage.Path

	// set context with timeout
	connectCtx, cancel := cp.CapTimeoutForSend(ctx, chainMessage)
	defer cancel()

	// create a new http request
	req, err := http.NewRequestWithContext(connectCtx, http.MethodGet, cp.NodeUrl.AuthConfig.AddAuthPath(url), nil)
	if err != nil {
		// Validate if the error is related to the provider connection to the node or it is a valid error
		// in case the error is valid (e.g. bad input parameters) the error will return in the form of a valid error reply
		if parsedError := cp.HandleNodeError(ctx, err); parsedError != nil {
			return nil, parsedError
		}
		// TODO: if not parsed return error as reply or as error?
		return nil, err
	}

	res, err := cp.doHTTP(ctx, req, nodeMessage.GetHeaders(), nodeMessage.GetDisableErrorHandling(), chainMessage.GetApi().Name, nil)
	if err != nil {
		return nil, err
	}

	// The URI path answers like the JSON-RPC path: status 200 and no node headers, where the REST
	// and GraphQL proxies pass both on. Only verification and health reach a proxy's
	// SendNodeMsg, and neither reads them.
	reply := &RelayReplyWrapper{
		StatusCode: http.StatusOK, // status code is used only for rest at the moment
		RelayReply: &pairingtypes.RelayReply{
			Data: res.body,
		},
	}

	// checking if rest reply data is in json format
	err = cp.HandleJSONFormatError(reply.RelayReply.Data)
	if err != nil {
		return nil, utils.FormatError("Tendermint reply is neither a JSON object nor a JSON array of objects", nil, utils.Attribute{Key: "reply.Data", Value: string(reply.RelayReply.Data)})
	}

	return reply, nil
}

// SendRPC sends Tendermint HTTP or WebSockets call
func (cp *tendermintRpcChainProxy) SendRPC(ctx context.Context, nodeMessage *rpcInterfaceMessages.TendermintrpcMessage, chainMessage ChainMessageForSend) (relayReply *RelayReplyWrapper, err error) {
	rpcMessage, err := cp.callNodeRPC(ctx, chainMessage, nodeMessage.ID, nodeMessage.Method, nodeMessage.Params, nodeMessage.GetHeaders(), false, nodeMessage.GetDisableErrorHandling())
	if err != nil {
		return nil, err
	}

	var replyMsg *rpcInterfaceMessages.RPCResponse
	replyMsg, err = rpcInterfaceMessages.ConvertTendermintMsg(rpcMessage)
	if err != nil {
		return nil, utils.FormatError("tendermintRPC error", err)
	}

	err = cp.ValidateRequestAndResponseIds(nodeMessage.ID, rpcMessage.ID)
	if err != nil {
		// When there's a response error, the node may return an empty/invalid ID,
		// causing ID mismatch. Include the response error to clarify the root cause.
		responseError := ""
		if replyMsg.Error != nil {
			responseError = replyMsg.Error.Message
		}
		return nil, utils.FormatError("tendermintRPC ID mismatch error", err, traceAttrs(ctx,
			utils.Attribute{Key: "requestId", Value: nodeMessage.ID},
			utils.Attribute{Key: "responseId", Value: rpcMessage.ID},
			utils.Attribute{Key: "responseError", Value: responseError},
		)...)
	}

	// marshal the jsonrpc message to json
	data, err := json.Marshal(replyMsg)
	if err != nil {
		return nil, err
	}

	// create a new relay reply struct
	reply := &RelayReplyWrapper{
		StatusCode: http.StatusOK, // status code is used only for rest at the moment
		RelayReply: &pairingtypes.RelayReply{
			Data: data,
		},
	}

	return reply, err
}

// Shutdown stops accepting new connections, drains in-flight HTTP requests,
// and then waits for active WebSocket goroutines to finish. See
// drainHTTPThenWS for the full rationale on the ordering of HTTP-then-WS.
func (apil *TendermintRpcChainListener) Shutdown(ctx context.Context) error {
	if apil == nil {
		return nil
	}
	return drainHTTPThenWS(ctx, &apil.gate, &apil.wsWG, "TendermintRPC")
}

// uriNamedUnlistedApi is the api of a URI GET: api itself when the spec lists the method, and for an
// unlisted one (defaultApiContainer) a copy named by the path with its leading slash, as an unlisted
// REST path is named ("Default-/unlisted_method/x"). The name says the request gave it by URL, where
// a JSON-RPC body names its method with no slash: the router's metrics read a name given by URL as a
// path, never as a batch, and keep no segment of 16 or more characters of it in a label (MAG-5258).
// The node is still asked for the request's own path.
func uriNamedUnlistedApi(api *spectypes.Api) *spectypes.Api {
	if api == nil || !strings.HasPrefix(api.Name, DefaultApiName) || api.BlockParsing.ParserFunc != spectypes.PARSER_FUNC_DEFAULT {
		return api
	}
	named := *api
	named.Name = DefaultApiName + "/" + strings.TrimPrefix(api.Name, DefaultApiName)
	return &named
}
