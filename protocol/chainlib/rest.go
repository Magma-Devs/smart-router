package chainlib

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/parser"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	pairingtypes "github.com/magma-Devs/smart-router/types/relay"

	"github.com/gofiber/fiber/v2"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

type RestChainParser struct {
	BaseChainParser
}

// NewRestChainParser creates a new instance of RestChainParser
func NewRestChainParser() (chainParser *RestChainParser, err error) {
	parser := &RestChainParser{}
	parser.skipWebsocketVerification = SkipWebsocketVerificationDefault
	return parser, nil
}

func (apip *RestChainParser) CraftMessage(parsing *spectypes.ParseDirective, connectionType string, craftData *CraftData, metadata []pairingtypes.Metadata) (ChainMessageForSend, error) {
	if craftData != nil {
		var data []byte = nil
		urlPath := string(craftData.Data)
		if RestMethodCarriesBody(craftData.ConnectionType) {
			// A body method sends the template as its body, to the api name as the path. Any other
			// method's template is the request URL.
			data = craftData.Data
			urlPath = craftData.Path
		}
		// chain fetcher sends the replaced request inside data
		return parseCraftedMessage(apip, urlPath, data, craftData.ConnectionType, metadata)
	}

	restMessage := &rpcInterfaceMessages.RestMessage{
		Msg:         nil,
		Path:        parsing.ApiName,
		BaseMessage: chainproxy.BaseMessage{Headers: metadata},
	}

	apiCont, err := apip.getSupportedApi(parsing.ApiName, connectionType)
	if err != nil {
		return nil, err
	}
	apiCollection, err := apip.getApiCollection(connectionType, apiCont.collectionKey.InternalPath, apiCont.collectionKey.Addon)
	if err != nil {
		return nil, err
	}
	parsedInput := parser.NewParsedInput()
	parsedInput.SetBlock(spectypes.NOT_APPLICABLE)
	return newParsedChainMessage(apiCont.api, apiCollection, parsedInput, nil, restMessage, restMessage.CheckResponseError), nil
}

// ParseMsg parses message data into chain message object
func (apip *RestChainParser) ParseMsg(urlPath string, data []byte, connectionType string, metadata []pairingtypes.Metadata, extensionInfo extensionslib.ExtensionInfo) (ChainMessage, error) {
	// Guard that the RestChainParser instance exists
	if apip == nil {
		return nil, errors.New("RestChainParser not defined")
	}
	urlObj, err := url.Parse(urlPath)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrRESTRequestPathUnreadable, err)
	}
	// The sender resolves the path's dot segments before it joins the path to the node url, plain or
	// percent-encoded (common.JoinURLPath). The spec api, the broadcast check, the requested block and
	// the path the message carries are all read off that resolved path, so the router handles the
	// request as the api the node is asked for.
	if resolved := common.ResolveDotSegments(urlObj.Path); resolved != urlObj.Path {
		urlObj.Path, urlObj.RawPath = resolved, ""
		urlPath = urlObj.String()
	}
	urlWithNoQuery := urlObj.Path

	// A HEAD reads what the GET of the same path reads (RFC 9110 section 9.3.2, MAG-3525). Unless the
	// spec has a HEAD collection of its own, it is parsed on the GET collection, so the node is sent
	// that GET, and the listener sends the reply without its body. A HEAD is never a write: a path
	// whose GET the spec marks as one serves no HEAD.
	lookupMethod := connectionType
	if connectionType == http.MethodHead && !apip.hasCollectionOf(http.MethodHead) {
		lookupMethod = http.MethodGet
	}

	// Check api is supported and save it in nodeMsg
	apiCont, err := apip.getSupportedApi(urlWithNoQuery, lookupMethod)
	if err != nil {
		return nil, err
	}

	// Extract default block parser
	api := apiCont.api

	apiCollection, err := apip.getApiCollection(lookupMethod, apiCont.collectionKey.InternalPath, apiCont.collectionKey.Addon)
	if err != nil {
		if errors.Is(err, common.APINotSupportedError) {
			// No collection serves the request's method (R-D4): the listener refuses it with 405,
			// and Allow names the methods the path is served with.
			return nil, &RESTMethodNotAllowedError{Method: connectionType, Allow: apip.AllowedMethods(urlWithNoQuery)}
		}
		return nil, err
	}
	if connectionType == http.MethodHead && api.Category.Stateful == common.CONSISTENCY_SELECT_ALL_PROVIDERS {
		return nil, &RESTMethodNotAllowedError{Method: connectionType, Allow: apip.AllowedMethods(urlWithNoQuery)}
	}
	metadata = normalizeGenericContentType(metadata, data)
	metadata, overwriteReqBlock, _ := apip.HandleHeaders(metadata, apiCollection, spectypes.Header_pass_send)

	settingHeaderDirective, _, _ := apip.GetParsingByTag(spectypes.FUNCTION_TAG_SET_LATEST_IN_METADATA)
	// Construct restMessage
	restMessage := rpcInterfaceMessages.RestMessage{
		Msg:         data,
		Path:        urlPath,
		Broadcast:   isRESTBroadcast(api, connectionType, urlWithNoQuery),
		BaseMessage: chainproxy.BaseMessage{Headers: metadata, LatestBlockHeaderSetter: settingHeaderDirective},
	}
	// add spec path to rest message so we can extract the requested block.
	restMessage.SpecPath = apiCont.api.Name
	// Set before newParsedChainMessage below: it keeps restMessage.CheckResponseError as a method
	// value, which copies restMessage at that point.
	restMessage.IsWrite = api.Category.Stateful == common.CONSISTENCY_SELECT_ALL_PROVIDERS
	parsedInput := parser.NewParsedInput()
	if overwriteReqBlock == "" {
		// Fetch requested block, it is used for data reliability
		parsedInput = parser.ParseBlockFromParams(restMessage, api.BlockParsing, api.Parsers)
	} else {
		parsedBlock, err := restMessage.ParseBlock(overwriteReqBlock)
		parsedInput.SetBlock(parsedBlock)
		if err != nil {
			utils.FormatError("failed parsing block from an overwrite header", err,
				utils.LogAttr("chain", apip.spec.Name),
				utils.LogAttr("overwriteRequestedBlock", overwriteReqBlock),
			)
			parsedInput.SetBlock(spectypes.NOT_APPLICABLE)
		} else {
			parsedInput.UsedDefaultValue = false
		}
	}

	nodeMsg := newParsedChainMessage(apiCont.api, apiCollection, parsedInput, nil, &restMessage, restMessage.CheckResponseError)
	nodeMsg.applyParsedRange(parsedInput)
	apip.BaseChainParser.ExtensionParsing(apiCollection.CollectionData.AddOn, nodeMsg, extensionInfo)
	return nodeMsg, nil
}

// isRESTBroadcast reports whether a REST request broadcasts a transaction, so that a tx_response.code
// in its reply is the node's verdict on it (RestMessage.Broadcast, MAG-5326): an api the spec marks
// stateful, or a POST to Cosmos SDK's broadcast path, whether the spec lists it or not. A spec that
// does not list it relays it as an unlisted read (defaultApiContainer). Without this, a node's
// refusal there would be read as the answer, and the client would get it while another node would
// take the transaction.
func isRESTBroadcast(api *spectypes.Api, connectionType, path string) bool {
	if api.Category.Stateful == common.CONSISTENCY_SELECT_ALL_PROVIDERS {
		return true
	}
	return connectionType == http.MethodPost && strings.TrimSuffix(path, "/") == rpcInterfaceMessages.CosmosRESTBroadcastPath
}

func (apip *RestChainParser) getApiCollection(connectionType, internalPath, addon string) (*spectypes.ApiCollection, error) {
	if apip == nil {
		return nil, errors.New("ChainParser not defined")
	}
	return apip.BaseChainParser.getApiCollection(connectionType, internalPath, addon)
}

// overwrites the base class match for a supported api
func (apip *RestChainParser) getSupportedApi(name, connectionType string) (*ApiContainer, error) {
	// Guard that the RestChainParser instance exists
	if apip == nil {
		return nil, errors.New("RestChainParser not defined")
	}

	// Acquire read lock
	apip.rwLock.RLock()
	defer apip.rwLock.RUnlock()

	// Fetch server apiCont by name
	apiCont, ok := matchSpecApiByName(name, connectionType, apip.serverApis)

	// Return an api container does not exist, return a default one
	if !ok {
		apiKey := ApiKey{Name: name, ConnectionType: connectionType, InternalPath: ""}
		return apip.defaultApiContainer(apiKey)
	}
	api := apiCont.api

	// Return an error if api is disabled
	if !api.Enabled {
		return nil, common.APIDisabledError
	}

	return apiCont, nil
}

// hasCollectionOf reports whether the spec has an enabled REST collection of method.
func (apip *RestChainParser) hasCollectionOf(method string) bool {
	apip.rwLock.RLock()
	defer apip.rwLock.RUnlock()
	for key, collection := range apip.apiCollections {
		if key.ConnectionType == method && collection != nil && collection.Enabled {
			return true
		}
	}
	return false
}

// restMethodOrder is the order Allow lists methods in: the common ones first, any other after them,
// alphabetically.
var restMethodOrder = map[string]int{http.MethodGet: 0, http.MethodHead: 1, http.MethodPost: 2, http.MethodPut: 3, http.MethodPatch: 4, http.MethodDelete: 5}

// AllowedMethods is the methods the spec serves path with: each one a request on path is relayed
// with rather than refused for want of a collection (ParseMsg). A method whose api for path the spec
// switches off is left out: that request is refused too. Unless the spec has a HEAD collection of its
// own, HEAD is listed wherever GET is, but not where the path's GET is a write (MAG-3525).
func (apip *RestChainParser) AllowedMethods(path string) []string {
	if apip == nil {
		return nil
	}
	apip.rwLock.RLock()
	defer apip.rwLock.RUnlock()
	headCollection := false
	for key, collection := range apip.apiCollections {
		if key.ConnectionType == http.MethodHead && collection != nil && collection.Enabled {
			headCollection = true
		}
	}
	var allowed []string
	for key, collection := range apip.apiCollections {
		method := key.ConnectionType
		if collection == nil || !collection.Enabled || slices.Contains(allowed, method) {
			continue
		}
		served := CollectionKey{ConnectionType: method}
		write := false
		if apiCont, ok, _ := findSpecApiByName(path, method, apip.serverApis); ok {
			if apiCont.api == nil || !apiCont.api.Enabled {
				continue
			}
			served = apiCont.collectionKey
			write = apiCont.api.Category.Stateful == common.CONSISTENCY_SELECT_ALL_PROVIDERS
		}
		if servedBy, ok := apip.apiCollections[served]; ok && servedBy != nil && servedBy.Enabled {
			allowed = append(allowed, method)
			if method == http.MethodGet && !write && !headCollection {
				allowed = append(allowed, http.MethodHead)
			}
		}
	}
	slices.SortFunc(allowed, func(a, b string) int {
		rankA, knownA := restMethodOrder[a]
		rankB, knownB := restMethodOrder[b]
		switch {
		case knownA && knownB:
			return rankA - rankB
		case knownA:
			return -1
		case knownB:
			return 1
		default:
			return strings.Compare(a, b)
		}
	})
	return allowed
}

// SetSpec sets the spec for the TendermintChainParser
func (apip *RestChainParser) SetSpec(spec spectypes.Spec) {
	// Guard that the TendermintChainParser instance exists
	if apip == nil {
		return
	}

	// Add a read-write lock to ensure thread safety
	apip.rwLock.Lock()
	defer apip.rwLock.Unlock()

	// extract server and tagged apis from spec
	internalPaths, serverApis, taggedApis, apiCollections, headers, verifications := getServiceApis(spec, spectypes.APIInterfaceRest)
	apip.BaseChainParser.Construct(spec, internalPaths, taggedApis, serverApis, apiCollections, headers, verifications)
}

// ChainBlockStats returns block stats from spec
// (spec.AllowedBlockLagForQosSync, spec.AverageBlockTime, spec.BlockDistanceForFinalizedData)
func (apip *RestChainParser) ChainBlockStats() (allowedBlockLagForQosSync int64, averageBlockTime time.Duration, blockDistanceForFinalizedData, blocksInFinalizationProof uint32) {
	// Guard that the JsonRPCChainParser instance exists
	if apip == nil {
		return 0, 0, 0, 0
	}

	// Acquire read lock
	apip.rwLock.RLock()
	defer apip.rwLock.RUnlock()

	// Convert average block time from int64 -> time.Duration
	averageBlockTime = time.Duration(apip.spec.AverageBlockTime) * time.Millisecond

	// Return values
	return apip.spec.AllowedBlockLagForQosSync, averageBlockTime, apip.spec.BlockDistanceForFinalizedData, apip.spec.BlocksInFinalizationProof
}

type RestChainListener struct {
	chainListenerBase
	// servedMethods is the methods the spec serves a path with (RestChainParser.AllowedMethods), for
	// the Allow of a method the web framework does not know; nil when the listener was built without
	// the chain's parser.
	servedMethods func(path string) []string
}

// RestMethodCarriesBody reports whether the REST listener relays the request body for
// an HTTP method. POST, PUT and PATCH carry one, and the node receives the body as
// Fiber's Body() returns it: the client's bytes, decoded first when the client set a
// Content-Encoding (that header is not forwarded). Every other method is relayed
// without a body. The same set decides which requests forward the client's
// Content-Type (forwardsClientBodyHeader), so the router never forwards a Content-Type
// for bytes it did not send.
func RestMethodCarriesBody(method string) bool {
	switch method {
	case http.MethodPost, http.MethodPut, http.MethodPatch:
		return true
	default:
		return false
	}
}

// restRequestPath is the client's path as the parser and the sender must both read it.
// The parser matches it against the spec with url.Parse; the sender appends it to the
// configured node URL. url.Parse reads "//cosmos/tx/v1beta1/txs" (a client whose base
// URL ends in "/") as host "cosmos" and path "/tx/v1beta1/txs", so a write fell to the
// Default read API while the node received the whole path (MAG-3970, MAG-3973). Collapsing
// the leading slashes before either side sees the path keeps the two in agreement.
func restRequestPath(fiberCtx *fiber.Ctx) string {
	return "/" + strings.TrimLeft(fiberCtx.Params("*"), "/")
}

// NewRestChainListener creates a new instance of RestChainListener
func NewRestChainListener(ctx context.Context, listenEndpoint *routersession.RPCEndpoint,
	relaySender RelaySender, healthReporter HealthReporter,
	rpcConsumerLogs *metrics.RPCConsumerLogs,
) (chainListener *RestChainListener) {
	// Create a new instance of JsonRPCChainListener
	chainListener = &RestChainListener{
		chainListenerBase: chainListenerBase{
			endpoint:       listenEndpoint,
			relaySender:    relaySender,
			healthReporter: healthReporter,
			logger:         rpcConsumerLogs,
		},
	}

	return chainListener
}

// Serve http server for RestChainListener
func (apil *RestChainListener) Serve(ctx context.Context, cmdFlags common.ConsumerCmdFlags) {
	// Guard that the RestChainListener instance exists
	if apil == nil {
		return
	}
	apil.listen(ctx, apil.newApp(ctx, cmdFlags))
}

// newApp is the listener's HTTP app, with its routes, before it listens.
func (apil *RestChainListener) newApp(ctx context.Context, cmdFlags common.ConsumerCmdFlags) *fiber.App {
	// Setup HTTP Server
	// false: rest serves no websockets and registers no GET route, so the next
	// handler after the health route is the relay catch-all below. Handing an
	// upgrade on here would turn a health probe into a chain request.
	// true: a DELETE reaches the relay handlers, which refuse it with 405 unless the spec has a
	// DELETE collection (MAG-5255).
	app := createAndSetupBaseAppListener(cmdFlags, apil.endpoint.HealthCheckPath, apil.healthReporter, false, true, func(config *fiber.Config) {
		config.ErrorHandler = restFrameworkErrorHandler(cmdFlags, apil.endpoint.ChainID)
	})
	refuseUnknownMethods(app, cmdFlags, apil.endpoint.ChainID, apil.servedMethods)

	chainID := apil.endpoint.ChainID
	// A method the spec has no collection for is refused with 405 on both handlers (R-D4).
	answerMethodNotAllowed := func(ctx context.Context, fiberCtx *fiber.Ctx, err error, _ *pairingtypes.RelayReply) (bool, error) {
		return answerRESTMethodNotAllowed(ctx, fiberCtx, err, chainID)
	}
	failed := restFailedRelay
	testMode := common.IsTestMode(ctx)

	// Catch Post
	app.Post("/*", apil.relayHTTP(httpRelaySpec{
		testMode:    testMode,
		debugRelays: cmdFlags.DebugRelays,
		request: func(fiberCtx *fiber.Ctx) httpRelayRequest {
			path := restRequestPath(fiberCtx)
			query := "?" + string(fiberCtx.Request().URI().QueryString())
			return httpRelayRequest{
				path: path, url: path + query, body: string(fiberCtx.Body()), connectionType: http.MethodPost,
				logMethod: http.MethodPost, logPath: path,
			}
		},
		logReceived: logReceivedWithSeedAfterDapp("Consumer received a new REST POST request"),
		logModule:   "http in/out",
		answerError: answerMethodNotAllowed,
		failed:      failed,
	}))
	// Catch the others
	app.Use("/*", apil.relayHTTP(httpRelaySpec{
		testMode:    testMode,
		debugRelays: cmdFlags.DebugRelays,
		request: func(fiberCtx *fiber.Ctx) httpRelayRequest {
			path := restRequestPath(fiberCtx)
			query := "?" + string(fiberCtx.Request().URI().QueryString())
			// POST has its own handler above; PUT and PATCH arrive here and carry a body too.
			body := ""
			if RestMethodCarriesBody(fiberCtx.Method()) {
				body = string(fiberCtx.Body())
			}
			return httpRelayRequest{
				path: path, url: path + query, body: body, connectionType: fiberCtx.Method(),
				logMethod: fiberCtx.Method(), logPath: path,
			}
		},
		logReceived: func(ctx context.Context, guid uint64, msgSeed, dappID string, req httpRelayRequest, headers []pairingtypes.Metadata) {
			utils.FormatInfo("Consumer received a new REST non-POST request", receivedAttrs(ctx, guid,
				utils.LogAttr("path", req.path),
				utils.LogAttr("seed", msgSeed),
				utils.LogAttr("dappID", dappID),
				utils.LogAttr("body", req.loggedBody),
				utils.LogAttr("headers", common.RedactMetadata(headers)),
			)...)
		},
		logModule:   "http in/out",
		answerError: answerMethodNotAllowed,
		failed:      failed,
	}))

	return app
}

type RestChainProxy struct {
	BaseChainProxy
}

func NewRestChainProxy(ctx context.Context, nConns uint, rpcProviderEndpoint routersession.RPCProviderEndpoint, chainParser ChainParser) (ChainProxy, error) {
	if err := requireNodeUrl(rpcProviderEndpoint); err != nil {
		return nil, err
	}

	validateEndpoints(rpcProviderEndpoint.NodeUrls, spectypes.APIInterfaceRest)

	_, averageBlockTime, _, _ := chainParser.ChainBlockStats()
	nodeUrl := rpcProviderEndpoint.NodeUrls[0]
	nodeUrl.Url = strings.TrimSuffix(rpcProviderEndpoint.NodeUrls[0].Url, "/")
	rcp := &RestChainProxy{
		BaseChainProxy: BaseChainProxy{averageBlockTime: averageBlockTime, NodeUrl: rpcProviderEndpoint.NodeUrls[0], HashedNodeUrl: chainproxy.HashURL(nodeUrl.Url), ErrorHandler: newNodeErrorHandler(common.TransportREST, rpcProviderEndpoint.ChainID, rpcProviderEndpoint.ApiInterface), ChainID: rpcProviderEndpoint.ChainID},
	}
	return rcp, nil
}

func (rcp *RestChainProxy) SendNodeMsg(ctx context.Context, chainMessage ChainMessageForSend) (relayReply *RelayReplyWrapper, err error) {
	// appending hashed url
	grpc.SetTrailer(ctx, metadata.Pairs(RPCProviderNodeAddressHash, rcp.BaseChainProxy.HashedNodeUrl))

	rpcInputMessage := chainMessage.GetRPCMessage()
	nodeMessage, ok := rpcInputMessage.(*rpcInterfaceMessages.RestMessage)
	if !ok {
		return nil, utils.FormatError("invalid message type in rest, failed to cast RPCInput from chainMessage", nil, traceAttrs(ctx, utils.Attribute{Key: "rpcMessage", Value: rpcInputMessage})...)
	}
	var connectionTypeSlected string = http.MethodGet
	// if ConnectionType is default value or empty we will choose http.MethodGet otherwise choosing the header type provided
	if chainMessage.GetApiCollection().CollectionData.Type != "" {
		connectionTypeSlected = chainMessage.GetApiCollection().CollectionData.Type
	}

	msgBuffer := bytes.NewBuffer(nodeMessage.Msg)
	urlPath := rcp.NodeUrl.Url + nodeMessage.Path

	// set context with timeout
	connectCtx, cancel := rcp.CapTimeoutForSend(ctx, chainMessage)
	defer cancel()

	req, err := http.NewRequestWithContext(connectCtx, connectionTypeSlected, rcp.NodeUrl.AuthConfig.AddAuthPath(urlPath), msgBuffer)
	if err != nil {
		return nil, err
	}

	// setting the content-type to be application/json instead of Go's defult http.DefaultClient
	if connectionTypeSlected == http.MethodPost || connectionTypeSlected == http.MethodPut {
		req.Header.Set("Content-Type", common.JSONContentType)
	}

	res, err := rcp.doHTTP(ctx, req, nodeMessage.GetHeaders(), nodeMessage.GetDisableErrorHandling(), chainMessage.GetApi().Name, func(header http.Header) {
		utils.FormatInfo("Sending request to node from provider",
			utils.LogAttr("_method", nodeMessage.Path),
			utils.LogAttr("headers", utils.RedactHeaders(header)),
			utils.LogAttr("apiInterface", spectypes.APIInterfaceRest),
		)
	})
	if err != nil {
		return nil, err
	}

	reply := &RelayReplyWrapper{
		StatusCode: res.status,
		RelayReply: &pairingtypes.RelayReply{
			Data:     res.body,
			Metadata: convertToMetadataMapOfSlices(res.header),
		},
	}

	if strings.Split(nodeMessage.Path, "?")[0] != "/" {
		// checking if rest reply data is in json format
		err = rcp.HandleJSONFormatError(reply.RelayReply.Data)
		if err != nil {
			return nil, utils.FormatError("Rest reply is neither a JSON object nor a JSON array of objects", nil, utils.Attribute{Key: "reply.Data", Value: string(reply.RelayReply.Data)})
		}
	}

	return reply, nil
}

// Shutdown drains in-flight HTTP requests and closes the listener.
// REST has no client-facing WebSockets, so no 1001 close frames are needed.
func (apil *RestChainListener) Shutdown(ctx context.Context) error {
	if apil == nil {
		return nil
	}
	return apil.gate.close(ctx)
}
