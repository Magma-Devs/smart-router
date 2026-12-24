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

	"github.com/gofiber/fiber/v3"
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
	if err := requestPathRefusal(urlObj.Path); err != nil {
		return nil, err
	}
	// The sender resolves the path's dot segments before it joins the path to the node url, plain or
	// percent-encoded (common.JoinURLPath). The spec api, the broadcast check, the requested block and
	// the path the message carries are all read off that resolved path, so the router handles the
	// request as the api the node is asked for. The leading slashes of the decoded path are one, as
	// the listener makes a client's literal ones (restRequestPath): "/%2Fx/y" is read, and sent, as
	// "/x/y" (MAG-5259).
	resolved := common.ResolveDotSegments(urlObj.Path)
	if strings.HasPrefix(resolved, "//") {
		resolved = common.CollapseLeadingSlashes(resolved)
	}
	if resolved != urlObj.Path {
		urlObj.Path, urlObj.RawPath = resolved, ""
		urlPath = urlObj.String()
	}
	urlWithNoQuery := urlObj.Path

	// A HEAD reads what the GET of the same path reads (RFC 9110 section 9.3.2, MAG-3525). Unless the
	// path has a HEAD api of its own, it is parsed on the GET collection, so the node is sent that
	// GET, and the listener sends the reply without its body. A HEAD is never a write: a path whose
	// GET the spec marks as one serves no HEAD.
	lookupMethod := connectionType
	if connectionType == http.MethodHead && !apip.pathHasApi(urlWithNoQuery, http.MethodHead) {
		lookupMethod = http.MethodGet
	}

	// Check api is supported and save it in nodeMsg
	apiCont, err := apip.getSupportedApi(urlWithNoQuery, lookupMethod)
	if err != nil {
		return nil, err
	}
	// The node is sent the path as the client wrote it, an encoded slash included (common.JoinURLPath,
	// rulebook Part V §2.2, MAG-5259). A node may read "%2F" as a slash, the path matched above, or
	// keep it inside its segment, as Go's ServeMux does, and then serve another api: ".../supply/ibc%2FX"
	// is an unlisted read above, and ".../supply/{denom}" to such a node. The router takes the stricter
	// of the two readings: a request either reading switches off is refused, and one that either
	// reading makes a write is handled as that write, so it is never retried or sent again as a read.
	// Each reading is looked up on its own method: a HEAD on the GET of a path that has no HEAD api.
	// Where both readings are reads, the request is the decoded path's, its compute units, requested
	// block, add-on and archive routing included, as on main; a node that keeps the encoded slash may
	// serve the other read.
	segmentsKeepEncodedSlashes := false
	if keptPath, ok := encodedSlashReading(urlObj); ok {
		keptLookupMethod := connectionType
		if connectionType == http.MethodHead && !apip.pathHasApi(keptPath, http.MethodHead) {
			keptLookupMethod = http.MethodGet
		}
		keptCont, err := apip.getSupportedApi(keptPath, keptLookupMethod)
		if err != nil {
			return nil, err
		}
		if isRESTWrite(keptCont.api) && !isRESTWrite(apiCont.api) {
			apiCont, urlWithNoQuery, lookupMethod, segmentsKeepEncodedSlashes = keptCont, keptPath, keptLookupMethod, true
		}
	}

	// Extract default block parser
	api := apiCont.api

	apiCollection, err := apip.getApiCollection(lookupMethod, apiCont.collectionKey.InternalPath, apiCont.collectionKey.Addon)
	if err != nil {
		if errors.Is(err, common.APINotSupportedError) {
			return nil, apip.notServedError(connectionType, lookupMethod, urlWithNoQuery)
		}
		return nil, err
	}
	if connectionType == http.MethodHead && lookupMethod == http.MethodGet && isRESTWrite(api) {
		return nil, apip.MethodRefusal(connectionType, urlWithNoQuery)
	}
	metadata = normalizeGenericContentType(metadata, data)
	metadata, overwriteReqBlock, _ := apip.HandleHeaders(metadata, apiCollection, spectypes.Header_pass_send)

	settingHeaderDirective, _, _ := apip.GetParsingByTag(spectypes.FUNCTION_TAG_SET_LATEST_IN_METADATA)
	// Construct restMessage
	restMessage := rpcInterfaceMessages.RestMessage{
		Msg:                        data,
		Path:                       urlPath,
		Broadcast:                  isRESTBroadcast(api, connectionType, urlWithNoQuery),
		SegmentsKeepEncodedSlashes: segmentsKeepEncodedSlashes,
		BaseMessage:                chainproxy.BaseMessage{Headers: metadata, LatestBlockHeaderSetter: settingHeaderDirective},
	}
	// add spec path to rest message so we can extract the requested block.
	restMessage.SpecPath = apiCont.api.Name
	// Set before newParsedChainMessage below: it keeps restMessage.CheckResponseError as a method
	// value, which copies restMessage at that point.
	restMessage.IsWrite = isRESTWrite(api)
	// Where the chain declared plain_text and the list does not name this read (MAG-5254), a 2xx
	// that is not JSON is not the node's answer; so too for a write the list does not name
	// (MAG-6260). A reply to a HEAD has no body by protocol, so a HEAD read never is. A broadcast the
	// spec does not list as a write keeps the rows' reading. Set before newParsedChainMessage below,
	// for the same reason.
	if (restMessage.IsRead() || restMessage.IsWrite) && connectionType != http.MethodHead {
		restMessage.JSONAnswersOnly = common.ReadsJSONAnswersOnly(apip.chainID(),
			common.ErrorRowMethod(spectypes.APIInterfaceRest, apiCollection.CollectionData.Type, api.Name))
	}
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

// encodedSlashReading is a request path as a node that keeps an encoded slash inside its segment reads
// it: the escaped path split on its literal slashes, each segment decoded but for its encoded
// slashes, which stay "%2F" (a spec api's {placeholder} matches one such segment). ok is false when
// the path the node is sent holds no encoded slash: the parser's decoded path is then the only one.
func encodedSlashReading(urlObj *url.URL) (path string, ok bool) {
	escaped := urlObj.EscapedPath()
	if !common.HasEncodedSlash(escaped) {
		return "", false
	}
	segments := strings.Split(escaped, "/")
	for i, segment := range segments {
		decoded, err := url.PathUnescape(segment)
		if err != nil {
			return "", false
		}
		segments[i] = strings.ReplaceAll(decoded, "/", "%2F")
	}
	return strings.Join(segments, "/"), true
}

// isRESTWrite reports whether the spec marks a REST api as a write: stateful, sent to every provider.
func isRESTWrite(api *spectypes.Api) bool {
	return api.Category.Stateful == common.CONSISTENCY_SELECT_ALL_PROVIDERS
}

// isRESTBroadcast reports whether a REST request broadcasts a transaction, so that a tx_response.code
// in its reply is the node's verdict on it (RestMessage.Broadcast, MAG-5326): an api the spec marks
// stateful, or a POST to Cosmos SDK's broadcast path, whether the spec lists it or not. A spec that
// does not list it relays it as an unlisted read (defaultApiContainer). Without this, a node's
// refusal there would be read as the answer, and the client would get it while another node would
// take the transaction.
func isRESTBroadcast(api *spectypes.Api, connectionType, path string) bool {
	if isRESTWrite(api) {
		return true
	}
	return connectionType == http.MethodPost && strings.TrimSuffix(path, "/") == rpcInterfaceMessages.CosmosRESTBroadcastPath
}

// chainID is the chain the parser's spec is for: its index.
func (apip *RestChainParser) chainID() string {
	apip.rwLock.RLock()
	defer apip.rwLock.RUnlock()
	return apip.spec.Index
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

	// Return an error if api is disabled, naming the spec's api (DisabledMethodError), not the path
	// the caller wrote.
	if !api.Enabled {
		return nil, &DisabledMethodError{Method: api.Name, Err: common.APIDisabledError}
	}

	return apiCont, nil
}

// notServedError is why a request in method, looked up on lookupMethod's collections, reaches no
// collection on path. A method the spec has no collection for (decision R-D4) is refused with 405
// (RESTMethodNotAllowedError). A method the spec serves on other paths is APINotSupportedError, which
// the listener refuses with 400: on a spec whose collections all sit on an internal path (TON's /v2
// and /v3), a path none of them lists reaches no collection at all, since an unlisted path is relayed
// only on a collection with no internal path (ticket 4181 is to let it reach the node).
func (apip *RestChainParser) notServedError(method, lookupMethod, path string) error {
	if !apip.hasCollectionOf(lookupMethod) {
		return apip.MethodRefusal(method, path)
	}
	return pathNotServedError(lookupMethod, path)
}

// pathNotServedError is the refusal of a request in method on path, a path no collection of method
// reaches: APINotSupportedError, which the listener refuses with 400, "This path is not served.".
func pathNotServedError(method, path string) error {
	return fmt.Errorf("%w: no %s collection serves the path %s", common.APINotSupportedError, method, path)
}

// MethodRefusal is the refusal of a request in method on path that the path is not served with, for
// ParseMsg and for the listener's answer to a method the web framework does not know:
//
//   - on a spec with no enabled REST collection, ErrRESTSpecServesNothing: the router's
//     configuration, refused as an api the spec switches off is (400);
//   - on a path no method reaches, the path's own refusal (pathNotServedError, 400 "This path is not
//     served."), whatever the method: a 405 there would name in Allow methods the path is not
//     served with either (RFC 9110 §15.5.6);
//   - else RESTMethodNotAllowedError, carrying the methods the path is served with (405 and Allow).
func (apip *RestChainParser) MethodRefusal(method, path string) error {
	if apip.servesNothing() {
		return ErrRESTSpecServesNothing
	}
	allow := apip.AllowedMethods(path)
	if len(allow) == 0 {
		return pathNotServedError(method, path)
	}
	return &RESTMethodNotAllowedError{Method: method, Allow: allow}
}

// servesNothing reports whether the spec has no enabled REST collection, so that no request is
// relayed: the chain's spec, or every REST collection in it, is switched off.
func (apip *RestChainParser) servesNothing() bool {
	apip.rwLock.RLock()
	defer apip.rwLock.RUnlock()
	for _, collection := range apip.apiCollections {
		if collection != nil && collection.Enabled {
			return false
		}
	}
	return true
}

// hasCollectionOf reports whether the spec has an enabled REST collection of method, on any internal
// path or add-on.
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

// pathHasApi reports whether the spec lists an api of method that matches path, switched off or not.
func (apip *RestChainParser) pathHasApi(path, method string) bool {
	apip.rwLock.RLock()
	defer apip.rwLock.RUnlock()
	_, ok, _ := findSpecApiByName(path, method, apip.serverApis)
	return ok
}

// restMethodOrder is the order Allow lists methods in: the common ones first, any other after them,
// alphabetically.
var restMethodOrder = map[string]int{http.MethodGet: 0, http.MethodHead: 1, http.MethodPost: 2, http.MethodPut: 3, http.MethodPatch: 4, http.MethodDelete: 5}

// AllowedMethods is the Allow of a REST request refused for its method: the methods the spec serves
// path with, each one a request on path is relayed with rather than refused (ParseMsg). A method whose
// api for path the spec switches off is left out: that request is refused too. HEAD is listed where
// the path has a HEAD api of its own, or where GET is listed and the path's GET is not a write
// (MAG-3525). It is empty on a path no method reaches (on a spec whose collections all sit on an
// internal path, any path none of them lists) and on a spec that serves nothing: neither is answered
// with a 405 (MethodRefusal).
func (apip *RestChainParser) AllowedMethods(path string) []string {
	if apip == nil {
		return nil
	}
	apip.rwLock.RLock()
	defer apip.rwLock.RUnlock()
	allowed := apip.pathMethodsLocked(path)
	sortRESTMethods(allowed)
	return allowed
}

// pathMethodsLocked is the methods the spec serves path with (AllowedMethods). apip.rwLock must be
// held.
func (apip *RestChainParser) pathMethodsLocked(path string) []string {
	var allowed []string
	getWrite := false
	for key, collection := range apip.apiCollections {
		method := key.ConnectionType
		if method == http.MethodHead || collection == nil || !collection.Enabled || slices.Contains(allowed, method) {
			continue
		}
		if served, write := apip.servesLocked(path, method); served {
			allowed = append(allowed, method)
			if method == http.MethodGet {
				getWrite = write
			}
		}
	}
	if _, ok, _ := findSpecApiByName(path, http.MethodHead, apip.serverApis); ok {
		if served, _ := apip.servesLocked(path, http.MethodHead); served {
			allowed = append(allowed, http.MethodHead)
		}
	} else if slices.Contains(allowed, http.MethodGet) && !getWrite {
		allowed = append(allowed, http.MethodHead)
	}
	return allowed
}

// servesLocked reports whether a request in method on path is relayed rather than refused, and
// whether it is a write: path's own api of method, switched on, in a collection that is, or else
// the collection of method with no internal path or add-on, which relays an unlisted path.
// apip.rwLock must be held.
func (apip *RestChainParser) servesLocked(path, method string) (served, write bool) {
	key := CollectionKey{ConnectionType: method}
	if apiCont, ok, _ := findSpecApiByName(path, method, apip.serverApis); ok {
		if apiCont.api == nil || !apiCont.api.Enabled {
			return false, false
		}
		key = apiCont.collectionKey
		write = isRESTWrite(apiCont.api)
	}
	collection, ok := apip.apiCollections[key]
	return ok && collection != nil && collection.Enabled, write
}

// sortRESTMethods puts methods in the order Allow lists them (restMethodOrder).
func sortRESTMethods(allowed []string) {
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
	// methodRefusal is the refusal of a request in a method the path is not served with
	// (RestChainParser.MethodRefusal), for a method the web framework does not know; nil when the
	// listener was built without the chain's parser.
	methodRefusal func(method, path string) error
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
func restRequestPath(fiberCtx fiber.Ctx) string {
	return common.CollapseLeadingSlashes(requestPathBelowRoot(fiberCtx))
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
	// A DELETE reaches the relay handlers, which refuse it with 405 unless the spec has a DELETE
	// collection. Any method on /favicon.ico but GET and HEAD is refused with the favicon route's
	// Allow (refuseOtherFaviconMethods, MAG-5255).
	app := createAndSetupBaseAppListener(cmdFlags, apil.endpoint.HealthCheckPath, apil.healthReporter, false, listenerAppOption{
		configure: func(config *fiber.Config) {
			config.ErrorHandler = restFrameworkErrorHandler(cmdFlags, apil.endpoint.ChainID)
		},
		faviconGetOnly: true,
	})
	refuseUnknownMethods(app, cmdFlags, apil.endpoint.ChainID, apil.methodRefusal)

	chainID := apil.endpoint.ChainID
	app.Use(faviconPath, refuseOtherFaviconMethods(chainID))
	// A method the spec has no collection for is refused with 405 on both handlers (R-D4). A path no
	// method is served on is restFailedRelay's 400, counted here as the caller's request.
	answerMethodNotAllowed := func(ctx context.Context, fiberCtx fiber.Ctx, err error, _ *pairingtypes.RelayReply) (bool, error) {
		if handled, sendErr := answerRESTMethodNotAllowed(ctx, fiberCtx, err, chainID); handled {
			return true, sendErr
		}
		countRESTPathNotServed(ctx, err, chainID, fiberCtx.Method(), restRequestPath(fiberCtx))
		return false, nil
	}
	failed := restFailedRelay
	testMode := common.IsTestMode(ctx)

	// Catch Post
	app.Post("/*", apil.relayHTTP(httpRelaySpec{
		testMode:    testMode,
		debugRelays: cmdFlags.DebugRelays,
		request: func(fiberCtx fiber.Ctx) httpRelayRequest {
			path := restRequestPath(fiberCtx)
			query := "?" + string(fiberCtx.Request().URI().QueryString())
			body := fiberCtx.Body()
			return httpRelayRequest{
				path: path, url: path + query, body: string(body), connectionType: http.MethodPost,
				logMethod: http.MethodPost, logPath: path,
				opaqueBody: rpcInterfaceMessages.RESTBodyIsOpaque(string(fiberCtx.Request().Header.ContentType()), body),
			}
		},
		logReceived: logReceivedWithSeedAfterDapp("Consumer received a new REST POST request"),
		logModule:   "http in/out",
		// A write's signed bytes never reach these lines, --debug-relays included: the request is not
		// parsed yet, so any long base64 or hex run is taken out of the body, as on GraphQL, a
		// form-encoded one too (Stellar's tx=<envelope>; MAG-5256). A body that is neither JSON nor a
		// form (Aptos's BCS, raw CBOR) is printed as its length only (opaqueBody), on every handler.
		logSafe:     rpcInterfaceMessages.RedactRESTSignedBytes,
		answerError: answerMethodNotAllowed,
		failed:      failed,
		// A node's reply with no Content-Type is labelled by its body, not as JSON (MAG-6399).
		untypedReplyContentType: restUntypedReplyContentType,
	}))
	// Catch the others
	app.Use("/*", apil.relayHTTP(httpRelaySpec{
		testMode:    testMode,
		debugRelays: cmdFlags.DebugRelays,
		request: func(fiberCtx fiber.Ctx) httpRelayRequest {
			path := restRequestPath(fiberCtx)
			query := "?" + string(fiberCtx.Request().URI().QueryString())
			// POST has its own handler above; PUT and PATCH arrive here and carry a body too.
			body, opaque := "", false
			if RestMethodCarriesBody(fiberCtx.Method()) {
				body = string(fiberCtx.Body())
				opaque = rpcInterfaceMessages.RESTBodyIsOpaque(string(fiberCtx.Request().Header.ContentType()), fiberCtx.Body())
			}
			return httpRelayRequest{
				path: path, url: path + query, body: body, connectionType: fiberCtx.Method(),
				logMethod: fiberCtx.Method(), logPath: path, opaqueBody: opaque,
			}
		},
		logReceived: func(ctx context.Context, guid uint64, msgSeed, dappID string, req httpRelayRequest, headers []pairingtypes.Metadata) {
			utils.FormatDebug("Consumer received a new REST non-POST request", receivedAttrs(ctx, guid,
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
		// A node's reply with no Content-Type is labelled by its body, not as JSON (MAG-6399).
		untypedReplyContentType: restUntypedReplyContentType,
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
		BaseChainProxy: BaseChainProxy{averageBlockTime: averageBlockTime, NodeUrl: rpcProviderEndpoint.NodeUrls[0], HashedNodeUrl: chainproxy.HashURL(nodeUrl.Url), ErrorHandler: newNodeErrorHandler(common.TransportREST, rpcProviderEndpoint.ChainID, rpcProviderEndpoint.ApiInterface).forNode(rpcProviderEndpoint.Name, rpcProviderEndpoint.NodeUrls[0].Url), ChainID: rpcProviderEndpoint.ChainID},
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
	// The node url and the path are joined as the REST relay joins them (common.NodeUrl.RequestURL),
	// so a provider's checks (admission, re-verification, health) ask the node for the path and query
	// its relays ask for (MAG-5259).
	urlPath, err := rcp.NodeUrl.RequestURL(nodeMessage.Path)
	if err != nil {
		return nil, err
	}

	// set context with timeout
	connectCtx, cancel := rcp.CapTimeoutForSend(ctx, chainMessage)
	defer cancel()
	// A check follows redirects as a relay of the same request does (MAG-5254): a read's to the url's
	// own site only, a write's to its own site's 307 or 308 only.
	connectCtx = routersession.WithRedirectPolicy(connectCtx, routersession.RESTRedirects(nodeMessage.IsRead()), rcp.NodeUrl.AuthConfig.AuthQuery)

	req, err := http.NewRequestWithContext(connectCtx, connectionTypeSlected, rcp.NodeUrl.AuthConfig.AddAuthPath(urlPath), msgBuffer)
	if err != nil {
		return nil, err
	}

	// setting the content-type to be application/json instead of Go's defult http.DefaultClient
	if connectionTypeSlected == http.MethodPost || connectionTypeSlected == http.MethodPut {
		req.Header.Set("Content-Type", common.JSONContentType)
	}

	res, err := rcp.doHTTP(ctx, req, nodeMessage.GetHeaders(), nodeMessage.GetDisableErrorHandling(), chainMessage.GetApi().Name, func(header http.Header) {
		utils.FormatDebug("Sending request to node from provider",
			utils.LogAttr("_method", nodeMessage.Path),
			utils.LogAttr("headers", utils.RedactHeaders(header)),
			utils.LogAttr("apiInterface", spectypes.APIInterfaceRest),
		)
	})
	if err != nil {
		return nil, err
	}
	// A redirect the policy did not follow is no answer, as on a relay (sendRESTRelay): the check
	// fails, and nothing was sent to the place it points to.
	if routersession.RedirectOrInformational(res.status) {
		return nil, common.NewRouterErrorWrapping(common.RouterErrorNodeURLRefused, routersession.ErrRedirectNotFollowed)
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
