package chainlib

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gofiber/fiber/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/parser"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

// GraphQL is served as its own api_interface rather than as a REST POST collection because a
// REST api's identity is its URL path, and every GraphQL operation on a chain shares one path.
// Under a REST spec the api name would be "/graphql" for every request ever sent, and the four
// subsystems keyed on api name would all collapse onto that single key: one cross-validation
// policy for the entire surface, a stateful-write guard that cannot see a mutation, a GET_BLOCKNUM
// parse directive that matches arbitrary user traffic and feeds it to the endpoint tip store, and
// one set of compute units for every operation.
//
// Deriving identity from the request body instead — the way JSON-RPC already derives its method —
// gives each GraphQL root field its own api, and all four subsystems become correct without
// changing anything outside this interface.

type GraphQLChainParser struct {
	BaseChainParser
}

// NewGraphQLChainParser creates a new instance of GraphQLChainParser
func NewGraphQLChainParser() (chainParser *GraphQLChainParser, err error) {
	parser := &GraphQLChainParser{}
	// GraphQL-over-HTTP is POST only, so there is no websocket route to verify. Sui's schema
	// does declare a Subscription type as of server 1.80.1 (checkpoints, transactions, events),
	// but subscriptions need a websocket or SSE transport that GraphQL-over-HTTP POST cannot
	// carry, and the production streaming path on this chain is gRPC, which already has its
	// own SUBSCRIBE directives.
	parser.skipWebsocketVerification = true
	return parser, nil
}

func (apip *GraphQLChainParser) getApiCollection(connectionType, internalPath, addon string) (*spectypes.ApiCollection, error) {
	if apip == nil {
		return nil, errors.New("ChainParser not defined")
	}
	return apip.BaseChainParser.getApiCollection(connectionType, internalPath, addon)
}

func (apip *GraphQLChainParser) getSupportedApi(name, connectionType, internalPath string) (*ApiContainer, error) {
	if apip == nil {
		return nil, errors.New("GraphQLChainParser not defined")
	}
	apiKey := ApiKey{Name: name, ConnectionType: connectionType, InternalPath: internalPath}
	return apip.BaseChainParser.getSupportedApi(apiKey)
}

// CraftMessage crafts a chain message from a spec parse directive, for verifications and the
// head poll. The directive's function_template is the GraphQL request body.
func (apip *GraphQLChainParser) CraftMessage(parsing *spectypes.ParseDirective, connectionType string, craftData *CraftData, metadata []pairingtypes.Metadata) (ChainMessageForSend, error) {
	if craftData != nil {
		// GraphQL has no request path, so craftData.Path is ignored: the operation is named in
		// the body, which is what ParseMsg resolves the api from.
		chainMessage, err := apip.ParseMsg(craftData.InternalPath, craftData.Data, craftData.ConnectionType, metadata, extensionslib.ExtensionInfo{LatestBlock: 0})
		if err != nil {
			return nil, err
		}
		// A directive's template must invoke the operation the directive names. When it does
		// not, ParseMsg resolves the api from the template's own root field and the crafted
		// message carries a different api than the caller asked for — and for a tagged
		// directive, GetParseDirective then attaches nothing. The poll path happens not to read
		// the directive back off the crafted message today, so a mismatch would be invisible:
		// refuse it here rather than let a spec typo degrade silently.
		if parsing != nil && parsing.ApiName != "" && chainMessage.GetApi().Name != parsing.ApiName {
			return nil, utils.FormatError("graphql parse directive template does not invoke the operation it names", nil,
				utils.LogAttr("apiName", parsing.ApiName),
				utils.LogAttr("templateOperation", chainMessage.GetApi().Name),
				utils.LogAttr("functionTag", parsing.FunctionTag),
			)
		}
		chainMessage.AppendHeader(metadata)
		return chainMessage, nil
	}

	apiCont, err := apip.getSupportedApi(parsing.ApiName, connectionType, "")
	if err != nil {
		return nil, err
	}
	apiCollection, err := apip.getApiCollection(connectionType, apiCont.collectionKey.InternalPath, apiCont.collectionKey.Addon)
	if err != nil {
		return nil, err
	}

	// A directive with no template has no request body to send. GraphQL names its operation in
	// the body and nowhere else, so unlike gRPC — where an empty payload is a legitimate
	// no-argument call — an empty template here is a spec gap, not an empty request.
	if parsing.FunctionTemplate == "" {
		return nil, utils.FormatError("graphql parse directive has no function template", nil,
			utils.LogAttr("apiName", parsing.ApiName),
			utils.LogAttr("functionTag", parsing.FunctionTag),
		)
	}

	graphqlMessage, err := rpcInterfaceMessages.ParseGraphQLMsg([]byte(parsing.FunctionTemplate))
	if err != nil {
		return nil, utils.FormatError("failed parsing graphql function template", err,
			utils.LogAttr("apiName", parsing.ApiName),
			utils.LogAttr("functionTemplate", parsing.FunctionTemplate),
		)
	}
	graphqlMessage.SetChainFamily(apip.chainFamily())
	graphqlMessage.BaseMessage = chainproxy.BaseMessage{Headers: metadata}

	parsedInput := parser.NewParsedInput()
	parsedInput.SetBlock(spectypes.NOT_APPLICABLE)
	return newParsedChainMessage(apiCont.api, apiCollection, parsedInput, nil, graphqlMessage, graphqlMessage.CheckResponseError), nil
}

// ParseMsg parses a GraphQL request body into a chain message.
//
// A single GraphQL request may select several root fields — `{ chainIdentifier checkpoint {...} }`
// is one request naming two operations — which is structurally a JSON-RPC batch and is combined
// the same way: compute units summed, categories combined to the strictest, the requested block
// taken across all roots. That combination is what keeps a mutation from riding in on a read's
// policy: a request pairing executeTransaction with a query resolves to a stateful api, so the
// cross-validation stateful guard still sees the write.
//
// A root field the spec does not declare is served the way an undeclared method is on every
// interface: getSupportedApi falls back to the default api (`Default-<field>`, 20 compute units,
// deterministic, latest block). Introspection is no exception — `__schema`, `__type` and a
// root-level `__typename` are relayed to the node, so GraphiQL and schema codegen work through
// the router. A mutation is still a write whatever its root fields resolve to (see below).
func (apip *GraphQLChainParser) ParseMsg(url string, data []byte, connectionType string, metadata []pairingtypes.Metadata, extensionInfo extensionslib.ExtensionInfo) (ChainMessage, error) {
	if apip == nil {
		return nil, errors.New("GraphQLChainParser not defined")
	}

	graphqlMessage, err := rpcInterfaceMessages.ParseGraphQLMsg(data)
	if err != nil {
		return nil, err
	}
	// The chain's list reads the replies (MAG-4909): what a Sui error means is Sui's to say.
	graphqlMessage.SetChainFamily(apip.chainFamily())

	internalPath := ""
	if apip.isValidInternalPath(url) {
		internalPath = url
	}

	var combinedApi *spectypes.Api
	var apiCollection *spectypes.ApiCollection
	var blockFold requestedBlockFold
	blockHashes := []string{}
	parsedDefault := true

	for index, rootField := range graphqlMessage.RootFields {
		apiCont, err := apip.getSupportedApi(rootField.Name, connectionType, internalPath)
		if err != nil {
			utils.FormatError("getSupportedApi graphql failed", err,
				utils.LogAttr("operation", rootField.Name),
				utils.LogAttr("connectionType", connectionType),
				utils.LogAttr("internalPath", internalPath),
			)
			return nil, err
		}

		apiCollectionForRootField, err := apip.getApiCollection(connectionType, apiCont.collectionKey.InternalPath, apiCont.collectionKey.Addon)
		if err != nil {
			return nil, utils.FormatError("could not find the graphql api collection", err,
				utils.LogAttr("connectionType", connectionType),
				utils.LogAttr("operation", apiCont.api.Name),
			)
		}

		filteredMetadata, overwriteReqBlock, _ := apip.HandleHeaders(metadata, apiCollectionForRootField, spectypes.Header_pass_send)
		settingHeaderDirective, _, _ := apip.GetParsingByTag(spectypes.FUNCTION_TAG_SET_LATEST_IN_METADATA)
		graphqlMessage.BaseMessage = chainproxy.BaseMessage{Headers: filteredMetadata, LatestBlockHeaderSetter: settingHeaderDirective}

		parsedInput := parser.NewParsedInput()
		if overwriteReqBlock == "" {
			// Parse the block against this root field's own arguments, so a multi-root request
			// does not resolve every root's block from the first root's arguments.
			rootFieldInput := graphqlMessage.RootFieldInput(index)
			parsedInput = parser.ParseBlockFromParams(rootFieldInput, apiCont.api.BlockParsing, apiCont.api.Parsers)
			if hashes, err := parsedInput.GetBlockHashes(); err == nil {
				blockHashes = append(blockHashes, hashes...)
			}
			if !parsedInput.UsedDefaultValue {
				parsedDefault = false
			}
		} else {
			parsedBlock, err := graphqlMessage.ParseBlock(overwriteReqBlock)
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

		// A root field that names no block (chainIdentifier) does not decide the request's
		// block; see requestedBlockFold (MAG-4381).
		parsedBlock := parsedInput.GetBlock()
		blockFold.add(parsedBlock, parsedBlock, parsedInput, overwriteReqBlock == "" && apiNamesNoBlock(apiCont.api))
		if index == 0 {
			combinedApi = apiCont.api
			apiCollection = apiCollectionForRootField
			continue
		}

		if apiCollectionForRootField.CollectionData.AddOn != "" && apiCollectionForRootField.CollectionData.AddOn != apiCollection.CollectionData.AddOn {
			if apiCollection.CollectionData.AddOn != "" {
				return nil, utils.FormatError("unable to parse a graphql request selecting root fields from multiple addons", nil,
					utils.LogAttr("first addon", apiCollection.CollectionData.AddOn),
					utils.LogAttr("second addon", apiCollectionForRootField.CollectionData.AddOn),
				)
			}
			apiCollection = apiCollectionForRootField
		}

		category := combinedApi.GetCategory().Combine(apiCont.api.GetCategory())
		combinedApi = &spectypes.Api{
			Enabled:      combinedApi.Enabled && apiCont.api.Enabled,
			Name:         combinedApi.Name + rpcInterfaceMessages.GraphQLMethodSeparator + apiCont.api.Name,
			ComputeUnits: combinedApi.ComputeUnits + apiCont.api.ComputeUnits,
			Category:     category,
			BlockParsing: spectypes.BlockParser{
				ParserArg:    []string{},
				ParserFunc:   spectypes.PARSER_FUNC_EMPTY,
				DefaultValue: "",
				Encoding:     "",
			},
		}
	}
	latestRequestedBlock, earliestRequestedBlock := blockFold.blocks()

	// ParseGraphQLMsg rejects an operation that selects no root field, so this is unreachable
	// today. It is guarded anyway because the loop below it dereferences both values, and the
	// guarantee lives in another file.
	if combinedApi == nil || apiCollection == nil {
		return nil, utils.FormatError("graphql request resolved to no api", nil,
			utils.LogAttr("method", graphqlMessage.GetMethod()),
		)
	}

	// A mutation is a write whatever the spec says about its root fields. The stateful guard reads
	// the spec's category, and identity is the root field name alone, so a mutation whose root
	// shares a name with a read (or a spec that forgot stateful:1) would otherwise be fanned out
	// for cross-validation and cached like a read. The operation type is in the document, so the
	// guard does not have to trust the spec for it.
	if graphqlMessage.IsMutation() && combinedApi.Category.Stateful != common.CONSISTENCY_SELECT_ALL_PROVIDERS {
		mutationApi := *combinedApi
		mutationApi.Category.Stateful = common.CONSISTENCY_SELECT_ALL_PROVIDERS
		mutationApi.Category.Deterministic = false
		combinedApi = &mutationApi
	}

	parsedInput := parser.NewParsedInput()
	parsedInput.SetBlock(latestRequestedBlock)
	parsedInput.UsedDefaultValue = parsedDefault

	// A single root has no earliest of its own unless its parsers read a range lower bound.
	var earliest *int64
	if len(graphqlMessage.RootFields) > 1 || earliestRequestedBlock != latestRequestedBlock {
		earliest = &earliestRequestedBlock
	}
	// A multi-root request has a combined api name that matches no parse directive, so
	// GetParseDirective returns nil for it — which is the safe direction: a request that
	// merely includes the GET_BLOCKNUM operation alongside others must not be recorded as a
	// tip observation.
	nodeMsg := newParsedChainMessage(combinedApi, apiCollection, parsedInput, blockHashes, graphqlMessage, graphqlMessage.CheckResponseError)
	if earliest != nil {
		nodeMsg.earliestRequestedBlock = *earliest
	}
	// The cache never writes the request as final when the fold left a root field out (MAG-4650).
	nodeMsg.blocklessElement = blockFold.skippedBlocklessElement()
	apip.BaseChainParser.ExtensionParsing(apiCollection.CollectionData.AddOn, nodeMsg, extensionInfo)
	return nodeMsg, nil
}

// SetSpec sets the spec for the GraphQLChainParser
func (apip *GraphQLChainParser) SetSpec(spec spectypes.Spec) {
	if apip == nil {
		return
	}
	apip.rwLock.Lock()
	defer apip.rwLock.Unlock()

	internalPaths, serverApis, taggedApis, apiCollections, headers, verifications := getServiceApis(spec, spectypes.APIInterfaceGraphQL)
	apip.BaseChainParser.Construct(spec, internalPaths, taggedApis, serverApis, apiCollections, headers, verifications)
}

// ChainBlockStats returns block stats from spec
// (spec.AllowedBlockLagForQosSync, spec.AverageBlockTime, spec.BlockDistanceForFinalizedData)
func (apip *GraphQLChainParser) ChainBlockStats() (allowedBlockLagForQosSync int64, averageBlockTime time.Duration, blockDistanceForFinalizedData, blocksInFinalizationProof uint32) {
	if apip == nil {
		return 0, 0, 0, 0
	}
	apip.rwLock.RLock()
	defer apip.rwLock.RUnlock()

	averageBlockTime = time.Duration(apip.spec.AverageBlockTime) * time.Millisecond
	return apip.spec.AllowedBlockLagForQosSync, averageBlockTime, apip.spec.BlockDistanceForFinalizedData, apip.spec.BlocksInFinalizationProof
}

type GraphQLChainListener struct {
	chainListenerBase
}

// NewGraphQLChainListener creates a new instance of GraphQLChainListener
func NewGraphQLChainListener(ctx context.Context, listenEndpoint *routersession.RPCEndpoint,
	relaySender RelaySender, healthReporter HealthReporter,
	rpcConsumerLogs *metrics.RPCConsumerLogs,
) (chainListener *GraphQLChainListener) {
	return &GraphQLChainListener{
		chainListenerBase: chainListenerBase{
			endpoint:       listenEndpoint,
			relaySender:    relaySender,
			healthReporter: healthReporter,
			logger:         rpcConsumerLogs,
		},
	}
}

// Serve http server for GraphQLChainListener
func (apil *GraphQLChainListener) Serve(ctx context.Context, cmdFlags common.ConsumerCmdFlags) {
	if apil == nil {
		return
	}

	// false: this listener serves no websockets and registers no GET route, so handing an
	// upgrade on here would turn a health probe into a chain request. GraphQL subscriptions
	// would need their own transport; gRPC carries streaming on this chain.
	// true: a DELETE reaches refuseGraphQLMethod below instead of the shared 204 (MAG-4524).
	app := createAndSetupBaseAppListener(cmdFlags, apil.endpoint.HealthCheckPath, apil.healthReporter, false, true)

	handlerPost := apil.relayHTTP(httpRelaySpec{
		testMode:    common.IsTestMode(ctx),
		debugRelays: cmdFlags.DebugRelays,
		request: func(fiberCtx *fiber.Ctx) httpRelayRequest {
			path := "/" + fiberCtx.Params("*")
			// The url argument is the internal path, not a route: a GraphQL endpoint serves every
			// operation on one path, and the operation is named in the body.
			return httpRelayRequest{
				path: path, body: string(fiberCtx.Body()), connectionType: http.MethodPost,
				logMethod: http.MethodPost, logPath: path,
			}
		},
		logReceived: logReceivedWithSeedAfterDapp("Consumer received a new GraphQL request"),
		logModule:   "graphql in/out",
		// A write's signed bytes never reach a log line, --debug-relays included (MAG-5122).
		logSafe:  rpcInterfaceMessages.RedactGraphQLSignedBytes,
		noAnswer: noAnswerGraphQL,
		// A request the router refused by one of its OWN limits: too many root fields, too deep a
		// document, too deep a chain of fragment spreads. Or one whose wrapper keys the router and
		// the node would read as two different requests, or whose document holds a mutation beside
		// another operation (MAG-4908). Or one the router cannot read: a body that is not one JSON
		// object, a member of the wrong type, no query, a query that does not parse, an operation it
		// cannot select, a cyclic or undefined fragment, a subscription (MAG-4351, refused rather
		// than forwarded by the owner's decision of 2026-11-09). Nothing failed — the router
		// read the request and declined to serve it, and its own relay_end line says so (outcome
		// rejected_before_dispatch, status 0). The refusal carries no status, so it used to fall to
		// the 500: the status for "the server failed", which every alert rule counts as an outage
		// of the router and every retry policy resends a request that can never succeed. It gets a
		// client-error status and a GraphQL error document the caller's client can actually read
		// (MAG-4577), with the GraphQL error code of the MAG-4351 family in extensions.
		//
		// The refusal's own message is used, not the masked envelope: it is router-authored, so it
		// carries nothing to redact, and the masking exists for upstream errors that can leak a node
		// url's credentials. A limit refusal is constant apart from the limit's number; a refused
		// request member is quoted as the client sent it, and it differs from a known member only
		// by letter case (MAG-4908); an unreadable request quotes at most the client's own names and
		// the token its parser stopped at, never a decoder's error text (MAG-4351).
		//
		// A refused write's shape (check Q8: a mutation beside another operation, or a mutation
		// with more than one root field) also says Router-Write-Outcome: not_sent, so the caller
		// knows for certain the write never ran and can send it again fixed (MAG-5120).
		refusal: func(err error, msgSeed string) (int, []byte, string, map[string]string, bool) {
			// A refusal of the request itself made after parsing, such as a router-select-provider
			// name no provider of the router carries (MAG-3800): the same refusal document, with
			// REQUEST_REFUSED. A refused write's Router-Write-Outcome: not_sent comes on the relay
			// reply's headers, which relayHTTP sends with this document: the router sets it there,
			// since only it knows the request was a mutation.
			if message, ok := refusedRequestMessage(err); ok {
				return graphQLRefusalStatus, convertToGraphQLError(message, rpcInterfaceMessages.GraphQLRequestRefusedCode, msgSeed), message, nil, true
			}
			refusal := rpcInterfaceMessages.GraphQLRefusalFrom(err)
			if refusal == nil {
				return 0, nil, "", nil, false
			}
			var headers map[string]string
			if outcome := refusal.WriteOutcome(); outcome != "" {
				headers = map[string]string{common.WRITE_OUTCOME_HEADER_NAME: outcome}
			}
			return graphQLRefusalStatus, convertToGraphQLError(refusal.ClientMessage(), refusal.Code(), msgSeed), refusal.ClientMessage(), headers, true
		},
		errorBody: func(_ *fiber.Ctx, _ *common.RelayResult, errMasking, _ string) []byte {
			return convertToJsonError(errMasking)
		},
	})

	// GraphQL-over-HTTP is POST only here. A GET carries its query in the URL, which is the very
	// identity collapse this interface exists to avoid, so it is refused rather than served.
	app.Post("/*", handlerPost)
	app.Use("/*", refuseGraphQLMethod)

	apil.listen(ctx, app)
}

// refuseGraphQLMethod answers a request in any method the GraphQL listener does not serve, at any
// path but the health path: GET, PUT, PATCH, DELETE, HEAD and the rest (MAG-4524, the GraphQL
// chapter's method check). OPTIONS keeps the shared listener's 204, and a POST is served.
//
// The reply is 405 with Allow: POST, which tells the caller the one method that is served, and the
// router's own GraphQL error with the code REQUEST_REFUSED, its guid in extensions and in Router-Guid,
// like every other refusal (MAG-4351). No provider is asked. A HEAD gets the status and the headers,
// since a HEAD reply has no body. A DELETE used to get 204 with nothing done, so a client bug read
// as success; a GET, a PUT and a PATCH got a body with no errors list, which no GraphQL client can
// read.
func refuseGraphQLMethod(fiberCtx *fiber.Ctx) error {
	guid := strconv.FormatUint(utils.GenerateUniqueIdentifier(), 10)
	utils.FormatDebug("graphql request refused: the method is not served",
		utils.LogAttr("method", fiberCtx.Method()),
		utils.LogAttr("path", fiberCtx.Path()),
		utils.LogAttr("GUID", guid),
	)
	fiberCtx.Set(fiber.HeaderAllow, fiber.MethodPost)
	fiberCtx.Set(fiber.HeaderContentType, fiber.MIMEApplicationJSONCharsetUTF8)
	fiberCtx.Set(common.GUID_HEADER_NAME, guid)
	fiberCtx.Status(fiber.StatusMethodNotAllowed)
	return fiberCtx.Send(convertToGraphQLError("graphql requests must be sent as HTTP POST", rpcInterfaceMessages.GraphQLRequestRefusedCode, guid))
}

// Shutdown drains in-flight HTTP requests and closes the listener.
// GraphQL has no client-facing WebSockets, so no 1001 close frames are needed.
func (apil *GraphQLChainListener) Shutdown(ctx context.Context) error {
	if apil == nil {
		return nil
	}
	return apil.gate.close(ctx)
}

type GraphQLChainProxy struct {
	BaseChainProxy
}

func NewGraphQLChainProxy(ctx context.Context, nConns uint, rpcProviderEndpoint routersession.RPCProviderEndpoint, chainParser ChainParser) (ChainProxy, error) {
	if err := requireNodeUrl(rpcProviderEndpoint); err != nil {
		return nil, err
	}

	validateEndpoints(rpcProviderEndpoint.NodeUrls, spectypes.APIInterfaceGraphQL)

	_, averageBlockTime, _, _ := chainParser.ChainBlockStats()
	nodeUrl := rpcProviderEndpoint.NodeUrls[0]
	nodeUrl.Url = strings.TrimSuffix(rpcProviderEndpoint.NodeUrls[0].Url, "/")
	return &GraphQLChainProxy{
		BaseChainProxy: BaseChainProxy{
			averageBlockTime: averageBlockTime,
			NodeUrl:          nodeUrl,
			HashedNodeUrl:    chainproxy.HashURL(nodeUrl.Url),
			ErrorHandler:     newNodeErrorHandler(common.TransportREST, rpcProviderEndpoint.ChainID, rpcProviderEndpoint.ApiInterface),
			ChainID:          rpcProviderEndpoint.ChainID,
		},
	}, nil
}

// SendNodeMsg posts the GraphQL document to the endpoint's base URL.
//
// Unlike REST, the URL never varies: the operation is named in the body, so every request on a
// chain goes to the one endpoint URL the spec configures.
func (gcp *GraphQLChainProxy) SendNodeMsg(ctx context.Context, chainMessage ChainMessageForSend) (relayReply *RelayReplyWrapper, err error) {
	// appending hashed url
	grpc.SetTrailer(ctx, metadata.Pairs(RPCProviderNodeAddressHash, gcp.BaseChainProxy.HashedNodeUrl))

	rpcInputMessage := chainMessage.GetRPCMessage()
	nodeMessage, ok := rpcInputMessage.(*rpcInterfaceMessages.GraphQLMessage)
	if !ok {
		return nil, utils.FormatError("invalid message type in graphql, failed to cast RPCInput from chainMessage", nil, traceAttrs(ctx,
			utils.Attribute{Key: "rpcMessage", Value: rpcInputMessage},
		)...)
	}

	connectCtx, cancel := gcp.CapTimeoutForSend(ctx, chainMessage)
	defer cancel()

	msgBuffer := bytes.NewBuffer(nodeMessage.Msg)
	req, err := http.NewRequestWithContext(connectCtx, http.MethodPost, gcp.NodeUrl.AuthConfig.AddAuthPath(gcp.NodeUrl.Url), msgBuffer)
	if err != nil {
		return nil, err
	}

	// The router prints the request body itself (it forwards the caller's document verbatim as
	// JSON), so the content type is ours to declare, as it is for JSON-RPC.
	req.Header.Set("Content-Type", common.JSONContentType)

	res, err := gcp.doHTTP(ctx, req, nodeMessage.GetHeaders(), nodeMessage.GetDisableErrorHandling(), chainMessage.GetApi().Name, func(header http.Header) {
		utils.FormatInfo("Sending request to node from provider",
			utils.LogAttr("_method", nodeMessage.GetMethod()),
			utils.LogAttr("headers", utils.RedactHeaders(header)),
			utils.LogAttr("apiInterface", spectypes.APIInterfaceGraphQL),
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

	// Every GraphQL reply is a JSON document, errors included — the interface has no other
	// representation — so a non-JSON body did not come from a GraphQL endpoint.
	if err := gcp.HandleJSONFormatError(reply.RelayReply.Data); err != nil {
		return nil, utils.FormatError("GraphQL reply is neither a JSON object nor a JSON array of objects", nil,
			utils.Attribute{Key: "reply.Data", Value: string(reply.RelayReply.Data)},
		)
	}

	return reply, nil
}
