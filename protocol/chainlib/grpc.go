package chainlib

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/goccy/go-json"

	"github.com/gogo/protobuf/jsonpb"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy"
	dyncodec "github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy/dyncodec"
	"github.com/magma-Devs/smart-router/protocol/parser"
	"github.com/magma-Devs/smart-router/version"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"

	"github.com/fullstorydev/grpcurl"
	"github.com/golang/protobuf/proto"
	"github.com/jhump/protoreflect/desc"
	"github.com/jhump/protoreflect/dynamic"
	"github.com/jhump/protoreflect/grpcreflect"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"google.golang.org/grpc/status"
)

// GrpcNodeErrorResponse is the JSON a node's gRPC error travels in through the relay, written
// by the direct gRPC connection and read back by the listener; one type, so the two agree.
type GrpcNodeErrorResponse = routersession.GRPCNodeErrorResponse

type GrpcChainParser struct {
	BaseChainParser

	// codecMu orders the writes of registry and codec (setupForListener, setupForProvider) against
	// their reads: the chain's verification retry loop can clone the parser (cloneForValidation)
	// while its listener is still setting it up, as soon as the chain's store gains a definition a
	// held url lacked (MAG-5134).
	codecMu  sync.RWMutex
	registry *dyncodec.Registry
	codec    *dyncodec.Codec

	// descriptorConfig records which node-url's grpc-config produced registry/codec,
	// so a second node-url asking for a different one is caught rather than silently
	// winning. See setupForProvider.
	descriptorConfig *common.GrpcDescriptorConfig

	// descriptors is the chain's method definitions from any of its providers, one store per
	// way its urls resolve them (MAG-5134), shared by the gRPC connections and stream pools of
	// the chain and by verification. A clone for validation keeps the same stores.
	descriptors *routersession.ChainDescriptorGroups

	// onUnreadBlock, when set, is told why a client request's block could not be read for
	// want of a method definition (MAG-4563).
	onUnreadBlock atomic.Pointer[func(reason string)]
}

// SetUnreadBlockObserver sets the function told, once per client request, why its block could
// not be read for want of a method definition (dyncodec.Registry.UnreadBlockReason).
func (apip *GrpcChainParser) SetUnreadBlockObserver(observe func(reason string)) {
	apip.onUnreadBlock.Store(&observe)
}

// unreadBlockOnce returns the observer for one request, called at most once however many times
// the request's block is parsed, or nil when none is set.
func (apip *GrpcChainParser) unreadBlockOnce() func(string) {
	observe := apip.onUnreadBlock.Load()
	if observe == nil || *observe == nil {
		return nil
	}
	var once sync.Once
	return func(reason string) { once.Do(func() { (*observe)(reason) }) }
}

// GrpcChainDescriptors returns the chain's shared method definition stores when parser is a gRPC
// chain's parser, and nil otherwise. A url reads and adds to the store For its grpc-config.
func GrpcChainDescriptors(parser ChainParser) *routersession.ChainDescriptorGroups {
	if grpcParser, ok := parser.(*GrpcChainParser); ok && grpcParser != nil {
		return grpcParser.descriptors
	}
	return nil
}

// NewGrpcChainParser creates a new instance of GrpcChainParser
func NewGrpcChainParser() (chainParser *GrpcChainParser, err error) {
	parser := &GrpcChainParser{descriptors: routersession.NewChainDescriptorGroups()}
	parser.skipWebsocketVerification = SkipWebsocketVerificationDefault
	return parser, nil
}

// cloneForValidation returns a *GrpcChainParser with isolated registry/codec
// fields so callers (one-shot verification flows) can safely pass the result
// into NewGrpcChainProxy → setupForProvider without mutating the live parser.
//
// Read-only-after-init data on BaseChainParser is aliased — including the
// inner contents of `spec` (a protobuf with nested slices/maps), which is
// copied by value but whose nested fields remain shared. This is sound only
// because the live serving path treats spec as immutable post-init; the rare
// SetSpec / SetPolicy mutators run at init or at known quiescent moments.
//
// The new BaseChainParser is constructed via struct literal, so its rwLock
// is a fresh zero-value — no mutex is copied. Note the trade-off: because the
// clone has a *separate* mutex from the live parser, the two cannot
// synchronize. If a live-path SetSpec were to race with a
// validation reader on the clone, the clone could observe a torn write of
// nested spec fields. We accept that risk since the alternative — sharing the
// parser instance — corrupts the live registry/codec when validation's bounded
// context is cancelled, panicking gRPC relays on a nil connector.
//
// registry/codec are aliased initially; setupForProvider on the clone will
// replace the *clone's* fields, leaving the live parser untouched.
//
// descriptorConfig is deliberately NOT carried over: it records which node-url
// produced the clone's registry, and the clone is built for a verification
// endpoint whose node-url set is chosen by the caller. Starting it at nil lets
// the clone record what it is actually given, and still catches a conflict
// within that set.
func (apip *GrpcChainParser) cloneForValidation() *GrpcChainParser {
	registry, codec := apip.codecs()
	return &GrpcChainParser{
		BaseChainParser: BaseChainParser{
			internalPaths:     apip.internalPaths,
			taggedApis:        apip.taggedApis,
			spec:              apip.spec,
			serverApis:        apip.serverApis,
			apiCollections:    apip.apiCollections,
			headers:           apip.headers,
			verifications:     apip.verifications,
			allowedAddons:     apip.allowedAddons,
			allowedExtensions: apip.allowedExtensions,
			extensionParser:   apip.extensionParser,

			// Carried, not re-seeded from the package default: the clone must verify
			// under the same ws policy as the parser it stands in for.
			skipWebsocketVerification: apip.SkipWebsocketVerification(),
		},
		registry:    registry,
		codec:       codec,
		descriptors: apip.descriptors,
	}
}

// codecs reads the registry and codec block parsing uses, as one pair.
func (apip *GrpcChainParser) codecs() (*dyncodec.Registry, *dyncodec.Codec) {
	apip.codecMu.RLock()
	defer apip.codecMu.RUnlock()
	return apip.registry, apip.codec
}

// setCodecs sets the registry block parsing uses, and its codec, as one pair.
func (apip *GrpcChainParser) setCodecs(registry *dyncodec.Registry) {
	codec := dyncodec.NewCodec(registry)
	apip.codecMu.Lock()
	defer apip.codecMu.Unlock()
	apip.registry, apip.codec = registry, codec
}

func (apip *GrpcChainParser) getApiCollection(connectionType, internalPath, addon string) (*spectypes.ApiCollection, error) {
	if apip == nil {
		return nil, errors.New("ChainParser not defined")
	}
	return apip.BaseChainParser.getApiCollection(connectionType, internalPath, addon)
}

func (apip *GrpcChainParser) getSupportedApi(name, connectionType string) (*ApiContainer, error) {
	// Guard that the GrpcChainParser instance exists
	if apip == nil {
		return nil, errors.New("ChainParser not defined")
	}
	apiKey := ApiKey{Name: name, ConnectionType: connectionType}
	return apip.BaseChainParser.getSupportedApi(apiKey)
}

// methodInSpec reads what the chain spec says about a gRPC method before any of the call's
// messages: switchedOff when the spec lists it with "enabled": false or only in a collection it
// disables, subscription when a SUBSCRIBE parse directive names it. A method the spec does not
// list is neither.
func (apip *GrpcChainParser) methodInSpec(method string) (switchedOff, subscription bool) {
	if apip == nil {
		return false, false
	}
	api, collection, ok := apip.specEntry(ApiKey{Name: method})
	if !ok {
		return false, false
	}
	if !api.Enabled {
		return true, false
	}
	directive := GetParseDirective(api, collection)
	return false, directive != nil && directive.FunctionTag == spectypes.FUNCTION_TAG_SUBSCRIBE
}

// methodListed reports whether the chain spec lists a gRPC method, switched off or not.
func (apip *GrpcChainParser) methodListed(method string) bool {
	if apip == nil {
		return false
	}
	_, _, ok := apip.specEntry(ApiKey{Name: method})
	return ok
}

// setupForListener builds the listener's registry for block parsing on the router's
// upstream reflection snapshots. It never relays reflection: the relay path refuses
// it as a streaming method (MAG-4217). Without a source no descriptor resolves, and
// binary requests parse as NOT_APPLICABLE.
func (apip *GrpcChainParser) setupForListener(reflectionSource grpcproxy.ReflectionSource) {
	apip.setCodecs(dyncodec.NewRegistry(dyncodec.NewSnapshotRemote(reflectionSource)))
}

// setupForProvider builds the registry that backs GrpcMessage.dynamicResolve —
// the path GetParams takes for binary-proto requests, and therefore what block
// parsing depends on. It honours grpc-config for the same reason SendNodeMsg does:
// a node that does not serve reflection would otherwise boot and then fail here,
// at parse time, instead of at connect time (MAG-2350).
func (apip *GrpcChainParser) setupForProvider(reflectionConnection *grpc.ClientConn, grpcConfig *common.GrpcConfig) error {
	// registry/codec are per parser; grpc-config is per node-url. A parser shared
	// across node-urls — the chain router's — is bound by each proxy in turn, in map
	// order, so node-urls that disagree would parse blocks against a different
	// descriptor set on each run: refuse that rather than pick one at random
	// (MAG-2350). Verification builds each connection's proxy on a clone of its own.
	// Compared as each behaves (EffectiveDescriptorConfig), as the chain's definition stores are
	// grouped (routersession.ChainDescriptorGroups): a path reflection does not read, or one file
	// written two ways, is no conflict.
	wanted := grpcConfig.EffectiveDescriptorConfig()
	if apip.descriptorConfig != nil && *apip.descriptorConfig != wanted {
		return utils.FormatError("conflicting gRPC descriptor-source across a chain's node-urls", nil,
			utils.LogAttr("configured", apip.descriptorConfig.String()),
			utils.LogAttr("conflicting", wanted.String()),
			utils.LogAttr("resolution", "block parsing resolves through one registry per chain, so every gRPC node-url on a chain must declare the same descriptor-source and descriptor-set-path"))
	}

	// grpc-config is what bounds reflection here. Without it a node that accepts
	// the reflection stream and never answers blocks until BootValidateTimeout
	// tears the connector down, and the failure reads as a closed pool (MAG-3371).
	var remote dyncodec.ProtoFileRegistry = dyncodec.NewGRPCReflectionProtoFileRegistryFromConn(reflectionConnection, grpcConfig.GetReflectionTimeout())
	remote, err := dyncodec.ProtoFileRegistryForGrpcConfig(grpcConfig, remote)
	if err != nil {
		return err
	}
	apip.setCodecs(dyncodec.NewRegistry(remote))
	apip.descriptorConfig = &wanted
	return nil
}

func (apip *GrpcChainParser) CraftMessage(parsing *spectypes.ParseDirective, connectionType string, craftData *CraftData, metadata []pairingtypes.Metadata) (ChainMessageForSend, error) {
	if craftData != nil {
		return parseCraftedMessage(apip, craftData.Path, craftData.Data, craftData.ConnectionType, metadata)
	}

	grpcMessage := &rpcInterfaceMessages.GrpcMessage{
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
	parsedInput := &parser.ParsedInput{}
	parsedInput.SetBlock(spectypes.NOT_APPLICABLE)
	return newParsedChainMessage(apiCont.api, apiCollection, parsedInput, nil, grpcMessage, grpcMessage.CheckResponseError), nil
}

// HydrateGrpcResponseParsing attaches the protobuf method descriptor (and a JSON formatter built
// from it) to a crafted gRPC chain message so its BINARY-protobuf response can be parsed.
//
// The chain proxy's relay path resolves the descriptor via live reflection during the send
// (see the SendNodeMsg path) and calls SetParsingData itself. But a caller that sends a gRPC poll
// through a routersession.DirectRPCConnection — the per-endpoint ChainTracker poller — gets the
// descriptor resolved INSIDE the connection (it caches it and exposes it via GetCachedMethodDescriptor)
// and a raw protobuf response back, so the crafted message has no descriptor. This wires the
// connection's descriptor into that message.
//
// The formatter is grpcurl FormatJSON — the SAME formatter the relay path uses (RequestParserAndFormatter
// above), so the JSON it emits has identical (camelCase) field names and the spec's result_parsing
// parser_arg navigation behaves identically on poll and relay responses.
func HydrateGrpcResponseParsing(chainMessage ChainMessageForSend, methodDescriptor *desc.MethodDescriptor) error {
	if methodDescriptor == nil {
		return utils.FormatError("HydrateGrpcResponseParsing: nil method descriptor", nil)
	}
	grpcMessage, ok := chainMessage.GetRPCMessage().(*rpcInterfaceMessages.GrpcMessage)
	if !ok {
		return utils.FormatError("HydrateGrpcResponseParsing: chain message is not a gRPC message", nil)
	}
	descriptorSource, err := grpcurl.DescriptorSourceFromFileDescriptors(methodDescriptor.GetFile())
	if err != nil {
		return utils.FormatError("HydrateGrpcResponseParsing: failed building descriptor source", err)
	}
	// Only the formatter is used. grpcurl still builds its request decoder over the reader, and
	// encoding/json panics on a nil one, so it gets an empty reader.
	_, formatter, err := grpcurl.RequestParserAndFormatter(grpcurl.FormatJSON, descriptorSource, bytes.NewReader(nil), grpcurl.FormatOptions{
		EmitJSONDefaultFields: false,
		IncludeTextSeparator:  false,
		AllowUnknownFields:    true,
	})
	if err != nil {
		return utils.FormatError("HydrateGrpcResponseParsing: failed building formatter", err)
	}
	grpcMessage.SetParsingData(methodDescriptor, formatter)
	return nil
}

// ParseMsg parses message data into chain message object
func (apip *GrpcChainParser) ParseMsg(url string, data []byte, connectionType string, metadata []pairingtypes.Metadata, extensionInfo extensionslib.ExtensionInfo) (ChainMessage, error) {
	// Guard that the GrpcChainParser instance exists
	if apip == nil {
		return nil, errors.New("GrpcChainParser not defined")
	}

	// Check API is supported and save it in nodeMsg.
	apiCont, err := apip.getSupportedApi(url, connectionType)
	if err != nil {
		return nil, utils.FormatError("failed to getSupportedApi gRPC", err, utils.LogAttr("url", url), utils.LogAttr("connectionType", connectionType))
	}

	apiCollection, err := apip.getApiCollection(connectionType, apiCont.collectionKey.InternalPath, apiCont.collectionKey.Addon)
	if err != nil {
		return nil, utils.FormatError("failed to getApiCollection gRPC", err)
	}

	// A request no node can decode is refused here, once, before any provider is picked.
	registry, codec := apip.codecs()
	if err := checkGrpcRequestMessage(registry, url, data); err != nil {
		return nil, err
	}

	// handle headers
	metadata, overwriteReqBlock, _ := apip.HandleHeaders(metadata, apiCollection, spectypes.Header_pass_send)
	if name, ok := unsendableGrpcHeader(metadata); ok {
		// grpc-go would refuse to send it, and that local refusal must not count against a node.
		return nil, common.NewCallerRefusal(fmt.Sprintf("gRPC header %q has a value gRPC cannot send", name))
	}

	settingHeaderDirective, _, _ := apip.GetParsingByTag(spectypes.FUNCTION_TAG_SET_LATEST_IN_METADATA)

	// Construct grpcMessage
	grpcMessage := rpcInterfaceMessages.GrpcMessage{
		Msg:           data,
		Path:          url,
		Codec:         codec,
		Registry:      registry,
		BaseMessage:   chainproxy.BaseMessage{Headers: metadata, LatestBlockHeaderSetter: settingHeaderDirective},
		OnUnreadBlock: apip.unreadBlockOnce(),
	}
	// The chain's list reads the replies to its write (MAG-5186): what a Sui status means is Sui's to say.
	grpcMessage.SetChainFamily(apip.chainFamily())

	// // Fetch requested block, it is used for data reliability
	// // Extract default block parser
	api := apiCont.api
	parsedInput := parser.NewParsedInput()
	if overwriteReqBlock == "" {
		parsedInput = parser.ParseBlockFromParams(grpcMessage, api.BlockParsing, api.Parsers)
	} else {
		parsedBlock, err := grpcMessage.ParseBlock(overwriteReqBlock)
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

	// the grpc message goes in as a pointer so the descriptors set on it later are seen when parsing
	nodeMsg := newParsedChainMessage(apiCont.api, apiCollection, parsedInput, nil, &grpcMessage, grpcMessage.CheckResponseError)
	nodeMsg.applyParsedRange(parsedInput)
	apip.BaseChainParser.ExtensionParsing(apiCollection.CollectionData.AddOn, nodeMsg, extensionInfo)
	return nodeMsg, nil
}

// SetSpec sets the spec for the GrpcChainParser
func (apip *GrpcChainParser) SetSpec(spec spectypes.Spec) {
	// Guard that the GrpcChainParser instance exists
	if apip == nil {
		return
	}

	// Add a read-write lock to ensure thread safety
	apip.rwLock.Lock()
	defer apip.rwLock.Unlock()

	// extract server and tagged apis from spec
	internalPaths, serverApis, taggedApis, apiCollections, headers, verifications := getServiceApis(spec, spectypes.APIInterfaceGrpc)
	apip.BaseChainParser.Construct(spec, internalPaths, taggedApis, serverApis, apiCollections, headers, verifications)
}

// ChainBlockStats returns block stats from spec
// (spec.AllowedBlockLagForQosSync, spec.AverageBlockTime, spec.BlockDistanceForFinalizedData)
func (apip *GrpcChainParser) ChainBlockStats() (allowedBlockLagForQosSync int64, averageBlockTime time.Duration, blockDistanceForFinalizedData, blocksInFinalizationProof uint32) {
	// Guard that the GrpcChainParser instance exists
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

type GrpcChainListener struct {
	chainListenerBase
	chainParser *GrpcChainParser
	httpServer  *http.Server // captured during Serve so Shutdown can call httpServer.Shutdown
}

func NewGrpcChainListener(
	ctx context.Context,
	listenEndpoint *routersession.RPCEndpoint,
	relaySender RelaySender,
	healthReporter HealthReporter,
	rpcLogs *metrics.RPCLogs,
	chainParser ChainParser,
) (chainListener *GrpcChainListener) {
	// Create a new instance of GrpcChainListener
	chainListener = &GrpcChainListener{
		chainListenerBase: chainListenerBase{
			endpoint:       listenEndpoint,
			relaySender:    relaySender,
			healthReporter: healthReporter,
			logger:         rpcLogs,
		},
		chainParser: chainParser.(*GrpcChainParser),
	}
	return chainListener
}

// logGrpcRelayReceived writes a unary call's request line, at debug. The headers are redacted only
// for a line that is written, so below debug it builds nothing.
func logGrpcRelayReceived(ctx context.Context, method string, headers []pairingtypes.Metadata) {
	if !utils.IsDebugEnabled() {
		return
	}
	utils.FormatDebug("in <<< GRPC Relay ",
		utils.LogAttr("GUID", ctx),
		utils.LogAttr(utils.KEY_REQUEST_ID, ctx),
		utils.LogAttr(utils.KEY_TASK_ID, ctx),
		utils.LogAttr(utils.KEY_TRANSACTION_ID, ctx),
		utils.LogAttr("_method", method),
		utils.LogAttr("headers", common.RedactMetadata(headers)),
	)
}

// grpcReplyIsServed reports whether result's Data is the method's own reply: the gRPC sender and the
// cache write that as HTTP 200, and 0 is gRPC's OK. Any other status is the node's gRPC code, and
// Data is then that status in JSON (GrpcNodeErrorResponse).
func grpcReplyIsServed(result *common.RelayResult) bool {
	return result.StatusCode == http.StatusOK || result.StatusCode == int(codes.OK)
}

// Serve http server for GrpcChainListener
func (apil *GrpcChainListener) Serve(ctx context.Context, cmdFlags common.CmdFlags) {
	// Guard that the GrpcChainListener instance exists
	if apil == nil {
		return
	}

	lis := GetListenerWithRetryGrpc("tcp", apil.endpoint.NetworkAddress)
	apiInterface := apil.endpoint.ApiInterface
	sendRelayCallback := func(ctx context.Context, method string, reqBody []byte) ([]byte, metadata.MD, metadata.MD, error) {
		guid := requestGUID(&ctx)
		// The call's deadline here is the caller's own grpc-timeout. Recorded so an attempt that
		// ends at it is not counted against the endpoint (common.IsClientCancellation).
		ctx = common.WithCallerDeadline(ctx)
		msgSeed := strconv.FormatUint(guid, 10)
		metadataValues, _ := metadata.FromIncomingContext(ctx)
		ctx = utils.ExtractWantedHeadersFromCachedMap(metadataValues, ctx)
		startTime := time.Now()
		// Extract dappID from grpc header
		dappID := extractDappIDFromGrpcHeader(metadataValues)

		grpcHeaders := convertToMetadataMapOfSlices(metadataValues)
		logGrpcRelayReceived(ctx, method, grpcHeaders)
		metricsData := metrics.NewRelayAnalytics(dappID, apil.endpoint.ChainID, apiInterface)
		metricsData.SetProcessingTimestampBeforeRelay(startTime)
		clientIp := common.GetIpFromGrpcContext(ctx)
		relayResult, err := apil.relaySender.SendRelay(ctx, method, string(reqBody), "", dappID, clientIp, metricsData, grpcHeaders)
		relayReply := relayResult.GetReply()
		apil.logger.AddMetricForGrpc(metricsData, err, &metadataValues)

		if err != nil {
			// Every reply below is the router's own (grpcRouterReply): its status, its router error
			// in Router-Error and in an ErrorInfo detail, and the request id in router-guid, as on a
			// served call and on the HTTP refusal (MAG-5131). Masked builds' fallback, the last, has
			// the request id in router-guid and no router error. Even on error the relay result may carry
			// response metadata (the router-cross-validation-* failure headers, a write's
			// Router-Write-Outcome and Router-Tx-Hash): the proxy attaches it as gRPC trailers on the
			// error path, so gRPC clients get the same structured signal as the HTTP interfaces.
			replyMetadata := convertRelayMetaDataToMDMetaData(relayReply.GetMetadata())
			var unclear *common.GRPCWriteOutcomeUnknownError
			if errors.As(err, &unclear) {
				// A write that may have run (MAG-5128): UNKNOWN, whatever the nodes sent, with its
				// sentence as before; its outcome and hash are in the trailers and in the detail.
				reply := grpcRouterReply{code: codes.Unknown, message: unclear.Message, routerError: RouterReplyOutcomeUnknown}
				return nil, replyMetadata, nil, reply.err(msgSeed, replyMetadata)
			}
			if message, ok := refusedRequestMessage(err); ok {
				// The router refused the request itself, so it is the caller's to fix:
				// INVALID_ARGUMENT, the status gRPC gives a wrong request, with one fixed sentence
				// and never err's text, which lists the router's provider names (MAG-3800).
				apil.logger.LogRequestAndResponse("grpc in/out", true, method, relayBodyForLog(string(reqBody), cmdFlags.DebugRelays), "", message, msgSeed, time.Since(startTime), err)
				reply := grpcRouterReply{code: codes.InvalidArgument, message: message, routerError: RouterReplyRequestRefused}
				return nil, replyMetadata, nil, reply.err(msgSeed, replyMetadata)
			}
			if errors.Is(err, common.UnservedGRPCCallError) {
				// A call type the router does not serve, found only once a provider was asked: a
				// method that streams its replies without the router knowing beforehand (MAG-5133).
				// It is refused as the listener's gate refuses it, UNIMPLEMENTED with one fixed sentence.
				// It comes before the no-answer reply below: a refusal of the call type is the same
				// from every provider, so the caller must not read it as UNAVAILABLE and try again,
				// whatever the relay's verdict says about the other attempts.
				message := common.UnservedGRPCCallError.Error()
				apil.logger.LogRequestAndResponse("grpc in/out", true, method, relayBodyForLog(string(reqBody), cmdFlags.DebugRelays), "", message, msgSeed, time.Since(startTime), err)
				reply := grpcRouterReply{code: codes.Unimplemented, message: message, routerError: RouterReplyRequestRefused}
				return nil, replyMetadata, nil, reply.err(msgSeed, replyMetadata)
			}
			if errors.Is(err, common.APINotSupportedError) {
				// A call on a chain spec that serves nothing on gRPC: the spec is switched off as a
				// whole ("enabled": false), or its gRPC collection is and the spec does not list the
				// method. The parser then holds no collection for the call, so its parse fails
				// (getApiCollection) before any provider is picked, and nothing is sent. The router
				// does not serve the method (D13): it is refused as the call gate refuses a method
				// the spec switches off (refuseUnservedCall), UNIMPLEMENTED, REQUEST_REFUSED, with
				// the gate's sentence, in masked builds too.
				message := switchedOffGRPCMethodMessage
				apil.logger.LogRequestAndResponse("grpc in/out", true, method, relayBodyForLog(string(reqBody), cmdFlags.DebugRelays), "", message, msgSeed, time.Since(startTime), err)
				reply := grpcRouterReply{code: codes.Unimplemented, message: message, routerError: RouterReplyRequestRefused}
				return nil, replyMetadata, nil, reply.err(msgSeed, replyMetadata)
			}
			if errors.Is(err, common.GRPCMethodNotDescribedError) {
				// A JSON request every provider asked said it does not describe reached no node
				// (MAG-5134): UNIMPLEMENTED, as a binary call to the method gets from the node, with one
				// fixed sentence. A write's Router-Write-Outcome: not_sent is among the reply's headers.
				message := common.GRPCMethodNotDescribedError.Error()
				apil.logger.LogRequestAndResponse("grpc in/out", true, method, relayBodyForLog(string(reqBody), cmdFlags.DebugRelays), "", message, msgSeed, time.Since(startTime), err)
				reply := grpcRouterReply{code: codes.Unimplemented, message: message, routerError: RouterReplyRequestRefused}
				return nil, replyMetadata, nil, reply.err(msgSeed, replyMetadata)
			}
			if errors.Is(err, common.GRPCRequestNotSentError) {
				// A JSON request the router could build for no provider reached no node (MAG-5134):
				// UNAVAILABLE with one fixed sentence. The reply's headers say what the router knows,
				// a write's Router-Write-Outcome: not_sent among them. No provider gave the router the
				// method's definitions, so no provider could be sent the request: NO_PROVIDERS, or
				// PROVIDER_UNAVAILABLE when the relay ended on a pin it could not use
				// (NotServedRouterReplyCode). The request itself was sent to none.
				message := common.GRPCRequestNotSentError.Error()
				apil.logger.LogRequestAndResponse("grpc in/out", true, method, relayBodyForLog(string(reqBody), cmdFlags.DebugRelays), "", message, msgSeed, time.Since(startTime), err)
				reply := grpcRouterReply{code: codes.Unavailable, message: message, routerError: NotServedRouterReplyCode(err, true)}
				return nil, replyMetadata, nil, reply.err(msgSeed, replyMetadata)
			}
			if noAnswer, ok := grpcNoAnswerStatus(relayResult); ok {
				// No provider answered: the router's own status and sentence, never the transport
				// error, which can hold the router's and a provider's addresses (MAG-5130).
				apil.logger.LogRequestAndResponse("grpc in/out", true, method, relayBodyForLog(string(reqBody), cmdFlags.DebugRelays), "", noAnswer.Message(), msgSeed, time.Since(startTime), err)
				reply := grpcRouterReply{code: noAnswer.Code(), message: noAnswer.Message(), routerError: RouterReplyNoProviderAnswer}
				return nil, replyMetadata, nil, reply.err(msgSeed, replyMetadata)
			}
			// Any other failure gets the router's sentence and none of err's text, which is the
			// router's own account of the relay, with the status of the router error it reads from
			// the failure (grpcRelayFailedReply). A write gets UNAVAILABLE only when it was not sent,
			// and otherwise UNKNOWN. The log lines below keep err, under the request id the reply
			// carries in router-guid. Masked mode keeps its masked reply, except for a value the
			// caller must fix: that sentence holds only the caller's own input or fixed words, so it
			// is kept there, as the refusals above are.
			reply := grpcRelayFailedReply(relayResult, err, apil.chainParser.methodIsWrite(method), replyMetadata)
			masked := metrics.ReturnMaskedErrors != "false" && reply.code != codes.InvalidArgument
			errMasking := apil.logger.GetUniqueGuidResponseForError(err, msgSeed)
			logged := reply.message
			if masked {
				logged = errMasking
			}
			apil.logger.LogRequestAndResponse("grpc in/out", true, method, relayBodyForLog(string(reqBody), cmdFlags.DebugRelays), "", logged, msgSeed, time.Since(startTime), err)
			failure := utils.FormatError("Failed to SendRelay", fmt.Errorf("%s", errMasking))
			if masked {
				// Masked builds' fallback names no router error (grpcproxy.RouterReplyError lists it),
				// but the request id goes in router-guid: the masked reply names the same id, and a
				// failure that came with no relay result has no other header to carry it.
				replyMetadata.Set(common.GUID_HEADER_NAME, msgSeed)
				return nil, replyMetadata, nil, failure
			}
			return nil, replyMetadata, nil, reply.err(msgSeed, replyMetadata)
		}
		// A success is written at debug only (LogRequestAndResponse): the body is copied into a
		// string for a line that is written.
		if utils.IsDebugEnabled() {
			apil.logger.LogRequestAndResponse("grpc in/out", false, method, string(reqBody), "", "", msgSeed, time.Since(startTime), nil)
		}

		// A node's headers and trailers go back as it sent them, those the spec passes (MAG-5129).
		headersToReply := convertRelayMetaDataToMDMetaData(relayReply.Metadata)
		trailersToReply := convertRelayMetaDataToMDMetaData(relayReply.Trailers)

		// The relay's status says whether Data is the method's reply or a node's error status in JSON.
		// The bytes cannot: a protobuf reply can read as JSON too (a CosmWasm query's, whose field 1
		// holds the contract's JSON).
		if !grpcReplyIsServed(relayResult) {
			nodeError := &GrpcNodeErrorResponse{}
			if json.Unmarshal(relayReply.Data, nodeError) == nil {
				// The node's status as it answered: code, message and details, the router's credentials
				// withheld (MAG-5129). A node's refusal of the router (PermissionDenied, Unauthenticated)
				// passes the same way: a node's reply is never rewritten.
				return nil, headersToReply, trailersToReply, nodeError.Status().Err()
			}
		}
		return relayReply.Data, headersToReply, trailersToReply, nil
	}

	// Reflection is answered from the relay sender's upstream snapshots when it can
	// supply them (optional interface), and otherwise for the reflection services alone.
	var reflectionSource grpcproxy.ReflectionSource
	if source, ok := apil.relaySender.(grpcproxy.ReflectionSource); ok {
		reflectionSource = source
		utils.FormatInfo("gRPC reflection support enabled",
			utils.LogAttr("address", apil.endpoint.NetworkAddress),
		)
	}

	// Same optional-interface pattern for server-streaming methods (MAG-2643). Left nil
	// unless BOTH the relay sender has a subscription manager and this chain's spec
	// carries a SUBSCRIBE directive — the callback parses every request it is offered,
	// and that parse is pure overhead on a chain with no streaming methods to find.
	// When it is nil, the listener's gate refuses a streaming method (refuseUnservedCall)
	// rather than having it invoked as a unary call.
	_, _, specHasSubscription := apil.chainParser.GetParsingByTag(spectypes.FUNCTION_TAG_SUBSCRIBE)
	var streamCallback grpcproxy.StreamProxyCallBack
	if subscriptionProvider, ok := apil.relaySender.(GRPCSubscriptionProvider); ok && specHasSubscription {
		if subscriptionManager := subscriptionProvider.GetGRPCSubscriptionManager(); subscriptionManager != nil {
			streamCallback = apil.makeStreamRelayCallback(subscriptionManager, cmdFlags.DebugRelays)
			utils.FormatInfo("gRPC server-streaming support enabled",
				utils.LogAttr("address", apil.endpoint.NetworkAddress),
				utils.LogAttr("chainID", apil.endpoint.ChainID),
			)
		}
	}

	servesSubscriptions := streamCallback != nil
	callGate := func(ctx context.Context, method string) error {
		return apil.refuseUnservedCall(ctx, method, servesSubscriptions)
	}

	_, httpServer, err := grpcproxy.NewGRPCProxyWithReflection(sendRelayCallback, apil.endpoint.HealthCheckPath, cmdFlags, apil.healthReporter, reflectionSource, streamCallback, grpcproxy.WithCallGate(callGate))
	if err != nil {
		utils.FormatFatal("provider failure RegisterServer", err, utils.Attribute{Key: "listenAddr", Value: apil.endpoint.NetworkAddress})
	}
	apil.httpServer = httpServer

	// setup chain parser
	apil.chainParser.setupForListener(reflectionSource)
	// The address is published once the parser can read a request, so a caller that waits for
	// it never parses against a registry that is still being built.
	addr := lis.Addr().String()
	apil.listeningAddress.Store(&addr)

	utils.FormatInfo("Server listening", utils.Attribute{Key: "Address", Value: lis.Addr()})

	var serveExecutor func() error
	if apil.endpoint.TLSEnabled {
		utils.FormatInfo("Running with self signed TLS certificate")
		var certificateErr error
		httpServer.TLSConfig, certificateErr = routersession.GetSelfSignedConfig()
		if certificateErr != nil {
			utils.FormatFatal("failed getting a self signed certificate", certificateErr)
		}
		serveExecutor = func() error { return httpServer.ServeTLS(lis, "", "") }
	} else {
		utils.FormatInfo("Running with disabled TLS configuration")
		serveExecutor = func() error { return httpServer.Serve(lis) }
	}

	fmt.Printf(`
 ┌───────────────────────────────────────────────────┐
 │               Router's Grpc Server                │
 │               %s│
 │               Version: %s│
 └───────────────────────────────────────────────────┘

`, truncateAndPadString(apil.endpoint.NetworkAddress, 36), truncateAndPadString(version.Version, 27))
	if err := serveExecutor(); !errors.Is(err, http.ErrServerClosed) {
		utils.FormatFatal("Portal failed to serve", err, utils.Attribute{Key: "Address", Value: lis.Addr()}, utils.Attribute{Key: "ChainID", Value: apil.endpoint.ChainID})
	}
}

// requestGUID returns the request id on *ctx, which the gRPC proxy sets on every call so that a
// failure it answers is logged under the id the request's own lines carry. A context without one
// (a callback called directly) gets a new id.
func requestGUID(ctx *context.Context) uint64 {
	if guid, found := utils.GetUniqueIdentifier(*ctx); found {
		return guid
	}
	guid := utils.GenerateUniqueIdentifier()
	*ctx = utils.WithUniqueIdentifier(*ctx, guid)
	return guid
}

// switchedOffGRPCMethodMessage is the whole sentence a caller gets for a method the chain spec
// switched off, and for a call on a spec that serves nothing on gRPC (Serve), with status
// UNIMPLEMENTED.
const switchedOffGRPCMethodMessage = "The router does not serve this method"

// methodIsWrite reports whether the chain spec sends a call to method to every provider
// (CONSISTENCY_SELECT_ALL_PROVIDERS): a write, as the relay reads one. The listener answers a write
// that failed UNAVAILABLE only when it was not sent (grpcRelayFailedReply). A method the spec does
// not list is no write.
func (apip *GrpcChainParser) methodIsWrite(method string) bool {
	if apip == nil {
		return false
	}
	api, _, ok := apip.specEntry(ApiKey{Name: method})
	return ok && api.Category.Stateful == common.CONSISTENCY_SELECT_ALL_PROVIDERS
}

// refuseUnservedCall refuses, before any of the call's messages is read and before any provider is
// asked, a call the router does not serve (MAG-5133):
//   - a method the chain spec switched off;
//   - a client stream or a two-way stream;
//   - a server stream, unless the spec names it as a subscription and this listener serves
//     subscriptions.
//
// The shape comes from a method definition the router already holds (GRPCCallShapes). Without one
// the call goes ahead: a stream is then caught by what it does, when its client sends a second
// message or its node a second reply, and refused with the same status.
//
// The refusal is UNIMPLEMENTED, gRPC's status for a call the server does not serve, with a fixed
// sentence, the router error REQUEST_REFUSED and the request id (grpcRouterReply) in the trailers
// and the status's detail. The relay sender records the refusal under that id
// (RelayRejectionReporter), as it records every refused request, with the method when the chain
// spec lists it (RejectedCallError). It ends this call only, never the connection.
func (apil *GrpcChainListener) refuseUnservedCall(ctx context.Context, method string, servesSubscriptions bool) error {
	reason, message := apil.unservedCallReason(method, servesSubscriptions)
	if reason == "" {
		return nil
	}
	start := time.Now()
	guid := utils.GenerateUniqueIdentifier()
	msgSeed := strconv.FormatUint(guid, 10)
	trailer := metadata.MD{}
	refusal := grpcRouterReply{code: codes.Unimplemented, message: message, routerError: RouterReplyRequestRefused}.err(msgSeed, trailer)
	if err := grpc.SetTrailer(ctx, trailer); err != nil {
		utils.FormatDebug("could not set the request id on a refused gRPC call", utils.LogAttr("error", err.Error()))
	}
	utils.FormatInfo("refused a gRPC call the router does not serve",
		utils.LogAttr("GUID", msgSeed),
		utils.LogAttr("_method", method),
		utils.LogAttr("reason", reason),
		utils.LogAttr("chainID", apil.endpoint.ChainID),
	)
	if reporter, ok := apil.relaySender.(RelayRejectionReporter); ok {
		metadataValues, _ := metadata.FromIncomingContext(ctx)
		reportCtx := utils.ExtractWantedHeadersFromCachedMap(metadataValues, utils.WithUniqueIdentifier(ctx, guid))
		rejected := &RejectedCallError{Err: errors.New(reason + ": " + message)}
		if apil.chainParser.methodListed(method) {
			rejected.Method = method
			_, rejected.Subscription = apil.chainParser.methodInSpec(method)
		}
		reporter.ReportRejectedRelay(reportCtx, start, extractDappIDFromGrpcHeader(metadataValues), rejected)
	}
	return refusal
}

// RejectedCallError is the error the gRPC listener reports (RelayRejectionReporter) for a call its
// gate refused before any provider was asked (refuseUnservedCall). Method is the call's method when
// the chain spec lists it, switched off or not, and "" for a name the spec does not list: the caller
// writes the name, and a name the spec lists is one of a bounded set. Subscription marks a method
// the spec names as a subscription, refused because this listener serves none.
type RejectedCallError struct {
	Method       string
	Subscription bool
	Err          error
}

func (e *RejectedCallError) Error() string { return e.Err.Error() }

func (e *RejectedCallError) Unwrap() error { return e.Err }

// unservedCallReason returns why the router does not serve a call to method, and the sentence the
// caller gets, or "" when it serves it or cannot tell yet.
func (apil *GrpcChainListener) unservedCallReason(method string, servesSubscriptions bool) (reason, message string) {
	switchedOff, subscription := apil.chainParser.methodInSpec(method)
	if switchedOff {
		return "switched off in the chain spec", switchedOffGRPCMethodMessage
	}
	if subscription {
		if servesSubscriptions {
			return "", ""
		}
		return "subscription, and this listener serves none", common.UnservedGRPCCallError.Error()
	}
	shapes, ok := apil.relaySender.(GRPCCallShapes)
	if !ok {
		return "", ""
	}
	clientStreams, serverStreams, known := shapes.GRPCCallShape(method)
	switch {
	case !known:
		return "", ""
	case clientStreams && serverStreams:
		return "two-way stream", common.UnservedGRPCCallError.Error()
	case clientStreams:
		return "client stream", common.UnservedGRPCCallError.Error()
	case serverStreams:
		return "server stream the chain spec does not name as a subscription", common.UnservedGRPCCallError.Error()
	}
	return "", ""
}

// makeStreamRelayCallback builds the gRPC listener's server-streaming entry point
// (MAG-2643). It mirrors what ClientWebsocketManager does for eth_subscribe: parse
// the request, recognise it as a subscription, start (or join) the upstream stream,
// and hand back the per-client channel — except the client connection here is the
// gRPC stream itself, which grpcproxy holds open and pumps.
//
// Returns (nil, nil) for anything that is not a spec-declared gRPC subscription, which
// puts the call back on the unary path unchanged. debugRelays is --debug-relays: it keeps
// the whole request body on the failure line.
func (apil *GrpcChainListener) makeStreamRelayCallback(subscriptionManager GRPCSubscriptionManager, debugRelays bool) grpcproxy.StreamProxyCallBack {
	return func(ctx context.Context, method string, reqBody []byte) (*grpcproxy.StreamResponse, error) {
		metadataValues, _ := metadata.FromIncomingContext(ctx)
		ctx = utils.ExtractWantedHeadersFromCachedMap(metadataValues, ctx)
		dappID := extractDappIDFromGrpcHeader(metadataValues)
		clientIp := common.GetIpFromGrpcContext(ctx)

		parseStart := time.Now()
		protocolMessage, err := apil.relaySender.ParseRelay(ctx, method, string(reqBody), "", dappID, clientIp, convertToMetadataMapOfSlices(metadataValues))
		if err != nil {
			// Not this callback's error to report: an unknown or malformed method must
			// keep producing exactly the error the unary path already produces for it.
			return nil, nil
		}
		if !IsGrpcSubscription(protocolMessage) {
			return nil, nil
		}

		guid := requestGUID(&ctx)

		// One gRPC stream is one subscriber. The WebSocket path keys clients by
		// connection UID because a single socket multiplexes many subscriptions; here
		// the stream is the connection, so the GUID identifies it for its whole life.
		//
		// It has to be per-stream: the manager holds one reply channel per client key
		// per subscription, so two streams sharing a key would overwrite each other's
		// channel, and releasing one on disconnect would release the other. The cost is
		// that the manager's per-client limits (subscribe rate, max subscriptions per
		// client) see every stream as a new client and so never bind for gRPC — the
		// global subscription cap is what bounds this interface.
		connectionUniqueId := strconv.FormatUint(guid, 10)
		clientKey := subscriptionManager.ClientKey(dappID, clientIp, connectionUniqueId)

		startTime := time.Now()
		metricsData := metrics.NewRelayAnalytics(dappID, apil.endpoint.ChainID, apil.endpoint.ApiInterface)
		metricsData.SetProcessingTimestampBeforeRelay(startTime)

		utils.FormatInfo("in <<< GRPC stream subscribe",
			utils.LogAttr("GUID", ctx),
			utils.LogAttr(utils.KEY_REQUEST_ID, ctx),
			utils.LogAttr(utils.KEY_TASK_ID, ctx),
			utils.LogAttr(utils.KEY_TRANSACTION_ID, ctx),
			utils.LogAttr("_method", method),
			utils.LogAttr("dappID", dappID),
		)

		ctx = WithSubscriptionUpstream(ctx)
		firstReply, repliesChan, err := subscriptionManager.StartSubscription(ctx, protocolMessage, dappID, clientIp, connectionUniqueId, metricsData)
		if reporter, ok := apil.relaySender.(SubscriptionRelayReporter); ok {
			reporter.ReportSubscriptionRelay(ctx, protocolMessage, parseStart, err)
		}
		// A subscribe never passes SendParsedRelay, which stamps these for a normal request.
		metricsData.ApiMethod = protocolMessage.GetApi().GetName()
		metricsData.Latency = time.Since(startTime).Milliseconds()

		// Snapshot before the emit goroutine starts. AddMetricForGrpc writes Success and
		// Origin on the struct it is handed, and the per-delivery emits work from these
		// same fields for the life of the subscription — so each side needs its own
		// copy. ClientWebsocketManager copies for the same reason.
		subscriptionFields := *metricsData
		apil.logger.AddMetricForGrpc(metricsData, err, &metadataValues)
		if err != nil {
			// The request log records the status the client is answered with, as the single-reply
			// branches do; the manager's reason goes to the line below and to relay_end.
			reply := grpcSubscriptionStartReply(err, SubscriptionUpstreamFrom(ctx).Record())
			apil.logger.LogRequestAndResponse("grpc stream in/out", true, method, relayBodyForLog(string(reqBody), debugRelays), "", reply.message, connectionUniqueId, time.Since(startTime), err)
			utils.FormatError("failed to start gRPC subscription", err,
				utils.LogAttr("GUID", ctx),
				utils.LogAttr("_method", method),
				utils.LogAttr("dappID", dappID),
			)
			// The client gets the router's own reply (grpcRouterReply): its status, its router
			// error, and the request id the reason is logged under, in the trailers and the
			// status's detail (MAG-5131).
			trailer := metadata.MD{}
			startErr := reply.err(connectionUniqueId, trailer)
			if trailerErr := grpc.SetTrailer(ctx, trailer); trailerErr != nil {
				utils.FormatDebug("could not set the request id on a gRPC subscription that did not start", utils.LogAttr("error", trailerErr.Error()))
			}
			return nil, startErr
		}

		// The manager closes the reply channel both when the upstream ends and when it
		// gives the subscription up; only the second must reach the client as an error.
		var endError func() error
		if reporter, ok := subscriptionManager.(GRPCSubscriptionEndReporter); ok {
			endError = func() error { return reporter.SubscriptionEndError(clientKey) }
		}

		return &grpcproxy.StreamResponse{
			Replies: apil.forwardSubscriptionReplies(ctx, repliesChan, subscriptionFields, snapshotMetricsHeaders(metadataValues)),
			Err:     endError,
			// firstReply's payload is a JSON acknowledgement, which would not decode as
			// the method's output type — only its subscription id is carried, as headers.
			Metadata: streamResponseHeaders(firstReply.GetMetadata()),
			Close: func() {
				if err := subscriptionManager.UnsubscribeAll(context.Background(), clientKey); err != nil {
					utils.FormatWarning("failed to release gRPC subscription on stream close", err,
						utils.LogAttr("GUID", ctx),
						utils.LogAttr("_method", method),
					)
				}
				if utils.IsDebugEnabled() {
					apil.logger.LogRequestAndResponse("grpc stream in/out", false, method, string(reqBody), "", "", connectionUniqueId, time.Since(startTime), nil)
				}
			},
		}, nil
	}
}

// grpcSubscriptionNotStartedMessage is the sentence of a stream whose subscription could not be
// started for a reason that is not the request's: the client resubscribes.
const grpcSubscriptionNotStartedMessage = "subscription could not be started"

// grpcSubscriptionStartReply is the router's reply a client's stream ends with when the manager could
// not start its subscription, err being the manager's reason and upstream what it recorded doing
// upstream:
//   - RESOURCE_EXHAUSTED at a subscription limit, REQUEST_REFUSED: the router turned the stream away
//     itself, before it asked any provider. Of the published names it is the closest: on gRPC every
//     stream is a client of its own, so the limit that binds is the router's total, which is not
//     the caller's own rate limit (CLIENT_RATE_LIMITED);
//   - INVALID_ARGUMENT, REQUEST_REFUSED, for a request the method's input message does not read,
//     with the sentence of the error the manager wrapped: JSON it does not read, or a binary request
//     it does not decode. A refusal the listeners answer a single-reply call with as a client error
//     (refusedRequestMessage), such as a pinned provider name the router does not have, gets the
//     same answer here;
//   - UNIMPLEMENTED, REQUEST_REFUSED, for a method the node does not describe as server-streaming;
//   - UNAVAILABLE otherwise, so the client resubscribes: NO_PROVIDER_ANSWER when the manager asked a
//     provider to open the stream (upstream.Sent) and it did not, a connection it could not get
//     included; NO_PROVIDERS when it asked none, as when no endpoint could take the subscription.
//
// The request's own faults are not UNAVAILABLE: a client that resubscribes with the same request
// gets the same answer.
func grpcSubscriptionStartReply(err error, upstream SubscriptionUpstreamRecord) grpcRouterReply {
	refused := func(code codes.Code, message string) grpcRouterReply {
		return grpcRouterReply{code: code, message: message, routerError: RouterReplyRequestRefused}
	}
	switch {
	case errors.Is(err, ErrSubscriptionLimitReached):
		return refused(codes.ResourceExhausted, ErrSubscriptionLimitReached.Error())
	case errors.Is(err, ErrSubscriptionRequestNotValidJSON):
		return refused(codes.InvalidArgument, ErrSubscriptionRequestNotValidJSON.Error())
	case errors.Is(err, ErrSubscriptionRequestDoesNotDecode):
		return refused(codes.InvalidArgument, ErrSubscriptionRequestDoesNotDecode.Error())
	case errors.Is(err, ErrSubscriptionMethodNotServerStreaming):
		return refused(codes.Unimplemented, ErrSubscriptionMethodNotServerStreaming.Error())
	}
	if message, ok := refusedRequestMessage(err); ok {
		return refused(codes.InvalidArgument, message)
	}
	routerError := RouterReplyNoProviders
	if upstream.Sent {
		routerError = RouterReplyNoProviderAnswer
	}
	return grpcRouterReply{code: codes.Unavailable, message: grpcSubscriptionNotStartedMessage, routerError: routerError}
}

// forwardSubscriptionReplies adapts the manager's reply channel to the raw payload
// channel grpcproxy pumps, and emits one analytics record per pushed message.
//
// The billing shape matches the WebSocket path: the subscribe itself is billed at the
// spec CU under its real method, and every pushed message is a separate operation at
// the flat delivery default, so downstream billing stays a plain SUM(cu).
//
// subscriptionFields is taken by value because the per-message emits would otherwise
// race each other on the shared RelayMetrics pointer.
func (apil *GrpcChainListener) forwardSubscriptionReplies(ctx context.Context, repliesChan <-chan *pairingtypes.RelayReply, subscriptionFields metrics.RelayMetrics, metricsHeaders metadata.MD) <-chan []byte {
	payloads := make(chan []byte)
	go func() {
		// Closing tells grpcproxy the upstream ended, which closes the client stream
		// with OK, or with the error StreamResponse.Err reports when the manager gave
		// the subscription up.
		defer close(payloads)
		for reply := range repliesChan {
			select {
			case payloads <- reply.GetData():
			case <-ctx.Done():
				// The client is gone and grpcproxy has stopped reading, so this send
				// would block forever. Leaving repliesChan undrained is safe: the
				// manager's sender never blocks on a full channel, and the teardown
				// StreamResponse.Close triggers closes it.
				return
			}

			perMessage := subscriptionFields
			perMessage.Timestamp = time.Now()
			perMessage.ApiMethod = metrics.SubscriptionDeliveryMethod
			perMessage.ComputeUnits = metrics.DefaultSubscriptionDeliveryCU
			apil.logger.AddMetricForGrpc(&perMessage, nil, &metricsHeaders)
		}
	}()
	return payloads
}

// transportOwnedGRPCHeaders are response headers the HTTP/2 gRPC transport writes
// itself. Relay metadata describes a relay payload, so on a streaming response — where
// the payload never goes on the wire at all — these would either duplicate or contradict
// what grpc-go already emitted. content-type is the live case: the acknowledgement is
// JSON and says so, while every frame the client actually receives is application/grpc.
var transportOwnedGRPCHeaders = map[string]struct{}{
	"content-type":         {},
	"content-length":       {},
	"grpc-encoding":        {},
	"grpc-accept-encoding": {},
	"grpc-status":          {},
	"grpc-message":         {},
	"te":                   {},
}

// streamResponseHeaders converts the acknowledgement's relay metadata into gRPC response
// headers, dropping the ones the transport owns. In practice what survives is the
// subscription id — the one value that has to reach the client, since the ack body it
// would otherwise have arrived in cannot be sent.
func streamResponseHeaders(md []pairingtypes.Metadata) metadata.MD {
	headers := make(metadata.MD, len(md))
	for _, entry := range md {
		key := strings.ToLower(entry.Name)
		if _, reserved := transportOwnedGRPCHeaders[key]; reserved {
			continue
		}
		headers[key] = append(headers[key], entry.Value)
	}
	return headers
}

// snapshotMetricsHeaders copies the headers AddMetricForGrpc reads out of the request
// metadata, because a subscription's per-delivery emits keep referring to them for as long
// as the stream lives — far past the point where the unary path would have released them.
// The copy is a guard, not a requirement: grpc-go decodes every metadata value into its own
// string (x/net's hpack decoder allocates, and a -bin value is base64-decoded into a fresh
// one), so incoming metadata never aliases the transport receive buffer (MAG-3881).
func snapshotMetricsHeaders(metadataValues metadata.MD) metadata.MD {
	snapshot := metadata.MD{}
	if values := metadataValues.Get(metrics.OriginHeaderKey); len(values) > 0 {
		snapshot.Set(metrics.OriginHeaderKey, strings.Clone(values[0]))
	}
	return snapshot
}

type GrpcChainProxy struct {
	BaseChainProxy
	conn             chainproxy.GRPCConnectorInterface
	descriptorsCache *common.SafeSyncMap[string, *desc.MethodDescriptor]
	// chainDescriptors is the chain's shared store for this url's grpc-config
	// (GrpcChainDescriptors): a method this node gives no definition of is read with one another
	// provider whose url resolves definitions the same way gave (MAG-5134). Nothing is added to it
	// here: only an admitted url's connection adds its node's definitions.
	chainDescriptors *routersession.ChainDescriptors
}

func NewGrpcChainProxy(ctx context.Context, nConns uint, rpcProviderEndpoint routersession.RPCProviderEndpoint, parser ChainParser) (ChainProxy, error) {
	if err := requireNodeUrl(rpcProviderEndpoint); err != nil {
		return nil, err
	}
	_, averageBlockTime, _, _ := parser.ChainBlockStats()
	nodeUrl := rpcProviderEndpoint.NodeUrls[0]
	nodeUrl.Url = strings.TrimSuffix(nodeUrl.Url, "/") // remove suffix if exists
	// Same context for lifetime and dial: this is a startup path, and ctx is the
	// process's. There is nothing to distinguish — unlike the direct-RPC path,
	// which builds its pool inside a relay (MAG-2808).
	// The connector's lines name the url as configured, trailing slash included: the url label of
	// its per-url series.
	conn, err := chainproxy.NewGRPCConnectorFor(ctx, ctx, nConns, nodeUrl, rpcProviderEndpoint.NodeUrls[0].Url, nil)
	if err != nil {
		return nil, err
	}
	return newGrpcChainProxy(ctx, averageBlockTime, parser, conn, rpcProviderEndpoint)
}

func newGrpcChainProxy(ctx context.Context, averageBlockTime time.Duration, parser ChainParser, conn chainproxy.GRPCConnectorInterface, rpcProviderEndpoint routersession.RPCProviderEndpoint) (ChainProxy, error) {
	cp := &GrpcChainProxy{
		// NodeUrl is what carries grpc-config onto the request path; without it
		// cp.NodeUrl.GrpcConfig is the zero value and descriptor-source is invisible
		// here no matter what the config says (MAG-2350).
		BaseChainProxy:   BaseChainProxy{averageBlockTime: averageBlockTime, ErrorHandler: newNodeErrorHandler(common.TransportGRPC, rpcProviderEndpoint.ChainID, rpcProviderEndpoint.ApiInterface).forNode(rpcProviderEndpoint.Name, rpcProviderEndpoint.NodeUrls[0].Url), ChainID: rpcProviderEndpoint.ChainID, NodeUrl: rpcProviderEndpoint.NodeUrls[0], HashedNodeUrl: chainproxy.HashURL(rpcProviderEndpoint.NodeUrls[0].Url)},
		descriptorsCache: &common.SafeSyncMap[string, *desc.MethodDescriptor]{},
		chainDescriptors: GrpcChainDescriptors(parser).For(rpcProviderEndpoint.NodeUrls[0].GrpcConfig),
	}
	cp.conn = conn
	if cp.conn == nil {
		return nil, utils.FormatError("g_conn == nil", nil)
	}

	reflectionConnection, err := conn.GetRpc(context.Background(), true)
	if err != nil {
		return nil, utils.FormatError("reflectionConnection Error", err)
	}
	// this connection is kept open so it needs to be closed on teardown
	go func() {
		<-ctx.Done()
		utils.FormatDebug("tearing down reflection connection, context done")
		conn.ReturnRpc(reflectionConnection)
	}()

	grpcParser, ok := parser.(*GrpcChainParser)
	if !ok {
		return nil, fmt.Errorf("grpc chain proxy: parser is not a GrpcChainParser")
	}
	err = grpcParser.setupForProvider(reflectionConnection, &cp.NodeUrl.GrpcConfig)
	if err != nil {
		return nil, fmt.Errorf("grpc chain proxy: failed to setup parser: %w", err)
	}
	return cp, nil
}

// resolveMethod finds the definition of the method at path, and the descriptor source to read its
// messages with (MAG-5134).
//
// The node's own definition comes first, looked up within grpc-config's reflection-timeout: a node
// that accepts the reflection stream and never answers otherwise held the whole verification
// attempt. When the node gives none, the one another provider gave is used, read through its own
// files: the check then runs, and the node's answer decides it. With none from anyone:
//   - a lookup the node refused for rate is a rate limit (rateLimitedLookup): admission keeps what
//     the last pass knew of the url, as for any rate-limited check, and does not hold it;
//   - a node whose reflection is its whole descriptor source (reflection, or hybrid with no
//     descriptor-set-path, which runs as reflection alone), and answered that it does not describe
//     the method, fails the check, as a node of another chain does;
//   - any other lookup that could not run (a node that serves no reflection, a timeout, an
//     unreachable node, a descriptor set that lacks the method) wraps
//     routersession.ErrNoMethodDescriptor, which verification reads as a check it could not run,
//     not one the node failed.
//
// Nothing is added to the chain's store here. Verification runs before the url is admitted, and a
// definition from a node it then refuses would be read for every provider of the chain.
func (cp *GrpcChainProxy) resolveMethod(ctx context.Context, descriptorSource grpcurl.DescriptorSource, path string) (*desc.MethodDescriptor, grpcurl.DescriptorSource, error) {
	methodDescriptor, err := cp.methodDescriptorWithin(ctx, cp.NodeUrl.GrpcConfig.GetReflectionTimeout(), descriptorSource, path)
	if err == nil {
		return methodDescriptor, descriptorSource, nil
	}
	svc, methodName := rpcInterfaceMessages.ParseSymbol(path)
	if shared, ok := cp.chainDescriptors.Method(svc, methodName); ok {
		sharedSource, sourceErr := grpcurl.DescriptorSourceFromFileDescriptors(shared.GetFile())
		if sourceErr == nil {
			utils.FormatDebug("gRPC node gave no definition of the method, using another provider's",
				utils.LogAttr("method", path),
				utils.LogAttr("chainID", cp.BaseChainProxy.ChainID),
				utils.LogAttr("error", cp.nodeError(err).Error()))
			return shared, sharedSource, nil
		}
	}
	if limited, ok := rateLimitedLookup(err); ok {
		return nil, nil, limited
	}
	if cp.NodeUrl.GrpcConfig.EffectiveDescriptorConfig().Source == common.GrpcDescriptorSourceReflection &&
		(errors.Is(err, errMethodNotDescribed) || routersession.NodeSaysNotDescribed(err)) {
		return nil, nil, &undescribedMethod{err: err}
	}
	return nil, nil, fmt.Errorf("%w: %w", routersession.ErrNoMethodDescriptor, err)
}

// undescribedMethod is resolveMethod's failure when the node's reflection, its whole descriptor
// source, answered that it does not describe the method: the node's word that it does not know the
// method, which fails a check as a method-unknown reply does (MAG-5134; rulebook Part I, R-Q
// "Checks", Q156). A check that met it decided something (decidedNothing, MAG-6424). Its text is
// the lookup's own.
type undescribedMethod struct{ err error }

func (e *undescribedMethod) Error() string { return e.err.Error() }
func (e *undescribedMethod) Unwrap() error { return e.err }

// rateLimitedLookup reports whether a definition lookup failed because the node refused it for
// rate, read the way a relay's refusal is (common.RateLimitFromGRPC: a rate-limit text in the
// status message; the lookup's trailer is not at hand), and returns it typed as a rate limit
// (common.RateLimited), which admission reads as one (IsRateLimitFailure).
func rateLimitedLookup(err error) (error, bool) {
	if IsRateLimitFailure(err) {
		return err, true
	}
	st, isStatus := status.FromError(err)
	if !isStatus {
		return nil, false
	}
	if wait, limited := common.RateLimitFromGRPC(uint32(st.Code()), st.Message(), nil); limited {
		return common.RateLimited(err, wait), true
	}
	return nil, false
}

// errMethodNotDescribed marks a definition lookup the node's descriptor source answered without the
// method: the symbol is not a service, or the service has no such method.
var errMethodNotDescribed = errors.New("the descriptor source does not describe the method")

// methodDescriptorWithin is methodDescriptorFor waited on for at most timeout. The reflection
// client lives on the request's context, which reading the reply still needs after this returns,
// so the lookup is bounded by the wait rather than by a context of its own. A lookup left behind
// ends with that context.
func (cp *GrpcChainProxy) methodDescriptorWithin(ctx context.Context, timeout time.Duration, descriptorSource grpcurl.DescriptorSource, path string) (*desc.MethodDescriptor, error) {
	type lookup struct {
		methodDescriptor *desc.MethodDescriptor
		err              error
	}
	done := make(chan lookup, 1)
	go func() {
		methodDescriptor, err := cp.methodDescriptorFor(ctx, descriptorSource, path)
		done <- lookup{methodDescriptor, err}
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case result := <-done:
		return result.methodDescriptor, result.err
	case <-timer.C:
		return nil, fmt.Errorf("gRPC method definition lookup exceeded reflection-timeout %s", timeout)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// methodDescriptorFor resolves the descriptor of the method at path ("svc/Method" or "svc.Method")
// through descriptorSource, caching it on the chain proxy.
//
// The cache is keyed by the full symbol, not the bare method name. Method names repeat across
// services (the Cosmos SDK alone has Params under twelve Query services, Proposal and TallyResult
// under three), and a cache keyed by "Params" handed every later service the first one's request
// and reply descriptors: the request was built with the wrong fields and the reply decoded against
// the wrong shape (MAG-4242).
//
// Load then Store rather than LoadOrStore: two relays racing on a cold key resolve the same
// descriptor twice and store it twice, which is cheaper than resolving on every call and lands on
// the same value.
func (cp *GrpcChainProxy) methodDescriptorFor(ctx context.Context, descriptorSource grpcurl.DescriptorSource, path string) (*desc.MethodDescriptor, error) {
	svc, methodName := rpcInterfaceMessages.ParseSymbol(path)
	cacheKey := svc + "/" + methodName
	if methodDescriptor, found, _ := cp.descriptorsCache.Load(cacheKey); found {
		return methodDescriptor, nil
	}
	descriptor, err := descriptorSource.FindSymbol(svc)
	if err != nil {
		// Not logged here: verification reads the failed lookup (resolveMethod) and logs its verdict,
		// and a url held for it would otherwise log an error on every retry (MAG-5134).
		return nil, utils.FormatErrorSilent("descriptorSource.FindSymbol", cp.nodeError(err), traceAttrs(ctx)...)
	}
	serviceDescriptor, ok := descriptor.(*desc.ServiceDescriptor)
	if !ok {
		return nil, utils.FormatError("serviceDescriptor, ok := descriptor.(*desc.ServiceDescriptor)", errMethodNotDescribed, traceAttrs(ctx, utils.Attribute{Key: "descriptor", Value: descriptor})...)
	}
	methodDescriptor := serviceDescriptor.FindMethodByName(methodName)
	if methodDescriptor == nil {
		return nil, utils.FormatError("serviceDescriptor.FindMethodByName returned nil", errMethodNotDescribed, traceAttrs(ctx, utils.Attribute{Key: "methodName", Value: methodName})...)
	}
	cp.descriptorsCache.Store(cacheKey, methodDescriptor)
	return methodDescriptor, nil
}

func (cp *GrpcChainProxy) SendNodeMsg(ctx context.Context, chainMessage ChainMessageForSend) (relayReply *RelayReplyWrapper, err error) {
	conn, err := cp.conn.GetRpc(ctx, true)
	if err != nil {
		return nil, utils.FormatError("grpc get connection failed ", cp.nodeError(err), traceAttrs(ctx)...)
	}
	defer cp.conn.ReturnRpc(conn)

	// appending hashed url
	grpc.SetTrailer(ctx, metadata.Pairs(RPCProviderNodeAddressHash, cp.BaseChainProxy.HashedNodeUrl))

	rpcInputMessage := chainMessage.GetRPCMessage()
	nodeMessage, ok := rpcInputMessage.(*rpcInterfaceMessages.GrpcMessage)
	if !ok {
		return nil, utils.FormatError("invalid message type in grpc failed to cast RPCInput from chainMessage", nil, traceAttrs(ctx, utils.Attribute{Key: "rpcMessage", Value: rpcInputMessage})...)
	}

	metadataMap := make(map[string]string, 0)
	for _, metaData := range nodeMessage.GetHeaders() {
		if metaData.Value != "" {
			metadataMap[metaData.Name] = metaData.Value
		}
	}

	if len(metadataMap) > 0 {
		md := metadata.New(metadataMap)
		ctx = metadata.NewOutgoingContext(ctx, md)
	}

	cl := grpcreflect.NewClientAuto(ctx, conn)
	descriptorSource, err := rpcInterfaceMessages.DescriptorSourceForGrpcConfig(&cp.NodeUrl.GrpcConfig, rpcInterfaceMessages.DescriptorSourceFromServer(cl))
	if err != nil {
		return nil, utils.FormatError("failed resolving grpc descriptor source", err, traceAttrs(ctx)...)
	}
	methodDescriptor, descriptorSource, err := cp.resolveMethod(ctx, descriptorSource, nodeMessage.Path)
	if err != nil {
		return nil, err
	}

	msgFactory := dynamic.NewMessageFactoryWithDefaults()

	// A request with no body is never parsed, but grpcurl builds its decoder over the reader
	// either way, and encoding/json panics on a nil one. So the reader starts out empty, not nil.
	var reader io.Reader = bytes.NewReader(nil)
	msg := msgFactory.NewMessage(methodDescriptor.GetInputType())
	formatMessage := false
	if len(nodeMessage.Msg) > 0 {
		// guess if json or binary
		if nodeMessage.Msg[0] != '{' && nodeMessage.Msg[0] != '[' {
			msgLocal := msgFactory.NewMessage(methodDescriptor.GetInputType())
			err = proto.Unmarshal(nodeMessage.Msg, msgLocal)
			if err != nil {
				return nil, utils.FormatError("Failed to unmarshal proto.Unmarshal(nodeMessage.Msg, msgLocal)", err)
			}
			jsonBytes, err := marshalJSON(msgLocal)
			if err != nil {
				return nil, utils.FormatError("Failed to unmarshal marshalJSON(msgLocal)", err)
			}
			reader = bytes.NewReader(jsonBytes)
		} else {
			reader = bytes.NewReader(nodeMessage.Msg)
		}
		formatMessage = true
	}

	rp, formatter, err := grpcurl.RequestParserAndFormatter(grpcurl.FormatJSON, descriptorSource, reader, grpcurl.FormatOptions{
		EmitJSONDefaultFields: false,
		IncludeTextSeparator:  false,
		AllowUnknownFields:    true,
	})
	if err != nil {
		return nil, utils.FormatError("Failed to create formatter", err, traceAttrs(ctx)...)
	}

	// used when parsing the grpc result
	nodeMessage.SetParsingData(methodDescriptor, formatter)

	if formatMessage {
		err = rp.Next(msg)
		if err != nil {
			return nil, utils.FormatError("rp.Next(msg) Failed", err, traceAttrs(ctx)...)
		}
	}

	utils.FormatTrace("provider sending node message",
		utils.LogAttr("_method", nodeMessage.Path),
		utils.LogAttr("headers", utils.RedactHeaderMap(metadataMap)),
		utils.LogAttr("apiInterface", spectypes.APIInterfaceGrpc),
	)

	var respHeaders, respTrailers metadata.MD
	response := msgFactory.NewMessage(methodDescriptor.GetOutputType())
	connectCtx, cancel := cp.CapTimeoutForSend(ctx, chainMessage)
	defer cancel()
	err = conn.Invoke(connectCtx, "/"+nodeMessage.Path, msg, response, grpc.Header(&respHeaders), grpc.Trailer(&respTrailers))
	if err != nil {
		// A corroborated rate limit fails the send with the typed sentinel — matching the
		// HTTP transports — instead of being converted into a node-error reply. gRPC has
		// no status code to check, so common.RateLimitFromGRPC keys on the known texts,
		// or on RESOURCE_EXHAUSTED corroborated by a retry delay in the metadata: header or
		// trailer, since a status-only reply has no header block and grpc-go's own retry reads
		// the delay from the trailer (MAG-4915).
		if st, ok := status.FromError(err); ok {
			if retryAfter, limited := common.RateLimitFromGRPC(uint32(st.Code()), st.Message(), metadata.Join(respHeaders, respTrailers)); limited {
				return nil, utils.FormatWarning("gRPC node rate-limited the request", common.RateLimited(err, retryAfter),
					utils.Attribute{Key: "GUID", Value: ctx},
					utils.Attribute{Key: "chainID", Value: cp.BaseChainProxy.ChainID},
					utils.Attribute{Key: "apiName", Value: nodeMessage.Path},
				)
			}
		}
		// Validate if the error is related to the provider connection to the node or it is a valid error
		// in case the error is valid (e.g. bad input parameters) the error will return in the form of a valid error reply
		if parsedError := cp.HandleNodeError(ctx, err); parsedError != nil {
			return nil, parsedError
		}
		// return the node's error back to the client as the error type is a invalid request which is cu deductible
		respBytes, statusCode, handlingError := parseGrpcNodeErrorToReply(ctx, err)
		if handlingError != nil {
			return nil, handlingError
		}
		// set status code for user header
		grpc.SetTrailer(ctx, metadata.Pairs(common.StatusCodeMetadataKey, strconv.Itoa(int(statusCode)))) // we ignore this error here since this code can be triggered not from grpc
		reply := &RelayReplyWrapper{
			StatusCode: int(statusCode),
			RelayReply: &pairingtypes.RelayReply{
				Data:     respBytes,
				Metadata: convertToMetadataMapOfSlices(respHeaders),
			},
		}
		return reply, nil
	}

	var respBytes []byte
	respBytes, err = proto.Marshal(response)
	if err != nil {
		return nil, utils.FormatError("proto.Marshal(response) Failed", err, traceAttrs(ctx)...)
	}
	// set response status code
	validResponseStatus := http.StatusOK
	grpc.SetTrailer(ctx, metadata.Pairs(common.StatusCodeMetadataKey, strconv.Itoa(validResponseStatus))) // we ignore this error here since this code can be triggered not from grpc
	// create reply wrapper
	reply := &RelayReplyWrapper{
		StatusCode: validResponseStatus, // status code is used only for rest at the moment
		RelayReply: &pairingtypes.RelayReply{
			Data:     respBytes,
			Metadata: convertToMetadataMapOfSlices(respHeaders),
		},
	}
	return reply, nil
}

// This method assumes that the error is due to misuse of the request arguments, meaning the user would like to get
// the response from the server to fix the request arguments. this method will make sure the user will get the response
// from the node in the same format as expected.
func parseGrpcNodeErrorToReply(ctx context.Context, err error) ([]byte, uint32, error) {
	var respBytes []byte
	var marshalingError error
	var errorCode uint32 = common.GRPCStatusCodeOnFailedMessages
	// try fetching status code from error or otherwise use the GRPCStatusCodeOnFailedMessages
	if statusError, ok := status.FromError(err); ok {
		errorCode = uint32(statusError.Code())
		respBytes, marshalingError = json.Marshal(&GrpcNodeErrorResponse{ErrorMessage: statusError.Message(), ErrorCode: errorCode})
		if marshalingError != nil {
			return nil, errorCode, utils.FormatError("json.Marshal(&GrpcNodeErrorResponse Failed 1", err, traceAttrs(ctx)...)
		}
	} else {
		respBytes, marshalingError = json.Marshal(&GrpcNodeErrorResponse{ErrorMessage: err.Error(), ErrorCode: errorCode})
		if marshalingError != nil {
			return nil, errorCode, utils.FormatError("json.Marshal(&GrpcNodeErrorResponse Failed 2", err, traceAttrs(ctx)...)
		}
	}
	return respBytes, errorCode, nil
}

func marshalJSON(msg proto.Message) ([]byte, error) {
	if dyn, ok := msg.(*dynamic.Message); ok {
		return dyn.MarshalJSON()
	}
	buf := new(bytes.Buffer)
	err := (&jsonpb.Marshaler{}).Marshal(buf, msg)
	return buf.Bytes(), err
}

// Shutdown drains in-flight gRPC unary requests and closes the listener.
// http.Server.Shutdown sends HTTP/2 GOAWAY frames automatically — that is
// the gRPC "going away" equivalent for the server-streaming subscriptions the
// listener now serves. Each of those ends when its stream context is cancelled,
// which releases the client from the upstream subscription via
// grpcproxy.StreamResponse.Close.
func (apil *GrpcChainListener) Shutdown(ctx context.Context) error {
	if apil == nil || apil.httpServer == nil {
		return nil
	}
	return apil.httpServer.Shutdown(ctx)
}

// unsendableGrpcHeader names the first header gRPC would refuse to send: a value with a byte
// outside printable ASCII on a key that is not binary (-bin), the rule grpc-go applies.
func unsendableGrpcHeader(headers []pairingtypes.Metadata) (string, bool) {
	for _, header := range headers {
		if strings.HasSuffix(strings.ToLower(header.Name), "-bin") {
			continue
		}
		for i := 0; i < len(header.Value); i++ {
			if c := header.Value[i]; c < 0x20 || c > 0x7e {
				return header.Name, true
			}
		}
	}
	return "", false
}
