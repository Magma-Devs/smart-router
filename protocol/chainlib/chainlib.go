package chainlib

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

func NewChainParser(apiInterface string) (chainParser ChainParser, err error) {
	switch apiInterface {
	case spectypes.APIInterfaceJsonRPC:
		return NewJrpcChainParser()
	case spectypes.APIInterfaceTendermintRPC:
		return NewTendermintRpcChainParser()
	case spectypes.APIInterfaceRest:
		return NewRestChainParser()
	case spectypes.APIInterfaceGrpc:
		return NewGrpcChainParser()
	case spectypes.APIInterfaceGraphQL:
		return NewGraphQLChainParser()
	}
	return nil, fmt.Errorf("chainParser for apiInterface (%s) not found", apiInterface)
}

func NewChainListener(
	ctx context.Context,
	listenEndpoint *routersession.RPCEndpoint,
	relaySender RelaySender,
	healthReporter HealthReporter,
	rpcConsumerLogs *metrics.RPCConsumerLogs,
	chainParser ChainParser,
	refererData *RefererData,
	wsSubscriptionManager WSSubscriptionManager,
) (ChainListener, error) {
	switch listenEndpoint.ApiInterface {
	case spectypes.APIInterfaceJsonRPC:
		return NewJrpcChainListener(ctx, listenEndpoint, relaySender, healthReporter, rpcConsumerLogs, refererData, wsSubscriptionManager), nil
	case spectypes.APIInterfaceTendermintRPC:
		return NewTendermintRpcChainListener(ctx, listenEndpoint, relaySender, healthReporter, rpcConsumerLogs, refererData, wsSubscriptionManager), nil
	case spectypes.APIInterfaceRest:
		listener := NewRestChainListener(ctx, listenEndpoint, relaySender, healthReporter, rpcConsumerLogs)
		if restParser, ok := chainParser.(interface {
			MethodRefusal(method, path string) error
		}); ok {
			listener.methodRefusal = restParser.MethodRefusal
		}
		return listener, nil
	case spectypes.APIInterfaceGrpc:
		return NewGrpcChainListener(ctx, listenEndpoint, relaySender, healthReporter, rpcConsumerLogs, chainParser), nil
	case spectypes.APIInterfaceGraphQL:
		return NewGraphQLChainListener(ctx, listenEndpoint, relaySender, healthReporter, rpcConsumerLogs), nil
	}
	return nil, fmt.Errorf("chainListener for apiInterface (%s) not found", listenEndpoint.ApiInterface)
}

type ChainParser interface {
	ParseMsg(url string, data []byte, connectionType string, metadata []pairingtypes.Metadata, extensionInfo extensionslib.ExtensionInfo) (ChainMessage, error)
	SetSpec(spec spectypes.Spec)
	ChainBlockStats() (allowedBlockLagForQosSync int64, averageBlockTime time.Duration, blockDistanceForFinalizedData, blocksInFinalizationProof uint32)
	// FinalityField is the reply field by which the chain's nodes say whether an answer is
	// final, and the raw JSON value that means final; both empty when the spec names none.
	FinalityField() (path, finalValue string)
	GetParsingByTag(tag spectypes.FUNCTION_TAG) (parsing *spectypes.ParseDirective, apiCollection *spectypes.ApiCollection, existed bool)
	GetParsingByTagForCollection(tag spectypes.FUNCTION_TAG, addons []string, internalPath string, allowBaseFallback bool) (parsing *spectypes.ParseDirective, apiCollection *spectypes.ApiCollection, existed bool)
	IsTagInCollection(tag spectypes.FUNCTION_TAG, collectionKey CollectionKey) bool
	GetAllInternalPaths() []string
	IsInternalPathEnabled(internalPath string, apiInterface string, addon string) bool
	ServesRootCollection(internalPath string) bool
	CraftMessage(parser *spectypes.ParseDirective, connectionType string, craftData *CraftData, metadata []pairingtypes.Metadata) (ChainMessageForSend, error)
	HandleHeaders(metadata []pairingtypes.Metadata, apiCollection *spectypes.ApiCollection, headersDirection spectypes.Header_HeaderType) (filtered []pairingtypes.Metadata, overwriteReqBlock string, ignoredMetadata []pairingtypes.Metadata)
	ReplyHeaderDirectives() []*spectypes.Header
	GetVerifications(supported []string, internalPath string, apiInterface string) ([]VerificationContainer, error)
	SeparateAddonsExtensions(ctx context.Context, supported []string) (addons, extensions []string, err error)
	SetPolicy(policy PolicyInf, chainId string, apiInterface string) error
	ExtensionsParser() *extensionslib.ExtensionParser
	SkipWebsocketVerification() bool
	SetSkipWebsocketVerification(skip bool)
}

// CloneChainParserForValidation returns a parser instance safe to pass into
// GetChainRouter / NewChainProxy for one-shot verification (e.g., the spec
// re-verification loop) WITHOUT mutating the live serving parser.
//
// For gRPC: NewGrpcChainProxy calls (*GrpcChainParser).setupForProvider, which
// replaces the parser's registry and codec fields with ones bound to the
// verification connection's lifetime. If the live parser is passed and the
// verification context is later cancelled (e.g. a per-attempt WithTimeout),
// the connection backing those fields dies and live gRPC relays panic on a
// nil connector. Cloning isolates the mutation.
//
// For non-gRPC parsers no equivalent mutation occurs during chain-proxy
// construction, so the original parser is returned unchanged.
func CloneChainParserForValidation(parser ChainParser) ChainParser {
	if grpc, ok := parser.(*GrpcChainParser); ok {
		return grpc.cloneForValidation()
	}
	return parser
}

type ChainMessage interface {
	RequestedBlock() (latest int64, earliest int64)
	UpdateLatestBlockInMessage(latestBlock int64, modifyContent bool) (modified bool)
	AppendHeader(metadata []pairingtypes.Metadata)
	GetExtensions() []*spectypes.Extension
	OverrideExtensions(extensionNames []string, extensionParser *extensionslib.ExtensionParser)
	GetUnavailableExtensions() []string
	TimeoutOverride(...time.Duration) time.Duration
	GetForceCacheRefresh() bool
	SetForceCacheRefresh(force bool) bool
	CheckResponseError(data []byte, httpStatusCode int) (hasError bool, errorMessage string)
	GetRawRequestHash() ([]byte, error)
	GetRequestedBlocksHashes() []string
	UpdateEarliestInMessage(incomingEarliest int64) bool
	SetExtension(extension *spectypes.Extension)
	GetUsedDefaultValue() bool
	// HasBlocklessElement reports whether an element of the request names no block and so took
	// no part in its requested block: a gas price batched with a read of block N asks for block
	// N, but N being final says nothing about the gas price. The cache never writes such a request
	// as final (MAG-4650).
	HasBlocklessElement() bool
	// IsBatch returns true if this is a batch request (e.g., JSON-RPC batch)
	IsBatch() bool

	ChainMessageForSend
}

type ChainMessageForSend interface {
	TimeoutOverride(...time.Duration) time.Duration
	GetApi() *spectypes.Api
	GetRPCMessage() rpcInterfaceMessages.GenericMessage
	GetApiCollection() *spectypes.ApiCollection
	GetParseDirective() *spectypes.ParseDirective
	CheckResponseError(data []byte, httpStatusCode int) (hasError bool, errorMessage string)
}

type HealthReporter interface {
	IsHealthy() bool
}

// GRPCSubscriptionManager is the gRPC server-streaming counterpart of
// WSSubscriptionManager, implemented by rpcsmartrouter.DirectGRPCSubscriptionManager.
//
// There is no unsubscribe method here on purpose: a gRPC client has no unsubscribe
// frame to send, so cancelling the stream *is* the unsubscribe. The listener calls
// UnsubscribeAll when the client stream ends.
type GRPCSubscriptionManager interface {
	// StartSubscription opens a new upstream server-streaming call or joins an
	// existing one with identical parameters, and returns the per-client channel to
	// pump back to the caller.
	//
	// firstReply is the router's acknowledgement, carrying the assigned subscription
	// id in its metadata. Its payload is deliberately not forwarded on the wire —
	// see grpcproxy.StreamResponse.Metadata.
	//
	// err is for the router's log and relay_end: the client gets the listener's own
	// status (grpcSubscriptionStartReply). A subscription turned away at a limit wraps
	// ErrSubscriptionLimitReached. A request the method's input message does not read wraps
	// ErrSubscriptionRequestNotValidJSON, or ErrSubscriptionRequestDoesNotDecode for a binary one,
	// and a method the node does not describe as server-streaming wraps
	// ErrSubscriptionMethodNotServerStreaming.
	StartSubscription(
		ctx context.Context,
		chainMessage ChainMessage,
		dappID string,
		consumerIp string,
		connectionUniqueId string,
		metricsData *metrics.RelayMetrics,
	) (firstReply *pairingtypes.RelayReply, repliesChan <-chan *pairingtypes.RelayReply, err error)

	// UnsubscribeAll drops every subscription held by clientKey.
	UnsubscribeAll(ctx context.Context, clientKey string) error

	// ClientKey builds the key that StartSubscription and UnsubscribeAll agree on,
	// so the listener never has to reproduce the manager's key format.
	ClientKey(dappID, consumerIp, connectionUniqueId string) string
}

// SubscriptionRefusedByRouter is what a WSSubscriptionManager returns for a subscribe or an
// unsubscribe it refused itself, before it chose an endpoint or sent anything upstream: params it
// does not send, a limit the client is at, or no endpoint configured or left for subscriptions. Its
// text is the router's own, so the WebSocket client is answered with it, unless errors are masked.
// Any other failure is answered with a fixed sentence, and its reason goes to the log and relay_end
// only (webSocketSubscribeFailureMessage). Wrap only an error whose text the router wrote from the
// client's request and its own state, never one an endpoint's dial or answer produced.
type SubscriptionRefusedByRouter struct {
	err error
}

// NewSubscriptionRefusedByRouter marks err as a refusal the router made itself
// (SubscriptionRefusedByRouter), or returns nil for a nil err.
func NewSubscriptionRefusedByRouter(err error) error {
	if err == nil {
		return nil
	}
	return &SubscriptionRefusedByRouter{err: err}
}

func (e *SubscriptionRefusedByRouter) Error() string { return e.err.Error() }

// Unwrap keeps the refusal's own error reachable for errors.Is and errors.As.
func (e *SubscriptionRefusedByRouter) Unwrap() error { return e.err }

// ErrSubscriptionLimitReached is what a GRPCSubscriptionManager wraps when it turns a
// subscription away at its per-client or its global limit.
var ErrSubscriptionLimitReached = errors.New("subscription limit reached")

// ErrSubscriptionRequestNotValidJSON is what a GRPCSubscriptionManager wraps when a JSON request is
// not JSON the method's input message reads: a value of the wrong type, or a body that does not
// parse (a field the message does not have is skipped). A binary request the input message does not
// decode wraps ErrSubscriptionRequestDoesNotDecode instead. Either is the client's to fix, so the client gets
// INVALID_ARGUMENT with the sentence, and is not asked to resubscribe with the same request.
var ErrSubscriptionRequestNotValidJSON = errors.New("the request message is not valid JSON for the method")

// ErrSubscriptionMethodNotServerStreaming is what a GRPCSubscriptionManager wraps when the node
// does not describe the method as server-streaming, so there is no stream to subscribe to. The
// client gets UNIMPLEMENTED with the sentence.
var ErrSubscriptionMethodNotServerStreaming = errors.New("the method is not a server-streaming method")

// ErrSubscriptionRequestDoesNotDecode is a gRPC subscription whose binary request the method's
// input message does not decode with the method's definition: a field sent with another wire type
// than its type has, a proto2 required field missing, or bytes cut short. The listener's check of a
// binary body reads its wire format, which a body like this can pass, so it is not "not a valid
// protobuf message"; the subscription's request is decoded before it is sent, and the decoder's
// reason goes to the log and relay_end. The listener answers it INVALID_ARGUMENT with this sentence.
var ErrSubscriptionRequestDoesNotDecode = errors.New("the request message does not decode as the method's input message")

// GRPCSubscriptionEndReporter is an optional interface on GRPCSubscriptionManager. A
// manager that gives up on a subscription, rather than seeing its upstream end, reports
// why, so the listener ends the client's stream with that status instead of OK and the
// client knows to resubscribe or to fix its request.
type GRPCSubscriptionEndReporter interface {
	// SubscriptionEndError returns the status clientKey's stream should end with, or
	// nil for a normal end. The listener reads it after the client's reply channel has
	// closed, once per stream.
	SubscriptionEndError(clientKey string) error
}

// GRPCSubscriptionProvider is an optional interface on RelaySender, like
// grpcproxy.ReflectionSource. When it is implemented and returns a non-nil manager, the
// gRPC listener serves server-streaming methods through it; otherwise streaming
// methods are refused, since serving one as a unary call returns a truncated stream.
type GRPCSubscriptionProvider interface {
	// GetGRPCSubscriptionManager returns the manager, or nil when gRPC streaming is
	// not configured for this endpoint. Implementations must return an untyped nil
	// rather than a nil concrete pointer, which would satisfy the interface and slip
	// past the caller's nil check.
	GetGRPCSubscriptionManager() GRPCSubscriptionManager
}

// GRPCCallShapes is an optional interface on RelaySender, like GRPCSubscriptionProvider. The gRPC
// listener asks it the shape of each call before reading the call's first message, to refuse the
// shapes the router does not serve before any provider is asked (MAG-5133).
type GRPCCallShapes interface {
	// GRPCCallShape reads the shape of method ("service/method") from a definition the router
	// already holds, without asking any node and without waiting. known is false when it holds
	// none.
	GRPCCallShape(method string) (clientStreams, serverStreams, known bool)
}

type RelaySender interface {
	SendRelay(
		ctx context.Context,
		url string,
		req string,
		connectionType string,
		dappID string,
		consumerIp string,
		analytics *metrics.RelayMetrics,
		metadataValues []pairingtypes.Metadata,
	) (*common.RelayResult, error)
	ParseRelay(
		ctx context.Context,
		url string,
		req string,
		connectionType string,
		dappID string,
		consumerIp string,
		metadata []pairingtypes.Metadata,
	) (ProtocolMessage, error)
	SendParsedRelay(
		ctx context.Context,
		analytics *metrics.RelayMetrics,
		protocolMessage ProtocolMessage,
	) (relayResult *common.RelayResult, errRet error)
}

// RelayRejectionReporter is implemented by a relay sender that records each request a listener
// refuses after parsing it itself. The WebSocket manager parses every frame before choosing a path,
// so a frame that does not parse never reaches SendParsedRelay; it reports here instead, with the
// customer id the frame's connection came with.
type RelayRejectionReporter interface {
	ReportRejectedRelay(ctx context.Context, start time.Time, dappID string, err error)
}

// ClientRateLimitReporter is implemented by a relay sender that counts each request the router
// refuses because its client is over the router's own rate limit: a WebSocket frame over its
// connection's limit (WebSocketRateLimit, or the WebSocketRateLimitHeader the connection opened with),
// answered with the rate-limit error and never parsed. dappID is the customer id the frame's
// connection came with.
type ClientRateLimitReporter interface {
	ReportClientRateLimited(dappID string)
}

type ChainListener interface {
	Serve(ctx context.Context, cmdFlags common.ConsumerCmdFlags)
	GetListeningAddress() string
	Shutdown(ctx context.Context) error
}

// ChainRouter and ChainProxy send a single request and return a single reply.
// Subscriptions do not go through them: the router talks to endpoints directly, and
// the direct WS and gRPC subscription managers own that path end to end. They used to
// carry a subscription channel and return the provider relay's subscription handle,
// which no caller ever supplied or read once provider relaying was removed.
type ChainRouter interface {
	SendNodeMsg(ctx context.Context, chainMessage ChainMessageForSend, extensions []string) (relayReply *RelayReplyWrapper, proxyUrl common.NodeUrl, chainId string, err error) // has to be thread safe, reuse code within ParseMsg as common functionality
}

type ChainProxy interface {
	GetChainProxyInformation() (common.NodeUrl, string)
	SendNodeMsg(ctx context.Context, chainMessage ChainMessageForSend) (relayReply *RelayReplyWrapper, err error) // has to be thread safe, reuse code within ParseMsg as common functionality
}

func GetChainRouter(ctx context.Context, nConns uint, rpcProviderEndpoint *routersession.RPCProviderEndpoint, chainParser ChainParser) (ChainRouter, error) {
	proxyConstructor, err := chainProxyConstructor(rpcProviderEndpoint.ApiInterface)
	if err != nil {
		return nil, err
	}
	return newChainRouter(ctx, nConns, *rpcProviderEndpoint, chainParser, proxyConstructor)
}
