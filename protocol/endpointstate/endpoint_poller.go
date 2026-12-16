package endpointstate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync/atomic"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chaintracker"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/parser"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

// EndpointPoller implements chaintracker.ChainFetcher for direct RPC endpoints.
// It enables per-endpoint ChainTracker to continuously poll block data.
type EndpointPoller struct {
	endpoint         *routersession.Endpoint
	directConnection routersession.DirectRPCConnection
	chainParser      chainlib.ChainParser
	chainID          string
	apiInterface     string
	latestBlock      int64

	// Metadata for requests
	endpointURL string

	// onPollObservation, if set, is invoked after every FetchLatestBlockNum round-trip
	// (success or failure) with the parsed block, the transport round-trip latency, the
	// poll error (nil on success), and the completion time. The EndpointMonitor sets it
	// to record the per-endpoint observation (Topic A). Nil in standalone/test use.
	onPollObservation func(block int64, latency time.Duration, err error, at time.Time)

	// onTrackerRequest, if set, is invoked ONCE for every upstream request this poller
	// sends or tries to send, with the request's kind (metrics.TrackerRequestKind*) and how the
	// send ended (nil on success). The EndpointMonitor wires it to the tracker request counter and
	// the internal-operations counter (MAG-4563). Called from sendRawRequest — the single
	// transport chokepoint all three request paths funnel through — so it counts the requests
	// tried on the connection, failed ones included, never poll ticks that returned early or
	// were gated away. Some it counts failed never reached the network: see sendRawRequest.
	// Nil in standalone/test use.
	onTrackerRequest func(kind string, err error)

	// onBlockFetch, if set, is invoked once per FetchBlockHashByNum the spec lets this poller
	// make (it maps GET_BLOCK_BY_NUM), with whether it got the hash. A Solana fetch that retries a skipped slot is one fetch.
	// Nil in standalone/test use.
	onBlockFetch func(success bool)
}

// NewEndpointPoller creates a new ChainFetcher for a direct RPC endpoint.
func NewEndpointPoller(
	endpoint *routersession.Endpoint,
	directConnection routersession.DirectRPCConnection,
	chainParser chainlib.ChainParser,
	chainID string,
	apiInterface string,
) *EndpointPoller {
	return &EndpointPoller{
		endpoint:         endpoint,
		directConnection: directConnection,
		chainParser:      chainParser,
		chainID:          chainID,
		apiInterface:     apiInterface,
		endpointURL:      endpoint.NetworkAddress,
	}
}

// blockNumRequestBody returns the request body for the GET_BLOCKNUM poll and whether the
// (apiInterface, functionTemplate) pair is pollable at all.
//
// For gRPC the spec's api_name carries the method and the function_template is only the request
// PAYLOAD — which is legitimately empty for a no-argument call (e.g. cosmos
// Service/GetLatestBlock). So an empty gRPC template means "empty body", not "undefined method",
// and we send "{}" (the canonical empty JSON message the gRPC codec marshals to an empty proto).
// This mirrors the relay path, which already serves gRPC GetLatestBlock with an empty body.
//
// REST (needs a URL path) and Tendermint (needs a method) genuinely cannot poll without a
// template, so an empty one there is a real spec gap and stays a hard error — otherwise the
// per-endpoint ChainTracker for a misconfigured chain would silently poll garbage.
func blockNumRequestBody(apiInterface, functionTemplate string) (body []byte, ok bool) {
	if functionTemplate != "" {
		return []byte(functionTemplate), true
	}
	if apiInterface == spectypes.APIInterfaceGrpc {
		return []byte("{}"), true
	}
	return nil, false
}

// hydrateGrpcChainMessage attaches the gRPC method descriptor (resolved and cached by the
// DirectRPCConnection during the send) to a freshly-crafted chain message so its BINARY-protobuf
// response can be decoded. No-op for non-gRPC interfaces and when the connection exposes no descriptor.
// MUST be called after a successful send, when the descriptor is in the connection's cache. Both
// spec-driven poll paths (latest block AND block-hash-by-number) parse gRPC responses, so both call it.
func (ecf *EndpointPoller) hydrateGrpcChainMessage(chainMessage chainlib.ChainMessageForSend, apiName string) error {
	if ecf.apiInterface != spectypes.APIInterfaceGrpc {
		return nil
	}
	provider, ok := ecf.directConnection.(routersession.GRPCDescriptorProvider)
	if !ok {
		return nil
	}
	methodDesc := provider.GetCachedMethodDescriptor(apiName)
	if methodDesc == nil {
		return nil
	}
	return chainlib.HydrateGrpcResponseParsing(chainMessage, methodDesc)
}

// collectionAddons returns this endpoint's declared add-ons, so the head poll and
// the fork check ask for the directives of the collection the node actually serves
// rather than the base collection's (MAG-3296).
//
// Sorted, because Endpoint.Addons is a map and an unsorted range would let two
// polls of the same endpoint pick different collections when a node declares more
// than one add-on carrying the tag. Which collection wins matters less than it
// being the same one every time — an alternating tip source reads as a flapping
// node.
func (ecf *EndpointPoller) collectionAddons() []string {
	return sortedAddons(ecf.endpoint)
}

// sortedAddons is an endpoint's declared add-ons in a stable order (see collectionAddons).
func sortedAddons(endpoint *routersession.Endpoint) []string {
	if endpoint == nil || len(endpoint.Addons) == 0 {
		return nil
	}
	addons := make([]string, 0, len(endpoint.Addons))
	for addon := range endpoint.Addons {
		addons = append(addons, addon)
	}
	sort.Strings(addons)
	return addons
}

// FetchLatestBlockNum fetches the latest block number from the endpoint.
// Uses spec-driven parsing to support any chain type (EVM, Tendermint, REST, etc.).
func (ecf *EndpointPoller) FetchLatestBlockNum(ctx context.Context) (blockNum int64, err error) {
	// Record a per-endpoint observation for this poll on every return path (Topic A).
	// pollLatency captures only the transport round-trip (set around sendRawRequest);
	// the observation is success iff err == nil && block > 0 (see recordPollObservation).
	// Routed through ObserveLatestBlockPoll (nil-safe) so the poll and SVM paths share a
	// single recording chokepoint.
	var pollLatency time.Duration
	defer func() {
		ecf.ObserveLatestBlockPoll(blockNum, pollLatency, err)
	}()

	parsing, apiCollection, ok := ecf.chainParser.GetParsingByTagForCollection(spectypes.FUNCTION_TAG_GET_BLOCKNUM, ecf.collectionAddons(), ecf.endpoint.InternalPath, ecf.endpoint.ServesBaseCollection())
	tagName := spectypes.FUNCTION_TAG_GET_BLOCKNUM.String()
	if !ok {
		return spectypes.NOT_APPLICABLE, utils.FormatError(tagName+" tag function not found", nil,
			utils.LogAttr("chainID", ecf.chainID),
			utils.LogAttr("apiInterface", ecf.apiInterface),
		)
	}

	collectionData := apiCollection.CollectionData

	// Build the request body from the function template.
	requestData, ok := blockNumRequestBody(ecf.apiInterface, parsing.FunctionTemplate)
	if !ok {
		return spectypes.NOT_APPLICABLE, utils.FormatError(tagName+" missing function template", nil,
			utils.LogAttr("chainID", ecf.chainID),
			utils.LogAttr("apiInterface", ecf.apiInterface),
		)
	}

	// Send request via direct RPC connection (measure the transport round-trip)
	reqStart := time.Now()
	responseData, err := ecf.sendRawRequest(ctx, requestData, collectionData.Type, parsing.ApiName, metrics.TrackerRequestKindLatestBlock)
	pollLatency = time.Since(reqStart)
	if err != nil {
		return spectypes.NOT_APPLICABLE, utils.FormatDebugErr(tagName+" failed sending request", ecf.nodeError(err),
			utils.LogAttr("chainID", ecf.chainID),
			utils.LogAttr("apiInterface", ecf.apiInterface),
			utils.LogAttr("endpoint", ecf.logName()),
		)
	}

	// Craft chain message for response parsing (needed for FormatResponseForParsing)
	craftData := &chainlib.CraftData{
		Path:           parsing.ApiName,
		Data:           requestData,
		ConnectionType: collectionData.Type,
	}
	chainMessage, err := chainlib.CraftChainMessage(parsing, collectionData.Type, ecf.chainParser, craftData, ecf.chainFetcherMetadata())
	if err != nil {
		return spectypes.NOT_APPLICABLE, utils.FormatError(tagName+" failed creating chainMessage for parsing", err,
			utils.LogAttr("chainID", ecf.chainID),
			utils.LogAttr("apiInterface", ecf.apiInterface),
		)
	}

	// gRPC responses are binary protobuf; the crafted message has no method descriptor because
	// reflection runs INSIDE the DirectRPCConnection during the send (which already succeeded above),
	// not in CraftChainMessage. Wire the connection's just-cached descriptor in so the response can be
	// decoded — otherwise FormatResponseForParsing fails "does not have a methodDescriptor set in
	// grpcMessage" and the per-endpoint gRPC ChainTracker never completes.
	if err := ecf.hydrateGrpcChainMessage(chainMessage, parsing.ApiName); err != nil {
		return spectypes.NOT_APPLICABLE, err
	}

	// Parse the response using spec-driven rules
	parserInput, err := chainlib.FormatResponseForParsing(&pairingtypes.RelayReply{Data: responseData}, chainMessage)
	if err != nil {
		return spectypes.NOT_APPLICABLE, utils.FormatDebug(tagName+" failed formatResponseForParsing",
			utils.LogAttr("chainID", ecf.chainID),
			utils.LogAttr("endpoint", ecf.logName()),
			utils.LogAttr("method", parsing.ApiName),
			utils.LogAttr("response", parser.CapForDebugLine(responseData)),
			utils.LogAttr("error", err),
		)
	}

	// A 429 the upstream put inside the body of a 200 — or of a reply on an open WebSocket
	// connection, where there is no status line — is a rate limit, not a parse failure: type it so
	// the ChainTracker records a hold-off instead of retrying into the limit (MAG-4165). That
	// includes a GraphQL error coded RESOURCE_EXHAUSTED (MAG-4378). No status is passed: the
	// connection returns a status of 400 or more as an error, and a WebSocket reply has none.
	if rateLimited := chainlib.RateLimitedReplyError(ecf.chainID, chainMessage, responseData, 0, parserInput); rateLimited != nil {
		return spectypes.NOT_APPLICABLE, utils.FormatDebugErr(tagName+" upstream refused the request for rate", rateLimited,
			utils.LogAttr("chainID", ecf.chainID),
			utils.LogAttr("endpoint", ecf.logName()),
			utils.LogAttr("method", parsing.ApiName),
		)
	}

	// A reply the interface itself reads as an error is not a healthy poll, whatever head sits
	// beside the error (GraphQL answers its errors inside a 200; MAG-5124).
	if notAnAnswer := chainlib.NotAnAnswerReplyError(chainMessage, responseData, 0); notAnAnswer != nil {
		return spectypes.NOT_APPLICABLE, utils.FormatDebugErr(tagName+" reply carries an error", notAnAnswer,
			utils.LogAttr("chainID", ecf.chainID),
			utils.LogAttr("endpoint", ecf.logName()),
			utils.LogAttr("method", parsing.ApiName),
			utils.LogAttr("response", parser.CapForDebugLine(responseData)),
		)
	}

	parsedInput := parser.ParseBlockFromReply(parserInput, parsing.ResultParsing, parsing.Parsers)
	blockNum = parsedInput.GetBlock()
	if blockNum == spectypes.NOT_APPLICABLE {
		return spectypes.NOT_APPLICABLE, utils.FormatDebug(tagName+" failed to parse response",
			utils.LogAttr("chainID", ecf.chainID),
			utils.LogAttr("endpoint", ecf.logName()),
			utils.LogAttr("method", parsing.ApiName),
			utils.LogAttr("response", parser.CapForDebugLine(responseData)),
		)
	}

	atomic.StoreInt64(&ecf.latestBlock, blockNum)
	return blockNum, nil
}

// FetchBlockHashByNum fetches the block hash for a given block number.
// Used by ChainTracker for fork detection.
//
// For Solana-family chains, if the endpoint returns error code -32004
// ("Block not available for slot X"), this method retries with previous slot
// numbers (blockNum-1, blockNum-2, ...) up to maxBlockNotAvailableRetries times.
// This handles both propagation delays (the latest slot data hasn't reached the
// node yet) and skipped slots (Solana occasionally produces no block for a slot).
func (ecf *EndpointPoller) FetchBlockHashByNum(ctx context.Context, blockNum int64) (hash string, err error) {
	parsing, apiCollection, ok := ecf.chainParser.GetParsingByTagForCollection(spectypes.FUNCTION_TAG_GET_BLOCK_BY_NUM, ecf.collectionAddons(), ecf.endpoint.InternalPath, ecf.endpoint.ServesBaseCollection())
	tagName := spectypes.FUNCTION_TAG_GET_BLOCK_BY_NUM.String()
	if !ok {
		return "", utils.FormatError(tagName+" tag function not found", nil,
			utils.LogAttr("chainID", ecf.chainID),
			utils.LogAttr("apiInterface", ecf.apiInterface),
		)
	}

	collectionData := apiCollection.CollectionData

	if parsing.FunctionTemplate == "" {
		return "", utils.FormatError(tagName+" missing function template", nil,
			utils.LogAttr("chainID", ecf.chainID),
			utils.LogAttr("apiInterface", ecf.apiInterface),
		)
	}

	if blockNum < 0 {
		return "", utils.FormatError(tagName+" invalid negative block number", nil,
			utils.LogAttr("blockNum", blockNum),
			utils.LogAttr("chainID", ecf.chainID),
		)
	}

	if ecf.onBlockFetch != nil {
		defer func() { ecf.onBlockFetch(err == nil) }()
	}

	if !common.IsSolanaFamily(ecf.chainID) {
		hash, _, err = ecf.fetchSingleBlockHash(ctx, blockNum, parsing, collectionData.Type, tagName)
		return hash, err
	}

	fetchFn := func(fCtx context.Context, block int64) (string, []byte, error) {
		return ecf.fetchSingleBlockHash(fCtx, block, parsing, collectionData.Type, tagName)
	}
	hash, fetchedBlock, err := chainlib.FetchBlockHashWithSolanaRetry(ctx, blockNum, chainlib.SameSlotRetryDelay, fetchFn)
	if err != nil {
		return "", utils.FormatError(tagName+" all block-not-available retries exhausted", ecf.nodeError(err),
			utils.LogAttr("originalBlock", blockNum),
			utils.LogAttr("chainID", ecf.chainID),
			utils.LogAttr("endpoint", ecf.logName()),
		)
	}
	if fetchedBlock != blockNum {
		utils.FormatWarning("Chain Tracker fetched previous slot after block-not-available",
			nil,
			utils.LogAttr("originalBlock", blockNum),
			utils.LogAttr("fetchedBlock", fetchedBlock),
			utils.LogAttr("chainID", ecf.chainID),
			utils.LogAttr("endpoint", ecf.logName()),
		)
	}
	return hash, nil
}

// fetchSingleBlockHash fetches the block hash for a single block number.
// Returns the hash, the raw response data (for error inspection), and any error.
func (ecf *EndpointPoller) fetchSingleBlockHash(
	ctx context.Context,
	blockNum int64,
	parsing *spectypes.ParseDirective,
	connectionType string,
	tagName string,
) (string, []byte, error) {
	requestData := []byte(fmt.Sprintf(parsing.FunctionTemplate, blockNum))

	start := time.Now()
	responseData, err := ecf.sendRawRequest(ctx, requestData, connectionType, parsing.ApiName, metrics.TrackerRequestKindBlockHash)
	if err != nil {
		timeTaken := time.Since(start)
		return "", nil, utils.FormatDebugErr(tagName+" failed sending request", ecf.nodeError(err),
			utils.LogAttr("sendTime", timeTaken),
			utils.LogAttr("chainID", ecf.chainID),
			utils.LogAttr("endpoint", ecf.logName()),
		)
	}

	craftData := &chainlib.CraftData{
		Path:           parsing.ApiName,
		Data:           requestData,
		ConnectionType: connectionType,
	}
	chainMessage, err := chainlib.CraftChainMessage(parsing, connectionType, ecf.chainParser, craftData, ecf.chainFetcherMetadata())
	if err != nil {
		return "", responseData, utils.FormatError(tagName+" failed CraftChainMessage", err,
			utils.LogAttr("chainID", ecf.chainID),
			utils.LogAttr("apiInterface", ecf.apiInterface),
		)
	}

	// gRPC block-hash responses are binary protobuf too — hydrate the connection's cached descriptor
	// so this path decodes like FetchLatestBlockNum (the ChainTracker fetches hashes for fork detection).
	if err := ecf.hydrateGrpcChainMessage(chainMessage, parsing.ApiName); err != nil {
		return "", responseData, err
	}

	parserInput, err := chainlib.FormatResponseForParsing(&pairingtypes.RelayReply{Data: responseData}, chainMessage)
	if err != nil {
		return "", responseData, utils.FormatDebug(tagName+" failed formatResponseForParsing",
			utils.LogAttr("error", err),
			utils.LogAttr("chainID", ecf.chainID),
			utils.LogAttr("endpoint", ecf.logName()),
			utils.LogAttr("method", parsing.ApiName),
			utils.LogAttr("response", parser.CapForDebugLine(responseData)),
		)
	}

	// Same body form as the head fetch: a 429 inside a 200 is a rate limit, not a parse failure.
	if rateLimited := chainlib.RateLimitedReplyError(ecf.chainID, chainMessage, responseData, 0, parserInput); rateLimited != nil {
		return "", responseData, utils.FormatDebugErr(tagName+" upstream refused the request for rate", rateLimited,
			utils.LogAttr("chainID", ecf.chainID),
			utils.LogAttr("endpoint", ecf.logName()),
			utils.LogAttr("method", parsing.ApiName),
		)
	}

	res, err := parser.ParseBlockHashFromReplyAndDecode(parserInput, parsing.ResultParsing, parsing.Parsers)
	if err != nil {
		return "", responseData, utils.FormatDebug(tagName+" failed ParseBlockHashFromReplyAndDecode",
			utils.LogAttr("error", err),
			utils.LogAttr("chainID", ecf.chainID),
			utils.LogAttr("endpoint", ecf.logName()),
			utils.LogAttr("method", parsing.ApiName),
			utils.LogAttr("response", parser.CapForDebugLine(responseData)),
		)
	}

	return res, responseData, nil
}

// FetchEndpoint returns the endpoint information for this fetcher.
// Required by chaintracker.ChainFetcher interface.
func (ecf *EndpointPoller) FetchEndpoint() routersession.RPCProviderEndpoint {
	return routersession.RPCProviderEndpoint{
		ChainID:      ecf.chainID,
		ApiInterface: ecf.apiInterface,
		NodeUrls:     []common.NodeUrl{{Url: ecf.endpointURL}},
	}
}

// CustomMessage sends a custom JSON-RPC / REST message to the endpoint.
// Used by SVMChainTracker to call getLatestBlockhash (which returns slot + block
// hash + block height together — a single call that has no equivalent in the
// generic FetchLatestBlockNum path). Returning an error here disables the per-
// endpoint ChainTracker on Solana, which in turn starves every per-endpoint
// metric that depends on OnNewBlock (latest_block, fetch_latest_success, …).
//
// `path` is meaningful on exactly one route: REST non-GET, the only route that puts a
// caller-chosen path in the URL (see sendRawRequest). There an explicit path wins over
// apiName, so a caller that supplies one is not silently redirected to the method name.
// Every other route ignores it, deliberately: jsonrpc and tendermintrpc target the base
// URL, gRPC carries apiName as a method header (a path must not hijack it), and REST GET
// already encodes the URL suffix in `data`. SVM callers — the only callers today — pass
// path="" and take the apiName fallback.
func (ecf *EndpointPoller) CustomMessage(ctx context.Context, path string, data []byte, connectionType string, apiName string) ([]byte, error) {
	if path != "" && connectionType != "GET" && ecf.apiInterface == spectypes.APIInterfaceRest {
		apiName = path
	}
	// CustomMessage has exactly one production caller: SVMChainTracker's getLatestBlockhash
	// poll (the Solana latest-slot read). Counting it as a latest-block request is therefore
	// accurate today; a second caller with different semantics would need its own kind.
	reply, err := ecf.sendRawRequest(ctx, data, connectionType, apiName, metrics.TrackerRequestKindLatestBlock)
	if err != nil {
		return reply, err
	}
	// The SVM poll unmarshals the raw reply itself, so a 429 inside a 200 never reached
	// RateLimitedReplyError on the way: it decoded to slot 0 with no error and counted as an
	// answered poll at block 0. Type it here, as FetchLatestBlockNum does for every other
	// chain (MAG-4165).
	var envelope struct {
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(reply, &envelope) == nil && envelope.Error != nil {
		if rateLimited := chainlib.RateLimitedErrorBody(ecf.chainID, envelope.Error.Code, envelope.Error.Message); rateLimited != nil {
			return nil, utils.FormatDebugErr(apiName+" upstream refused the request for rate", rateLimited,
				utils.LogAttr("chainID", ecf.chainID),
				utils.LogAttr("endpoint", ecf.logName()),
			)
		}
	}
	return reply, nil
}

// The SVM wrapper finds this hook by type assertion, so a drifted signature would silently
// stop Solana-family endpoints recording poll observations (MAG-2221).
var _ chaintracker.PollObserver = (*EndpointPoller)(nil)

// ObserveLatestBlockPoll records a single latest-block poll observation for this
// endpoint (Topic A / MAG-2158). It implements chaintracker.PollObserver so the SVM
// wrapper — whose latest-block poll uses CustomMessage and therefore bypasses
// FetchLatestBlockNum's own instrumentation — can record exactly one observation per
// poll. The non-SVM path also funnels through here from FetchLatestBlockNum's defer, so
// every poll path records through a single chokepoint.
//
// block is the parsed latest block (0 on failure), transportLatency is the request
// round-trip only, and err is the poll error (nil on success). Nil-safe: a no-op in
// standalone/test use where no observation sink is wired.
func (ecf *EndpointPoller) ObserveLatestBlockPoll(block int64, transportLatency time.Duration, err error) {
	if ecf.onPollObservation == nil {
		return
	}
	ecf.onPollObservation(block, transportLatency, err, time.Now())
}

// sendRawRequest sends a raw request to the endpoint and returns the response.
// For REST/GET requests, requestData is a URL path that must be appended to the base URL.
// For REST/POST requests, requestData is the JSON body and apiName is the URL path.
// For JSON-RPC/POST requests, requestData is the JSON body.
// logName names the poller's url in its log lines and errors by its fingerprint
// (metrics.NodeLogName): one tracker polls a url for every provider that lists it.
func (ecf *EndpointPoller) logName() string {
	return metrics.NodeLogName("", ecf.endpointURL)
}

// nodeError is err with the polled node named by its url's fingerprint (metrics.NodeError).
func (ecf *EndpointPoller) nodeError(err error) error {
	return metrics.NodeError(err, "", ecf.endpointURL)
}

func (ecf *EndpointPoller) sendRawRequest(ctx context.Context, requestData []byte, connectionType string, apiName string, kind string) (reply []byte, err error) {
	// A poll's errors are the router's own (MAG-5598); one the probe loop asked for stays a probe.
	// Reserved: a poll reaches no counted error today, so no series carries source="poll".
	ctx = common.WithDefaultErrorSource(ctx, common.ErrorSourcePoll)
	// Both pollers (JSON-RPC and REST) pass here. An upstream's error answer reaches the caller as
	// an HTTPStatusError whose Error() is canonical, so its own status line and body are logged
	// here, as fields (MAG-4481).
	defer func() {
		if attrs := routersession.UpstreamAnswerLogAttrs(err); attrs != nil {
			utils.FormatDebug("endpoint poll: upstream answered an error status", append(attrs,
				utils.LogAttr("chainID", ecf.chainID),
				utils.LogAttr("endpoint", ecf.logName()),
				utils.LogAttr("api", apiName),
			)...)
		}
	}()
	if ecf.directConnection == nil {
		return nil, fmt.Errorf("no direct connection for endpoint %s", ecf.logName())
	}
	// Counted for every request tried on the connection, with how the send ended. Deliberately
	// AFTER the no-connection guard above (nothing was tried, so nothing is counted); a request
	// that was tried and failed or timed out counts, as failed, whether or not it reached the node.
	//
	// A gRPC poll the router could not build, for want of a method definition no provider of the
	// chain has given, never left the router (routersession.ErrNoMethodDescriptor): the node was
	// asked nothing, so it is not counted either (MAG-5134).
	//
	// Every other error counts as failed, the ones the router raised itself before anything reached
	// the network included: a gRPC poll whose own context ended while it waited for its method
	// definition ("gRPC descriptor lookup outlived the relay", MAG-2860; its error keeps the
	// context's, without ErrNoMethodDescriptor, so that a relay the router ended keeps its
	// cancellation, and routersession.RequestNeverSent does not read it as never sent either), a
	// gRPC request without its method path, a body the connection could not convert to the
	// method's input, an HTTP request it could not build, and a connection it had closed. So does
	// a gRPC reply the node answered OK that the connection could not re-encode. The old tracker
	// counter counts here too, so it counts the same sends (MAG-4563).
	if ecf.onTrackerRequest != nil {
		defer func() {
			if errors.Is(err, routersession.ErrNoMethodDescriptor) {
				return
			}
			ecf.onTrackerRequest(kind, err)
		}()
	}

	// REST GET: requestData is a URL path (e.g. "/cosmos/base/tendermint/v1beta1/blocks/latest")
	// Must be appended to the base URL and sent as an HTTP GET.
	if connectionType == "GET" {
		return ecf.doRESTRequest(ctx, "GET", string(requestData), nil)
	}

	// REST with a non-GET method (Tron's rest collection is POST-typed): the method lives
	// in the URL path, not the body. Unlike JSON-RPC — where every call targets the base
	// URL and the method is named in the body — a REST POST must be sent to its own path,
	// so append apiName the way the GET branch appends the template. Without this the poll
	// lands on the bare base URL and the upstream answers 405 (MAG-2597).
	if ecf.apiInterface == spectypes.APIInterfaceRest {
		return ecf.doRESTRequest(ctx, connectionType, apiName, requestData)
	}

	// JSON-RPC / Tendermint RPC / gRPC / POST: send requestData as the body.
	headers := map[string]string{"Content-Type": common.JSONContentType}
	// gRPC carries the method PATH in a header, not in the URL or body: the connection dials apiName
	// (e.g. cosmos.base.tendermint.v1beta1.Service/GetLatestBlock) and sends requestData as the request
	// payload. Without this header GRPCDirectRPCConnection.SendRequest rejects every call with "gRPC
	// method path not provided", so the per-endpoint gRPC poll never completes. The relay path sets
	// this header already; the poll path must too.
	if ecf.apiInterface == spectypes.APIInterfaceGrpc {
		headers[routersession.GRPCMethodHeader] = apiName
		// A poll is the router's own request: its method lookup waits out the hold a failed
		// lookup left on the node, where a customer's request asks again (MAG-5134).
		ctx = routersession.WithBackgroundLookup(ctx)
	}
	// A JSON-RPC or Tendermint RPC poll follows no redirect, as the url's relays do not (MAG-5248
	// item 7): a url that redirects answers no poll, as it answers no relay (rulebook R-A).
	if ecf.apiInterface == spectypes.APIInterfaceJsonRPC || ecf.apiInterface == spectypes.APIInterfaceTendermintRPC {
		ctx = routersession.WithRedirectPolicy(ctx, routersession.RedirectsNever, "")
	}
	response, err := ecf.directConnection.SendRequest(ctx, requestData, headers)
	if err != nil {
		return nil, err
	}
	return response.Data, nil
}

// doRESTRequest sends one REST call to path (appended to the endpoint's base URL) and
// returns the response body. body is nil for GET. A status outside 2xx is returned as an
// HTTPStatusError so callers can distinguish an upstream rejection from a transport error. A
// redirect is followed as a relay's read follows it, to the configured url's own site only, and a
// POST poll's (Tron's) on a 307 or 308 only (routersession.RedirectsSameSite, MAG-5254). One it does
// not follow fails the poll the same way, so a url's polls and relays agree.
func (ecf *EndpointPoller) doRESTRequest(ctx context.Context, method, path string, body []byte) ([]byte, error) {
	httpDoer, ok := ecf.directConnection.(routersession.HTTPDirectRPCDoer)
	if !ok {
		return nil, fmt.Errorf("connection does not support HTTP requests for endpoint %s", ecf.logName())
	}

	fullURL, err := common.JoinURLPath(ecf.directConnection.GetURL(), path)
	if err != nil {
		return nil, fmt.Errorf("failed to build REST URL: %w", err)
	}

	params := routersession.HTTPRequestParams{
		Method:    method,
		URL:       fullURL,
		Body:      body,
		Redirects: routersession.RedirectsSameSite,
	}
	if body != nil {
		params.ContentType = common.JSONContentType
	}

	resp, err := httpDoer.DoHTTPRequest(ctx, params)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, routersession.NewHTTPStatusError(resp.StatusCode, resp.Status, resp.Headers, resp.Body)
	}
	return resp.Body, nil
}

// chainFetcherMetadata returns metadata for constructing chain messages.
func (ecf *EndpointPoller) chainFetcherMetadata() []pairingtypes.Metadata {
	return nil // No special metadata needed for block tracking
}

// GetLatestBlock returns the last known latest block number.
func (ecf *EndpointPoller) GetLatestBlock() int64 {
	return atomic.LoadInt64(&ecf.latestBlock)
}
