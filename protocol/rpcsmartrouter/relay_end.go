package rpcsmartrouter

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/internal/chainqueries"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	zerolog "github.com/rs/zerolog"
)

// relay_end is the one line written when a relay ends, on every exit path and at every log level.
// docs/RELAY-END-EVENT.md is its contract: readers parse it by schema, so a change they would have
// to know about bumps relayEndSchema and the document together.
const (
	relayEndEvent  = "relay_end"
	relayEndSchema = 3
)

// What the client got.
const (
	relayOutcomeOK                     = "ok"
	relayOutcomeNodeError              = "node_error"
	relayOutcomeNoAnswer               = "no_answer"
	relayOutcomeWriteUnknown           = "write_unknown"
	relayOutcomeRejectedBeforeDispatch = "rejected_before_dispatch"
	relayOutcomeRouterError            = "router_error"
)

// What one upstream did.
const (
	attemptOutcomeOK             = "ok"
	attemptOutcomeNodeError      = "node_error"
	attemptOutcomeTransportError = "transport_error"
	attemptOutcomeTimeout        = "timeout"
	attemptOutcomeRateLimited    = "rate_limited"
	attemptOutcomeCancelled      = "cancelled"
	// attemptOutcomeNotSent is an attempt the router gave up on before the request reached the
	// upstream (requestNeverSent): no provider of the chain has given a definition of the gRPC method
	// the request needs (routersession.ErrNoMethodDescriptor, MAG-5134), the upstream's lookup of a
	// type the request names failed (routersession.ErrTypeLookupFailed), or the request is
	// not JSON the method's message reads (routersession.ErrGRPCRequestNotValidJSON); or a
	// gRPC subscription request that is its own fault (subscriptionRequestFaultVerdict). The
	// request never reached the upstream, and nothing counts against it: the attempt has no batch,
	// no sent_ms, and no error_code that names the upstream.
	attemptOutcomeNotSent = "not_sent"
)

// relayEndTextLimit caps error and attempts[].message: a node may answer with a whole body.
const relayEndTextLimit = 512

// relayEndCachedUpstream names a cache hit, as the provider-address reply header does.
const relayEndCachedUpstream = "Cached"

// routerFault marks a failure of the router's own machinery, as opposed to the request, the
// provider pool or an upstream (common.RouterFault). A relay that ends on one is reported as
// router_error, and a gRPC read that ends on one is answered INTERNAL, ROUTER_FAULT (MAG-5131).
type routerFault struct{ error }

func (f routerFault) Unwrap() error { return f.error }

// RouterFault marks f as the router's own failure (common.RouterFault).
func (routerFault) RouterFault() {}

func isRouterFault(err error) bool {
	return common.IsRouterFault(err)
}

type relayEnd struct {
	guid         string
	connection   string
	customer     string // the customer id, unless it is the listeners' default
	requestID    string // the caller's X-Request-Id, X-Task-Id and X-Tx-Id
	taskID       string
	txID         string
	chain        string
	stateful     bool
	method       string
	apiInterface string
	selection    string
	outcome      string
	stopReason   string
	servedBy     string
	status       int
	hasReply     bool
	errorCode    string
	errorText    string
	latency      time.Duration
	isBatch      bool
	writeOutcome string  // a REST write's verdict, as Router-Write-Outcome tells the client; "" when the reply has none
	txHash       string  // the submitted transaction's id on its chain
	txStatus     string  // its execution result, when the submit's reply reports one
	txError      string  // the chain's execution error, when txStatus is a failure
	txCode       *uint32 // a Cosmos transaction submit's code, read from the reply
	txCodespace  string
	txLog        string
	skipped      relayEndSkips
	attempts     relayEndAttempts
	// crossValidation is the rule a cross-validated request was held to and how its round went;
	// nil on every other request.
	crossValidation *relayEndCrossValidation
	// cache is what the cache step did on the attempt the relay ended with, or on the request's
	// latest attempt when the relay ended with a result of the router's own; nil without
	// --additional-cache-metrics and when no attempt reached the cache step (relayEndCacheFor).
	cache *relayEndCache
	// merge is the wait the request made for another request's answer to its cache key
	// (--inflight-merge); nil when it made none.
	merge *relayEndMerge
	// mergeServed says the reply the relay ended with is that other request's answer.
	mergeServed bool
	// clientOutcome is how the request is counted on smartrouter_requests_outcome_total
	// (customerOutcomeOf). Not written: the counter carries it.
	clientOutcome customerOutcome

	requestBytes   int
	replyBytes     int   // -1 when the event has no reply to measure
	requestedBlock int64 // the block the request names; a negative spec sentinel when it names none
	seenBlock      int64 // the chain tip the router knew when it parsed the request; 0 when unknown
	// servedBlock is the chain head the served reply reported (RelayResult.TipBlock); 0 when a
	// cache served it, when it reports none, and on the Solana family.
	servedBlock int64
}

type relayEndAttempt struct {
	upstream         string
	outcome          string
	errorCode        string
	message          string
	nodeCode         int           // the code of the node's JSON-RPC error reply; 0 when there is none
	grpcStatus       int           // the status of a gRPC node error; 0 when there is none
	writeOutcome     string        // what the copy says of the transaction, on a write its chain's list reads
	nodeStatus       int           // a REST write copy's reply status, when it failed with one (readNodeReasons)
	nodeReason       string        // the start of that reply's body, cut and redacted (readNodeReasons)
	responseHash     string        // the hash a cross-validated round compared the answer by, in hex (readResponseHashes)
	latency          time.Duration // zero when unknown
	returnedToClient bool
	sent             bool // went out as a dispatch, so batch and sentAfter are known
	batch            int
	sentAfter        time.Duration // from the relay's start
	staleFallback    bool          // sent although the consistency check had passed its upstream over
	part             string        // "read" or "write" on a split batch's attempt (splitRelayEnd); "" otherwise

	// Not written: what the relay-level fields are derived from.
	reply       *pairingtypes.RelayReply
	contentHash [32]byte // the success's ResponseHash, zero when nothing was hashed
	statusCode  int      // the reply's HTTP status, which a GraphQL write's rows read beside its body
	statusBody  []byte   // the body of an upstream's error status on a transport attempt (a gateway's 503), read the same way
	// unforwardable: the upstream's error status came with a body the router cannot decode, which no
	// reply forwards, and the client got the router's own answer instead
	// (routersession.HTTPStatusError.Forwardable; a 429 is forwarded whatever its body, MAG-6466).
	unforwardable bool
	routerError   *common.RouterError
	transport     bool // a protocol error: no node reply came back
	// redirectNotFollowed: the attempt ended on a redirect the REST sender did not follow
	// (routersession.ErrRedirectNotFollowed). On a write it may have run (MAG-6236).
	redirectNotFollowed bool
	// notSentVerdict is the router's verdict on an attempt it never sent (requestNeverSent), which
	// the attempt's own error_code leaves out: the relay's error_code reads it (notSentCode).
	notSentVerdict *common.RouterError
}

type relayEndAttempts []relayEndAttempt

func (e *relayEnd) MarshalZerologObject(event *zerolog.Event) {
	event.Str("event", relayEndEvent).
		Int("schema", relayEndSchema).
		Str("GUID", e.guid)
	if e.connection != "" {
		event.Str("connection", e.connection)
	}
	if e.customer != "" {
		event.Str("customer", e.customer)
	}
	if e.requestID != "" {
		event.Str("request_id", e.requestID)
	}
	if e.taskID != "" {
		event.Str("task_id", e.taskID)
	}
	if e.txID != "" {
		event.Str("tx_id", e.txID)
	}
	event.Bool("stateful", e.stateful).
		Str("method", e.method).
		Str("chain", e.chain).
		Str("api_interface", e.apiInterface).
		Str("selection", e.selection).
		Str("outcome", e.outcome).
		Str("stop_reason", e.stopReason).
		Str("served_by", e.servedBy).
		Int("status", e.status).
		Bool("has_reply", e.hasReply).
		Str("error_code", e.errorCode).
		Str("error", e.errorText).
		Int64("latency_ms", e.latency.Milliseconds()).
		Bool("is_batch", e.isBatch)
	if e.requestBytes > 0 {
		event.Int("request_bytes", e.requestBytes)
	}
	if e.replyBytes >= 0 {
		event.Int("reply_bytes", e.replyBytes)
	}
	if e.requestedBlock >= 0 {
		event.Int64("requested_block", e.requestedBlock)
	}
	if e.seenBlock > 0 {
		event.Int64("seen_block", e.seenBlock)
	}
	if e.servedBlock > 0 {
		event.Int64("served_block", e.servedBlock)
	}
	if e.writeOutcome != "" {
		event.Str("write_outcome", e.writeOutcome)
	}
	if e.txHash != "" {
		event.Str("tx_hash", e.txHash)
	}
	if e.txStatus != "" {
		event.Str("tx_status", e.txStatus)
		if e.txError != "" {
			event.Str("tx_error", e.txError)
		}
	}
	if e.txCode != nil {
		event.Uint32("tx_code", *e.txCode)
		if e.txCodespace != "" {
			event.Str("tx_codespace", e.txCodespace)
		}
		if e.txLog != "" {
			event.Str("tx_log", e.txLog)
		}
	}
	if len(e.skipped) > 0 {
		event.Array("skipped", e.skipped)
	}
	if e.listsAttempts() {
		event.Array("attempts", e.attempts)
	}
	if e.crossValidation != nil {
		event.Object("cross_validation", e.crossValidation)
	}
	if e.cache != nil {
		event.Object("cache", e.cache)
	}
	if e.merge != nil {
		event.Object("merge", e.merge)
	}
}

// relayEndCrossValidation is a cross-validated request's rule, as resolved for the request, and its
// round: how many providers were asked, how many answered, and how far the answers agreed. Counts and
// one name from a fixed list; the providers themselves are in attempts.
type relayEndCrossValidation struct {
	agreementThreshold int
	maxParticipants    int
	minGroups          int
	perGroupQuorum     bool
	groups             []string // the provider groups the caller named (router-cross-validation-groups); nil when it named none
	compareField       string   // the path of the one reply field compared; "" for the whole reply
	asked              int
	answers            int
	nodeErrors         int
	mostAgreeing       int
	// contained says the client got a reply no response hash agreed on: enough providers contain it
	// in full (relaycore's containment rule), so answers of other hashes agreed with it as well.
	contained bool
	reason    string // why the round failed, as the failure-reason reply header says; "" when it did not
}

func (cv *relayEndCrossValidation) MarshalZerologObject(event *zerolog.Event) {
	event.Int("agreement_threshold", cv.agreementThreshold).
		Int("max_participants", cv.maxParticipants).
		Int("min_groups", cv.minGroups).
		Bool("per_group_quorum", cv.perGroupQuorum)
	if len(cv.groups) > 0 {
		event.Strs("groups", cv.groups)
	}
	if cv.compareField != "" {
		event.Str("compare_field", cv.compareField)
	}
	event.Int("asked", cv.asked).
		Int("answers", cv.answers).
		Int("node_errors", cv.nodeErrors).
		Int("most_agreeing", cv.mostAgreeing)
	if cv.contained {
		event.Bool("contained", true)
	}
	event.Str("reason", cv.reason)
}

// relayEndCrossValidationOf reads a cross-validated relay's rule and round off its processor; nil for
// a relay of any other selection. failed says the client got no agreed answer: only then does the
// result's failure reason apply (a served relay never inherits one).
//
// asked is the sessions that went out. A cross-validated relay sends one batch, a session per
// provider, with no retry and no hedge, so they count its providers. The processor's queried-providers
// list also names the providers of a round refused after its sessions were taken, and of attempts
// the router never sent.
func relayEndCrossValidationOf(processor *relaycore.RelayProcessor, result *common.RelayResult, successes []common.RelayResult, nodeErrors []relaycore.RelayError, asked int, failed bool) *relayEndCrossValidation {
	// The rule as resolved for the request is the state machine's. The processor of a request the
	// capacity check refused carries the single-relay defaults instead (recordCrossValidationFailFast).
	params := processor.GetCrossValidationParams()
	if processor.RelayStateMachine != nil {
		if resolved := processor.RelayStateMachine.GetCrossValidationParams(); resolved != nil {
			params = resolved
		}
	}
	if processor.GetSelection() != relaycore.CrossValidation || params == nil {
		return nil
	}
	mostAgreeing, _ := relaycore.CrossValidationPlurality(successes)
	cv := &relayEndCrossValidation{
		agreementThreshold: params.AgreementThreshold,
		maxParticipants:    params.MaxParticipants,
		minGroups:          max(params.MinGroups, 1),
		perGroupQuorum:     params.PerGroupQuorum,
		groups:             params.Groups,
		compareField:       params.CompareField,
		asked:              asked,
		answers:            len(successes),
		nodeErrors:         len(nodeErrors),
		mostAgreeing:       mostAgreeing,
	}
	cv.contained = !failed && result != nil && result.CrossValidationContained
	if failed {
		if result != nil {
			cv.reason = result.CrossValidationFailureReason
		}
		if cv.reason == "" {
			cv.reason = processor.GetCrossValidationFailFastReason()
		}
	}
	return cv
}

// listsAttempts says whether the event carries its attempts: on a write, on a relay that did not end
// ok, on one that took more than one attempt or whose only attempt failed, so a read that recovered
// on another upstream shows what it recovered from, and on one that passed an upstream over. A read
// its first attempt answered, the common case, leaves them out.
func (e *relayEnd) listsAttempts() bool {
	if e.stateful || e.outcome != relayOutcomeOK || len(e.attempts) > 1 || len(e.skipped) > 0 {
		return true
	}
	return len(e.attempts) == 1 && e.attempts[0].outcome != attemptOutcomeOK
}

// relayEndSkips are the upstreams the consistency check passed over.
type relayEndSkips []routersession.ConsistencySkip

func (skips relayEndSkips) MarshalZerologArray(array *zerolog.Array) {
	for i := range skips {
		array.Object(relayEndSkip(skips[i]))
	}
}

type relayEndSkip routersession.ConsistencySkip

func (s relayEndSkip) MarshalZerologObject(event *zerolog.Event) {
	event.Str("upstream", s.Provider).
		Int64("lag", s.Lag).
		Int64("threshold", s.Threshold).
		Int("batch", s.Batch)
}

func (attempts relayEndAttempts) MarshalZerologArray(array *zerolog.Array) {
	for i := range attempts {
		array.Object(&attempts[i])
	}
}

func (a *relayEndAttempt) MarshalZerologObject(event *zerolog.Event) {
	event.Str("upstream", a.upstream).
		Str("outcome", a.outcome).
		Str("error_code", a.errorCode).
		Str("message", a.message)
	if a.nodeCode != 0 {
		event.Int("node_code", a.nodeCode)
	}
	if a.grpcStatus != 0 {
		event.Int("grpc_status", a.grpcStatus)
	}
	if a.writeOutcome != "" {
		event.Str("write_outcome", a.writeOutcome)
	}
	if a.nodeStatus != 0 {
		event.Int("node_status", a.nodeStatus).
			Str("node_reason", a.nodeReason)
	}
	if a.responseHash != "" {
		event.Str("response_hash", a.responseHash)
	}
	if a.errorCode != "" {
		event.Bool("retryable", a.retryable())
	}
	if a.sent {
		event.Int("batch", a.batch).
			Int64("sent_ms", a.sentAfter.Milliseconds())
	}
	if a.staleFallback {
		event.Bool("stale_fallback", true)
	}
	if a.part != "" {
		event.Str("part", a.part)
	}
	if a.latency > 0 {
		event.Int64("latency_ms", a.latency.Milliseconds())
	}
	event.Bool("returned_to_client", a.returnedToClient)
}

// relayEndInput is what a relay's exit hands over. Every field may be empty: a request that did not
// parse has no protocol message, one rejected before selection has no processor.
type relayEndInput struct {
	protocolMessage chainlib.ProtocolMessage
	processor       *relaycore.RelayProcessor
	result          *common.RelayResult // what the listener receives
	err             error               // what the listener receives
	cause           error               // the error the relay's processing ended with
	start           time.Time
	dappID          string // the customer id of a request that has no protocol message
	providers       *providerWait
	// parseRefused marks a request the router refused while it parsed it (ParseRelay): what the
	// caller sent does not read as a request of the chain's spec, refused (REQUEST_REFUSED, MAG-5250).
	parseRefused bool
}

// The WebSocket manager finds the reporter by type assertion, so a drifted signature would
// silently stop it being called.
var _ chainlib.RelayRejectionReporter = (*RPCSmartRouterServer)(nil)

// writeRelayEnd writes the relay's relay_end event. Each exit calls it once. It returns how the
// request is counted on smartrouter_requests_outcome_total, read from the same event
// (customerOutcomeOf). A split batch's part hands its event to the request instead (relayEndHold),
// which writes one for both parts and counts the request once (sendWriteBatchSplit), so a part
// counts nothing.
func (rpcss *RPCSmartRouterServer) writeRelayEnd(ctx context.Context, in relayEndInput) customerOutcome {
	end := rpcss.buildRelayEnd(ctx, in)
	if hold, _ := ctx.Value(relayEndHoldKey{}).(*relayEndHold); hold != nil {
		hold.end, hold.processor = end, in.processor
		return customerOutcome{} // the request counts once, from its one event (sendWriteBatchSplit)
	}
	rpcss.countRelayEnd(in, end)
	emitRelayEnd(end)
	return end.clientOutcome
}

// countRelayEnd counts a client request once from its one event: its size and its reply's, how far
// behind the router's head the reply was, and the part of its time it waited on no provider. A split
// batch's parts are not counted; the request counts itself (sendWriteBatchSplit).
func (rpcss *RPCSmartRouterServer) countRelayEnd(in relayEndInput, end *relayEnd) {
	rpcss.countRequestSize(in.protocolMessage, end)
	rpcss.countServedLag(end)
	if in.providers != nil {
		rpcss.countOwnLatency(end, in.providers.stop(in.start.Add(end.latency)))
	}
}

// countRequestSize records how large a client's request and its reply are, as the event says, under
// the method the other metric families name it by. A request that did not parse has no method and is
// not counted, and a relay no reply was served for has no reply to measure.
func (rpcss *RPCSmartRouterServer) countRequestSize(protocolMessage chainlib.ProtocolMessage, end *relayEnd) {
	if protocolMessage == nil || protocolMessage.GetApi() == nil {
		return
	}
	rpcss.smartRouterEndpointMetrics.RecordRequestSize(end.chain, end.apiInterface, protocolMessage.GetApi().GetName(), end.requestBytes, end.replyBytes)
}

// countServedLag records how far behind the router's chain head the reply a provider served to a
// request for the chain's latest block was. The head is read after the reply's own block reached
// it, so a provider at the head reads 0. Nothing is recorded while the router knows no fresh head.
func (rpcss *RPCSmartRouterServer) countServedLag(end *relayEnd) {
	if end.servedBlock <= 0 {
		return
	}
	if head := int64(rpcss.getLatestBlock()); head > 0 {
		rpcss.smartRouterEndpointMetrics.RecordServedLag(end.chain, end.apiInterface, end.servedBy, head-end.servedBlock)
	}
}

// countOwnLatency records the part of a relay's time it waited on no provider.
func (rpcss *RPCSmartRouterServer) countOwnLatency(end *relayEnd, onProviders time.Duration) {
	servedFrom := metrics.ServedFromProvider
	switch {
	case !end.hasReply:
		servedFrom = metrics.ServedFromNone
	case end.mergeServed:
		servedFrom = metrics.ServedFromMerged
	case end.servedBy == relayEndCachedUpstream:
		servedFrom = metrics.ServedFromCache
	}
	rpcss.smartRouterEndpointMetrics.RecordOwnLatency(end.chain, end.apiInterface, servedFrom, end.latency-onProviders)
}

// ReportRejectedRelay writes the relay_end of a request a listener parsed itself and could not hand
// to SendParsedRelay (chainlib.RelayRejectionReporter), and counts it on
// smartrouter_requests_outcome_total. Both listeners that report one answer it with the router's
// refusal and count it nowhere else: a WebSocket frame that does not parse (the POST handler's answer
// to the same request), and a gRPC call the router does not serve (UNIMPLEMENTED, REQUEST_REFUSED).
// It is counted as a request refused while it was parsed is, router:REQUEST_REFUSED, and on no
// customer family. Its method label is the unparsed one, except a gRPC call the gate refused for a
// method the chain spec lists, which keeps its method (chainlib.RejectedCallError), and a WebSocket
// frame for a method the spec switches off, which keeps that method (chainlib.DisabledMethodError).
// A gRPC subscription the gate refused is not counted, as no subscribe is.
func (rpcss *RPCSmartRouterServer) ReportRejectedRelay(ctx context.Context, start time.Time, dappID string, err error) {
	outcome := rpcss.writeRelayEnd(ctx, relayEndInput{err: err, cause: err, start: start, dappID: dappID, parseRefused: true})
	if rpcss.listenEndpoint == nil {
		return
	}
	var refusedCall *chainlib.RejectedCallError
	refusedByGate := errors.As(err, &refusedCall)
	if refusedByGate && refusedCall.Subscription {
		return
	}
	analytics := metrics.NewRelayAnalytics(dappID, rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface)
	outcome.stamp(analytics)
	if refusedByGate {
		analytics.RefusedMethod = refusedCall.Method
	} else {
		analytics.RefusedMethod = disabledMethodOf(err)
	}
	rpcss.smartRouterEndpointMetrics.SetRelayMetrics(analytics, err)
}

var _ chainlib.ClientRateLimitReporter = (*RPCSmartRouterServer)(nil)

// ReportClientRateLimited counts a request the router refused because its client is over the
// router's own rate limit (chainlib.ClientRateLimitReporter), a WebSocket frame over its connection's
// limit: router:CLIENT_RATE_LIMITED, outside the success rate (Part I R-C's example for the code; R-D
// counts it on its own line beside caller_error). The frame was never parsed, so its method label is
// the unparsed one and a subscribe refused this way is counted too; like every request refused
// before its method could be read, it is on no customer family and spends no customer budget. Only
// the counter moves: the frame writes no relay_end and no usage event, as before.
func (rpcss *RPCSmartRouterServer) ReportClientRateLimited(dappID string) {
	if rpcss.listenEndpoint == nil {
		return
	}
	analytics := metrics.NewRelayAnalytics(dappID, rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface)
	outcomeOf(metrics.RequestOutcomeClientRateLimited).stamp(analytics)
	rpcss.smartRouterEndpointMetrics.SetRelayMetrics(analytics, nil)
}

// disabledMethodOf is the method err, a parser's refusal, names when the request asked for a method
// the chain spec lists but switches off (chainlib.DisabledMethodError), and "" for any other
// refusal. A refused request keeps that method as its label on smartrouter_requests_outcome_total:
// the spec's names are a bounded set.
func disabledMethodOf(err error) string {
	var disabled *chainlib.DisabledMethodError
	if errors.As(err, &disabled) {
		return disabled.Method
	}
	return ""
}

// newRelayEnd fills what every exit's event shares: the request's identity, its caller's ids, its
// listener, the method and whether it writes, and how long ago it started.
func (rpcss *RPCSmartRouterServer) newRelayEnd(ctx context.Context, protocolMessage chainlib.ProtocolMessage, start time.Time, err error) *relayEnd {
	end := &relayEnd{latency: time.Since(start), replyBytes: -1, requestedBlock: spectypes.NOT_APPLICABLE}
	if rpcss.listenEndpoint != nil {
		end.chain = rpcss.listenEndpoint.ChainID
		end.apiInterface = rpcss.listenEndpoint.ApiInterface
	}
	if guid, found := utils.GetUniqueIdentifier(ctx); found {
		end.guid = strconv.FormatUint(guid, 10)
	}
	if connection, found := utils.GetConnectionIdentifier(ctx); found {
		end.connection = strconv.FormatUint(connection, 10)
	}
	// The listeners stamp the caller's tracing headers on the context
	// (utils.ExtractWantedHeadersFromCachedMap); a header that was absent or empty is not there.
	if requestID, found := utils.GetRequestId(ctx); found {
		end.requestID = relayEndID(requestID)
	}
	if taskID, found := utils.GetTaskId(ctx); found {
		end.taskID = relayEndID(taskID)
	}
	if txID, found := utils.GetTxId(ctx); found {
		end.txID = relayEndID(txID)
	}

	if protocolMessage != nil {
		end.customer = relayEndCustomer(protocolMessage.GetUserData().DappId)
		if api := protocolMessage.GetApi(); api != nil {
			end.stateful = chainlib.GetStateful(protocolMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS
			end.method = relayEndMethod(api.Name, relayEndNamedByURL(protocolMessage, end.apiInterface))
		}
		end.isBatch = chainqueries.IsBatchRequest(protocolMessage)
		relayData := protocolMessage.RelayPrivateData()
		end.requestBytes = len(relayData.GetData())
		end.seenBlock = relayData.GetSeenBlock()
		// The block as parsed: for a range, its later end.
		end.requestedBlock, _ = protocolMessage.RequestedBlock()
	} else {
		// The two refusals of a batch happen while it is parsed, before there is a message to ask.
		end.isBatch = errors.Is(err, chainlib.ErrBatchRequestSizeExceeded) || errors.Is(err, rpcInterfaceMessages.ErrJsonrpcBatchRefused)
	}
	return end
}

func (rpcss *RPCSmartRouterServer) buildRelayEnd(ctx context.Context, in relayEndInput) *relayEnd {
	end := rpcss.newRelayEnd(ctx, in.protocolMessage, in.start, in.err)
	if in.protocolMessage == nil {
		end.customer = relayEndCustomer(in.dappID)
	}
	// A write's signed bytes never reach the line (MAG-5122), whether an error echoes them or not.
	logged := chainlib.SignedBytesRedactor(in.protocolMessage)

	dispatched := 0
	var successes []common.RelayResult
	var nodeErrors []relaycore.RelayError
	if in.processor != nil {
		end.selection = relayEndSelection(in.processor.GetSelection())
		end.stopReason = in.processor.GetStopReason()
		var dispatches []routersession.Dispatch
		if usedProviders := in.processor.GetUsedProviders(); usedProviders != nil {
			dispatches = usedProviders.Dispatches()
			end.skipped = usedProviders.ConsistencySkips()
		}
		dispatched = len(dispatches)
		var protocolErrors []relaycore.RelayError
		successes, nodeErrors, protocolErrors = in.processor.GetResultsDetail()
		end.attempts = relayEndAttemptsOf(dispatches, in.start, successes, nodeErrors, protocolErrors, requestRanOutOfRoad(end.stopReason), logged)
		end.attempts.readWriteOutcomes(in.protocolMessage, end.stateful)
		if end.stateful && end.apiInterface == spectypes.APIInterfaceRest {
			end.attempts.readNodeReasons(logged)
		}
		if in.processor.GetSelection() == relaycore.CrossValidation {
			end.attempts.readResponseHashes()
		}
		// An attempt the router never sent asked no upstream, so a relay whose every attempt is one
		// was rejected before dispatch, not answered by no one (MAG-5134).
		dispatched = max(0, dispatched-end.attempts.notSent())
	}

	served := in.err == nil && in.result != nil && in.result.Reply != nil
	var returned *relayEndAttempt
	if served {
		for i := range end.attempts {
			if end.attempts[i].reply == in.result.Reply ||
				(end.apiInterface == spectypes.APIInterfaceGrpc && end.stateful && end.attempts[i].upstream == in.result.GetProvider() && end.attempts[i].reply != nil && bytes.Equal(end.attempts[i].reply.Data, in.result.Reply.Data)) {
				end.attempts[i].returnedToClient = true
				returned = &end.attempts[i]
				break
			}
		}
		end.servedBy = in.result.GetProvider()
		if servedFromCache(in.result) {
			end.servedBy = relayEndCachedUpstream
		} else if !common.IsSolanaFamily(end.chain) {
			// A Solana reply's slot is at the commitment its client asked for: a finalized read is
			// below a confirmed one on the same healthy node, so the distance to the head would
			// measure the request, not the provider.
			end.servedBlock = in.result.TipBlock
		}
	}
	end.hasReply = served
	end.cache = rpcss.relayEndCacheFor(ctx, in.result)
	end.merge = relayEndMergeOf(mergeSeatFrom(ctx).wait())
	end.mergeServed = served && in.result.CacheLookup.Merge.Served()
	if in.processor != nil {
		end.crossValidation = relayEndCrossValidationOf(in.processor, in.result, successes, nodeErrors, dispatched, !served)
	}
	var reply []byte
	if served {
		reply = in.result.Reply.Data
		end.replyBytes = len(reply)
	}
	end.readTransaction(in.protocolMessage, reply)
	if end.apiInterface == spectypes.APIInterfaceGrpc && end.stateful {
		for _, md := range in.result.GetReply().GetMetadata() {
			if strings.EqualFold(md.Name, common.TX_HASH_HEADER_NAME) && end.txHash == "" {
				end.txHash = md.Value
			}
		}
	}
	// A REST write's verdict, as Router-Write-Outcome tells the client, and the hash Router-Tx-Hash
	// names when the request gave none of its own (MAG-5256 Expected 8).
	if end.apiInterface == spectypes.APIInterfaceRest && end.stateful {
		for _, md := range in.result.GetReply().GetMetadata() {
			switch {
			case strings.EqualFold(md.Name, common.WRITE_OUTCOME_HEADER_NAME) && end.writeOutcome == "":
				end.writeOutcome = md.Value
			case strings.EqualFold(md.Name, common.TX_HASH_HEADER_NAME) && end.txHash == "":
				end.txHash = md.Value
			}
		}
	}
	end.status = in.result.GetStatusCode()

	// Every reason a write's outcome is unclear is one unclearWriteError, so match the type, not one value.
	var unclearWrite *unclearWriteError
	var grpcUnclear *common.GRPCWriteOutcomeUnknownError
	switch {
	case errors.As(in.err, &unclearWrite) || errors.As(in.err, &grpcUnclear):
		end.outcome = relayOutcomeWriteUnknown
	case in.err == nil && !served:
		end.outcome = relayOutcomeRouterError // neither an answer nor an error: the router lost the result
	case in.err == nil && (in.result.IsNodeError || (returned != nil && returned.outcome != attemptOutcomeOK)):
		end.outcome = relayOutcomeNodeError
	case in.err == nil:
		end.outcome = relayOutcomeOK
	case isRouterFault(in.err) || isRouterFault(in.cause):
		end.outcome = relayOutcomeRouterError
	case dispatched == 0:
		end.outcome = relayOutcomeRejectedBeforeDispatch
	default:
		end.outcome = relayOutcomeNoAnswer
	}

	switch end.outcome {
	case relayOutcomeOK:
	case relayOutcomeNodeError:
		if returned != nil {
			end.errorCode, end.errorText = returned.errorCode, returned.message
		}
	case relayOutcomeWriteUnknown:
		// What the listener sends, whether or not the router returned a result to carry it: 500 on
		// REST (writeOutcomeReply, MAG-5256), and 200 on GraphQL (graphQLUnclearWriteStatus,
		// MAG-5122), JSON-RPC and Tendermint RPC (writeOutcomeReply, MAG-5232), whose clients re-send
		// a write on a 5xx. The audit line reads the status the client actually got.
		end.status = http.StatusInternalServerError
		if isGraphQLWrite(in.protocolMessage) || (statesWriteOutcome(in.protocolMessage) && !isRESTWrite(in.protocolMessage)) {
			end.status = http.StatusOK
		}
		end.errorCode = relayEndWriteUnknownCode(in.cause, end.attempts, requestRanOutOfRoad(end.stopReason))
		// Why the outcome is unknown (MAG-4380): the router's own account. Each client reads Part I's
		// sentence instead, on REST (MAG-5255, MAG-5256) as on JSON-RPC and Tendermint RPC.
		if grpcUnclear != nil {
			end.status = 2 // gRPC UNKNOWN, never UNAVAILABLE for a possibly submitted write.
			end.errorText = relayEndText(grpcUnclear.Message)
		} else {
			end.errorText = relayEndText(unclearWrite.Error())
		}
	default:
		cause := in.cause
		if cause == nil {
			cause = in.err
		}
		end.errorCode = relayEndErrorCode(cause, in.result, end.attempts)
		// A request whose own router-providers-block emptied the pool: REST refuses it (400
		// REQUEST_REFUSED, #919's merged behaviour for ticket 5255), so its line names the caller's
		// error, as the reply does. JSON-RPC and Tendermint RPC answer it PROVIDER_UNAVAILABLE, a read
		// at the pin's status and a write with the router's 200 not-sent write reply (Part I R-C, R-Q;
		// MAG-5247), and the line names the code the pinned case names, PROTOCOL_PROVIDER_UNAVAILABLE.
		// The other interfaces still answer it as a router with no provider.
		//
		// It counts against neither a provider nor the router (Part I R-0.3's rule for the caller's own
		// doing): no provider was asked, so no attempt is scored or counted against one, and it is no
		// RouterFault, so the outcome is rejected_before_dispatch, never router_error (the switch
		// above). The code's registry category only judges an endpoint's attempt (error_mapper.go), and
		// this request made none.
		if errors.Is(cause, routersession.ProvidersBlockedByCallerError) {
			switch end.apiInterface {
			case spectypes.APIInterfaceRest:
				end.errorCode = common.RouterErrorUserInvalidRequest.Name
			case spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC:
				end.errorCode = common.RouterErrorProviderUnavailable.Name
			}
		}
		if cause != nil {
			end.errorText = relayEndTextOf(cause.Error(), logged)
		}
		// The router returns no result for a subscription over HTTP it refuses: the status is the
		// listener's, the one the client gets (MAG-5279).
		if errors.Is(in.err, chainlib.ErrSubscriptionOverHTTP) {
			end.status = chainlib.SubscriptionOverHTTPStatus
		}
		// Every HTTP listener refuses cross-validation only the caller's headers make impossible with
		// 400 while the router's result carries 500: the status is the one the client gets (MAG-6223).
		// REST, JSON-RPC and Tendermint RPC take their listener's status below, which is this 400 too;
		// GraphQL takes it here.
		if end.apiInterface != spectypes.APIInterfaceGrpc && errors.Is(cause, chainlib.ErrCrossValidationHeadersAskTooMuch) {
			end.status = http.StatusBadRequest
		}
	}
	// A failed REST, JSON-RPC or Tendermint RPC request's status is the one the listener answers with
	// over HTTP, the router's own refusals and replies included (MAG-5255, MAG-5247): the relay's
	// result can carry another, such as the 500 beside cross-validation that cannot be staffed, which
	// the listener answers with 503.
	if in.err != nil {
		switch end.apiInterface {
		case spectypes.APIInterfaceRest:
			end.status = chainlib.RESTFailedRelayStatus(in.result, in.err)
		case spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC:
			end.status = chainlib.JSONRPCFailedRelayStatus(in.result, in.err)
		}
	}
	end.clientOutcome = customerOutcomeOf(in, end, returned).ofRequest(ctx, in, end)
	return end
}

// relayEndAttemptsOf lists one attempt per dispatched session, in dispatch order, each paired with
// the result its upstream recorded and carrying its batch and when it went out, measured from start;
// an attempt with no result has not answered by the time the relay ends. Results without a dispatch
// (a cache hit) follow. Within one upstream, results pair in the header's order: protocol errors,
// node errors, successes.
func relayEndAttemptsOf(dispatched []routersession.Dispatch, start time.Time, successes []common.RelayResult, nodeErrors, protocolErrors []relaycore.RelayError, ranOutOfRoad bool, logged func(string) string) relayEndAttempts {
	// A read its first upstream answered, the common relay, is one attempt: one success and no error,
	// sent to that upstream or served from the cache. It is the attempt the pairing below makes,
	// without the index the pairing builds.
	if len(successes) == 1 && len(nodeErrors) == 0 && len(protocolErrors) == 0 && len(dispatched) <= 1 {
		attempt := relayEndSuccessAttempt(&successes[0])
		if len(dispatched) == 0 {
			return relayEndAttempts{attempt}
		}
		if dispatched[0].Provider == attempt.upstream {
			attempt.sentAs(dispatched[0], start)
			return relayEndAttempts{attempt}
		}
	}
	return relayEndAttemptsPaired(dispatched, start, successes, nodeErrors, protocolErrors, ranOutOfRoad, logged)
}

// relayEndAttemptsPaired is relayEndAttemptsOf for any shape of relay.
func relayEndAttemptsPaired(dispatched []routersession.Dispatch, start time.Time, successes []common.RelayResult, nodeErrors, protocolErrors []relaycore.RelayError, ranOutOfRoad bool, logged func(string) string) relayEndAttempts {
	recorded := make([]relayEndAttempt, 0, len(successes)+len(nodeErrors)+len(protocolErrors))
	for i := range protocolErrors {
		recorded = append(recorded, relayEndProtocolErrorAttempt(protocolErrors[i], ranOutOfRoad, logged))
	}
	for i := range nodeErrors {
		recorded = append(recorded, relayEndNodeErrorAttempt(nodeErrors[i], logged))
	}
	for i := range successes {
		recorded = append(recorded, relayEndSuccessAttempt(&successes[i]))
	}

	byUpstream := make(map[string][]int, len(recorded))
	for i := range recorded {
		byUpstream[recorded[i].upstream] = append(byUpstream[recorded[i].upstream], i)
	}
	used := make([]bool, len(recorded))
	attempts := make(relayEndAttempts, 0, max(len(dispatched), len(recorded)))
	for _, dispatch := range dispatched {
		var attempt relayEndAttempt
		if queue := byUpstream[dispatch.Provider]; len(queue) > 0 {
			byUpstream[dispatch.Provider] = queue[1:]
			used[queue[0]] = true
			attempt = recorded[queue[0]]
		} else {
			// Still out when the relay ended: a timeout when the budget cut it with its whole window
			// inside the budget, as the attempt reads itself (budgetCutCounts, MAG-6428).
			attempt = relayEndAttempt{upstream: dispatch.Provider, outcome: attemptOutcomeCancelled}
			if budgetCutCounts(ranOutOfRoad, dispatch.WindowOutlastsBudget) {
				attempt.outcome = attemptOutcomeTimeout
			}
		}
		// A session taken for an attempt the router never sent carries no send: the request did not
		// go out in that batch, at that time, or to an upstream the consistency check passed over.
		if attempt.outcome != attemptOutcomeNotSent {
			attempt.sentAs(dispatch, start)
		}
		attempts = append(attempts, attempt)
	}
	for i := range recorded {
		if !used[i] {
			attempts = append(attempts, recorded[i])
		}
	}
	return attempts
}

// relayEndSuccessAttempt is the attempt a success records.
func relayEndSuccessAttempt(success *common.RelayResult) relayEndAttempt {
	return relayEndAttempt{
		upstream:    relayEndUpstream(success),
		outcome:     attemptOutcomeOK,
		latency:     success.AttemptLatency,
		reply:       success.Reply,
		statusCode:  success.StatusCode,
		contentHash: success.ResponseHash,
	}
}

// sentAs records the dispatch the attempt went out as: its batch, when it went out, measured from
// start, and whether it was a stale fallback.
func (a *relayEndAttempt) sentAs(dispatch routersession.Dispatch, start time.Time) {
	a.sent = true
	a.batch = dispatch.Batch
	a.sentAfter = max(dispatch.At.Sub(start), 0)
	a.staleFallback = dispatch.StaleFallback
}

// readWriteOutcomes fills each answered attempt's write_outcome when the request is its chain's
// write on a chain whose list reads each copy: over gRPC (MAG-5186) a copy that succeeded ran and a
// node error is read by the chain's write rows; over GraphQL (MAG-4909) every reply is read by them,
// its body and its status, an upstream's error status with a body included. An attempt with no
// reply has its outcome (timeout, transport_error, cancelled) and no reading. A copy the router never
// sent ran nowhere, on any write (MAG-5134).
func (attempts relayEndAttempts) readWriteOutcomes(protocolMessage chainlib.ProtocolMessage, stateful bool) {
	if stateful {
		for i := range attempts {
			if attempts[i].outcome == attemptOutcomeNotSent {
				attempts[i].writeOutcome = writeOutcomeNotSent
			}
		}
	}
	if protocolMessage == nil {
		return
	}
	var read func(attempt *relayEndAttempt) (outcome string, known bool)
	switch message := protocolMessage.GetRPCMessage().(type) {
	case *rpcInterfaceMessages.GrpcMessage:
		if !message.IsChainListWrite() {
			return
		}
		read = func(attempt *relayEndAttempt) (string, bool) {
			if attempt.transport || attempt.reply == nil {
				return "", false
			}
			reading, known := message.WriteCopyOfReply(attempt.reply.Data, attempt.outcome != attemptOutcomeOK)
			return reading.Outcome.String(), known
		}
	case *rpcInterfaceMessages.GraphQLMessage:
		if message == nil {
			return
		}
		read = func(attempt *relayEndAttempt) (string, bool) {
			body := attempt.statusBody
			if attempt.reply != nil {
				body = attempt.reply.Data
			}
			outcome, known := message.WriteOutcome(body, attempt.statusCode)
			return outcome.String(), known
		}
	default:
		return
	}
	for i := range attempts {
		attempt := &attempts[i]
		if (attempt.reply == nil && attempt.statusBody == nil) || attempt.outcome == attemptOutcomeNotSent {
			continue
		}
		if outcome, known := read(attempt); known {
			attempt.writeOutcome = outcome
		}
	}
}

// relayEndNodeReasonLimit is how much of a failed REST write copy's reply body relay_end keeps
// (MAG-5256 Expected 9).
const relayEndNodeReasonLimit = 200

// readResponseHashes writes, on a cross-validated relay, each answer's hash: the one its round
// compared it by, so the attempts that share one gave the same answer (MAG-5347). It is the digest
// the cross-validation record gives the same provider (crossValidationHashHex). A node error is no
// answer the round compares, and an empty reply was hashed as nothing: neither has one.
func (attempts relayEndAttempts) readResponseHashes() {
	for i := range attempts {
		if attempts[i].outcome == attemptOutcomeOK {
			attempts[i].responseHash = crossValidationHashHex(attempts[i].contentHash)
		}
	}
}

// readNodeReasons fills node_status and node_reason on each attempt of a REST write that failed with
// a reply from its upstream (MAG-5256 Expected 9): the reply's status, and the first 200 bytes of its
// body, rewritten by logged (a write's signed bytes, which a reply can echo) and redacted before the
// cut, as any other field. A node's reason under a refusal or a caller status is what a chain's write
// rows are written from; the attempt's message is the router's reading of it, which can be one
// generic text for every such reply.
func (attempts relayEndAttempts) readNodeReasons(logged func(string) string) {
	for i := range attempts {
		attempt := &attempts[i]
		if attempt.outcome == attemptOutcomeOK || attempt.statusCode == 0 {
			continue
		}
		body := attempt.statusBody
		if attempt.reply != nil {
			body = attempt.reply.Data
		}
		text := strings.ToValidUTF8(string(body), "")
		if logged != nil {
			text = logged(text)
		}
		text = utils.RedactSecrets(text)
		if len(text) > relayEndNodeReasonLimit {
			text = strings.ToValidUTF8(text[:relayEndNodeReasonLimit], "")
		}
		attempt.nodeStatus, attempt.nodeReason = attempt.statusCode, text
	}
}

// notSent counts the attempts the router never sent (attemptOutcomeNotSent).
func (attempts relayEndAttempts) notSent() int {
	count := 0
	for _, attempt := range attempts {
		if attempt.outcome == attemptOutcomeNotSent {
			count++
		}
	}
	return count
}

// notSentCode is the router's verdict on a relay none of whose attempts it sent (MAG-5134): the
// verdict on its last attempt, NODE_UNIMPLEMENTED for want of a method or type definition from any
// provider asked, USER_INVALID_PARAMS for JSON the method's message does not read. "" when an
// attempt went out, or there is none.
func (attempts relayEndAttempts) notSentCode() string {
	if len(attempts) == 0 || attempts.notSent() != len(attempts) {
		return ""
	}
	for i := len(attempts) - 1; i >= 0; i-- {
		if verdict := attempts[i].notSentVerdict; verdict != nil {
			return verdict.Name
		}
	}
	return ""
}

// relayEndConnectionError is the connection-level verdict of a relay's error (common.DetectConnectionError),
// read only when one of its attempts went to an upstream and the error is not the router's refusal of
// a gRPC body the method cannot read (grpcBodyRefused). A relay with no attempt asked no upstream, so
// no connection of its own failed: its error is the router's refusal of the request, whose text or the
// parser's error inside it can say "unexpected EOF" (a body cut short, a binary body that is not a
// protobuf message) or any words the caller wrote. A body refusal's words are the parser's too, beside
// an attempt that went out: that attempt's own code names its connection's fault. Only the budget
// running out or the caller going away is read from such an error, and only by its sentinel: its words
// can be the caller's, so no words in it are read, those two's included.
func relayEndConnectionError(cause error, attempts relayEndAttempts) *common.RouterError {
	if cause == nil {
		return nil
	}
	if len(attempts) > attempts.notSent() && !grpcBodyRefused(cause) {
		return common.DetectConnectionError(cause)
	}
	switch {
	case errors.Is(cause, context.DeadlineExceeded):
		return common.RouterErrorContextDeadline
	case errors.Is(cause, context.Canceled):
		return common.RouterErrorContextCanceled
	}
	return nil
}

// grpcBodyRefused reports whether err is the router's refusal of a gRPC request whose body the
// method cannot read, the caller's mistake, refused with INVALID_ARGUMENT: JSON that is not JSON the
// method's message reads or a binary body that is not a protobuf message.
func grpcBodyRefused(err error) bool {
	return errors.Is(err, routersession.ErrGRPCRequestNotValidJSON) || errors.Is(err, chainlib.GrpcRequestNotProtobufError)
}

// retryable is the router's verdict on the attempt's error, the registry's Retryable flag the
// narrative lines print: whether another upstream may succeed where this one failed. An error the
// registry did not classify takes UNKNOWN_ERROR's, as its error_code does.
func (a *relayEndAttempt) retryable() bool {
	if a.routerError == nil {
		return common.RouterErrorUnknown.Retryable
	}
	return a.routerError.Retryable
}

func relayEndNodeErrorAttempt(nodeError relaycore.RelayError, logged func(string) string) relayEndAttempt {
	attempt := relayEndAttempt{outcome: attemptOutcomeNodeError, routerError: nodeError.RouterError, nodeCode: nodeError.JSONRPCErrorCode, grpcStatus: nodeError.GRPCStatus}
	if nodeError.Response != nil {
		result := &nodeError.Response.RelayResult
		attempt.upstream = relayEndUpstream(result)
		attempt.latency = result.AttemptLatency
		attempt.reply = result.Reply
		attempt.statusCode = result.StatusCode
		if result.IsRateLimited {
			attempt.outcome = attemptOutcomeRateLimited
		}
	} else {
		attempt.upstream = nodeError.ProviderInfo.ProviderAddress
	}
	if nodeError.RouterError.IsRateLimited() {
		attempt.outcome = attemptOutcomeRateLimited
	}
	attempt.errorCode = relayEndCode(nodeError.RouterError)
	if nodeError.Err != nil {
		attempt.message = relayEndTextOf(nodeError.Err.Error(), logged)
	}
	return attempt
}

func relayEndProtocolErrorAttempt(protocolError relaycore.RelayError, ranOutOfRoad bool, logged func(string) string) relayEndAttempt {
	attempt := relayEndAttempt{upstream: protocolError.ProviderInfo.ProviderAddress, routerError: protocolError.RouterError, transport: true}
	if protocolError.Response != nil {
		attempt.latency = protocolError.Response.RelayResult.AttemptLatency
	}
	attempt.outcome = protocolErrorOutcome(protocolError, ranOutOfRoad)
	attempt.errorCode = relayEndCode(protocolError.RouterError)
	// An upstream that answered with an error status came back without a node reply, but what it
	// sent is what a GraphQL write's rows read (a gateway's 503 is "may have run", MAG-4909), so the
	// attempt keeps the body beside the status.
	var httpErr *routersession.HTTPStatusError
	if errors.As(protocolError.Err, &httpErr) {
		attempt.statusCode = httpErr.StatusCode
		attempt.statusBody = httpErr.Body
		attempt.unforwardable = !httpErr.Forwardable()
	}
	attempt.redirectNotFollowed = errors.Is(protocolError.Err, routersession.ErrRedirectNotFollowed)
	// The router gave up on the request before it reached the upstream (requestNeverSent): no
	// transport fault, and nothing against the upstream. Read by type, since the error's text names
	// no cause the shape rows read. A request it could not build for want of a method definition
	// (MAG-5134), or of a type the upstream's lookup failed (MAG-5676), carries no error_code: the
	// router's verdict on it, NODE_UNIMPLEMENTED, reads "not implemented on this node", and the
	// message says why. A request that is not JSON the method's
	// message reads carries the sender's verdict, the caller's mistake (MAG-5676), which the shape
	// rows cannot read from its text.
	if err := protocolError.GetError(); requestNeverSent(err) {
		attempt.outcome, attempt.transport = attemptOutcomeNotSent, false
		// The results manager files such an attempt by its sender's verdict (relaycore, MAG-5134).
		attempt.notSentVerdict = protocolError.RouterError
		attempt.routerError, attempt.errorCode = nil, ""
		if verdict := common.AsRouterError(err); verdict != nil && errors.Is(err, routersession.ErrGRPCRequestNotValidJSON) {
			attempt.routerError, attempt.errorCode = verdict, verdict.Name
		}
	}
	if err := protocolError.GetError(); err != nil {
		attempt.message = relayEndTextOf(err.Error(), logged)
	}
	return attempt
}

// protocolErrorOutcome is how a transport failure ended its attempt. An unclear write reads its
// timeouts from here too (writeCutOffs), so the reason the client gets and relay_end's attempts
// agree on which attempts timed out.
func protocolErrorOutcome(protocolError relaycore.RelayError, ranOutOfRoad bool) string {
	err := protocolError.GetError()
	switch {
	case protocolError.RouterError.IsRateLimited() || errors.Is(err, common.StatusCodeError429):
		return attemptOutcomeRateLimited
	case errors.Is(err, context.Canceled) || protocolError.RouterError == common.RouterErrorContextCanceled:
		// Cancelled because the budget ran out with the attempt silent through its whole window is a
		// timeout, as the attempt read itself (budgetCutCounts, MAG-6428); otherwise, a cut before its
		// window ran out included, the router stopped waiting.
		windowOutlasts := protocolError.Response != nil && protocolError.Response.RelayResult.WindowOutlastsBudget
		if budgetCutCounts(ranOutOfRoad, windowOutlasts) {
			return attemptOutcomeTimeout
		}
		return attemptOutcomeCancelled
	case errors.Is(err, context.DeadlineExceeded) || protocolError.RouterError == common.RouterErrorContextDeadline ||
		protocolError.RouterError == common.RouterErrorConnectionTimeout || protocolError.RouterError == common.RouterErrorNoResponseTimeout:
		return attemptOutcomeTimeout
	default:
		return attemptOutcomeTransportError
	}
}

// relayEndErrorCode names, from the error registry, why a relay that did not end on an answer
// ended. The first rule that applies wins; docs/RELAY-END-EVENT.md lists them in this order.
func relayEndErrorCode(cause error, result *common.RelayResult, attempts relayEndAttempts) string {
	// Cross-validation only the caller's own headers make impossible is refused as the caller's to fix
	// (400 REQUEST_REFUSED, INVALID_ARGUMENT on gRPC; MAG-6223), so the line names the caller's error,
	// as the reply does. Its cross_validation.reason keeps the staffing reason.
	if errors.Is(cause, chainlib.ErrCrossValidationHeadersAskTooMuch) {
		return common.RouterErrorUserInvalidRequest.Name
	}
	// Then: a cross-validation staffing refusal also wraps PairingListEmptyError.
	if result != nil {
		switch result.CrossValidationFailureReason {
		case common.CrossValidationReasonInsufficientCapacity, common.CrossValidationReasonInsufficientGroups:
			return common.RouterErrorInsufficientProviders.Name
		case common.CrossValidationReasonNoAgreement, common.CrossValidationReasonDiversityUnmet, common.CrossValidationReasonGroupQuorumUnmet, common.CrossValidationReasonCompareFieldMissing:
			return common.RouterErrorHashConsensusError.Name
		}
	}
	switch {
	case cause == nil:
	case isRouterFault(cause):
		return common.RouterErrorRelayProcessingFailed.Name
	case errors.Is(cause, routersession.PairingListEmptyError):
		return common.RouterErrorNoProviders.Name
	case errors.Is(cause, routersession.AllProviderEndpointsDisabledError):
		return common.RouterErrorAllEndpointsDisabled.Name
	case errors.Is(cause, routersession.SelectedProviderUnavailableError), errors.Is(cause, routersession.SelectedProviderAlreadyFailedError):
		return common.RouterErrorProviderUnavailable.Name
	case errors.Is(cause, chainlib.ErrBatchRequestSizeExceeded):
		return common.RouterErrorBatchSizeExceeded.Name
	case errors.Is(cause, common.SubscriptionNotFoundError):
		return common.RouterErrorSubscriptionNotFound.Name
	case errors.Is(cause, chainlib.ErrSubscriptionOverHTTP):
		// The router refused it, the caller's error (400 REQUEST_REFUSED, MAG-5279).
		return common.RouterErrorUserInvalidRequest.Name
	case grpcBodyRefused(cause) && attempts.notSent() == len(attempts):
		// The router refused a gRPC request whose body the method cannot read, the caller's mistake,
		// with INVALID_ARGUMENT, and sent it to no upstream: the verdict a not_sent attempt refused the
		// same way carries. Beside an attempt that went out, the rules below read the attempts.
		return common.RouterErrorUserInvalidParams.Name
	}
	// A relay none of whose attempts went out failed on the router's verdict on them, which their
	// own error_code leaves out (MAG-5134). Read before the cause's text, which can name a lookup's
	// timeout the shape rows would read as the relay's.
	if code := attempts.notSentCode(); code != "" {
		return code
	}
	if connectionError := relayEndConnectionError(cause, attempts); connectionError != nil {
		return connectionError.Name
	}
	for i := len(attempts) - 1; i >= 0; i-- {
		if attempts[i].errorCode != "" {
			return attempts[i].errorCode
		}
	}
	return ""
}

// relayEndWriteUnknownCode names why a write's outcome is unknown: the budget ran out with an
// upstream still silent, an upstream's connection died after the request went out, an upstream
// answered with an error its chain's write rows read as "may have run", or a REST write's copy met a
// redirect that leaves it open.
func relayEndWriteUnknownCode(cause error, attempts relayEndAttempts, ranOutOfRoad bool) string {
	if ranOutOfRoad {
		return common.RouterErrorContextDeadline.Name
	}
	// A transport error may leave a write unsettled.
	for i := range attempts {
		if attempts[i].transport && attempts[i].routerError != nil && attempts[i].routerError.MayHaveReachedNode {
			return attempts[i].errorCode
		}
	}
	// A node's reply settles its upstream, unless its chain's write rows read it as "may have run"
	// (MAG-4909, unclearWriteOutcomeFor): then the reply is why the outcome is open. The same for an
	// upstream's error status whose body the rows read so, a gateway's 503.
	for i := range attempts {
		if attempts[i].writeOutcome == rpcInterfaceMessages.GraphQLWriteMayHaveRun.String() {
			return attempts[i].errorCode
		}
	}
	// A REST write's copy that met a redirect the router did not follow may have run (MAG-6236,
	// unclearWriteOutcomeFor): NODE_URL_REFUSED is why the outcome is open.
	for i := range attempts {
		if attempts[i].redirectNotFollowed {
			return attempts[i].errorCode
		}
	}
	if connectionError := common.DetectConnectionError(cause); connectionError != nil {
		return connectionError.Name
	}
	return ""
}

func relayEndCode(routerError *common.RouterError) string {
	if routerError == nil {
		return common.RouterErrorUnknown.Name
	}
	return routerError.Name
}

func relayEndUpstream(result *common.RelayResult) string {
	if result.ProviderInfo.ProviderAddress == "" && servedFromCache(result) {
		return relayEndCachedUpstream
	}
	return result.ProviderInfo.ProviderAddress
}

// servedFromCache reports whether the result is one the cache step served, with no provider called
// for it: an entry of either tier, or the entry another request's cache write shared with this one
// (--inflight-merge), which is named as a cache hit is.
func servedFromCache(result *common.RelayResult) bool {
	tier := result.CacheLookup.ServedTier
	return tier == common.CacheTierPrimary || tier == common.CacheTierSecondary || result.CacheLookup.Merge.Served()
}

// cosmosTxReply is what a Cosmos transaction submit's reply says about the transaction. Tendermint's
// broadcast_tx_sync and _async answer in result, broadcast_tx_commit in result.check_tx and then
// result.tx_result (deliver_tx before CometBFT 0.38), and the REST endpoint in tx_response. The
// transaction's hash is result.hash, or tx_response.txhash.
type cosmosTxReply struct {
	Result *struct {
		cosmosTxResult
		Hash      string          `json:"hash"`
		CheckTx   *cosmosTxResult `json:"check_tx"`
		TxResult  *cosmosTxResult `json:"tx_result"`
		DeliverTx *cosmosTxResult `json:"deliver_tx"`
	} `json:"result"`
	TxResponse *struct {
		cosmosTxResult
		TxHash string `json:"txhash"`
	} `json:"tx_response"`
}

type cosmosTxResult struct {
	Code      *uint32 `json:"code"`
	Codespace string  `json:"codespace"`
	Log       string  `json:"log"`
	RawLog    string  `json:"raw_log"`
}

// cosmosTxOutcome reads a Cosmos transaction submit's reply for the transaction's code: the first
// refusal's, or 0 when every code it names is 0. found is false for a reply that names no code. hash
// is the hash the reply names, whether or not it names a code.
func cosmosTxOutcome(data []byte) (result cosmosTxResult, hash string, found bool) {
	if len(data) == 0 || len(data) > relayEndTxReplyLimit {
		return cosmosTxResult{}, "", false
	}
	var reply cosmosTxReply
	if json.Unmarshal(data, &reply) != nil {
		return cosmosTxResult{}, "", false
	}
	var candidates []*cosmosTxResult
	if r := reply.TxResponse; r != nil {
		candidates = append(candidates, &r.cosmosTxResult)
		hash = r.TxHash
	}
	if r := reply.Result; r != nil {
		candidates = append(candidates, &r.cosmosTxResult, r.CheckTx, r.TxResult, r.DeliverTx)
		hash = cmp.Or(hash, r.Hash)
	}
	var accepted *cosmosTxResult
	for _, candidate := range candidates {
		if candidate == nil || candidate.Code == nil {
			continue
		}
		if *candidate.Code != 0 {
			return *candidate, hash, true
		}
		if accepted == nil {
			accepted = candidate
		}
	}
	if accepted == nil {
		return cosmosTxResult{}, hash, false
	}
	return *accepted, hash, true
}

// relayEndMethodLimit caps method: an unlisted name is whatever the client sent, and a batch joins
// every member's.
const relayEndMethodLimit = 256

// relayEndMethod is the parsed api name without a leading slash: the fleet's log collector rewrites
// a value that starts with "/" as /REDACTED, which would erase every REST path. A listed name is the
// spec's. An unlisted one is what the client sent. When the request named its api by URL, that is
// the client's path and query, which may carry a credential the "Default-" prefix would carry past
// the collector, so it is withheld, and withheld whole: a request named by URL is one request, so no
// part of its name is another api's.
func relayEndMethod(apiName string, namedByURL bool) string {
	if namedByURL && strings.Contains(apiName, chainlib.DefaultApiName) {
		return chainlib.DefaultApiName + "REDACTED"
	}
	method := strings.TrimLeft(apiName, "/")
	if method == "" && apiName != "" {
		// The root path. The collector rewrites a slash only when something follows it, so a lone
		// "/" survives, and "" stays reserved for a request that did not parse.
		method = "/"
	}
	return utils.FormatLongString(method, relayEndMethodLimit)
}

// relayEndNamedByURL reports whether the request named its api by URL. JSON-RPC and GraphQL name it
// in the body and gRPC names a service method. Tendermint does either: its parser reads a request
// with a body as JSON-RPC, over POST or WebSocket, and one without as a URI. REST, and any interface
// not listed here, counts as a URL, so an interface added later withholds rather than leaks.
func relayEndNamedByURL(protocolMessage chainlib.ProtocolMessage, apiInterface string) bool {
	var requestBody []byte
	if apiInterface == spectypes.APIInterfaceTendermintRPC && protocolMessage != nil {
		requestBody = protocolMessage.RelayPrivateData().GetData()
	}
	return requestNamedByURL(apiInterface, requestBody)
}

// requestNamedByURL is relayEndNamedByURL for a caller that holds the request's body rather than
// its protocol message, as a relay attempt does.
func requestNamedByURL(apiInterface string, requestBody []byte) bool {
	switch apiInterface {
	case spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceGraphQL, spectypes.APIInterfaceGrpc:
		return false
	case spectypes.APIInterfaceTendermintRPC:
		return len(requestBody) == 0
	}
	return true
}

// relayAnswerMethod names a request on a debug route the way relay_end names it: without the
// leading slash, an unlisted api named by URL withheld, and capped at relayEndMethodLimit. The
// answer ring (GET /debug/relay-answers) and the relay-error tally (GET /debug/relay-errors) read
// it, and the cross-validation events (GET /debug/cross-validation-events) apply the same rule
// (MAG-5422). The raw api name would put a caller's own path on the route and let one entry be as
// long as the request.
func relayAnswerMethod(protocolMessage chainlib.ProtocolMessage, apiInterface string) string {
	if protocolMessage == nil || protocolMessage.GetApi() == nil {
		return ""
	}
	return relayEndMethod(protocolMessage.GetApi().Name, relayEndNamedByURL(protocolMessage, apiInterface))
}

func relayEndSelection(selection relaycore.Selection) string {
	switch selection {
	case relaycore.Stateless:
		return "stateless"
	case relaycore.Stateful:
		return "stateful"
	case relaycore.CrossValidation:
		return "cross_validation"
	}
	return ""
}

func relayEndText(text string) string {
	return utils.FormatLongString(utils.RedactSecrets(text), relayEndTextLimit)
}

// relayEndTextOf is relayEndText after logged, which rewrites the whole text before the cut; nil
// leaves it as is.
func relayEndTextOf(text string, logged func(string) string) string {
	if logged != nil {
		text = logged(text)
	}
	return relayEndText(text)
}

// relayEndIDLimit caps customer and the caller's ids, which are what the caller sent.
const relayEndIDLimit = 128

// relayEndCustomer is the customer id as customer: none for the id the listeners default to when the
// customer-id header is absent.
func relayEndCustomer(dappID string) string {
	if dappID == metrics.CustomerNone {
		return ""
	}
	return relayEndID(dappID)
}

// relayEndID is a caller-sent id as the event writes it: valid UTF-8, each run of invalid bytes
// replaced with U+FFFD, and cut to relayEndIDLimit bytes at a rune boundary. Unlike the metrics'
// customer label it has no admission budget: a log field adds no series.
func relayEndID(id string) string {
	return utils.EventCallerText(id, relayEndIDLimit)
}
