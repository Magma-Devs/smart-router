package rpcsmartrouter

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// customerOutcome is how a client request is counted on smartrouter_requests_outcome_total, one
// rule on every interface (MAG-5250; Part I R-D, R-F and R-0.3). The outcome is the class of the
// reply the client got, from R-D's closed list:
//
//	a node's answer (C1), a null or empty one included                 answer
//	a forwarded not-found reply: a not-found row (a C3 verdict whose
//	reason is not_found), or an answer the router reads as "this
//	provider does not hold the record" (IsNotFoundAnswer)              answer, not_found="true"
//	the caller's mistake (C2), by its reason                           caller_error, over_limit
//	the reply is C3 other than not found, C4, C5, C6, or an error no
//	row recognises                                                     cannot_serve, throttled,
//	                                                                   provider_fault,
//	                                                                   access_refused, unknown
//	the router's own reply                                             router:<code>
//
// beside the request's write, its write's outcome (Router-Write-Outcome), whether the client hung up
// first, and whether its method is an unlisted api named by URL, withheld (ofRequest). The zero
// outcome is not counted: a cross-validated request, which R-D leaves to
// smartrouter_cross_validation_* (one only the caller's own cross-validation headers make impossible
// is the router's refusal, router:REQUEST_REFUSED: no cross-validation series counts it), and a
// subscribe or unsubscribe request (subscriptionRequest). One
// opened over a WebSocket is on smartrouter_ws_subscription*. One sent over HTTP is refused before
// any provider is asked (chainlib.ErrSubscriptionOverHTTP), and is on no outcome family: not here,
// not on smartrouter_ws_subscription*, which counts only the WebSocket's, and not on
// smartrouter_customer_requests_total, which counts no request the router refuses before it relays it.
//
// It is read from what the request's relay_end records (customerOutcomeOf), so the counter and the
// event agree on how the request ended. relay_end names no router reply code (the client's
// Router-Error) on any request, so where the two could part the counter follows the event: the one
// such request is a gRPC JSON request no provider describes, which the event records with the nodes'
// error_code (NODE_UNIMPLEMENTED) and the counter as cannot_serve, while its client is told
// Router-Error REQUEST_REFUSED (outcomeOfFailedRelay).
type customerOutcome struct {
	outcome  metrics.RequestOutcome
	notFound bool // an answer that is a forwarded not-found reply

	write          bool
	writeOutcome   string // metrics.WriteOutcome*; "" is none
	clientGone     bool
	methodWithheld bool
}

var (
	outcomeAnswer      = customerOutcome{outcome: metrics.RequestOutcomeAnswer}
	outcomeNotFound    = customerOutcome{outcome: metrics.RequestOutcomeAnswer, notFound: true}
	outcomeCallerError = customerOutcome{outcome: metrics.RequestOutcomeCallerError}
	outcomeOverLimit   = customerOutcome{outcome: metrics.RequestOutcomeOverLimit}
	outcomeRefused     = customerOutcome{outcome: metrics.RequestOutcomeRequestRefused}
)

// outcomeOf is the outcome counted under outcome, with nothing beside it.
func outcomeOf(outcome metrics.RequestOutcome) customerOutcome {
	return customerOutcome{outcome: outcome}
}

// stamp sets the outcome on the request's analytics, which the listener hands to the metrics once
// the reply is sent (RPCLogs.AddMetricFor*). The zero outcome stamps nothing.
func (o customerOutcome) stamp(analytics *metrics.RelayMetrics) {
	if analytics == nil || o.outcome == "" {
		return
	}
	analytics.Outcome, analytics.NotFound = o.outcome, o.notFound
	analytics.Write, analytics.WriteOutcome = o.write, o.writeOutcome
	analytics.ClientGone, analytics.MethodWithheld = o.clientGone, o.methodWithheld
}

// ofRequest adds what R-D counts beside the outcome, read from the request: whether it is a write
// and the outcome its reply's Router-Write-Outcome names (none when the reply names none; an
// accepted write counts answer), on a batch the worst its writes' values name, whether
// its client hung up before the reply, and whether its method is an unlisted api it named by URL.
// A batch keeps its outcome whatever its writes' is: R-D counts it by its worst element, so a read the
// node refuses beside an accepted write counts that refusal.
// A request whose client hung up before any reply was chosen is router:NO_PROVIDER_ANSWER, and a
// write's outcome then unknown (R-D).
func (o customerOutcome) ofRequest(ctx context.Context, in relayEndInput, end *relayEnd) customerOutcome {
	if o.outcome == "" {
		return o
	}
	o.write = end.stateful
	o.writeOutcome = replyWriteOutcome(in.result)
	if o.write && o.writeOutcome == metrics.WriteOutcomeAccepted && in.result.BatchWriteOutcome == "" {
		// The write was accepted, whatever its reply's class: an EVM "already known" or a Cosmos
		// BroadcastTx code 19 reads as a duplicate (C2) until the copies are read together, and the
		// client is told accepted (R-L point 4). R-D: "already known" counts as answer.
		o.outcome, o.notFound = metrics.RequestOutcomeAnswer, false
	}
	// A hang-up, or the caller's own deadline passing (D10: a gRPC client's grpc-timeout, recorded by
	// common.WithCallerDeadline), which puts the ending on the caller as a hang-up does.
	o.clientGone = errors.Is(ctx.Err(), context.Canceled) || common.CallerDeadlinePassed(ctx, time.Now())
	if o.clientGone && !end.hasReply && (common.IsClientCancellation(in.err, ctx) || common.IsClientCancellation(in.cause, ctx)) {
		o.outcome, o.notFound = metrics.RequestOutcomeNoProviderAnswer, false
		if o.write && o.writeOutcome == "" {
			o.writeOutcome = metrics.WriteOutcomeUnknown
		}
	}
	if o.write && o.writeOutcome == "" && o.outcome == metrics.RequestOutcomeOutcomeUnknown {
		o.writeOutcome = metrics.WriteOutcomeUnknown
	}
	if in.protocolMessage != nil && in.protocolMessage.GetApi() != nil {
		o.methodWithheld = relayEndNamedByURL(in.protocolMessage, end.apiInterface) &&
			strings.Contains(in.protocolMessage.GetApi().Name, chainlib.DefaultApiName)
	}
	return o
}

// replyWriteOutcome is the write outcome result's reply names in Router-Write-Outcome, "" when it
// names none. On a batch, whose header has one value per request, it is the worst of its writes'
// (RelayResult.BatchWriteOutcome).
func replyWriteOutcome(result *common.RelayResult) string {
	if result != nil && result.BatchWriteOutcome != "" {
		return result.BatchWriteOutcome
	}
	for _, md := range result.GetReply().GetMetadata() {
		if strings.EqualFold(md.Name, common.WRITE_OUTCOME_HEADER_NAME) {
			return md.Value
		}
	}
	return ""
}

// customerOutcomeOf is the outcome of the request end describes, built from in; returned is the
// attempt whose reply the client got, nil when none.
func customerOutcomeOf(in relayEndInput, end *relayEnd, returned *relayEndAttempt) customerOutcome {
	if subscriptionRequest(in.protocolMessage) {
		// Part I R-D: subscribe and unsubscribe requests are not counted here, on any interface and
		// whichever way they came, until a subscription chapter defines their outcomes. One opened
		// over a WebSocket is counted on smartrouter_ws_subscription*. One sent over HTTP is refused
		// before any provider is asked (subscriptionOverHTTPRefusal), and is on no outcome family.
		return customerOutcome{}
	}
	if in.parseRefused {
		// What the caller sent does not read as a request of the chain's spec: the router refuses it
		// (REQUEST_REFUSED, Part I R-C).
		return outcomeRefused
	}
	if errors.Is(in.err, chainlib.ErrCrossValidationHeadersAskTooMuch) || errors.Is(in.cause, chainlib.ErrCrossValidationHeadersAskTooMuch) {
		// Cross-validation only the caller's own headers make impossible: the router refused the
		// request before asking any provider, as the caller's to fix (400 REQUEST_REFUSED,
		// INVALID_ARGUMENT on gRPC). Nothing was cross-validated, and no smartrouter_cross_validation_*
		// series counts it, so it is counted here as the router's refusal of the caller's own request,
		// outside the rate. A request the providers cannot staff even without those headers is the
		// fleet's: a cross-validated request, below.
		return outcomeRefused
	}
	if end.crossValidation != nil || (in.result != nil && in.result.CrossValidationFailureReason != "") {
		return customerOutcome{}
	}
	switch end.outcome {
	case relayOutcomeOK, relayOutcomeNodeError:
		// A provider's answer that it does not hold the record, served once one more provider was
		// asked (ticket 5121 P6), is served as an answer: a not-found reply.
		if in.result.IsNotFoundAnswer {
			return outcomeNotFound
		}
		if end.outcome == relayOutcomeOK {
			return outcomeAnswer
		}
		// A batch whose worst element is a not-found (common.BatchRankNotFoundRow: a not-found row, or
		// bitcoind's -5 read with its code, common.IsNotFoundAnswer) is counted as an answer, as that
		// element is when forwarded alone (R-D). The batch's verdict alone carries no code.
		if in.result.BatchReading != nil && in.result.BatchReading.Rank == common.BatchRankNotFoundRow {
			return outcomeNotFound
		}
		status, verdict := in.result.StatusCode, (*common.RouterError)(nil)
		if returned != nil {
			verdict = returned.routerError
			if returned.statusCode != 0 {
				status = returned.statusCode
			}
		}
		return outcomeOfAnswer(relaycore.ClassOfAnswer(status, verdict, *in.result), verdict, end.apiInterface)
	case relayOutcomeWriteUnknown:
		return outcomeOf(metrics.RequestOutcomeOutcomeUnknown)
	case relayOutcomeRouterError:
		return outcomeOf(metrics.RequestOutcomeRouterFault)
	}
	return outcomeOfFailedRelay(in, end)
}

// subscriptionRequest reports whether protocolMessage is a subscribe or an unsubscribe request: its
// spec entry carries a SUBSCRIBE, UNSUBSCRIBE or UNSUBSCRIBE_ALL parse directive, the one signal the
// spec gives (chainlib.IsGrpcSubscription reads the same tag). A JSON-RPC or Tendermint RPC batch
// carries no directive of its own, so it is one when every element is (chainlib.BatchElements). A
// batch that mixes them with any other request is counted as a batch is, by its reply.
func subscriptionRequest(protocolMessage chainlib.ProtocolMessage) bool {
	if protocolMessage == nil {
		return false
	}
	if elements, isBatch := chainlib.BatchElements(protocolMessage); isBatch {
		for _, element := range elements {
			if !element.Subscription {
				return false
			}
		}
		return true
	}
	return chainlib.IsSubscriptionMethod(protocolMessage)
}

// outcomeOfAnswer is the outcome of a request on apiInterface whose reply is a provider's answer of
// class class, classified as verdict.
func outcomeOfAnswer(class relaycore.AnswerClass, verdict *common.RouterError, apiInterface string) customerOutcome {
	switch class {
	case relaycore.AnswerClassCallersMistake:
		// A C2 whose reason is over_limit is its own number (R-D): a chain row's declared reason, or
		// a bare REST 413, the one bare status Part I's table reads as C2 over_limit.
		if verdict != nil && (verdict.Reason == spectypes.ErrorReasonOverLimit ||
			(verdict == common.RouterErrorUserRequestTooLarge && apiInterface == spectypes.APIInterfaceRest)) {
			return outcomeOverLimit
		}
		return outcomeCallerError
	case relaycore.AnswerClassCannotServe:
		// A not-found row is an answer; any other "cannot serve here" (pruned, behind, method off)
		// a failure. A verdict that declares no reason is not a not-found row.
		if verdict != nil && verdict.Reason == spectypes.ErrorReasonNotFound {
			return outcomeNotFound
		}
		return outcomeOf(metrics.RequestOutcomeCannotServe)
	case relaycore.AnswerClassThrottled:
		return outcomeOf(metrics.RequestOutcomeThrottled)
	case relaycore.AnswerClassProviderFault:
		return outcomeOf(metrics.RequestOutcomeProviderFault)
	case relaycore.AnswerClassRefusesUs:
		return outcomeOf(metrics.RequestOutcomeAccessRefused)
	}
	return outcomeOf(metrics.RequestOutcomeUnknown)
}

// outcomeOfFailedRelay is the outcome of a request that ended with an error and no provider's answer
// to forward as it came: refused before a provider was asked, or with no answer the router could
// forward. In order: the caller's request refused (router:REQUEST_REFUSED); the pinned provider, or
// no provider to ask, read as the router's own replies read them (chainlib.NotServedRouterReplyCode):
// router:NO_PROVIDERS only when the request was sent to no provider, since once one was asked the
// same error is no answer (Avi's ruling 919-7); the upstream's error status the client got
// (chosenUpstreamReply), or with none recorded the best by Part I R-K; and otherwise
// router:NO_PROVIDER_ANSWER, or
// router:ROUTER_FAULT when no provider was ever asked.
func outcomeOfFailedRelay(in relayEndInput, end *relayEnd) customerOutcome {
	if refusedForTheRequest(in.err) || refusedForTheRequest(in.cause) {
		return outcomeRefused
	}
	// A router-providers-block that excludes every provider: REST answers it as the caller's request
	// refused, 400 REQUEST_REFUSED (ticket 5255's REST replies); JSON-RPC and Tendermint RPC as a
	// provider that cannot be asked, PROVIDER_UNAVAILABLE (chainlib.jsonRPCRouterReplyFor, ticket 5247).
	// GraphQL and gRPC are counted below, by the error. The counter follows the reply the client got.
	if errors.Is(in.err, routersession.ProvidersBlockedByCallerError) || errors.Is(in.cause, routersession.ProvidersBlockedByCallerError) {
		switch end.apiInterface {
		case spectypes.APIInterfaceRest:
			return outcomeRefused
		case spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC:
			return outcomeOf(metrics.RequestOutcomeProviderUnavailable)
		}
	}
	err := in.err
	// Only the codes the error names itself are read here; NO_PROVIDER_ANSWER, its fallback, is
	// decided below from what the upstreams answered.
	switch chainlib.NotServedRouterReplyCode(err, len(end.attempts) == end.attempts.notSent()) {
	case chainlib.RouterReplyProviderUnavailable:
		return outcomeOf(metrics.RequestOutcomeProviderUnavailable)
	case chainlib.RouterReplyNoProviders:
		return outcomeOf(metrics.RequestOutcomeNoProviders)
	}
	if errors.Is(err, common.GRPCMethodNotDescribedError) {
		// Every provider asked says it does not describe the method: every provider refuses it. Part
		// I's gRPC status table reads 12 UNIMPLEMENTED as C3, whether or not the spec lists the method
		// ("Unknown methods": a node's refusal of a method the spec does not list ends the request;
		// for one it lists, another provider is asked), and R-D counts a C3 other than a not-found
		// row cannot_serve. So it counts cannot_serve, as relay_end's error_code (NODE_UNIMPLEMENTED)
		// names it, as a binary call to the same method counts by the nodes' own UNIMPLEMENTED, and
		// as a JSON-RPC method the nodes answer -32601 counts. The listener's reply says Router-Error
		// REQUEST_REFUSED (chainlib/grpc.go, ticket 5134): the one reply whose router code the counter
		// does not follow (docs/METRICS.md). Its method label is the request's, a name the spec does
		// not list bounded as every Default-* name is (metrics.normalizeMethodLabelFor).
		return outcomeOf(metrics.RequestOutcomeCannotServe)
	}
	if chosen := chosenUpstreamReply(in.result, end.attempts); chosen != nil {
		// The upstream's error status the client got, the relay processor's pick (Part I R-K).
		verdict := upstreamAnswerVerdict(in, end.chain, chosen)
		return outcomeOfAnswer(relaycore.ClassOfAnswer(chosen.statusCode, verdict, common.RelayResult{}), verdict, end.apiInterface)
	}
	if class, verdict, answered := bestUpstreamAnswerClass(end.attempts, func(attempt *relayEndAttempt) *common.RouterError {
		return upstreamAnswerVerdict(in, end.chain, attempt)
	}); answered {
		return outcomeOfAnswer(class, verdict, end.apiInterface)
	}
	if end.outcome == relayOutcomeNoAnswer || errors.Is(err, context.DeadlineExceeded) || len(end.attempts) > end.attempts.notSent() {
		return outcomeOf(metrics.RequestOutcomeNoProviderAnswer)
	}
	return outcomeOf(metrics.RequestOutcomeRouterFault)
}

// bestUpstreamAnswerClass is the class of the best of the error statuses upstreams answered with, in
// Part I R-K's order (C2 > C3 > C5 and unknown > C4 > C6), which is the answer the client is shown
// when no node answer was forwarded, and that answer's verdict; answered is false when no upstream
// answered with one. verdictOf is what each attempt's answer is classified as
// (upstreamAnswerVerdict). An answer whose body the router cannot decode is not one the client is
// shown (relayEndAttempt.unforwardable): the client got the router's own reply in its place, and it is
// counted as that reply is (MAG-6466).
func bestUpstreamAnswerClass(attempts relayEndAttempts, verdictOf func(*relayEndAttempt) *common.RouterError) (best relaycore.AnswerClass, verdict *common.RouterError, answered bool) {
	rank := map[relaycore.AnswerClass]int{
		relaycore.AnswerClassRefusesUs:      0,
		relaycore.AnswerClassThrottled:      1,
		relaycore.AnswerClassProviderFault:  2,
		relaycore.AnswerClassUnknown:        2,
		relaycore.AnswerClassCannotServe:    3,
		relaycore.AnswerClassCallersMistake: 4,
	}
	for i := range attempts {
		attempt := &attempts[i]
		if !attempt.transport || attempt.statusCode < 400 || attempt.unforwardable {
			continue
		}
		attemptVerdict := verdictOf(attempt)
		class := relaycore.ClassOfAnswer(attempt.statusCode, attemptVerdict, common.RelayResult{})
		if !answered || rank[class] > rank[best] {
			best, verdict, answered = class, attemptVerdict, true
		}
	}
	return best, verdict, answered
}

// chosenUpstreamReply is the upstream's error status the client got: the reply the relay processor
// picked and handed the listener as is (result.ClientFacing), as an attempt carrying that reply's
// status and body and the verdict of the attempt that sent it. It is nil when the client got no
// upstream's error status, and when no attempt answered with that status: the router's own write
// replies on REST and GraphQL carry their status in ClientFacing too (a 502 or 504 for a write no
// copy served, ticket 5256's REST replies; graphQLNotSentWriteStatus), and those are the router's
// reply, counted by its code below, not an answer no row recognises.
func chosenUpstreamReply(result *common.RelayResult, attempts relayEndAttempts) *relayEndAttempt {
	if result == nil || result.ClientFacing == nil || result.ClientFacing.UpstreamStatus < 400 {
		return nil
	}
	reply := result.ClientFacing
	var sender *relayEndAttempt
	for i := range attempts {
		attempt := &attempts[i]
		if !attempt.transport || attempt.statusCode != reply.UpstreamStatus {
			continue
		}
		if sender == nil || bytes.Equal(attempt.statusBody, reply.UpstreamBody) {
			sender = attempt
		}
	}
	if sender == nil {
		return nil
	}
	return &relayEndAttempt{transport: true, statusCode: reply.UpstreamStatus, statusBody: reply.UpstreamBody, routerError: sender.routerError}
}

// upstreamAnswerVerdict is the verdict an upstream's error status, attempt, is counted by. On
// JSON-RPC and Tendermint RPC it is the verdict the JSON-RPC sender gives the status's body
// (classifyDirectRPCErrorWithSpecRows: the chain's spec rows, then the table) and carries into the
// client reply: a caller's mistake in the body decides whatever the status (Part I, "Which decides the
// class: the status or the body"; R-0.3), and so does a verdict another provider may answer, while a
// body that would end the relay where its status alone would not keeps the status's verdict
// (retryVerdict). Since MAG-6556 the attempt's recorded verdict is its sender's as well (results
// manager, ClassifyAttemptError); before, it was the status's. On any other interface, and for an
// attempt that kept no body, it is the attempt's own verdict.
func upstreamAnswerVerdict(in relayEndInput, chainID string, attempt *relayEndAttempt) *common.RouterError {
	if len(attempt.statusBody) == 0 || in.protocolMessage == nil {
		return attempt.routerError
	}
	apiInterface := apiInterfaceOfMessage(in.protocolMessage)
	if apiInterface != spectypes.APIInterfaceJsonRPC && apiInterface != spectypes.APIInterfaceTendermintRPC {
		return attempt.routerError
	}
	scope := common.ChainScopeOf(chainID)
	classified, carried := classifyDirectRPCErrorWithSpecRows(&routersession.HTTPStatusError{StatusCode: attempt.statusCode, Body: attempt.statusBody},
		scope, specRowsRequestOf(chainID, apiInterface, in.protocolMessage))
	// The verdict the attempt carries into retry, failover and the client reply (retryVerdict): the
	// body's, for a caller's mistake or a verdict another provider may answer; the status's, for a body
	// that would end the relay where its status alone would not. The relay processor ranks the
	// replies by it, so the request is counted by it too.
	if verdict := common.AsRouterError(carried); verdict != nil {
		return verdict
	}
	return classified
}

// refusedForTheRequest reports whether err refuses the request itself, before any provider is
// asked: something the caller sent that the router cannot use. Each is answered REQUEST_REFUSED (or
// its interface's refusal), the caller's error.
func refusedForTheRequest(err error) bool {
	if err == nil {
		return false
	}
	switch {
	case common.HoldsCallerRefusal(err),
		errors.Is(err, routersession.SelectedProviderNotConfiguredError),
		errors.Is(err, chainlib.GrpcRequestNotProtobufError),
		errors.Is(err, routersession.ErrGRPCRequestNotValidJSON),
		errors.Is(err, common.UnservedGRPCCallError),
		errors.Is(err, common.APINotSupportedError),
		errors.Is(err, chainlib.ErrBatchRequestSizeExceeded),
		errors.Is(err, rpcInterfaceMessages.ErrJsonrpcBatchRefused),
		errors.Is(err, errBatchHoldsAWriteAndAnAddOnRequest),
		errors.Is(err, chainlib.ErrSubscriptionOverHTTP),
		rpcInterfaceMessages.GraphQLRefusalFrom(err) != nil:
		return true
	}
	return false
}
