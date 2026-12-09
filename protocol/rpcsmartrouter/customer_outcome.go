package rpcsmartrouter

import (
	"context"
	"errors"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// customerOutcome is how a client request counts toward the success rate, one rule on every
// interface (MAG-5250; Part I R-D, R-F and R-0.3):
//
//	an answer (C1), a null or empty one included                    success
//	a forwarded not-found reply: a not-found row (a C3 verdict
//	whose reason is not_found), or an answer the router reads as
//	"this provider does not hold the record" (IsNotFoundAnswer)     success, not_found
//	the caller's mistake (C2), a request the router refused         caller_error, outside the rate
//	a write whose outcome is unknown                                failure, outcome_unknown
//	no provider can serve the request                               failure, no_providers
//	no provider answered                                            failure, no_provider_answer
//	the pinned provider cannot be asked                             failure, provider_unavailable
//	the router itself failed                                        failure, router_fault
//	the reply the client got is a provider fault (C5), a throttle
//	(C4), the provider refusing the router (C6), "cannot serve
//	here" (C3 other than not found) or an error no rule recognises  failure, provider_fault,
//	                                                                throttled, refuses_us,
//	                                                                cannot_serve, unknown
//
// It is read from what the request's relay_end records (customerOutcomeOf), so the counter and the
// event agree on how the request ended.
type customerOutcome struct {
	outcome  metrics.RequestOutcome
	reason   string // the failure's reason; "" on a success or a caller's error
	notFound bool   // a success that is a forwarded not-found reply
}

var (
	outcomeSuccess     = customerOutcome{outcome: metrics.RequestOutcomeSuccess}
	outcomeNotFound    = customerOutcome{outcome: metrics.RequestOutcomeSuccess, notFound: true}
	outcomeCallerError = customerOutcome{outcome: metrics.RequestOutcomeCallerError}
)

func outcomeFailure(reason string) customerOutcome {
	return customerOutcome{outcome: metrics.RequestOutcomeFailure, reason: reason}
}

// stamp sets the outcome on the request's analytics, which the listener hands to the metrics once
// the reply is sent (RPCConsumerLogs.AddMetricFor*). The zero outcome stamps nothing.
func (o customerOutcome) stamp(analytics *metrics.RelayMetrics) {
	if analytics == nil || o.outcome == "" {
		return
	}
	analytics.Outcome, analytics.FailureReason, analytics.NotFound = o.outcome, o.reason, o.notFound
}

// customerOutcomeOf is the outcome of the request end describes, built from in; returned is the
// attempt whose reply the client got, nil when none.
func customerOutcomeOf(in relayEndInput, end *relayEnd, returned *relayEndAttempt) customerOutcome {
	if in.parseRefused {
		return outcomeCallerError
	}
	switch end.outcome {
	case relayOutcomeOK, relayOutcomeNodeError:
		// A provider's answer that it does not hold the record, served once one more provider was
		// asked (MAG-5121 P6), is served as an answer: a not-found reply.
		if in.result.IsNotFoundAnswer {
			return outcomeNotFound
		}
		if end.outcome == relayOutcomeOK {
			return outcomeSuccess
		}
		status, verdict := in.result.StatusCode, (*common.RouterError)(nil)
		if returned != nil {
			verdict = returned.routerError
			if returned.statusCode != 0 {
				status = returned.statusCode
			}
		}
		return outcomeOfAnswer(relaycore.ClassOfAnswer(status, verdict, *in.result), verdict)
	case relayOutcomeWriteUnknown:
		return outcomeFailure(metrics.FailureReasonOutcomeUnknown)
	case relayOutcomeRouterError:
		return outcomeFailure(metrics.FailureReasonRouterFault)
	}
	return outcomeOfFailedRelay(in, end)
}

// outcomeOfAnswer is the outcome of a request whose reply is a provider's answer of class class,
// classified as verdict.
func outcomeOfAnswer(class relaycore.AnswerClass, verdict *common.RouterError) customerOutcome {
	switch class {
	case relaycore.AnswerClassCallersMistake:
		return outcomeCallerError
	case relaycore.AnswerClassCannotServe:
		// A not-found row is a success; any other "cannot serve here" (pruned, behind, method off)
		// a failure. A verdict that declares no reason is not a not-found row.
		if verdict != nil && verdict.Reason == spectypes.ErrorReasonNotFound {
			return outcomeNotFound
		}
		return outcomeFailure(metrics.FailureReasonCannotServe)
	case relaycore.AnswerClassThrottled:
		return outcomeFailure(metrics.FailureReasonThrottled)
	case relaycore.AnswerClassProviderFault:
		return outcomeFailure(metrics.FailureReasonProviderFault)
	case relaycore.AnswerClassRefusesUs:
		return outcomeFailure(metrics.FailureReasonRefusesUs)
	}
	return outcomeFailure(metrics.FailureReasonUnknown)
}

// outcomeOfFailedRelay is the outcome of a request that ended with an error and no provider's answer
// to forward as it came: refused before a provider was asked, or with no answer the router could
// forward. In order: the caller's request refused; cross-validation that could not be staffed, or
// whose providers did not agree; the pinned provider, or no provider to ask, read as the router's
// own replies read them (chainlib.NotServedRouterReplyCode): no_providers only when the request was
// sent to no provider, since once one was asked the same error is no answer (Avi's ruling 919-7);
// an upstream's error status, the best one by Part I R-K, since that is what the client is shown;
// and otherwise no answer, or the router's own failure when no provider was ever asked.
func outcomeOfFailedRelay(in relayEndInput, end *relayEnd) customerOutcome {
	if refusedForTheRequest(in.err) || refusedForTheRequest(in.cause) {
		return outcomeCallerError
	}
	if in.result != nil {
		switch in.result.CrossValidationFailureReason {
		case common.CrossValidationReasonInsufficientCapacity, common.CrossValidationReasonInsufficientGroups:
			return outcomeFailure(metrics.FailureReasonNoProviders)
		case common.CrossValidationReasonNoAgreement, common.CrossValidationReasonDiversityUnmet,
			common.CrossValidationReasonGroupQuorumUnmet, common.CrossValidationReasonInsufficientResponses:
			return outcomeFailure(metrics.FailureReasonNoProviderAnswer)
		}
	}
	err := in.err
	// Only the codes the error names itself are read here; NO_PROVIDER_ANSWER, its fallback, is
	// decided below from what the upstreams answered.
	switch chainlib.NotServedRouterReplyCode(err, len(end.attempts) == end.attempts.notSent()) {
	case chainlib.RouterReplyProviderUnavailable:
		return outcomeFailure(metrics.FailureReasonProviderUnavailable)
	case chainlib.RouterReplyNoProviders:
		return outcomeFailure(metrics.FailureReasonNoProviders)
	}
	if errors.Is(err, common.GRPCMethodNotDescribedError) {
		// Every provider asked says it does not describe the method: the method is off on every
		// provider asked, "cannot serve here".
		return outcomeFailure(metrics.FailureReasonCannotServe)
	}
	if class, answered := bestUpstreamAnswerClass(end.attempts, func(attempt *relayEndAttempt) *common.RouterError {
		return upstreamAnswerVerdict(in, end.chain, attempt)
	}); answered {
		return outcomeOfAnswer(class, nil)
	}
	if end.outcome == relayOutcomeNoAnswer || errors.Is(err, context.DeadlineExceeded) || len(end.attempts) > end.attempts.notSent() {
		return outcomeFailure(metrics.FailureReasonNoProviderAnswer)
	}
	return outcomeFailure(metrics.FailureReasonRouterFault)
}

// bestUpstreamAnswerClass is the class of the best of the error statuses upstreams answered with, in
// Part I R-K's order (C2 > C3 > C5 and unknown > C4 > C6), which is the answer the client is shown
// when no node answer was forwarded; answered is false when no upstream answered with one. verdict
// is what each attempt's answer is classified as (upstreamAnswerVerdict).
func bestUpstreamAnswerClass(attempts relayEndAttempts, verdict func(*relayEndAttempt) *common.RouterError) (best relaycore.AnswerClass, answered bool) {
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
		if !attempt.transport || attempt.statusCode < 400 {
			continue
		}
		class := relaycore.ClassOfAnswer(attempt.statusCode, verdict(attempt), common.RelayResult{})
		if !answered || rank[class] > rank[best] {
			best, answered = class, true
		}
	}
	return best, answered
}

// upstreamAnswerVerdict is the verdict an upstream's error status, attempt, is counted by. On
// JSON-RPC and Tendermint RPC it is the JSON-RPC sender's own reading of the status's body
// (classifyDirectRPCErrorWithSpecRows: the chain's spec rows, then the table), because a well-formed
// error in the body decides the answer's class whatever the status, and a well-formed error no row
// matches falls back to the status (Part I, "Which decides the class: the status or the body"). The
// attempt's own verdict cannot stand in for it: it is the status's (results manager,
// ClassifyAttemptError), so a caller's mistake inside a 500 would count as a provider fault, against
// Part I R-0.3. On any other interface, and for an attempt that kept no body, it is the attempt's
// own verdict.
func upstreamAnswerVerdict(in relayEndInput, chainID string, attempt *relayEndAttempt) *common.RouterError {
	if len(attempt.statusBody) == 0 || in.protocolMessage == nil {
		return attempt.routerError
	}
	apiInterface := apiInterfaceOfMessage(in.protocolMessage)
	if apiInterface != spectypes.APIInterfaceJsonRPC && apiInterface != spectypes.APIInterfaceTendermintRPC {
		return attempt.routerError
	}
	scope := common.ChainScopeOf(chainID)
	classified, _ := classifyDirectRPCErrorWithSpecRows(&routersession.HTTPStatusError{StatusCode: attempt.statusCode, Body: attempt.statusBody},
		scope, specRowsRequestOf(chainID, apiInterface, in.protocolMessage))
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
		rpcInterfaceMessages.GraphQLRefusalFrom(err) != nil:
		return true
	}
	return false
}
