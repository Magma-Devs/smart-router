package chainlib

import (
	"context"
	"errors"
	"strings"

	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
)

// The gRPC listener's own replies (MAG-5131; Part I R-C; the gRPC chapter's section 4, decisions
// D13, D14 and D16). When the router answers a gRPC call itself, rather than passing a node's status
// on, the status is the one its router error calls for:
//
//	Router error          gRPC status
//	REQUEST_REFUSED       INVALID_ARGUMENT for a request the caller must fix; UNIMPLEMENTED for a
//	                      method or call shape the router does not serve; RESOURCE_EXHAUSTED for a
//	                      server stream turned away at the router's subscription limit
//	PROVIDER_UNAVAILABLE  UNAVAILABLE: the provider the request named cannot be asked (D16)
//	NO_PROVIDERS          UNAVAILABLE: no provider can serve the request, and it was sent to none
//	NO_PROVIDER_ANSWER    UNAVAILABLE: the request was sent and no provider answered it;
//	                      DEADLINE_EXCEEDED when every provider timed out, or the request's time
//	                      ran out before an attempt came back
//	ROUTER_FAULT          INTERNAL: the router itself failed, and a read failure none of the
//	                      above names
//	OUTCOME_UNKNOWN       UNKNOWN: a write that may have run, and nothing else
//
// The reply names its router error in the Router-Error trailer and in a google.rpc.ErrorInfo detail,
// with the request id (grpcproxy.RouterReplyError); a write's outcome and hash ride in the detail
// too, beside their own trailers. A write the router answers itself is UNAVAILABLE only when it was
// not sent, and is otherwise UNKNOWN: a status that tells a client to send the call again must
// never answer a write that may have run. The router has no per-client rate limit, so no reply is
// RESOURCE_EXHAUSTED with CLIENT_RATE_LIMITED. A node's reply is passed on as it came, with neither.
//
// These are the replies to a call: a unary call, and a server stream that cannot start. An open
// server stream the router ends itself (the subscription manager's UNAVAILABLE) and masked builds'
// fallback reply name no router error (grpcproxy.RouterReplyError lists them).

// grpcRouterReply is one reply the gRPC listener writes itself: its status code, its sentence, and
// its router error.
type grpcRouterReply struct {
	code        codes.Code
	message     string
	routerError RouterReplyCode
}

// err is the reply's status, with the request id guid and, when md has them, the write's outcome
// and hash in its ErrorInfo detail. It puts Router-Guid and Router-Error on md, the metadata the
// reply's trailers carry (grpcproxy.RouterReplyError).
func (r grpcRouterReply) err(guid string, md metadata.MD) error {
	return grpcproxy.RouterReplyError(md, r.code, r.message, r.routerError.Name, guid)
}

// grpcRelayFailedMessage is the sentence a caller gets for a relay that failed for a reason the
// listener has no reply of its own for and that carries no sentence of the router's
// (common.RouterSentence). The reason is in the router's log under the request id the reply carries
// in router-guid.
const grpcRelayFailedMessage = "the router could not complete the request"

// grpcRelayFailedReply is the reply to a relay that failed with err for a reason none of the
// listener's earlier replies names (Serve), by the first of these that applies:
//
//   - a value the caller must fix (common.IsCallerRefusal): INVALID_ARGUMENT, REQUEST_REFUSED;
//   - a write (write): UNAVAILABLE when it was not sent (Router-Write-Outcome: not_sent in md), with
//     the router error NotServedRouterReplyCode reads from err; otherwise UNKNOWN, OUTCOME_UNKNOWN,
//     since it may have run;
//   - the router's own failure (common.IsRouterFault): INTERNAL, ROUTER_FAULT;
//   - a cross-validation the router could not staff (too few providers or groups): UNAVAILABLE,
//     NO_PROVIDERS; one whose providers did not agree, or too few of them answered: UNAVAILABLE,
//     NO_PROVIDER_ANSWER;
//   - a pinned provider that cannot be asked, or no provider that can serve the request
//     (notServedNamedCode): UNAVAILABLE, PROVIDER_UNAVAILABLE or NO_PROVIDERS;
//   - the request's time ran out before any attempt came back (context.DeadlineExceeded), or before
//     the router could pick providers for it (routersession.ContextDoneNoNeedToLockSelectionError,
//     which GetSessions' error wraps): DEADLINE_EXCEEDED, NO_PROVIDER_ANSWER;
//   - a provider was asked (md names one, replyNamesNoProvider) and none gave an answer the router
//     passes on: UNAVAILABLE, NO_PROVIDER_ANSWER;
//   - anything else, a failure no provider was asked for that no rule above reads, which the router
//     did not expect: INTERNAL, ROUTER_FAULT.
//
// The order and the names follow the router errors MAG-5255 gives the REST listener's replies to the
// same failures, so a failure has one name on every interface.
//
// The sentence is the outermost router's sentence err carries (common.RouterSentence), with each
// address and secret in it withheld (common.RedactAddresses), since a router sentence can quote the
// client's request; or grpcRelayFailedMessage.
func grpcRelayFailedReply(relayResult *common.RelayResult, err error, write bool, md metadata.MD) grpcRouterReply {
	message := grpcRelayFailedMessage
	var sentence common.RouterSentence
	if errors.As(err, &sentence) {
		message = common.RedactAddresses(sentence.RouterSentence())
		if common.IsCallerRefusal(sentence) {
			return grpcRouterReply{code: codes.InvalidArgument, message: message, routerError: RouterReplyRequestRefused}
		}
	}
	reply := func(code codes.Code, routerError RouterReplyCode) grpcRouterReply {
		return grpcRouterReply{code: code, message: message, routerError: routerError}
	}
	if write {
		if strings.EqualFold(grpcproxy.MetadataValue(md, common.WRITE_OUTCOME_HEADER_NAME), grpcWriteOutcomeNotSent) {
			return reply(codes.Unavailable, NotServedRouterReplyCode(err, true))
		}
		return reply(codes.Unknown, RouterReplyOutcomeUnknown)
	}
	if common.IsRouterFault(err) {
		return reply(codes.Internal, RouterReplyRouterFault)
	}
	if relayResult != nil {
		switch relayResult.CrossValidationFailureReason {
		case common.CrossValidationReasonInsufficientCapacity, common.CrossValidationReasonInsufficientGroups:
			return reply(codes.Unavailable, RouterReplyNoProviders)
		case common.CrossValidationReasonNoAgreement, common.CrossValidationReasonDiversityUnmet,
			common.CrossValidationReasonGroupQuorumUnmet, common.CrossValidationReasonInsufficientResponses:
			return reply(codes.Unavailable, RouterReplyNoProviderAnswer)
		}
	}
	nothingSent := replyNamesNoProvider(md)
	if routerError, named := notServedNamedCode(err, nothingSent); named {
		return reply(codes.Unavailable, routerError)
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, routersession.ContextDoneNoNeedToLockSelectionError) {
		return reply(codes.DeadlineExceeded, RouterReplyNoProviderAnswer)
	}
	if !nothingSent {
		return reply(codes.Unavailable, RouterReplyNoProviderAnswer)
	}
	return reply(codes.Internal, RouterReplyRouterFault)
}

// grpcWriteOutcomeNotSent is the Router-Write-Outcome of a write no byte of which left the router.
const grpcWriteOutcomeNotSent = "not_sent"

// replyNamesNoProvider reports whether md, a failed relay's reply headers, names no provider in
// Router-Provider-Address: the relay sent the request to none.
//
// The header is the one signal of what a read reached that the relay's reply carries. It names every
// provider an attempt may have reached, one still out included, and leaves out a provider each of
// whose attempts the router gave up before sending (MAG-5134). It can also name a provider whose one
// attempt never left the router: a relay with a single attempt is named by its result's provider,
// with no such check. Outside cross-validation it therefore errs toward "may have been sent": a
// request it calls unsent reached no provider. A cross-validated request's reply never carries it
// (the router sets it only outside cross-validation), so a cross-validated read always looks unsent
// here, whatever it reached. No reply is wrong for that: every way a cross-validated read fails
// carries a reason the listener reads first (its CrossValidationFailureReason, or a router sentence
// or sentinel an earlier rule names). A write is not read by it: its reply says whether it was sent
// (Router-Write-Outcome: not_sent).
func replyNamesNoProvider(md metadata.MD) bool {
	return grpcproxy.MetadataValue(md, common.PROVIDER_ADDRESS_HEADER_NAME) == ""
}
