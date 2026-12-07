package chainlib

import (
	"context"
	"errors"
	"strings"

	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy"
	"github.com/magma-Devs/smart-router/protocol/common"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
)

// The gRPC listener's own replies (MAG-5131; Part I R-C; the gRPC chapter's section 4, decisions
// D13, D14 and D16). When the router answers a gRPC call itself, rather than passing a node's status
// on, the status is the one its router error calls for:
//
//	Router error          gRPC status
//	REQUEST_REFUSED       INVALID_ARGUMENT for a request the caller must fix; UNIMPLEMENTED for a
//	                      method or call shape the router does not serve
//	PROVIDER_UNAVAILABLE  UNAVAILABLE: the provider the request named cannot be asked (D16)
//	NO_PROVIDERS          UNAVAILABLE: no provider can serve the request
//	NO_PROVIDER_ANSWER    UNAVAILABLE, or DEADLINE_EXCEEDED when every provider timed out
//	ROUTER_FAULT          INTERNAL: the router itself failed
//	OUTCOME_UNKNOWN       UNKNOWN: a write that may have run, and nothing else
//
// The reply names its router error in the Router-Error trailer and in a google.rpc.ErrorInfo detail,
// with the request id (grpcproxy.RouterReplyStatus); a write's outcome and hash ride in the detail
// too, beside their own trailers. A write the router answers itself is UNAVAILABLE only when it was
// not sent, and is otherwise UNKNOWN: a status that tells a client to send the call again must
// never answer a write that may have run. The router has no per-client rate limit, so no reply is RESOURCE_EXHAUSTED with
// CLIENT_RATE_LIMITED. A node's reply is passed on as it came, with neither.

// grpcRouterReply is one reply the gRPC listener writes itself: its status code, its sentence, and
// its router error.
type grpcRouterReply struct {
	code        codes.Code
	message     string
	routerError RouterReplyCode
}

// err is the reply's status (grpcproxy.RouterReplyStatus), the request id guid and, when md has
// them, the write's outcome and hash in its ErrorInfo detail. It puts Router-Guid and Router-Error on
// md, the metadata the reply's trailers carry.
func (r grpcRouterReply) err(guid string, md metadata.MD) error {
	grpcproxy.SetRouterReplyKeys(md, r.routerError.Name, guid)
	return grpcproxy.RouterReplyStatus(r.code, r.message, r.routerError.Name, map[string]string{
		grpcproxy.RouterReplyGUIDKey:         guid,
		grpcproxy.RouterReplyWriteOutcomeKey: metadataValue(md, common.WRITE_OUTCOME_HEADER_NAME),
		grpcproxy.RouterReplyTxHashKey:       metadataValue(md, common.TX_HASH_HEADER_NAME),
	}).Err()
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
//   - the request's time ran out before any attempt came back (context.DeadlineExceeded):
//     DEADLINE_EXCEEDED, NO_PROVIDER_ANSWER;
//   - anything else: UNAVAILABLE, with the router error NotServedRouterReplyCode reads from err,
//     the request having been sent to no provider when md names none.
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
		if strings.EqualFold(metadataValue(md, common.WRITE_OUTCOME_HEADER_NAME), grpcWriteOutcomeNotSent) {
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
	if errors.Is(err, context.DeadlineExceeded) {
		return reply(codes.DeadlineExceeded, RouterReplyNoProviderAnswer)
	}
	return reply(codes.Unavailable, NotServedRouterReplyCode(err, replyNamesNoProvider(md)))
}

// grpcWriteOutcomeNotSent is the Router-Write-Outcome of a write no byte of which left the router.
const grpcWriteOutcomeNotSent = "not_sent"

// replyNamesNoProvider reports whether md, a failed relay's reply headers, names no provider in
// Router-Provider-Address: the relay sent the request to none, since its headers name every provider
// an attempt went to.
func replyNamesNoProvider(md metadata.MD) bool {
	return metadataValue(md, common.PROVIDER_ADDRESS_HEADER_NAME) == ""
}

// metadataValue is md's first value under name, in any letter case, or "". A relay's reply headers
// keep the letter case the router wrote them in.
func metadataValue(md metadata.MD, name string) string {
	for key, values := range md {
		if strings.EqualFold(key, name) && len(values) > 0 {
			return values[0]
		}
	}
	return ""
}
