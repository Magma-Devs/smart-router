package relaycore

import (
	"errors"
	"net/http"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// failureKind is the rulebook's kind of a provider's failed answer (Part I R-K), in the order the
// reply is picked when every provider failed: the higher kind is what the client gets, whichever
// arrived first (MAG-5061 item 2, MAG-5232 Expected 8). A kind says what the answer is about, so
// the one that tells the client the most about its own request wins:
//
//	C2 the caller's mistake > C3 cannot serve it here > C5 provider fault / unknown > C4 throttled
//	> C6 refuses us
//
// A rate limit (C4) passes on its own and a refusal (C6) is about the router's key or plan, not the
// request, so a 429 beats a 403.
type failureKind int

const (
	// kindRefusesUs (C6): the provider refuses the router itself, its key, plan or address (401,
	// 402, 403, or a body the registry reads as credentials refused).
	kindRefusesUs failureKind = iota
	// kindThrottled (C4): the provider is limiting the router's rate (429, or a rate limit inside
	// the reply).
	kindThrottled
	// kindProviderFault (C5, and anything unclassified): the provider failed to serve. An error no
	// row recognises inside a reply below 400 ranks here too: R-K puts R-G's unknown in C5's tier.
	kindProviderFault
	// kindCannotServeHere (C3): the provider does not hold the data or serve the method; another
	// may.
	kindCannotServeHere
	// kindCallersMistake (C2): the chain's answer about the request itself, the same from every
	// provider (a non-retryable classification).
	kindCallersMistake
)

// failureKindOf is the kind of a failed answer with HTTP status status, classified as routerError
// with result's flags. The status is read first: whatever the classifier made of the body, a 401,
// 402 or 403 is the provider refusing the router, and a 429 is it limiting the router.
func failureKindOf(status int, routerError *common.RouterError, result common.RelayResult) failureKind {
	switch {
	case status == http.StatusUnauthorized || status == http.StatusPaymentRequired || status == http.StatusForbidden,
		routerError == common.RouterErrorNodeUnauthorized, routerError == common.RouterErrorNodeAccessDenied:
		return kindRefusesUs
	case status == http.StatusTooManyRequests, result.IsRateLimited,
		routerError != nil && routerError.SubCategory.IsRateLimit():
		return kindThrottled
	case result.IsNonRetryable, routerError != nil && !routerError.Retryable && routerError.Category == common.CategoryExternal:
		return kindCallersMistake
	case routerError == common.RouterErrorNodeUnrecognizedError && status < http.StatusBadRequest:
		// NODE_UNRECOGNIZED_ERROR, an error no row recognises, rides on the node-capability
		// subcategory so that it is retried without blame, and is two of Part I's rows by its status.
		// Under a 4xx it is "a 4xx no row recognises", C3, the case below. Under any status below 400
		// it is R-G's unknown, "a 2xx reply carrying an error no row recognises (including the -32000
		// catch-all with an unmatched message), or a 1xx / 3xx", which R-K ranks with C5: a C3 from
		// another provider is the reply, whichever arrived first. A reply a row recognises has a
		// verdict of its own, which carries the same flags where it is retried without blame (Tron's
		// "id must be legal block hash." is CHAIN_TRON_BLOCK_HASH_NOT_HELD), so it is C3 below.
		return kindProviderFault
	case result.IsDataScope, result.IsNodeCapability,
		routerError != nil && (routerError.SubCategory.IsDataScope() || routerError.SubCategory.IsNodeCapability()):
		return kindCannotServeHere
	default:
		return kindProviderFault
	}
}

// AnswerClass is the rulebook class of a provider's failed answer (Part I R-D and R-G): the kind
// failureKindOf reads, with an answer no rule recognises told apart from a provider fault. The
// success rate counts a forwarded answer by it, and a caller's mistake moves no provider failure
// metric by it (MAG-5250, Part I R-0.3).
type AnswerClass string

const (
	AnswerClassCallersMistake AnswerClass = "C2"
	AnswerClassCannotServe    AnswerClass = "C3"
	AnswerClassThrottled      AnswerClass = "C4"
	AnswerClassProviderFault  AnswerClass = "C5"
	AnswerClassRefusesUs      AnswerClass = "C6"
	// AnswerClassUnknown: an error no rule recognises (Part I R-G), or a verdict the router does not
	// blame the provider for that gives no other class (common.ClassOfFlags).
	AnswerClassUnknown AnswerClass = "unknown"
)

// ClassOfAnswer is the class of a provider's failed answer with HTTP status status, classified as
// routerError with result's flags. It is failureKindOf's kind, so the reply picked when every
// provider failed and the class it is counted by are one decision: the status first, then the
// throttle, the caller's mistake, an error no row recognises below 400 and "cannot serve here"; a
// provider fault only on positive evidence that the provider is at fault, and unknown otherwise.
func ClassOfAnswer(status int, routerError *common.RouterError, result common.RelayResult) AnswerClass {
	switch failureKindOf(status, routerError, result) {
	case kindRefusesUs:
		return AnswerClassRefusesUs
	case kindThrottled:
		return AnswerClassThrottled
	case kindCallersMistake:
		return AnswerClassCallersMistake
	case kindCannotServeHere:
		return AnswerClassCannotServe
	}
	if result.IsNodeAtFault || routerError.EndpointAtFault() {
		return AnswerClassProviderFault
	}
	return AnswerClassUnknown
}

// nodeErrorKind is the kind of a node error: an answer the node sent, read by the sender.
func nodeErrorKind(nodeError RelayError) failureKind {
	var result common.RelayResult
	if nodeError.Response != nil {
		result = nodeError.Response.RelayResult
	}
	return failureKindOf(result.StatusCode, nodeError.RouterError, result)
}

// upstreamAnswerKind is the kind of a protocol error that carries an upstream's answer, a status
// and a body; answered is false for any other protocol error (a transport failure, the router's
// own error), which is no provider's answer and has no kind. An answer whose body is in a content
// coding the router cannot decode is not one either, but for a 429: it is never forwarded
// (clientFacingFromProtocolError), so it does not outrank an answer that is (MAG-6466). A 429 is
// forwarded whatever its body, as the node's 429 without it, and ranks as the throttle it is.
func upstreamAnswerKind(protocolError RelayError) (kind failureKind, answered bool) {
	var httpErr *routersession.HTTPStatusError
	if !errors.As(protocolError.Err, &httpErr) || httpErr.StatusCode < 400 || !httpErr.Forwardable() {
		return 0, false
	}
	var result common.RelayResult
	if protocolError.Response != nil {
		result = protocolError.Response.RelayResult
	}
	return failureKindOf(httpErr.StatusCode, protocolError.RouterError, result), true
}

// bestNodeError is the index of the node error of the highest kind, the first to arrive among
// equals, and its kind; -1 when there is none. A cache entry served as a node error loses a tie to a
// provider's answer, whichever arrived first: the provider answered this request, and the entry may
// be a refusal another node would not give (MAG-5326).
func bestNodeError(nodeErrors []RelayError) (index int, kind failureKind) {
	index = -1
	for i := range nodeErrors {
		if nodeErrors[i].Response == nil {
			continue
		}
		k := nodeErrorKind(nodeErrors[i])
		switch {
		case index < 0 || k > kind:
			index, kind = i, k
		case k == kind && servedFromCache(nodeErrors[index]) && !servedFromCache(nodeErrors[i]):
			index = i
		}
	}
	return index, kind
}

// servedFromCache reports whether a node error is a cache entry's: a cache answer names no provider.
func servedFromCache(nodeError RelayError) bool {
	return nodeError.Response != nil && nodeError.Response.RelayResult.ProviderInfo.ProviderAddress == ""
}

// bestUpstreamAnswerKind is the highest kind among the protocol errors that carry an upstream's
// answer; answered is false when none does.
func bestUpstreamAnswerKind(protocolErrors []RelayError) (best failureKind, answered bool) {
	for _, protocolError := range protocolErrors {
		if kind, ok := upstreamAnswerKind(protocolError); ok && (!answered || kind > best) {
			best, answered = kind, true
		}
	}
	return best, answered
}
