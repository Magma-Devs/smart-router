package common

import spectypes "github.com/magma-Devs/smart-router/types/spec"

// BatchRank is an element's place in rulebook Part I R-O's order for a composite reply, higher worse:
// "C6, C4, C5 / unknown, C3 (other rows), C2, C3 (a not-found row - counted answer, as when forwarded
// alone, R-D), C1". The worst element of a batch reply decides the attempt's kind and how the request
// is counted (R-O, R-D; Part IV §3.6 and T18; MAG-5248 item 8).
type BatchRank int

const (
	// BatchRankAnswer is C1: an answer.
	BatchRankAnswer BatchRank = iota
	// BatchRankNotFoundRow is C3 by a not-found row: an answer that the record is not there, counted
	// as an answer, as when forwarded alone (R-D).
	BatchRankNotFoundRow
	// BatchRankCallerError is C2: the caller's mistake.
	BatchRankCallerError
	// BatchRankCannotServe is C3 by any other row: data this provider does not hold, or a capability
	// it lacks.
	BatchRankCannotServe
	// BatchRankProviderFault is C5, the provider's fault, or unknown, an error no row reads.
	BatchRankProviderFault
	// BatchRankThrottled is C4: a rate limit.
	BatchRankThrottled
	// BatchRankRefusesUs is C6: the provider refusing the router (401, 402, 403).
	BatchRankRefusesUs
)

// RankBatchElement places one element of a batch reply in R-O's order. verdict is the element's
// verdict as the router reads it forwarded alone, nil for an answer, and code its JSON-RPC error code,
// 0 for none.
//
//   - NODE_UNAUTHORIZED and NODE_ACCESS_DENIED are C6.
//   - UNKNOWN_ERROR and NODE_UNRECOGNIZED_ERROR are unknown, ranked with C5. Their flags would read C3:
//     NODE_UNRECOGNIZED_ERROR carries the capability flag so that it is asked elsewhere and not
//     blamed.
//   - A not-found row is bitcoind's -5 (IsNotFoundAnswer), or a row that declares class C3 with reason
//     not_found.
//   - A chain's own verdict ranks by the class its row declares. Any other verdict ranks by the class
//     its flags give (ClassOfFlags).
func RankBatchElement(family ChainFamily, code int, verdict *RouterError) BatchRank {
	switch {
	case verdict == nil:
		return BatchRankAnswer
	case verdict == RouterErrorNodeUnauthorized || verdict == RouterErrorNodeAccessDenied:
		return BatchRankRefusesUs
	case verdict == RouterErrorUnknown || verdict == RouterErrorNodeUnrecognizedError:
		return BatchRankProviderFault
	case IsNotFoundAnswer(family, code, verdict) ||
		(verdict.Class == spectypes.ErrorClassC3 && verdict.Reason == spectypes.ErrorReasonNotFound):
		return BatchRankNotFoundRow
	}
	class := verdict.Class
	if class == "" {
		class, _ = ClassOfFlags(verdict)
	}
	switch class {
	case spectypes.ErrorClassC2:
		return BatchRankCallerError
	case spectypes.ErrorClassC3:
		return BatchRankCannotServe
	case spectypes.ErrorClassC4:
		return BatchRankThrottled
	default:
		return BatchRankProviderFault
	}
}

// BatchReading is a batch reply read element by element, each by its own verdict (Part I R-O: "each
// element is classified on its own"; MAG-5248 item 8). Worst is the attempt's kind. The classes the
// other elements hold add their side effects once per reply, not per element: "a C4 element pauses the
// provider once, a C6 element triggers one probe (R-I), C5 elements count once toward N". Build it with
// Add, one element at a time in the reply's order. The zero value is a batch with no element.
type BatchReading struct {
	// Worst is the worst element's verdict, nil while every element is an answer. Among elements of
	// one rank the first in the reply stands, except that a C5 stands ahead of an unknown: the two
	// share a rank, and a C5 element counts toward N whatever stands beside it.
	Worst *RouterError
	// Rank is Worst's place in R-O's order.
	Rank BatchRank
	// Elements counts the elements read, and Answers those that are answers (C1).
	Elements, Answers int
	// NeverCached: an element is an answer that is never cached, as it would not be forwarded alone
	// (a Tendermint abci_query whose result.response.code is not 0, Part I's Tendermint RPC line).
	NeverCached bool

	ranks         uint8
	providerFault bool
}

// Add reads one more element: verdict is its verdict as the router reads it forwarded alone, nil for
// an answer, and code its JSON-RPC error code, 0 for none (RankBatchElement).
func (r *BatchReading) Add(family ChainFamily, code int, verdict *RouterError) {
	rank := RankBatchElement(family, code, verdict)
	r.Elements++
	r.ranks |= 1 << rank
	if rank == BatchRankAnswer {
		r.Answers++
		return
	}
	fault := rank == BatchRankProviderFault && verdict.EndpointAtFault()
	r.providerFault = r.providerFault || fault
	if r.Worst == nil || rank > r.Rank || (rank == r.Rank && fault && !r.Worst.EndpointAtFault()) {
		r.Worst, r.Rank = verdict, rank
	}
}

// HoldsProviderFault reports whether an element is a provider fault (C5). Its count toward N applies
// once per reply whatever the worst element is (R-O): beside a rate limit, which is the attempt's
// kind, the provider is paused and the fault still counts. False on a nil reading.
func (r *BatchReading) HoldsProviderFault() bool {
	return r != nil && r.providerFault
}

// Mixed reports whether the elements are not all of one rank: answers beside errors, or errors of
// different classes. A rate limit among answers makes the attempt's kind C4, but the attempt is not
// one the provider refused for rate: only a batch every element of which is a rate limit is sent again
// (R-O: "a read batch whose every attempt was rate-limited is retried on another provider, as on
// main"). False on a nil reading.
func (r *BatchReading) Mixed() bool {
	return r != nil && r.ranks&(r.ranks-1) != 0
}

// JSONRPCNullIDElementVerdict is the verdict of a batch reply element answered under id null with a
// well-formed error of code code, or nil when that code does not decide it. -32600 and -32700 under
// id null are a node that could not read the element the router forwarded as the caller wrote it:
// "a batch element answered id: null with -32600 or -32700 matches the element the router forwarded as
// the caller wrote it, not a valid Request object, and is C2" (rulebook Part I, the C5 row). Any other
// code under id null is read by its code (§1 step 2).
func JSONRPCNullIDElementVerdict(code int) *RouterError {
	switch code {
	case -32600:
		return RouterErrorUserInvalidRequest
	case -32700:
		return RouterErrorUserParseError
	}
	return nil
}
