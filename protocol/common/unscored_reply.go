package common

// UnscoredReply says why a node's reply gives its provider no score sample, neither positive nor
// negative (rulebook Part I, glossary: "'Not scored' means none: the score is untouched"; the class
// table's scoring column), or ScoredAsBefore when the reply is scored as it was before MAG-5248.
//
// Each verdict below is excused by the availability gate (SubCategoryNodeCapability), so the gate
// alone called it "not a failure", and the release that followed treated it as a success: an
// availability sample of 1, the reply's latency, and the session's consecutive errors cleared. A
// provider answering every request with a redirect, an unread error under a 200 or a 401 ranked
// with a healthy one (MAG-5248 round 3). The other node-capability verdicts keep that scoring.
type UnscoredReply uint8

const (
	// ScoredAsBefore: the verdict is scored by the availability gate, as before.
	ScoredAsBefore UnscoredReply = iota
	// UnscoredUnknown: NODE_UNRECOGNIZED_ERROR. Under a 1xx, 2xx or 3xx it is an unknown reply, not
	// scored in v1 (R-G); under a 4xx it is a bare 4xx no row names, C3 (scored none).
	UnscoredUnknown
	// UnscoredRefusal: NODE_UNAUTHORIZED and NODE_ACCESS_DENIED, the provider refusing the router
	// (C6, scored none). On REST NODE_ACCESS_DENIED also reads a 407, 426 or 451, which the bare-status
	// table makes C3 ("any other 4xx"), scored none as well.
	UnscoredRefusal
	// UnscoredCannotServe: NODE_REFUSED_REQUEST and NODE_PARSE_ERROR, a request the router sent
	// well-formed that the node turned down or could not parse (C3, scored none).
	UnscoredCannotServe
)

// Unscored is the reason a reply this verdict reads leaves its provider's score untouched, or
// ScoredAsBefore.
func (le *RouterError) Unscored() UnscoredReply {
	switch le {
	case nil:
		return ScoredAsBefore
	case RouterErrorNodeUnrecognizedError:
		return UnscoredUnknown
	case RouterErrorNodeUnauthorized, RouterErrorNodeAccessDenied:
		return UnscoredRefusal
	case RouterErrorNodeRefusedRequest, RouterErrorNodeParseError:
		return UnscoredCannotServe
	}
	return ScoredAsBefore
}

// ClearsPause reports whether an unscored reply under HTTP status status ends a running rate-limit
// pause on the URL that sent it (rulebook Part I, glossary, Hold-off: "A C1, C2 or C3 reply to any
// relay [...] clears the pause and the strikes [...]; a fault on a relay or a probe, a refusal on any
// path, and a timeout clear nothing"). A C3 does; a refusal does not; an unknown reply is none of C1,
// C2 or C3 and does not either. A 4xx other than 401, 402 and 403 under either verdict is C3 (§1, the
// bare-status table: "every bare 4xx on JSON-RPC, Tendermint RPC and GraphQL", and "any other 4xx"
// on REST).
func (u UnscoredReply) ClearsPause(status int) bool {
	switch u {
	case UnscoredCannotServe:
		return true
	case UnscoredUnknown, UnscoredRefusal:
		return status >= 400 && status < 500 && !RESTStatusRefusesRouter(status)
	}
	return false
}
