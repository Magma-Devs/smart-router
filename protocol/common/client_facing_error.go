package common

import "time"

// ClientFacingError carries, to the listener, what the caller should read when a relay ends in a
// protocol error (MAG-4218, MAG-4481). The router is a proxy: when an upstream answered, its status
// and body go back as is; when none did, the router says so in one sentence. Internals
// (classification, retry, health, QoS, counters) are untouched: this is read only when the reply is
// built.
type ClientFacingError struct {
	UpstreamStatus      int    // 0 when the upstream never answered
	UpstreamStatusText  string // the status line, e.g. "503 Service Unavailable"
	UpstreamBody        []byte // the upstream's body, with its secrets withheld (utils.RedactSecrets)
	UpstreamContentType string // the upstream's Content-Type, empty when it sent none
	// TimedOut marks a no-answer that is a timeout: the reply is 504 and names Timeout.
	TimedOut bool
	// Timeout is the request's processing timeout, filled by the router once the relay has ended.
	// It is the budget the request had, not how long the failed attempt took.
	Timeout         time.Duration
	RouterErrorCode uint32 // the registry classification, as metadata
	RouterErrorName string
}

// NoAnswerMessage is the router's one sentence when no upstream answered. It names the kind of
// failure and nothing from the transport error itself: that text carries the node's url and
// address and the router's own, and none of them belong in the reply (MAG-5200). Which providers
// were tried is in Router-Provider-Address, and the full error is in the router's log under
// Router-Guid.
func (cf *ClientFacingError) NoAnswerMessage() string {
	if cf.TimedOut {
		if cf.Timeout > 0 {
			return "no answer from upstream within " + cf.Timeout.String()
		}
		return "no answer from upstream within the request's timeout"
	}
	if failure := noAnswerFailures[cf.RouterErrorCode]; failure.kind != "" {
		return "no answer from upstream: " + failure.kind
	}
	return "no answer from upstream"
}

// noAnswerFailure is what one registry code that means no upstream answered says in the reply: a
// timeout, which is a 504 and names the request's timeout, or the kind of failure, which is a 502.
type noAnswerFailure struct {
	timedOut bool
	kind     string
}

// noAnswerFailures are the registry codes that mean "no answer from the upstream": the router speaks
// for itself there (MAG-4218, MAG-4481), and names the kind of failure and no address (MAG-5200).
// This is the one list: the relay reads it to decide that no upstream answered (NoAnswerFailure),
// and NoAnswerMessage reads it for the sentence, so a code added here gets both.
var noAnswerFailures = map[uint32]noAnswerFailure{
	RouterErrorConnectionTimeout.Code:  {timedOut: true},
	RouterErrorContextDeadline.Code:    {timedOut: true},
	RouterErrorConnectionRefused.Code:  {kind: "connection refused"},
	RouterErrorDNSFailure.Code:         {kind: "DNS lookup failed"},
	RouterErrorTLSMismatch.Code:        {kind: "HTTP/HTTPS protocol mismatch"},
	RouterErrorConnectionReset.Code:    {kind: "connection reset"},
	RouterErrorConnectionClosed.Code:   {kind: "connection closed"},
	RouterErrorNetworkUnreachable.Code: {kind: "network unreachable"},
	// A gRPC call the router's own client could not deliver (MAG-4355).
	RouterErrorProviderUnavailable.Code: {kind: "provider unavailable"},
	// A REST redirect the router does not follow (MAG-5254, routersession.ErrRedirectNotFollowed): a
	// read's off the configured url's own site, a write's other than its own site's 307 or 308. The url
	// answered, with nothing the client may have: the sentence names no place the redirect pointed to.
	// A write whose copy may have run gets the unclear-write reply instead (MAG-6236).
	RouterErrorNodeURLRefused.Code: {kind: "the url answered with a redirect, which the router does not follow"},
}

// NoAnswerFailure reports whether the registry code means that no upstream answered, and whether
// that failure is a timeout.
func NoAnswerFailure(code uint32) (timedOut, noAnswer bool) {
	failure, noAnswer := noAnswerFailures[code]
	return failure.timedOut, noAnswer
}

// GetClientFacing is nil-safe, like the other RelayResult getters.
func (rr *RelayResult) GetClientFacing() *ClientFacingError {
	if rr == nil {
		return nil
	}
	return rr.ClientFacing
}
