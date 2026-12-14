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

// noAnswerFailure is what one registry code that means no upstream answered says: a timeout, which
// is a 504, or another failure, which is a 502.
type noAnswerFailure struct {
	timedOut bool
}

// noAnswerFailures are the registry codes that mean "no answer from the upstream": the router speaks
// for itself there (MAG-4218, MAG-4481), and names no address (MAG-5200). This is the one list: the
// relay reads it to decide that no upstream answered (NoAnswerFailure).
var noAnswerFailures = map[uint32]noAnswerFailure{
	RouterErrorConnectionTimeout.Code:  {timedOut: true},
	RouterErrorContextDeadline.Code:    {timedOut: true},
	RouterErrorConnectionRefused.Code:  {},
	RouterErrorDNSFailure.Code:         {},
	RouterErrorTLSMismatch.Code:        {},
	RouterErrorConnectionReset.Code:    {},
	RouterErrorConnectionClosed.Code:   {},
	RouterErrorNetworkUnreachable.Code: {},
	// A gRPC call the router's own client could not deliver (MAG-4355).
	RouterErrorProviderUnavailable.Code: {},
	// A REST redirect the router does not follow (MAG-5254, routersession.ErrRedirectNotFollowed): a
	// read's off the configured url's own site, a write's other than its own site's 307 or 308. The url
	// answered, with nothing the client may have. A write gets the unclear-write reply instead: its
	// copy may have run (MAG-6236).
	RouterErrorNodeURLRefused.Code: {},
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
