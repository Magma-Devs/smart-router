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
	if kind, ok := noAnswerKinds[cf.RouterErrorCode]; ok {
		return "no answer from upstream: " + kind
	}
	return "no answer from upstream"
}

// noAnswerKinds names, for each registry code that means no upstream answered, the kind of failure
// the reply states. The timeouts (1001, 1007) have their own sentence.
var noAnswerKinds = map[uint32]string{
	1002: "connection refused",
	1003: "DNS lookup failed",
	1004: "HTTP/HTTPS protocol mismatch",
	1005: "connection reset",
	1006: "connection closed",
	1009: "network unreachable",
	1012: "provider unavailable",
}

// GetClientFacing is nil-safe, like the other RelayResult getters.
func (rr *RelayResult) GetClientFacing() *ClientFacingError {
	if rr == nil {
		return nil
	}
	return rr.ClientFacing
}
