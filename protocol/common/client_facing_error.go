package common

import (
	"crypto/sha256"
	"time"
)

// ClientFacingError carries, to the listener, what the caller should read when a relay ends in a
// protocol error (MAG-4218, MAG-4481). The router is a proxy: when an upstream answered, its status
// and body go back as is; when none did, the router says so in one sentence. Internals
// (classification, retry, health, QoS, counters) are untouched: this is read only when the reply is
// built.
type ClientFacingError struct {
	UpstreamStatus     int    // 0 when the upstream never answered
	UpstreamStatusText string // the status line, e.g. "503 Service Unavailable"
	// UpstreamBody is the upstream's body as the router reads it: decoded from its Content-Encoding,
	// with its secrets withheld (utils.RedactSecrets). A WebSocket frame carries it as it is: a frame
	// has no header to name a coding. An HTTP reply sends it, or the upstream's own bytes in their
	// coding when it is still the body they decoded to (UpstreamEncoding). Empty for an answer whose
	// body the router could not decode, which no reply forwards: a 429's (MAG-6466).
	UpstreamBody        []byte
	UpstreamContentType string // the upstream's Content-Type, empty when it sent none
	// UpstreamEncoding is the upstream's body as it sent it, in the content coding it named, when the
	// router decoded UpstreamBody from it. The zero value for a body in no coding.
	UpstreamEncoding UpstreamEncoding
	// UpstreamRetryAfter is the upstream's Retry-After as it sent it, and a reply that forwards its
	// answer sends it as is (rulebook Part I R-A: "Retry-After is always on that list and is forwarded
	// as is"). Empty when it sent none.
	UpstreamRetryAfter string
	// TimedOut marks a no-answer that is a timeout: the reply is 504 and names Timeout.
	TimedOut bool
	// Timeout is the request's processing timeout, filled by the router once the relay has ended.
	// It is the budget the request had, not how long the failed attempt took.
	Timeout         time.Duration
	RouterErrorCode uint32 // the registry classification, as metadata
	RouterErrorName string
}

// UpstreamEncoding is an upstream's body as it sent it, in a content coding the router decoded it
// from, kept beside the decoded body for a reply that may forward it (rulebook Part I R-A, MAG-6466).
type UpstreamEncoding struct {
	// ContentEncoding is the upstream's Content-Encoding, its lines joined as one list. Empty for a
	// body the router did not decode from a coding.
	ContentEncoding string
	// Body is the upstream's bytes, in ContentEncoding.
	Body []byte
	// DecodedDigest is the SHA-256 of the body Body decoded to, taken when it was decoded.
	DecodedDigest [sha256.Size]byte
}

// Reply is what an HTTP reply sends for body, the upstream's decoded body as the reply is about to
// send it, and the Content-Encoding it goes in: the upstream's own bytes in their own coding when body
// is, byte for byte, the body they decoded to, and body in no coding otherwise. Anything that changed
// the body after it was decoded (a secret masked in it, any later edit) sends the body decoded and
// without the coding, so a reply never names a coding its bytes are not in.
func (e UpstreamEncoding) Reply(body []byte) (sent []byte, contentEncoding string) {
	if e.ContentEncoding != "" && sha256.Sum256(body) == e.DecodedDigest {
		return e.Body, e.ContentEncoding
	}
	return body, ""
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
