package relaycore

import (
	"errors"
	"net/http"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
)

// clientFacingFromProtocolError decides what the caller should read for a failed relay. Two
// shapes qualify: the upstream answered with an error status (forward status and body as is, with
// its Retry-After), or the transport failed before any answer (502, or 504 for a timeout; the codes
// are common.NoAnswerFailure's). Any other
// protocol error keeps today's reply. The classification travels as metadata only.
//
// An upstream's body in a content coding the router cannot decode cannot be masked, so it is
// never forwarded (rulebook Part I R-A; MAG-6466). An answer other than a 429 is then no answer the
// router can forward, and the router answers for itself, as when none answered (502). A 429 goes
// back as the node's 429 with its Retry-After and no body (routersession.HTTPStatusError.Forwardable).
func clientFacingFromProtocolError(err error, routerErr *common.RouterError) *common.ClientFacingError {
	if err == nil {
		return nil
	}
	cf := &common.ClientFacingError{}
	if routerErr != nil {
		cf.RouterErrorCode = routerErr.Code
		cf.RouterErrorName = routerErr.Name
	}
	var httpErr *routersession.HTTPStatusError
	if errors.As(err, &httpErr) && httpErr.StatusCode >= 400 {
		if !httpErr.Forwardable() {
			return cf
		}
		cf.UpstreamStatus = httpErr.StatusCode
		cf.UpstreamStatusText = httpErr.Status
		cf.UpstreamRetryAfter = httpErr.RetryAfterHeader
		if httpErr.BodyUndecodable {
			return cf
		}
		// Redacted here, once, on the body decoded from its Content-Encoding: the reply forwards this
		// body as is (MAG-4481), so the secrets are withheld before it is kept (MAG-4863).
		cf.UpstreamBody = utils.RedactSecretsBytes(httpErr.Body)
		cf.UpstreamContentType = httpErr.ContentType
		// The upstream's bytes in its coding: the HTTP reply forwards them only while the body it sends
		// is still the body they decoded to. One in which a secret was masked, or that anything else
		// changed, goes out decoded, without the coding (R-A; common.UpstreamEncoding.Reply).
		cf.UpstreamEncoding = httpErr.Encoding()
		return cf
	}
	if routerErr != nil {
		if timedOut, noAnswer := common.NoAnswerFailure(routerErr.Code); noAnswer {
			cf.TimedOut = timedOut
			return cf
		}
	}
	return nil
}

// NoAnswerStatus is the status the router answers with when no upstream answered: 504 for a
// timeout, 502 otherwise.
func NoAnswerStatus(cf *common.ClientFacingError) int {
	if cf != nil && cf.TimedOut {
		return http.StatusGatewayTimeout
	}
	return http.StatusBadGateway
}

// replyProtocolError chooses the error the client's reply is built from (MAG-4218). An upstream's
// answer beats any other error, and answers rank by kind (failureKind, Part I R-K): a fault beats a
// throttle (a 503 next to two 429s is the 503), and a throttle beats a refusal (a 429 next to a 403
// is the 429). A transport failure is used only when every attempt failed in transport. Among
// transport failures a timeout wins, so a refused connection next to a timeout is always the 504,
// never a 502 on some runs: the majority pick breaks a tie at random (MAG-4481). Within a rank the
// majority pick stands; a higher rank takes the first such error.
func replyProtocolError(picked RelayError, all []RelayError) RelayError {
	best, bestRank := picked, replyRank(picked)
	for _, candidate := range all {
		if rank := replyRank(candidate); rank > bestRank {
			best, bestRank = candidate, rank
		}
	}
	return best
}

func replyRank(relayError RelayError) int {
	// An upstream's answer ranks above every other error, by its kind.
	if kind, answered := upstreamAnswerKind(relayError); answered {
		return answeredRank + int(kind)
	}
	cf := clientFacingFromProtocolError(relayError.Err, relayError.RouterError)
	switch {
	case cf == nil:
		return 2 // today's reply
	case cf.TimedOut:
		return 1 // no upstream answered in time: 504
	default:
		return 0 // no upstream answered: 502
	}
}

// answeredRank is where the upstreams' answers start in replyRank, above the errors no upstream
// answered with.
const answeredRank = 3
