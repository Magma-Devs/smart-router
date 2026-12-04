package relaycore

import (
	"errors"
	"net/http"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
)

// transportFailureCodes are the registry codes that mean "no answer from the upstream": the
// router may speak for itself there. The value says whether the failure is a timeout, which is a
// 504; every other one is a 502 (MAG-4218, MAG-4481).
var transportFailureCodes = map[uint32]bool{
	1001: true,  // connection timeout
	1002: false, // connection refused
	1003: false, // dns failure
	1004: false, // tls mismatch
	1005: false, // connection reset
	1006: false, // connection closed
	1007: true,  // context deadline
	1009: false, // network or host unreachable
	1012: false, // gRPC call the router's own client could not deliver (MAG-4355)
}

// clientFacingFromProtocolError decides what the caller should read for a failed relay. Two
// shapes qualify: the upstream answered with an error status (forward status and body as is), or
// the transport failed before any answer (502, or 504 for a timeout, and the leaf cause). Any other
// protocol error keeps today's reply. The classification travels as metadata only.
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
		cf.UpstreamStatus = httpErr.StatusCode
		cf.UpstreamStatusText = httpErr.Status
		// Redacted here, once: the reply forwards this body as is (MAG-4481), so the secrets
		// are withheld before it is kept (MAG-4863).
		cf.UpstreamBody = utils.RedactSecretsBytes(httpErr.Body)
		cf.UpstreamContentType = httpErr.ContentType
		return cf
	}
	if routerErr != nil {
		if timedOut, isTransport := transportFailureCodes[routerErr.Code]; isTransport {
			// The leaf names the node as the error the sender returned does (common.WithNodeAddressAs).
			cf.Cause = common.NodeAddressAsIn(err, leafCause(err))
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

// leafCause returns the innermost error's text, skipping the registry wrapper's own description.
func leafCause(err error) string {
	var wrapped *common.RouterWrappedError
	if errors.As(err, &wrapped) {
		if cause := wrapped.Unwrap(); cause != nil {
			if _, isRegistry := cause.(*common.RouterError); !isRegistry {
				return cause.Error()
			}
		}
	}
	for {
		next := errors.Unwrap(err)
		if next == nil {
			return err.Error()
		}
		err = next
	}
}
