package rpcsmartrouter

import (
	"bytes"
	"context"
	"slices"
	"sync"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
)

// A batch that holds a write and a read is split, and each part is relayed as a request of its own
// (sendWriteBatchSplit). The parts are relays, not client requests (Part I R-O: "The request is one
// request: one relay_end, one increment of the per-request counter"). Each part's relay_end is held
// (relayEndHold), and the request writes one event built from both (splitRelayEnd).

// relayEndHold keeps a part's relay_end instead of writing it. The part's goroutine sets end before it
// returns, and the request reads it after waiting for both parts.
//
// It also keeps how each of the part's replies paired with the part's requests on the router's own
// ids (notePairing), which the request reads to put its reply back together (partReplyObjects).
type relayEndHold struct {
	end *relayEnd

	mu       sync.Mutex
	pairings []replyPairing
}

// replyPairing is one reply a split part's attempt got: the body the JSON-RPC sender returned, the
// caller's ids back on it, and the request each of its objects answers (wireRequest.replyAnswers).
type replyPairing struct {
	body    []byte
	answers []int
}

// notePairing keeps, for the split part ctx belongs to, the request each object of body answers, read
// on the router's ids before the caller's went back on (wireRequest.replyAnswers). Nothing is kept
// outside a split part. Each attempt notes its own; the write part's copies run at once.
func notePairing(ctx context.Context, body []byte, answers []int) {
	hold, _ := ctx.Value(relayEndHoldKey{}).(*relayEndHold)
	if hold == nil || answers == nil {
		return
	}
	hold.mu.Lock()
	defer hold.mu.Unlock()
	hold.pairings = append(hold.pairings, replyPairing{body: body, answers: answers})
}

// answersFor is how body, the reply a part ended with, paired with the part's requests: the noted
// pairing of an attempt that returned these very bytes. nil when none did (a cached reply, a reply
// the router built or encoded again) or when two attempts returned these bytes paired differently: the
// reply is then paired by the caller's ids alone.
func (hold *relayEndHold) answersFor(body []byte) []int {
	if hold == nil {
		return nil
	}
	hold.mu.Lock()
	defer hold.mu.Unlock()
	var answers []int
	for _, pairing := range hold.pairings {
		if !bytes.Equal(pairing.body, body) {
			continue
		}
		if answers != nil && !slices.Equal(answers, pairing.answers) {
			return nil
		}
		answers = pairing.answers
	}
	return answers
}

type relayEndHoldKey struct{}

// withRelayEndHold is ctx with a hold for the relay_end of the relay sent under it.
func withRelayEndHold(ctx context.Context) (context.Context, *relayEndHold) {
	hold := &relayEndHold{}
	return context.WithValue(ctx, relayEndHoldKey{}, hold), hold
}

// isSplitPart reports whether ctx is a split batch's part (withRelayEndHold): a relay, not a client
// request, which the request counts once for both parts (open relays, end-to-end latency).
func isSplitPart(ctx context.Context) bool {
	hold, _ := ctx.Value(relayEndHoldKey{}).(*relayEndHold)
	return hold != nil
}

// splitRelayOutcomeRank orders relay_end's outcomes worst first, for the one event of a split batch:
// R-O's worst element decides how a composite is counted. The router's unknown write element ranks
// worst (R-D: it "makes the batch's outcome router:OUTCOME_UNKNOWN"). Then a part the router answered
// itself, with no node's reply (a router failure in R-D's list), then a node's error, then an answer.
var splitRelayOutcomeRank = map[string]int{
	relayOutcomeWriteUnknown:           0,
	relayOutcomeRouterError:            1,
	relayOutcomeNoAnswer:               2,
	relayOutcomeRejectedBeforeDispatch: 3,
	relayOutcomeNodeError:              4,
	relayOutcomeOK:                     5,
}

// worseRelayEnd is the part whose outcome decides the request's: the worse of the two, the write's
// on a tie.
func worseRelayEnd(writes, reads *relayEnd) *relayEnd {
	if writes == nil {
		return reads
	}
	if reads == nil {
		return writes
	}
	if splitRelayOutcomeRank[reads.outcome] < splitRelayOutcomeRank[writes.outcome] {
		return reads
	}
	return writes
}

// splitRelayEnd is the one relay_end of a split batch, the client's whole request: its guid, its
// whole-batch method and size, and what the client got (result, err), with both parts' attempts, each
// marked with its part. The outcome, the stop reason and the error are the worse part's
// (worseRelayEnd). The selection and the transaction's fields are the write part's. served_by names
// the write part's upstream, or the read part's when the write's got no reply.
//
// A write whose object in the client's reply is the router's OUTCOME_UNKNOWN element makes the
// request's outcome write_unknown, whatever its part's relay ended with (R-D: the router's unknown
// write element "makes the batch's outcome router:OUTCOME_UNKNOWN"): a part whose node answered with
// no element for a write ends ok or node_error, and the client is told the write may have run.
//
// The client's reply is put back together from both parts (Part I R-O), so returned_to_client is read
// per part: each part's attempt whose reply supplied the part's objects keeps it, one per part at most,
// and a part whose objects in the client's reply are all the router's own (split.readsRouterOnly,
// split.writesRouterOnly) has none.
func (rpcss *RPCSmartRouterServer) splitRelayEnd(ctx context.Context, protocolMessage chainlib.ProtocolMessage, split *writeBatchSplit, start time.Time, reads, writes partOutcome, result *common.RelayResult, err error) *relayEnd {
	end := rpcss.newRelayEnd(ctx, protocolMessage, start, err)
	end.stateful = true
	w, r := writes.relayEnd, reads.relayEnd
	decisive := worseRelayEnd(w, r)
	if decisive == nil {
		end.outcome = relayOutcomeRouterError
		return end
	}
	end.outcome, end.stopReason = decisive.outcome, decisive.stopReason
	end.errorCode, end.errorText = decisive.errorCode, decisive.errorText
	if split != nil && split.unknownWrite && end.outcome != relayOutcomeWriteUnknown {
		end.outcome = relayOutcomeWriteUnknown
		if w != nil {
			end.errorCode = w.errorCode
		}
		end.errorText = relayEndText("the node's reply to the batch's writes holds no element for a write, so its outcome is unknown")
	}
	end.status = decisive.status
	if result != nil {
		end.status = result.StatusCode
		switch {
		case result.Reply != nil && len(result.Reply.Data) > 0:
			end.replyBytes = len(result.Reply.Data)
		case result.ClientFacing != nil:
			end.replyBytes = len(result.ClientFacing.UpstreamBody)
		}
	}
	for _, part := range []struct {
		end        *relayEnd
		name       string
		routerOnly bool
	}{{w, "write", split != nil && split.writesRouterOnly}, {r, "read", split != nil && split.readsRouterOnly}} {
		if part.end == nil {
			continue
		}
		end.hasReply = end.hasReply || part.end.hasReply
		if end.servedBy == "" && part.end.hasReply {
			end.servedBy = part.end.servedBy
		}
		if end.crossValidation == nil {
			end.crossValidation = part.end.crossValidation
		}
		end.skipped = append(end.skipped, part.end.skipped...)
		for _, attempt := range part.end.attempts {
			attempt.part = part.name
			if part.routerOnly {
				attempt.returnedToClient = false
			}
			end.attempts = append(end.attempts, attempt)
		}
	}
	if w != nil {
		end.selection = w.selection
		end.txHash, end.txStatus, end.txError = w.txHash, w.txStatus, w.txError
		end.txCode, end.txCodespace, end.txLog = w.txCode, w.txCodespace, w.txLog
	}
	return end
}
