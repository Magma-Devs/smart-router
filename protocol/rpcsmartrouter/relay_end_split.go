package rpcsmartrouter

import (
	"bytes"
	"context"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// A batch that holds a write and a read is split, and each part is relayed as a request of its own
// (sendWriteBatchSplit). The parts are relays, not client requests (Part I R-O: "The request is one
// request: one relay_end, one increment of the per-request counter"). Each part's relay_end is held
// (relayEndHold), and the request writes one event built from both (splitRelayEnd).

// relayEndHold keeps a part's relay_end instead of writing it. The part's goroutine sets end before it
// returns, and the request reads it after waiting for both parts.
//
// It also keeps how each of the part's replies paired with the part's requests on the router's own
// ids (notePairing), which the request reads to put its reply back together (partReplyObjects), and
// the part's relay processor, whose copies a write the reply holds no element for is read across
// (writePartCopies).
type relayEndHold struct {
	end       *relayEnd
	processor *relaycore.RelayProcessor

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

// splitCustomerOutcome is how a split batch is counted on smartrouter_requests_outcome_total, read
// from the request's one event, end. An event that ends ok or node_error is the worse part's ending
// (worseRelayEnd), so the request is counted as that part's own event counts it: read with the
// attempt whose reply the client got, which the request's event, of two parts, does not name. Read
// with none, a node error has no verdict and would count unknown. Any other ending is read from the
// request's event alone.
func splitCustomerOutcome(in relayEndInput, end, writes, reads *relayEnd) customerOutcome {
	decisive := worseRelayEnd(writes, reads)
	if decisive != nil && decisive.outcome == end.outcome && decisive.clientOutcome.outcome != "" &&
		(end.outcome == relayOutcomeOK || end.outcome == relayOutcomeNodeError) {
		return decisive.clientOutcome
	}
	return customerOutcomeOf(in, end, nil)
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
// no element for a write ends ok or node_error, and the client is told the write may have run. The
// event then reads as a write_unknown does: error "transaction status unclear: …"
// (errUnclearWriteNoElement), error_code by the write_unknown rules (splitWriteUnknownCode) and the
// write part's stop_reason, never the read part's beside a write's code.
//
// An event that ends other than ok or node_error (write_unknown, no_answer: a read no provider
// answered beside a write's hash) has has_reply false, no reply_bytes and an empty served_by, as a lone
// relay that ends so, whatever the other part's reply.
//
// A write whose object is the router's rejected element (NODE_REPLY_UNFRAMED), told so from one object
// the write part's node answered (not an array), reads as a lone write a node refused with that object
// does: its write part ends node_error (the node's one object is not the batch's array), and the
// event carries the object's registry verdict as error_code and the node's message, masked, as error
// (splitRejectedWriteError), not the write part's own "malformed JSON-RPC batch response". A write
// that takes a node's array element rejecting it (a 401, 402 or 403 copy's element under the write's
// id, split.rejectingElements) reads the same way from that element: the first such write in the
// batch's order names the event's error_code and error, under its own copy's status, whichever copy's
// reply the write part forwarded (a bare 403 has no verdict to name, and an array answering one write
// sent alone reads none).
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
	switch {
	case split == nil || w == nil:
	case split.unknownWrite && end.outcome != relayOutcomeWriteUnknown:
		end.outcome, end.stopReason = relayOutcomeWriteUnknown, w.stopReason
		end.errorCode = splitWriteUnknownCode(w, writes.err, split.heldBackWriteError)
		end.errorText = relayEndText(errUnclearWriteNoElement.Error())
	case len(split.rejectingElements) > 0 && !split.unknownWrite && decisive == w && end.outcome == relayOutcomeNodeError:
		first := split.rejectingElements[0]
		end.errorCode, end.errorText = rpcss.rejectedObjectError(first.status, first.element, chainlib.SignedBytesRedactor(protocolMessage))
	case split.rejectedWrite && !split.unknownWrite && decisive == w && end.outcome == relayOutcomeNodeError:
		if code, text, ok := rpcss.splitRejectedWriteError(writes, chainlib.SignedBytesRedactor(protocolMessage)); ok {
			end.errorCode, end.errorText = code, text
		}
	}
	// The write part's own write_unknown can name no code (a copy whose reply did not pair, C5); the
	// request's names one by the same rules.
	if w != nil && end.outcome == relayOutcomeWriteUnknown && end.errorCode == "" {
		end.errorCode = splitWriteUnknownCode(w, writes.err, split.heldBackWriteError)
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
	// The cache keeps no write, and the write part's own cache object says only that: these are the
	// read part's.
	if r != nil {
		end.cache, end.merge = r.cache, r.merge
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
			end.servedBy, end.mergeServed = part.end.servedBy, part.end.mergeServed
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
	// An event that ends other than ok or node_error is an error the client got, whatever the reply's
	// other objects (a write's hash beside a read no provider answered): has_reply is true exactly on
	// ok and node_error, reply_bytes is absent when the client got an error, write_unknown included,
	// and served_by is "" when the client got an error (RELAY-END-EVENT.md's has_reply, reply_bytes and
	// served_by rows), as on a lone no_answer or write_unknown.
	switch end.outcome {
	case relayOutcomeOK, relayOutcomeNodeError:
	default:
		end.hasReply, end.replyBytes, end.servedBy = false, -1, ""
	}
	if w != nil {
		end.selection = w.selection
		end.txHash, end.txStatus, end.txError = w.txHash, w.txStatus, w.txError
		end.txCode, end.txCodespace, end.txLog = w.txCode, w.txCodespace, w.txLog
	}
	return end
}

// splitWriteUnknownCode is the error_code of a split batch that ends write_unknown, w its write part's
// relay_end and cause that part's error: the write_unknown rules on the write part
// (relayEndWriteUnknownCode: the budget, a transport error that may have reached the node, an attempt
// that may have run, the connection-level code of its error); else the write part's own error_code
// when it names a verdict, the node's error that names no write; else the code of the write part's
// first attempt that names one, a node error or an upstream's error status with a body, an attempt
// whose copy may have run ahead of one that refused the write (a 401, 402 or 403) or was never sent;
// else NODE_MALFORMED_REPLY: the node answered and its reply holds no element for the write, the
// batch-shape row of Part I §1 (C5), under the code the router files every reply not of the batch's
// shape (MAG-5248). UNKNOWN_ERROR names no verdict (the registry read none, as for a result under
// null): the node's reply to the batch is the wrong shape, which C5 names.
//
// A copy that refused the write is not why its outcome is unknown, so a 403 beside a 503 names the
// 503's code, whichever was dispatched first (attempts are in dispatch order, which is the order the
// providers were picked in). Nor is a node's error under a 2xx that a write held back because another
// copy took it or may have run (heldBackWriteError, forwardableWriteError): the write's own error
// element ("insufficient funds" under its id), or, in a part of one write, Part I §1's null-id -32600 /
// -32700 or one error object under null. That copy came
// back without a result element and did not run by R-L's day-one evidence, so neither the part's own
// code, which is that error's, nor an attempt a node answered with an error under a 2xx names why the
// write may have run, but for one that says the node already holds the transaction
// (CHAIN_TX_ALREADY_KNOWN): that copy took the write, which is why the error was held back.
func splitWriteUnknownCode(w *relayEnd, cause error, heldBackWriteError bool) string {
	if code := relayEndWriteUnknownCode(cause, w.attempts, requestRanOutOfRoad(w.stopReason)); code != "" {
		return code
	}
	namesAVerdict := func(code string) bool { return code != "" && code != common.RouterErrorUnknown.Name }
	if namesAVerdict(w.errorCode) && !heldBackWriteError {
		return w.errorCode
	}
	settled := func(attempt relayEndAttempt) bool {
		if heldBackWriteError && attempt.outcome == attemptOutcomeNodeError && attempt.statusCode >= http.StatusOK && attempt.statusCode < http.StatusMultipleChoices &&
			attempt.errorCode != common.RouterErrorChainTxAlreadyKnown.Name {
			return true
		}
		return statusEvidence(attempt.statusCode) == copyRefused || attempt.outcome == attemptOutcomeNotSent
	}
	for _, mayHaveRunOnly := range []bool{true, false} {
		for i := range w.attempts {
			if mayHaveRunOnly && settled(w.attempts[i]) {
				continue
			}
			if namesAVerdict(w.attempts[i].errorCode) {
				return w.attempts[i].errorCode
			}
		}
	}
	return common.RouterErrorNodeMalformedReply.Name
}

// splitRejectedWriteError is the error_code and error of a split batch whose writes the router told
// rejected from one JSON-RPC error object the write part's node answered (not an array): those a lone
// write the node refused with that object gets, the object's verdict by the registry under the reply's
// status, and the node's message, masked as every message the event writes is (logged: a write's
// signed bytes never reach the line). ok is false when the part's reply is not one such object (an
// array, or no JSON-RPC error): the write part's own error stands.
func (rpcss *RPCSmartRouterServer) splitRejectedWriteError(writes partOutcome, logged func(string) string) (code, text string, ok bool) {
	status := partReplyStatus(writes)
	object, _ := trimmedJSON(partReplyBody(writes))
	if len(object) == 0 || object[0] != '{' || !gjson.GetBytes(object, "error").IsObject() || !rpcInterfaceMessages.IsJsonrpcReply(object) {
		return "", "", false
	}
	code, text = rpcss.rejectedObjectError(status, object, logged)
	return code, text, true
}

// rejectedObjectError is the error_code and error of a node's JSON-RPC error object that rejected a
// write under status: the object's verdict by the registry under that status, and the node's message,
// masked as every message the event writes is (logged).
func (rpcss *RPCSmartRouterServer) rejectedObjectError(status int, object []byte, logged func(string) string) (code, text string) {
	text = gjson.GetBytes(object, "error.message").String()
	if text == "" {
		text = nodeReplyUnframedMessage
	}
	verdict, _ := classifyDirectRPCErrorIn(&routersession.HTTPStatusError{StatusCode: status, Body: object}, rpcss.directRelayChainScope(), common.TransportJsonRPC)
	return relayEndCode(verdict), relayEndTextOf(text, logged)
}
