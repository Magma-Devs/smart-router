package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"strconv"
	"strings"

	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/rlp"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

// A write that no copy served ends with a verdict across the copies it was sent to, and on JSON-RPC
// and Tendermint RPC the client is told it (MAG-5232; Part I R-L; Part IV sections 4 and 5). Each
// copy's failure is read for what it proves about the transaction:
//
//   - refused: the copy was answered 401, 402 or 403, a refusal by status;
//   - not sent: transport proof that no byte of it left the router (a refused connection, a DNS,
//     TLS or network failure before the request was written);
//   - may have run: anything else. A timeout, a cut connection, a 429, any other status (a 5xx above
//     all, often from a gateway that had already passed the transaction to a node), or a 2xx that is
//     not JSON-RPC (an HTML page, an empty body, {}). A 429 can come from a gateway that throttled
//     after it had passed the transaction on, so it does not prove the node did not run it.
//
// One copy that may have run makes the outcome unknown, whatever the others answered, and the client
// gets the router's OUTCOME_UNKNOWN reply rather than a node's 5xx or 429, which read as "failed" and
// get a new transaction signed. A write every copy answered with 429 is unknown, and so is one with a
// 429 beside a 403. Otherwise a refusal makes it rejected and the client gets the best-ranked node
// reply (relaycore.failureKind), and with neither it was not sent.
//
// An EVM transaction send that a copy served, or answered "already known" under a 2xx, is accepted
// before any of this is read (MAG-5242, evm_write_accepted.go). Otherwise a copy that answered with
// the node's own JSON-RPC reply is out of this until the chain's write rows ship, and its reply is
// forwarded as today with no Router-Write-Outcome (readJSONRPCAnswer):
//
//   - under a 2xx ("nonce too low", "already known", "insufficient funds"): main's handling stays,
//     beside a copy that may have run too (unclearWriteOutcomeFor; MAG-5232 test 10);
//   - flagged as saying the transaction's slot is used (MAG-5593) under any other status but 401,
//     402, 403, 429 and the statuses the registry reads as may have reached the node
//     (rpcInterfaceMessages.ServerStatusMayHaveReachedNode: 502, 504, 522, 524 and every 5xx no
//     status row names): main's handling, only when no copy may have run. Under those statuses, as
//     under a 429, the copy may have run, a slot-used reply included;
//   - under any other status but those, when the registry flags its verdict as the node's answer
//     (RouterError.WriteAnswerForwarded,
//     forwardsWriteAnswer): the caller's mistake, the
//     node's word on a method (-32601, -32004), or the chain's own verdict ("insufficient funds", a
//     nonce too low, bitcoind's errors under its 500, a transaction or block the node does not
//     hold). Only when no copy may have run.
//
// A copy that may have run makes the outcome unknown first, whatever the others answered under a
// status. Anything else under such a status is not the node's answer, and that copy may have run: any
// reply under a status the registry reads as may have reached the node, whatever its body, a
// gateway's own JSON-RPC error ("Internal error", "upstream request timeout"), a throttle in the body
// (read as a 429 is), what the registry cannot read, EIP-1474's generic -32001 and -32002, CometBFT's
// "timed out waiting for tx to be included in a block", the transaction already known (the
// already-known verdicts; Solana's "already been processed" is its failed simulation, flagged and
// forwarded, until MAG-5242 gives it a verdict of its own), and any verdict the registry has not
// flagged, a verdict added later included.

// The Router-Write-Outcome values (Part I R-L point 4: accepted > unknown > rejected > not_sent).
const (
	writeOutcomeAccepted = "accepted"
	writeOutcomeUnknown  = "unknown"
	writeOutcomeRejected = "rejected"
	writeOutcomeNotSent  = "not_sent"
)

// A REST write is read the same way (MAG-5256; Part V section 5), each copy by its status, since a
// REST reply has no error object of its own (readRESTWriteCopy):
//
//   - refused: 401, 402 or 403;
//   - not sent: the transport's proof that no byte of it left the router, read from the error's type
//     (restTransportEvidence), never from its text;
//   - may have run: anything else. Every 5xx, whatever its body (a Horizon 503 included), a 429, a
//     bare 404, 405, 409 or 410, a 1xx or 3xx, any other 4xx, a 2xx that is an HTML page
//     (rpcInterfaceMessages.RestWriteReplyIsHTMLPage), and on a chain that declares plain_text a
//     2xx that is not JSON, an empty or plain-text one included, unless the list names the write
//     (RestMessage.IsNotTheNodesWriteAnswer, MAG-6260).
//
// The node's own verdict, which a chain row claimed under its status and the registry flags as the
// node's answer (Aptos's 507 mempool_is_full, common.ChainClaimsServerErrorReply), goes back as it
// came when no copy may have run. So does a bare REST caller status (restCallerStatus: 400, 406, 411,
// 412, 413, 414 to 417, 422, 428, 431), which cannot tell "insufficient funds" from "sequence already
// used", with no Router-Write-Outcome while the chain's REST write rows have not shipped
// (restWriteRows). Beside a copy that may have run, either is unknown, as a node's verdict under a
// status is on JSON-RPC. The node's own JSON under a 2xx (a Cosmos broadcast's tx_response.code,
// Tron's refusal) goes back as today, keeping main's handling beside a copy that may have run too, as
// JSON-RPC's 2xx answer does. Once the rows ship, a copy a row reads as refusing the write is
// refused, and every other copy the statuses above leave to the rows may have run. An empty or
// plain-text 2xx follows the chain's plain_text opt-in (MAG-6260; Avi, 2026-12-06): on a chain that
// declares plain_text it may have run, unless the list names the write; on any other chain it is a
// success, as it was before: it is the normal answer of some chains' writes (Ethereum Beacon,
// Algorand's async submit, Esplora, Arweave), and only the chain's list can say which.
//
// The client of an unknown or not-sent REST write gets the router's own reply in Part I's envelope
// (restWriteOutcomeReply): HTTP 500 and OUTCOME_UNKNOWN for an unknown one, with Part I's sentence.

// statesWriteOutcome reports whether protocolMessage is a write whose verdict this file states: a
// write on JSON-RPC, Tendermint RPC or REST. GraphQL states its own (MAG-5122).
func statesWriteOutcome(protocolMessage chainlib.ProtocolMessage) bool {
	if chainlib.GetStateful(protocolMessage) != common.CONSISTENCY_SELECT_ALL_PROVIDERS {
		return false
	}
	switch writeInterfaceOf(protocolMessage) {
	case spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC, spectypes.APIInterfaceRest:
		return true
	default:
		return false
	}
}

// writeInterfaceOf is the api interface of protocolMessage's collection, "" when it has none.
func writeInterfaceOf(protocolMessage chainlib.ProtocolMessage) string {
	collection := protocolMessage.GetApiCollection()
	if collection == nil {
		return ""
	}
	return collection.CollectionData.ApiInterface
}

// isRESTWrite reports whether protocolMessage is a REST write whose verdict this file states.
func isRESTWrite(protocolMessage chainlib.ProtocolMessage) bool {
	return statesWriteOutcome(protocolMessage) && writeInterfaceOf(protocolMessage) == spectypes.APIInterfaceRest
}

// writeVerdict is what a write that no copy served ends with.
type writeVerdict struct {
	outcome string // writeOutcomeUnknown, writeOutcomeRejected or writeOutcomeNotSent
	// unclear is why the outcome is unknown, for the router's log and relay_end; nil otherwise.
	unclear *unclearWriteError
}

// errUnclearWriteErrorAnswer: every copy came back, at least one with an answer that does not prove
// the node refused the transaction: a status other than 401, 402 and 403 (a 429 included), or a 2xx
// that is not JSON-RPC.
var errUnclearWriteErrorAnswer = &unclearWriteError{reason: "a node answered with an error that does not prove the transaction was refused"}

// errUnclearWriteNoElement: a split batch's write part was answered, and the node's reply holds no
// element for this write (Part I R-O: "an element missing from it, or present with an id the router
// did not send, is may have run for that copy"), or one object that does not prove it was refused.
var errUnclearWriteNoElement = &unclearWriteError{reason: "the node's reply to the batch's writes holds no element that settles this write"}

// copyEvidence is what one copy's failure proves about the write.
type copyEvidence int

const (
	copyMayHaveRun copyEvidence = iota
	copyRefused
	copyNotSent
)

// jsonRPCAnswer is what a copy's JSON-RPC reply is to the write's verdict (readJSONRPCAnswer).
type jsonRPCAnswer int

const (
	// notTheNodesAnswer: the reply is read by its status (statusEvidence) or its transport.
	notTheNodesAnswer jsonRPCAnswer = iota
	// answerUnder2xx: the node's answer under a 2xx. The write keeps main's handling, beside a copy
	// that may have run too.
	answerUnder2xx
	// slotUsedUnderStatus: the node's answer under a non-2xx status, flagged as saying the slot is
	// used. The write keeps main's handling when no copy may have run.
	slotUsedUnderStatus
	// nodesVerdictUnderStatus: the node's own answer under a non-2xx status, one the registry flags
	// (forwardsWriteAnswer). It is forwarded as it came when no copy may have run.
	nodesVerdictUnderStatus
	// restRefusalUnder2xx: a REST copy's reply the router read as the node's error under a 2xx, until
	// the chain's REST write rows ship (readRESTWriteCopy): a Cosmos broadcast's tx_response.code,
	// java-tron's servlet error. It goes back as today when no copy may have run; beside a copy that
	// may have run the outcome is unknown (Avi, 2026-12-08), as a bare caller status is
	// (nodesVerdictUnderStatus). An already-known answer under a 2xx is answerUnder2xx instead.
	restRefusalUnder2xx
)

// writeVerdictFor is the verdict of a JSON-RPC, Tendermint RPC or REST write that no copy served.
// ok is false when there is none to state: not such a write, a copy served it, or a copy answered
// with the node's own JSON-RPC reply and the outcome is not unknown (that reply is forwarded as
// today). A REST write's copies are read by readRESTWriteCopy. scope is the chain's, as the JSON-RPC sender reads its
// replies (common.ChainScopeOf), and chainID names the chain whose REST write rows may act.
func writeVerdictFor(protocolMessage chainlib.ProtocolMessage, relayProcessor *relaycore.RelayProcessor, scope common.ChainScope, chainID string) (verdict writeVerdict, ok bool) {
	if !statesWriteOutcome(protocolMessage) || relayProcessor == nil {
		return writeVerdict{}, false
	}
	successes, nodeErrors, protocolErrors := relayProcessor.GetResultsDetail()
	if len(successes) > 0 {
		return writeVerdict{}, false
	}

	// A copy that never came back was dispatched and is silent: it may hold the transaction.
	mayHaveRun := len(nodeErrors)+len(protocolErrors) < relayProcessor.GetUsedProviders().SessionsDispatched()
	under2xx, restRefusal2xx, slotUsed, nodesVerdict, refused := false, false, false, false, false
	note := func(answer jsonRPCAnswer, evidence copyEvidence) {
		switch answer {
		case answerUnder2xx:
			under2xx = true
			return
		case restRefusalUnder2xx:
			restRefusal2xx = true
			return
		case slotUsedUnderStatus:
			slotUsed = true
			return
		case nodesVerdictUnderStatus:
			nodesVerdict = true
			return
		}
		switch evidence {
		case copyMayHaveRun:
			mayHaveRun = true
		case copyRefused:
			refused = true
		}
	}
	if isRESTWrite(protocolMessage) {
		rows := restWriteRowsOf(protocolMessage, chainID, scope)
		for _, nodeError := range nodeErrors {
			if nodeError.Response == nil {
				note(notTheNodesAnswer, copyMayHaveRun)
				continue
			}
			result := nodeError.Response.RelayResult
			reading := restWriteReply{
				status:          result.StatusCode,
				body:            result.Reply.GetData(),
				slotAlreadyUsed: result.IsSlotAlreadyUsed,
				// A chain row claimed the reply under its 5xx (common.ChainClaimsServerErrorReply,
				// Aptos's 507 mempool_is_full) and the registry flags its verdict as the node's answer,
				// unless it holds that row from a write's answer under a status (restHeldUnderAStatus).
				nodesVerdict: result.IsChainClaimedServerError && forwardsWriteAnswer(nodeError.RouterError) &&
					!restHeldUnderAStatus(protocolMessage, nodeError.RouterError, result.StatusCode, result.Reply.GetData()),
				alreadyKnown: alreadyKnownVerdict(nodeError.RouterError),
			}
			note(readRESTWriteCopy(reading, rows))
		}
		for _, protocolError := range protocolErrors {
			// A 5xx or a 429 the sender failed the attempt on, read by its status; any other failure
			// by the transport's proof (restTransportEvidence).
			var httpErr *routersession.HTTPStatusError
			if errors.As(protocolError.Err, &httpErr) && httpErr != nil {
				slotAlreadyUsed := protocolError.Response != nil && protocolError.Response.RelayResult.IsSlotAlreadyUsed
				note(readRESTWriteCopy(restWriteReply{status: httpErr.StatusCode, body: httpErr.Body, slotAlreadyUsed: slotAlreadyUsed}, rows))
				continue
			}
			note(notTheNodesAnswer, restTransportEvidence(protocolError))
		}
	} else {
		for _, nodeError := range nodeErrors {
			note(nodeErrorAnswer(nodeError, scope), nodeErrorEvidence(nodeError))
		}
		for _, protocolError := range protocolErrors {
			note(protocolErrorAnswer(protocolError, scope), protocolErrorEvidence(protocolError))
		}
	}

	switch {
	case under2xx:
		// Main's handling, beside a copy that may have run too: the ticket leaves a node's 2xx reply as
		// it is (MAG-5232 test 10, MAG-5256 Expected 3). On REST only an already-known answer gets here:
		// the transaction is in a mempool, so the client is not told to sign again.
		return mainsHandling(protocolMessage, relayProcessor)
	case mayHaveRun:
		// A REST refusal under a 2xx beside a copy that may have run is unknown too (Avi, 2026-12-08):
		// Cosmos answers "account sequence mismatch" (code 32) under a 200, and beside a sibling's 503
		// that is most likely the sibling holding the transaction.
		unclear := unclearWriteOutcomeFor(protocolMessage, relayProcessor)
		if unclear == nil {
			unclear = errUnclearWriteErrorAnswer
		}
		return writeVerdict{outcome: writeOutcomeUnknown, unclear: unclear}, true
	case restRefusal2xx:
		// No copy may have run: the node's refusal under its 2xx goes back as today (Expected 3).
		return mainsHandling(protocolMessage, relayProcessor)
	case slotUsed:
		// No copy may have run: main's handling of the slot-already-used reply (MAG-5593).
		return mainsHandling(protocolMessage, relayProcessor)
	case nodesVerdict:
		// No copy may have run: the node's verdict goes back as it came.
		return writeVerdict{}, false
	case refused:
		return writeVerdict{outcome: writeOutcomeRejected}, true
	default:
		// Every copy failed before a byte left the router, or none was dispatched at all.
		return writeVerdict{outcome: writeOutcomeNotSent}, true
	}
}

// mainsHandling is main's verdict for a write a copy answered with the node's own reply: unknown when
// main's rule finds the outcome unclear (unclearWriteOutcome), else none, and that reply is
// forwarded as it came. A REST copy that met a redirect the router did not follow does not make it
// unclear by itself, as on main (MAG-6236): beside an already-known answer under a 2xx, it is read as
// a sibling's 503 is, and that answer goes back.
func mainsHandling(protocolMessage chainlib.ProtocolMessage, relayProcessor *relaycore.RelayProcessor) (writeVerdict, bool) {
	if unclear := unclearWriteOutcome(protocolMessage, relayProcessor, false); unclear != nil {
		return writeVerdict{outcome: writeOutcomeUnknown, unclear: unclear}, true
	}
	return writeVerdict{}, false
}

// nodeErrorAnswer reads a node error's reply as the node's JSON-RPC answer (readJSONRPCAnswer).
func nodeErrorAnswer(nodeError relaycore.RelayError, scope common.ChainScope) jsonRPCAnswer {
	if nodeError.Response == nil {
		return notTheNodesAnswer
	}
	result := nodeError.Response.RelayResult
	return readJSONRPCAnswer(result.StatusCode, result.Reply.GetData(), scope, result.IsSlotAlreadyUsed)
}

// protocolErrorAnswer reads the body the JSON-RPC sender kept on a copy that failed on an upstream's
// status as the node's JSON-RPC answer (readJSONRPCAnswer).
func protocolErrorAnswer(protocolError relaycore.RelayError, scope common.ChainScope) jsonRPCAnswer {
	var httpErr *routersession.HTTPStatusError
	if !errors.As(protocolError.Err, &httpErr) || httpErr == nil {
		return notTheNodesAnswer
	}
	slotAlreadyUsed := protocolError.Response != nil && protocolError.Response.RelayResult.IsSlotAlreadyUsed
	return readJSONRPCAnswer(httpErr.StatusCode, httpErr.Body, scope, slotAlreadyUsed)
}

// readJSONRPCAnswer reads a copy's reply, with HTTP status status, as the node's own JSON-RPC answer,
// or not:
//
//   - a JSON-RPC reply under a 2xx keeps main's handling (answerUnder2xx);
//   - one under any other status that a row the registry holds from a write's answer there reads
//     (heldUnderAStatus: CometBFT's decode refusal under the 500 it answers a GET with, MAG-6471) is
//     not the node's answer, and that copy may have run, as before the row read it;
//   - one the results manager flagged as saying the transaction's slot is used (slotAlreadyUsed:
//     rippled's tefPAST_SEQ, a nonce too low), under any other status but 401, 402, 403, 429 and the
//     statuses the registry reads as may have reached the node: the node's word on this very
//     transaction (MAG-5593), which keeps main's handling when no copy may have run
//     (slotUsedUnderStatus). Under those statuses it is read by its status, as under a 429;
//   - one under any other status but those is the node's verdict when the registry flags it
//     (forwardsWriteAnswer) and a row read the error itself, not its status alone (readByARow):
//     bitcoind answers every error to a legacy JSON-RPC request under HTTP 500, a gateway can pass a
//     node's "insufficient funds" on under a 5xx, and a node answers a method it does not serve with
//     -32601 under a 404 or a 405;
//   - anything else is not the node's answer, and that copy may have run.
//
// A 401, 402, 403 or 429 is read by its status (statusEvidence), whatever its body says, and so is a
// status the registry reads as one that may have reached the node
// (rpcInterfaceMessages.ServerStatusMayHaveReachedNode).
func readJSONRPCAnswer(status int, body []byte, scope common.ChainScope, slotAlreadyUsed bool) jsonRPCAnswer {
	// A 1xx or a 3xx to a write copy may have run (rulebook R-A), whatever its body.
	if status == http.StatusTooManyRequests || statusEvidence(status) == copyRefused || rpcInterfaceMessages.ServerStatusMayHaveReachedNode(status) ||
		routersession.RedirectOrInformational(status) || !rpcInterfaceMessages.IsJsonrpcReply(body) {
		return notTheNodesAnswer
	}
	if status >= http.StatusOK && status < http.StatusMultipleChoices {
		return answerUnder2xx
	}
	statusError := &routersession.HTTPStatusError{StatusCode: status, Body: body}
	verdict, _ := classifyDirectRPCErrorIn(statusError, scope, common.TransportJsonRPC)
	if heldUnderAStatus(verdict, statusError) {
		return notTheNodesAnswer
	}
	if slotAlreadyUsed {
		return slotUsedUnderStatus
	}
	if forwardsWriteAnswer(verdict) && readByARow(body, scope) {
		return nodesVerdictUnderStatus
	}
	return notTheNodesAnswer
}

// flaggedWriteAnswer reports whether body, a write copy's JSON-RPC reply under status, is a verdict the
// registry flags as the node's own answer on the write (forwardsWriteAnswer) that a row read from the
// error itself, not from its status alone (readByARow): the caller's mistake (-32602), the node's refusal
// of the request (-32600, -32700), the node's word on a method, or the chain's own verdict (a nonce too
// low, "insufficient funds"). A gateway's internal error, a timeout, a throttle, EIP-1474's generic
// -32001 and -32002, a transaction already known and what the registry cannot read are not flagged:
// that copy may have run.
func flaggedWriteAnswer(status int, body []byte, scope common.ChainScope) bool {
	verdict, _ := classifyDirectRPCErrorIn(&routersession.HTTPStatusError{StatusCode: status, Body: body}, scope, common.TransportJsonRPC)
	return forwardsWriteAnswer(verdict) && readByARow(body, scope)
}

// slotUsedAnswer reports whether body, a write copy's reply on a chain chainID listener of apiInterface,
// says the transaction's slot is already used, read as the results manager reads a write's reply
// (common.IsSlotAlreadyUsed, which sets common.RelayResult.IsSlotAlreadyUsed): a nonce too low,
// tefPAST_SEQ, an account sequence mismatch, inputs already spent. Such an answer may be this very
// transaction landed, so it is never a refusal (MAG-5593; Part I change log, 4 Nov). write is the request
// the reply answers (relaycore.SlotWriteOf), so a blob send's "insufficient funds" reads as the results
// manager reads it (MAG-5268).
func slotUsedAnswer(chainID, apiInterface string, write common.SlotWrite, body []byte) bool {
	return common.IsSlotAlreadyUsed(common.GetChainFamilyOrDefault(chainID), apiInterface, write, common.ExtractJSONRPCErrorCode(body), string(body))
}

// readByARow reports whether a row reads a JSON-RPC reply's error itself: its code, message and data,
// as they read under a 2xx. A verdict only the status gave is not the node's answer (MAG-5248; rulebook
// R-L, "When R-L applies"): -32000 has no row, so a bare 413's NODE_REFUSED_REQUEST, or a 404's or a
// 405's status row, named the verdict of a "-32000 ..." no row reads, and the write went back rejected
// with the node's reply, where a non-2xx copy other than a 401, 402, 403 or 429 may have run.
func readByARow(body []byte, scope common.ChainScope) bool {
	verdict, _ := classifyDirectRPCErrorIn(&routersession.HTTPStatusError{StatusCode: http.StatusOK, Body: body}, scope, common.TransportJsonRPC)
	return verdict != nil && verdict != common.RouterErrorUnknown
}

// forwardsWriteAnswer reports whether verdict, the registry's reading of a write copy's JSON-RPC
// reply under a status other than a 2xx, 401, 402, 403 and 429, is the node's answer that goes back
// as it came: only a verdict the registry flags (RouterError.WriteAnswerForwarded). Every other
// verdict, or none, leaves the copy one that may have run, a verdict the registry adds later
// included until it is flagged. A row added later that names a flagged verdict is forwarded at once,
// unless the registry holds it from a write's answer under a status (heldUnderAStatus).
//
// The session's score reads the same body by its own rule (answerInsideStatusError), which takes
// more of it as the node's answer: a throttle, a verdict that may have reached the node (CometBFT's
// commit timeout), EIP-1474's generic -32001 and -32002 (geth answers a request of its own that
// timed out with -32002), the catch-all for what no row recognizes, and a transaction already known.
// A write reads each of them as a copy that may have run.
func forwardsWriteAnswer(verdict *common.RouterError) bool {
	return verdict != nil && verdict.WriteAnswerForwarded
}

// heldUnderAStatus reports whether verdict, the registry's reading of statusError, a write copy's
// JSON-RPC reply under a non-2xx status, is a row's whose verdict a write does not take as the node's
// answer under a status (common.WriteAnswerHeldUnderAStatus).
func heldUnderAStatus(verdict *common.RouterError, statusError *routersession.HTTPStatusError) bool {
	errorCode, errorMessage := chainlib.ExtractNodeErrorDetails(statusError)
	return common.WriteAnswerHeldUnderAStatus(verdict, errorCode, errorMessage)
}

// restHeldUnderAStatus reports whether verdict, the registry's reading of a REST write copy's reply
// under status, is a row's whose verdict a write does not take as the node's answer under a status
// (common.RESTWriteAnswerHeldUnderAStatus: the Cosmos gateway's 500 for bytes that do not decode as a
// transaction, MAG-6471). The reply's message is read as the REST sender read it for the verdict
// (CheckResponseError), which writes that 500 as a refusal. Such a copy is read by its status, as it
// was before the REST reader wrote it so.
func restHeldUnderAStatus(protocolMessage chainlib.ProtocolMessage, verdict *common.RouterError, status int, body []byte) bool {
	_, errorMessage := protocolMessage.CheckResponseError(body, status)
	return common.RESTWriteAnswerHeldUnderAStatus(verdict, status, errorMessage)
}

// nodeErrorEvidence reads a node error that is not the node's JSON-RPC answer (nodeErrorAnswer).
func nodeErrorEvidence(nodeError relaycore.RelayError) copyEvidence {
	if nodeError.Response == nil {
		return copyMayHaveRun
	}
	return statusEvidence(nodeError.Response.RelayResult.StatusCode)
}

// protocolErrorEvidence reads a copy that failed without a node error.
func protocolErrorEvidence(protocolError relaycore.RelayError) copyEvidence {
	var httpErr *routersession.HTTPStatusError
	if errors.As(protocolError.Err, &httpErr) {
		return statusEvidence(httpErr.StatusCode)
	}
	if errors.Is(protocolError.Err, common.StatusCodeError429) || errors.Is(protocolError.Err, routersession.ErrFailedAfterRedirect) {
		// A throttle with no status to read (a WebSocket handshake's 429, a gRPC RESOURCE_EXHAUSTED):
		// as a 429 under a status, it does not prove the node did not run the transaction. Nor does a
		// failure after a redirect, whatever it was: the server that sent the redirect had the write.
		return copyMayHaveRun
	}
	// The transport's own rate refusal on a stream the server never received: Go's "Transport
	// received GOAWAY from server" with ENHANCE_YOUR_CALM is written only for a stream above the
	// GOAWAY's last stream id, which the server did not process (MAG-5487).
	if refusal := common.DetectConnectionError(protocolError.Err); refusal.IsRateLimited() && !refusal.MayHaveReachedNode {
		return copyNotSent
	}
	switch protocolError.RouterError {
	case common.RouterErrorConnectionRefused, common.RouterErrorDNSFailure, common.RouterErrorTLSMismatch, common.RouterErrorNetworkUnreachable:
		// Connect-phase failures: the request was never written (MayHaveReachedNode is false).
		return copyNotSent
	default:
		return copyMayHaveRun
	}
}

// restTransportEvidence reads a REST write copy that failed with no reply from its upstream. It was
// not sent only on proof that the server never received it:
//
//   - the router gave up on it before sending it (requestNeverSent);
//   - its dialer failed before a connection opened (writeCopyNotSent, read from the error's type: a
//     refused connection, an unreachable network or host, a DNS failure, a proxy's dial);
//   - Go's HTTP/2 transport refused its stream as one above the last stream id of the server's GOAWAY
//     with ENHANCE_YOUR_CALM, a stream the server did not process (RFC 9113 section 6.8; MAG-5487).
//     common.DetectConnectionError reads it from the transport's own error, never from a node's
//     reply, as a rate refusal that did not reach the node, the proof protocolErrorEvidence takes.
//
// Anything else may have run: a throttle with no status to read, any failure after a redirect (the
// server that sent it had the write; routersession.ErrFailedAfterRedirect), a timeout, a cut
// connection, a stream reset or a GOAWAY that closed the connection with the stream in flight, and
// an error classified from its text alone, such as "connection refused" with no dial behind it or
// a network unreachable on a connection that was already open. A JSON-RPC write still reads its
// copies by protocolErrorEvidence.
func restTransportEvidence(protocolError relaycore.RelayError) copyEvidence {
	err := protocolError.Err
	if errors.Is(err, common.StatusCodeError429) || errors.Is(err, routersession.ErrFailedAfterRedirect) {
		return copyMayHaveRun
	}
	if requestNeverSent(err) || writeCopyNotSent(err) {
		return copyNotSent
	}
	if refusal := common.DetectConnectionError(err); refusal.IsRateLimited() && !refusal.MayHaveReachedNode {
		return copyNotSent
	}
	return copyMayHaveRun
}

// statusEvidence reads a copy's HTTP status: 401, 402 and 403 refuse it; any other status, a 429 and a
// 2xx that is not JSON-RPC included, does not prove the node did not run it.
func statusEvidence(status int) copyEvidence {
	switch status {
	case http.StatusUnauthorized, http.StatusPaymentRequired, http.StatusForbidden:
		return copyRefused
	default:
		return copyMayHaveRun
	}
}

// restCallerStatuses are the bare REST statuses that say the caller sent something wrong (Part V
// section 5). On a write, such a status cannot tell "insufficient funds" from "sequence already used"
// (Stellar's tx_bad_seq under a 400), and a client told "rejected" after its transaction landed
// signs again. So until the chain's REST write rows ship, the node's reply goes back as it came, with
// no Router-Write-Outcome, when no copy may have run; then only a row that reads it as a refusal makes
// the copy refused. Cosmos says "sequence already used" with code 32 under a 200, never a bare 400:
// restRefusalUnder2xx reads that reply by the same rule (Avi, 2026-12-08).
var restCallerStatuses = map[int]struct{}{
	http.StatusBadRequest:                   {}, // 400
	http.StatusNotAcceptable:                {}, // 406
	http.StatusLengthRequired:               {}, // 411
	http.StatusPreconditionFailed:           {}, // 412
	http.StatusRequestEntityTooLarge:        {}, // 413
	http.StatusRequestURITooLong:            {}, // 414
	http.StatusUnsupportedMediaType:         {}, // 415
	http.StatusRequestedRangeNotSatisfiable: {}, // 416
	http.StatusExpectationFailed:            {}, // 417
	http.StatusUnprocessableEntity:          {}, // 422
	http.StatusPreconditionRequired:         {}, // 428
	http.StatusRequestHeaderFieldsTooLarge:  {}, // 431
}

// restCallerStatus reports whether status is a bare REST caller status (restCallerStatuses).
func restCallerStatus(status int) bool {
	_, ok := restCallerStatuses[status]
	return ok
}

// restWriteReply is one REST write copy's reply, as readRESTWriteCopy reads it.
type restWriteReply struct {
	status int
	body   []byte
	// slotAlreadyUsed: the results manager flagged the reply as saying the transaction's slot is used
	// (MAG-5593).
	slotAlreadyUsed bool
	// nodesVerdict: the reply is the node's own verdict, which a chain row claimed
	// (RelayResult.IsChainClaimedServerError: a JSON 500 whose verdict excuses the endpoint, or a 5xx no
	// status row names that the chain's row reads, such as Aptos's 507 mempool_is_full) and whose
	// verdict the registry flags as the node's answer (forwardsWriteAnswer), unless the registry holds
	// that verdict from a write's answer under the reply's status (restHeldUnderAStatus: the Cosmos
	// gateway's 500 for a broadcast whose bytes do not decode, MAG-6471).
	nodesVerdict bool
	// alreadyKnown: the router read the reply as saying the transaction is already in a mempool or on
	// chain (alreadyKnownVerdict), such as Cosmos's code 19 under a 200.
	alreadyKnown bool
}

// alreadyKnownVerdict reports whether verdict says the write's transaction is already in a node's
// mempool: CHAIN_TX_ALREADY_KNOWN, which a REST broadcast gets for Cosmos's code 19 ("tx already in
// mempool"). Under a 2xx such an answer keeps main's handling, as a JSON-RPC answer under a 2xx does;
// gRPC reads Cosmos's code 19 as accepted (grpcCopyOutcome). A family's own already-known verdicts
// (Starknet's duplicate, Bitcoin's already in chain) are JSON-RPC answers, which readJSONRPCAnswer
// reads, and stay their family's (TestFamilyOnlyVerdictsDeclareTheirClass).
func alreadyKnownVerdict(verdict *common.RouterError) bool {
	return verdict == common.RouterErrorChainTxAlreadyKnown
}

// readRESTWriteCopy reads one copy of a REST write that no copy served, by its reply's status and
// body (MAG-5256; Part V section 5, Part I R-L). rows is the chain's REST write rows where they act,
// nil otherwise (restWriteRowsOf). In order:
//
//   - 401, 402, 403: refused, a refusal by status, whatever the body or a row says;
//   - the node's own verdict, which a chain row claimed under its status and the registry flags
//     (reply.nodesVerdict, common.ChainClaimsServerErrorReply): forwarded as it came, with no
//     Router-Write-Outcome, when no copy may have run (nodesVerdictUnderStatus). Aptos refuses a
//     transaction its mempool will not take with 507 mempool_is_full, which means it was not
//     submitted (ticket 5490); beside a copy that may have run the outcome is unknown. A verdict the
//     registry holds from a write's answer under a status is not one (restHeldUnderAStatus): the
//     Cosmos gateway's 500 for bytes that do not decode reads on as a 500 below;
//   - a 429, and a status the registry reads as one that may have reached the node
//     (rpcInterfaceMessages.ServerStatusMayHaveReachedNode: 502, 504, 522, 524 and every 5xx no status
//     row names): may have run, whatever the body. No row overrides them;
//   - a reply the results manager flagged as saying the transaction's slot is used (slotAlreadyUsed:
//     Cosmos's "account sequence mismatch", code 32) under any other status but a 2xx: main's
//     handling when no copy may have run (MAG-5593), as on JSON-RPC (slotUsedUnderStatus). No row
//     switches it off (common/slot_already_used.go);
//   - where the chain's REST write rows act, the row that reads the copy: refused when it refuses the
//     write, may have run otherwise. A row that reads the copy as taking the write makes it may have
//     run too until the outcome forwards such a copy as accepted: unknown tells the client to look
//     the transaction up, never to sign it again. A copy no row reads may have run: with the rows on,
//     only a row makes a caller status or a 2xx answer a refusal;
//   - the node's error under a 2xx, read from its JSON (a Cosmos broadcast's tx_response.code,
//     java-tron's servlet error): the reply goes back as today when no copy may have run; beside a
//     copy that may have run the outcome is unknown (restRefusalUnder2xx; Avi, 2026-12-08). Cosmos
//     says "sequence already used" with code 32 under a 200, so beside a sibling's 503 it is most
//     likely that sibling holding the transaction. An answer that the transaction is already in a
//     mempool (reply.alreadyKnown, Cosmos's code 19) keeps main's handling beside a copy
//     that may have run too (answerUnder2xx): it does not tell the client to sign again;
//   - a bare caller status (restCallerStatuses): forwarded as the node sent it, with no
//     Router-Write-Outcome, only when no copy may have run (nodesVerdictUnderStatus); beside a copy
//     that may have run the outcome is unknown (Avi, 2026-12-06), as a node's verdict under a status
//     is on JSON-RPC. A 400 that says the sequence is used beside a sibling's 503 or 409 is the
//     sibling holding the transaction;
//   - anything else may have run: every other 5xx whatever its body, a bare 404, 405, 409, 410, a 1xx
//     or 3xx, any other 4xx, and a 2xx that is not JSON that the REST sender made a node error
//     (RestMessage.IsNotTheNodesWriteAnswer): an HTML page, and on a chain that declares plain_text an
//     empty or plain-text body the list does not name (MAG-6260). Any other empty or plain-text 2xx
//     is a success, not a copy that failed.
func readRESTWriteCopy(reply restWriteReply, rows *restWriteRows) (jsonRPCAnswer, copyEvidence) {
	status, body := reply.status, reply.body
	is2xx := status >= http.StatusOK && status < http.StatusMultipleChoices
	switch {
	case statusEvidence(status) == copyRefused:
		return notTheNodesAnswer, copyRefused
	case reply.nodesVerdict:
		return nodesVerdictUnderStatus, copyMayHaveRun
	case status == http.StatusTooManyRequests || rpcInterfaceMessages.ServerStatusMayHaveReachedNode(status):
		return notTheNodesAnswer, copyMayHaveRun
	case reply.slotAlreadyUsed && !is2xx:
		return slotUsedUnderStatus, copyMayHaveRun
	}
	if rows != nil {
		if rows.writeVerdict(status, body) == spectypes.ErrorWriteRefusedIt {
			return notTheNodesAnswer, copyRefused
		}
		return notTheNodesAnswer, copyMayHaveRun
	}
	switch {
	case is2xx && json.Valid(body) && reply.alreadyKnown:
		return answerUnder2xx, copyMayHaveRun
	case is2xx && json.Valid(body):
		return restRefusalUnder2xx, copyMayHaveRun
	case restCallerStatus(status):
		return nodesVerdictUnderStatus, copyMayHaveRun
	default:
		return notTheNodesAnswer, copyMayHaveRun
	}
}

// restWriteRows is a chain's REST write rows, for one write, where they act
// (common.ChainErrorPolicy.WriteRowsAct): at the switch's stage all, from pinned sources, on a
// chain whose write_rows names REST.
type restWriteRows struct {
	policy *common.ChainErrorPolicy
	scope  common.ChainScope
	method string // the write's api as a row's methods name it ("POST /cosmos/tx/v1beta1/txs")
}

// restWriteRowsOf is chainID's REST write rows for protocolMessage, nil when they do not act.
func restWriteRowsOf(protocolMessage chainlib.ProtocolMessage, chainID string, scope common.ChainScope) *restWriteRows {
	policy := common.ChainErrorPolicyOf(chainID)
	if !policy.WriteRowsAct(spectypes.APIInterfaceRest) {
		return nil
	}
	verb, name := "", ""
	if collection := protocolMessage.GetApiCollection(); collection != nil {
		verb = collection.CollectionData.Type
	}
	if api := protocolMessage.GetApi(); api != nil {
		name = api.Name
	}
	return &restWriteRows{policy: policy, scope: scope, method: common.ErrorRowMethod(spectypes.APIInterfaceRest, verb, name)}
}

// writeVerdict is the write verdict of the chain's row that reads a copy's reply, with status and
// body: spectypes.ErrorWriteTookIt, ErrorWriteRefusedIt or ErrorWriteMayHaveRun, or "" when no row
// reads it and the router's own rules decided.
func (rows *restWriteRows) writeVerdict(status int, body []byte) string {
	section := rows.policy.Section()
	records := chainlib.RecordsFromReply(section, spectypes.APIInterfaceRest, rows.method, status, body, "")
	if len(records) == 0 {
		return ""
	}
	verdict := common.ClassifyInOrderIn(section, rows.scope, records[0], common.ReplyContext{Method: rows.method, IsWrite: true, Body: body})
	switch {
	case verdict.TookIt:
		return spectypes.ErrorWriteTookIt
	case verdict.Row != nil:
		return verdict.Row.EffectiveWrite()
	default:
		return ""
	}
}

// unknownWriteMessage is Part I's sentence for a write whose outcome is unknown: it names the hash
// when the router computed it, and otherwise tells the client how to get it.
func unknownWriteMessage(txHash string) string {
	return chainlib.UnknownWriteMessage(txHash)
}

// notSentWriteReply is the router's code and sentence for a write that was not sent: cause is the
// error the relay ended with. One plain sentence, naming no provider and no transport. The code is
// chainlib.NotServedRouterReplyCode's, the reading the gRPC listener's own reply takes too, except
// for a router-providers-block that excludes every provider: PROVIDER_UNAVAILABLE here, NO_PROVIDERS
// on gRPC (routersession.ProvidersBlockedByCallerError).
func notSentWriteReply(cause error, dispatched int) (chainlib.RouterReplyCode, string) {
	if errors.Is(cause, routersession.ProvidersBlockedByCallerError) {
		// The request's own router-providers-block excludes every provider it could be sent to: a
		// provider that cannot be asked, not_sent (Part I R-C, R-Q). A REST write is refused before
		// this reply is made (SendParsedRelay), so this is JSON-RPC's and Tendermint RPC's (MAG-5247).
		return chainlib.RouterReplyProviderUnavailable, providersBlockedNotSentMessage
	}
	switch code := chainlib.NotServedRouterReplyCode(cause, dispatched == 0); code {
	case chainlib.RouterReplyProviderUnavailable:
		return code, providerUnavailableNotSentMessage
	case chainlib.RouterReplyNoProviders:
		return code, noProvidersNotSentMessage
	default:
		return chainlib.RouterReplyNoProviderAnswer, noProviderAnswerNotSentMessage
	}
}

// The not-sent sentences of the router's reply to a write (notSentWriteReply).
const (
	providerUnavailableNotSentMessage = "The selected provider cannot be asked - this transaction was not sent."
	providersBlockedNotSentMessage    = "No provider this request could be sent to can be asked - this transaction was not sent."
	noProvidersNotSentMessage         = "No provider can serve this request - this transaction was not sent."
	noProviderAnswerNotSentMessage    = "No provider answered - this transaction was not sent."
)

// errBatchHoldsAWriteAndAnAddOnRequest is why a batch that holds a write and takes an add-on that a
// write in it does not need is refused before anything is sent (refusesWriteBatchForAddOn).
var errBatchHoldsAWriteAndAnAddOnRequest = errors.New("a batch that holds a write and takes an add-on a write in it does not need is refused")

// refusesWriteBatchForAddOn reports whether protocolMessage is a JSON-RPC or Tendermint RPC batch that
// holds a write and takes an add-on, one a request in it needs, that a write in it does not need. A
// batch that holds a write takes an add-on only when every write in it needs that add-on; any other
// is refused before anything is sent (MAG-5953, MAG-6398), with refusedWriteBatchReply.
//
// Each request is read as the parser recorded it when it parsed the batch (BatchElements): no
// request is parsed again.
func (rpcss *RPCSmartRouterServer) refusesWriteBatchForAddOn(protocolMessage chainlib.ProtocolMessage) bool {
	if !protocolMessage.IsBatch() || !statesWriteOutcome(protocolMessage) {
		return false
	}
	addon := chainlib.GetAddon(protocolMessage)
	if addon == "" {
		return false
	}
	elements, ok := chainlib.BatchElements(protocolMessage)
	if !ok {
		return false
	}
	for _, element := range elements {
		if element.Write && element.AddOn != addon {
			return true
		}
	}
	return false
}

// refusedWriteBatchSentence is the one sentence of refusedWriteBatchReply.
const refusedWriteBatchSentence = "This batch holds a write and a request that needs an add-on, so nothing in it was sent: send the write in its own request."

// refusedWriteBatchReply is the router's refusal of a batch refusesWriteBatchForAddOn refuses, in the
// shape Part I R-C gives a refused batch (Avi's ruling of 12-09 on ticket 5953, which supersedes the
// shape of 12-01: HTTP 200, an object per request). R-C: "REQUEST_REFUSED stays 400", and "A refused
// batch gets one JSON-RPC error object (not an array), id: null, with data.write_outcome: not_sent
// when it holds a write; Lava-Write-Outcome then carries one value per element, not_sent for each write
// element". So: HTTP 400, one object under id null, REQUEST_REFUSED with write_outcome not_sent and the
// request's guid in error.data, and Router-Write-Outcome with one value per request of the batch
// (chainlib.WriteOutcomeList). The batch is read from its parse (BatchElements): no request is parsed
// again.
func refusedWriteBatchReply(ctx context.Context, protocolMessage chainlib.ProtocolMessage) *common.RelayResult {
	data := map[string]string{
		"router_error":  chainlib.RouterReplyRequestRefused.Name,
		"write_outcome": writeOutcomeNotSent,
	}
	if guid := requestGUID(ctx); guid != "" {
		data["guid"] = guid
	}
	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      nil,
		"error":   map[string]any{"code": chainlib.RouterReplyRequestRefused.Code, "message": refusedWriteBatchSentence, "data": data},
	})
	if err != nil {
		body = []byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32094,"message":"Failed to marshal error response"}}`)
	}
	elements, _ := chainlib.BatchElements(protocolMessage)
	reply := &common.RelayResult{
		StatusCode: http.StatusBadRequest,
		Finalized:  true,
		ClientFacing: &common.ClientFacingError{
			UpstreamStatus:      http.StatusBadRequest,
			UpstreamBody:        body,
			UpstreamContentType: common.JSONContentType,
		},
		Reply: &pairingtypes.RelayReply{},
	}
	ensureWriteOutcomeHeader(reply, chainlib.WriteOutcomeList(batchWrites(elements), writeOutcomeNotSent))
	reply.BatchWriteOutcome = writeOutcomeNotSent
	return reply
}

// batchWrites is which requests of a batch are writes, one entry per request in the batch's order,
// notifications included, as chainlib.WriteOutcomeList reads them.
func batchWrites(elements []chainlib.BatchElement) []bool {
	writes := make([]bool, len(elements))
	for i, element := range elements {
		writes[i] = element.Write
	}
	return writes
}

// writeOutcomeHeaderValue is Router-Write-Outcome for a write whose verdict is outcome. A batch the
// client sent carries one value per request in the batch's order, notifications included
// (chainlib.WriteOutcomeList; Part I §2, "on a batch, one value per element in the client's element
// order, - for a read element", and R-O), and a single request carries outcome alone. So does a split
// batch's write part: it states one verdict, which splitWriteOutcomeHeaders lays out over the client's
// batch.
func writeOutcomeHeaderValue(ctx context.Context, protocolMessage chainlib.ProtocolMessage, outcome string) string {
	if !protocolMessage.IsBatch() || isSplitPart(ctx) {
		return outcome
	}
	elements, recorded := chainlib.BatchElements(protocolMessage)
	if !recorded {
		return outcome
	}
	return chainlib.WriteOutcomeList(batchWrites(elements), outcome)
}

// stampVerdict puts a write's verdict on its reply: Router-Write-Outcome as writeOutcomeHeaderValue
// writes it, Router-Tx-Hash when the router computed it, and, on a batch, the one outcome the request
// is counted under (RelayResult.BatchWriteOutcome): every write of the batch has this verdict.
func stampVerdict(ctx context.Context, result *common.RelayResult, protocolMessage chainlib.ProtocolMessage, outcome, txHash string) {
	if result == nil {
		return
	}
	stampWriteOutcome(result, writeOutcomeHeaderValue(ctx, protocolMessage, outcome), txHash)
	if protocolMessage.IsBatch() && !isSplitPart(ctx) {
		result.BatchWriteOutcome = outcome
	}
}

// noAttempt is the header builder's view of a request refused before any attempt: nothing was
// selected, sent or answered.
type noAttempt struct{}

func (noAttempt) GetCrossValidationParams() *common.CrossValidationParams { return nil }
func (noAttempt) GetSelection() relaycore.Selection                       { return relaycore.Stateful }

func (noAttempt) GetResultsData() ([]common.RelayResult, []common.RelayResult, []relaycore.RelayError) {
	return nil, nil, nil
}
func (noAttempt) GetStatefulRelayTargets() []string            { return nil }
func (noAttempt) GetCrossValidationQueriedProviders() []string { return nil }
func (noAttempt) GetUsedProviders() *routersession.UsedProviders {
	return routersession.NewUsedProviders(nil)
}
func (noAttempt) NodeErrors() []common.RelayResult                        { return nil }
func (noAttempt) GetDegradedExtensions() []string                         { return nil }
func (noAttempt) CrossValidationAgrees([32]byte, common.RelayResult) bool { return false }

// readInBatchReply is the router's code and sentence for a read in a batch that holds a write, when
// no provider served the batch: the not-sent write's router error, or NO_PROVIDER_ANSWER when the
// write's outcome is unknown, with a sentence about a request, never about a transaction.
func readInBatchReply(verdict writeVerdict, cause error, dispatched int) (chainlib.RouterReplyCode, string) {
	if verdict.outcome != writeOutcomeNotSent {
		return notServedReadReply(nil, false)
	}
	return notServedReadReply(cause, dispatched == 0)
}

// notServedReadReply is the router's code and sentence for a read no provider served, read from the
// error its relay ended with, cause, and whether it was sent to none, nothingSent: the code is
// chainlib.NotServedRouterReplyCode's, the one reading a not-sent write and the gRPC listener take
// too, and the sentence is about a request, never about a transaction.
func notServedReadReply(cause error, nothingSent bool) (chainlib.RouterReplyCode, string) {
	switch code := chainlib.NotServedRouterReplyCode(cause, nothingSent); code {
	case chainlib.RouterReplyProviderUnavailable:
		if errors.Is(cause, routersession.ProvidersBlockedByCallerError) {
			return code, chainlib.ProvidersBlockedMessage
		}
		return code, "The selected provider cannot be asked."
	case chainlib.RouterReplyNoProviders:
		return code, "No provider can serve this request."
	default:
		return chainlib.RouterReplyNoProviderAnswer, "No provider answered this request."
	}
}

// writeOutcomeReply is the router's own reply to a write whose verdict is unknown or not sent (Part
// IV sections 4 and 5): HTTP 200, a JSON-RPC error object with the router's code, the caller's id,
// one sentence, and error.data with router_error, write_outcome, tx_hash and the request's guid. A
// batch holding a write gets a batch reply, one object for each request in it with an id, under that
// id: that object for each write, and for each read a compact object, its own no-answer code and
// sentence (readInBatchReply) with router_error alone in data, and the guid too on a WebSocket
// frame, which has no Router-Guid header; a batch of notifications gets no body. Which requests are
// writes, and their ids, are read from the parse of the batch (chainlib.BatchElements). It is
// carried as an upstream's answer is (ClientFacing), the one reply the listener forwards as is, so
// masked mode keeps the sentence and the fields (MAG-5061 item 5): they are the advice the client
// acts on.
//
// A REST write gets the same reply in Part I's envelope instead (restWriteOutcomeReply): the status is
// the router's own for its code, HTTP 500 for an unknown one.
//
// base is the result the reply is built on, nil for none: its reply headers are kept, except the
// node-error flag, which a router-made reply does not carry. base is not changed: it can alias a
// stored result. The caller adds Router-Write-Outcome and Router-Tx-Hash (stampWriteOutcome, with the
// txHash returned here) once the request's own headers are on: a result with no reply is how
// appendHeadersToRelayResult knows no upstream answered.
func (rpcss *RPCSmartRouterServer) writeOutcomeReply(ctx context.Context, protocolMessage chainlib.ProtocolMessage, base *common.RelayResult, verdict writeVerdict, cause error, dispatched int) (reply *common.RelayResult, txHash string) {
	guid := requestGUID(ctx)
	txHash = rpcss.writeTxHash(protocolMessage, nil) // the router's own reply names no hash
	if isRESTWrite(protocolMessage) {
		status, body := restWriteOutcomeReply(verdict, cause, dispatched, txHash, guid)
		return clientFacingWriteReply(base, status, body), txHash
	}
	code, message := chainlib.RouterReplyOutcomeUnknown, unknownWriteMessage(txHash)
	if verdict.outcome == writeOutcomeNotSent {
		code, message = notSentWriteReply(cause, dispatched)
	}
	writeFields := map[string]string{
		"write_outcome": verdict.outcome,
		"tx_hash":       txHash,
		"guid":          guid,
	}
	relayData := protocolMessage.RelayPrivateData()
	var requestBody []byte
	if relayData != nil {
		requestBody = relayData.Data
	}
	// A batch is answered from the parse of it, and its body is not read again. A batch the parser
	// recorded nothing for, which the listener never relays, gets the write's object for each request
	// with an id.
	var body []byte
	if elements, recorded := chainlib.BatchElements(protocolMessage); recorded {
		// A read's object is compact: its code, its sentence and router_error, which tells the
		// router's code from a node's that shares it. A WebSocket frame has no Router-Guid header, so
		// there each read carries the guid too.
		readCode, readMessage := readInBatchReply(verdict, cause, dispatched)
		read := chainlib.RouterReplyElement{Code: readCode, Message: readMessage}
		if _, onWebSocket := utils.GetConnectionIdentifier(ctx); onWebSocket {
			read.Fields = map[string]string{"guid": guid}
		}
		body = chainlib.ConvertToJsonRpcRouterBatchReply(elements, chainlib.RouterReplyElement{Code: code, Message: message, Fields: writeFields}, read)
	} else {
		body = chainlib.ConvertToJsonRpcRouterError(requestBody, code, message, writeFields)
	}
	return clientFacingWriteReply(base, http.StatusOK, body), txHash
}

// clientFacingWriteReply is the router's own reply to a write, status and body, built on base
// (writeOutcomeReply): carried as an upstream's answer is (ClientFacing), with base's reply headers
// but the node-error flag and the headers that describe base's body (routerReplyDropsHeader). The body
// is the router's JSON: a node's Content-Type (an HTML page's text/html) would label it as the
// node's.
func clientFacingWriteReply(base *common.RelayResult, status int, body []byte) *common.RelayResult {
	stamped := common.RelayResult{}
	if base != nil {
		stamped = *base
	}
	stamped.StatusCode = status
	stamped.IsNodeError = false
	stamped.ClientFacing = &common.ClientFacingError{
		UpstreamStatus:      status,
		UpstreamBody:        body,
		UpstreamContentType: common.JSONContentType,
	}
	stamped.Reply = nil
	if baseReply := base.GetReply(); baseReply != nil {
		stamped.Reply = &pairingtypes.RelayReply{}
		for _, md := range baseReply.GetMetadata() {
			if !routerReplyDropsHeader(md.Name) {
				stamped.Reply.Metadata = append(stamped.Reply.Metadata, md)
			}
		}
	}
	return &stamped
}

// routerReplyDropsHeader reports whether the router's own reply to a write leaves out a header of the
// result it is built on, on every interface: the node-error flag, which a router-made reply does not
// carry; the headers that describe the node's body, which the router's reply replaces; and a node's
// Retry-After, a hint to send again that contradicts the reply's own advice (look the transaction up
// before signing anything new, or it was not sent).
func routerReplyDropsHeader(name string) bool {
	for _, dropped := range []string{common.IDENTIFIED_NODE_ERROR_HEADER, "Content-Type", "Content-Length", "Content-Encoding", "Retry-After"} {
		if strings.EqualFold(name, dropped) {
			return true
		}
	}
	return false
}

// restWriteOutcomeReply is the router's reply to a REST write whose verdict is unknown or not sent
// (MAG-5256; Part V sections 4 and 5): Part I's envelope, with error.data's write_outcome, tx_hash
// (txHash, left out when "") and guid, under the status the REST listener answers that router error
// with (chainlib's REST reply table, MAG-5255). An unknown write gets HTTP 500, OUTCOME_UNKNOWN and
// Part I's sentence, naming txHash; a write not sent gets restNotSentWriteReply's.
func restWriteOutcomeReply(verdict writeVerdict, cause error, dispatched int, txHash, guid string) (status int, body []byte) {
	code, status, message := chainlib.RouterReplyOutcomeUnknown, http.StatusInternalServerError, unknownWriteMessage(txHash)
	if verdict.outcome == writeOutcomeNotSent {
		code, status, message = restNotSentWriteReply(cause, dispatched)
	}
	fields := map[string]string{"write_outcome": verdict.outcome, "tx_hash": txHash, "guid": guid}
	return status, chainlib.ConvertToRestRouterError(code, message, fields)
}

// restNotSentWriteReply is the router error, status and sentence of the reply to a REST write no copy
// of which was sent, cause the error the relay ended with and dispatched the copies it dispatched. The
// router error is the one the REST listener names a request's failure with (chainlib's
// restRouterReplyFor, MAG-5255), and the sentence says the transaction was not sent
// (notSentWriteReply):
//
//   - the pinned provider cannot be asked, or has already failed: PROVIDER_UNAVAILABLE, 500;
//   - nothing was dispatched because no provider can serve the request (none left in the pool, every
//     endpoint disabled, every one too far behind the chain tip): NO_PROVIDERS, 503;
//   - nothing was dispatched because the request's budget ran out first: NO_PROVIDER_ANSWER, 504;
//   - otherwise, every copy failed before a byte of it left the router: NO_PROVIDER_ANSWER, 502.
//
// A router-providers-block that names every provider that could serve the write is the request's own
// refusal, answered by the listener with 400 and REQUEST_REFUSED before this reply is made
// (SendParsedRelay).
func restNotSentWriteReply(cause error, dispatched int) (code chainlib.RouterReplyCode, status int, message string) {
	// The code is notSentWriteReply's, chainlib.NotServedRouterReplyCode's reading (MAG-5131): only
	// the budget that ran out before anything was dispatched is REST's own, a 504.
	code, message = notSentWriteReply(cause, dispatched)
	if code == chainlib.RouterReplyNoProviderAnswer && dispatched == 0 && errors.Is(cause, context.DeadlineExceeded) {
		return code, http.StatusGatewayTimeout, message
	}
	return code, restWriteReplyStatus(code), message
}

// restWriteReplyStatus is the status of a REST write's router reply for code: a write not sent was not
// served for the reason its code names, and is answered as a request with that router error is.
func restWriteReplyStatus(code chainlib.RouterReplyCode) int {
	switch code {
	case chainlib.RouterReplyRequestRefused:
		return http.StatusBadRequest
	case chainlib.RouterReplyNoProviders:
		return http.StatusServiceUnavailable
	case chainlib.RouterReplyNoProviderAnswer:
		return http.StatusBadGateway
	default: // OUTCOME_UNKNOWN, PROVIDER_UNAVAILABLE, ROUTER_FAULT
		return http.StatusInternalServerError
	}
}

// stampWriteOutcome adds Router-Write-Outcome and, when the router computed it, Router-Tx-Hash to
// result's reply (MAG-5232 Expected 6). Router-Guid is on every reply already.
func stampWriteOutcome(result *common.RelayResult, outcome, txHash string) {
	if result == nil {
		return
	}
	ensureWriteOutcomeHeader(result, outcome)
	if txHash == "" {
		return
	}
	for _, md := range result.Reply.Metadata {
		if md.Name == common.TX_HASH_HEADER_NAME {
			return
		}
	}
	result.Reply.Metadata = append(result.Reply.Metadata, pairingtypes.Metadata{Name: common.TX_HASH_HEADER_NAME, Value: txHash})
}

// requestGUID is the request's guid as Router-Guid carries it, "" when ctx has none.
func requestGUID(ctx context.Context) string {
	if guid, found := utils.GetUniqueIdentifier(ctx); found && guid != 0 {
		return strconv.FormatUint(guid, 10)
	}
	return ""
}

// evmRawTxMethods are the EVM submits whose first parameter is the signed transaction itself
// (common.EVMRawTxMethods), so its hash is keccak-256 of those bytes.
var evmRawTxMethods = common.EVMRawTxMethods

// writeTxHash is the transaction's hash, computed from the request with the chain's formula (Part I
// R-L, MAG-5232 Expected 7), or "" when the chain has none or the request carries no single
// transaction (a batch):
//
//   - EVM, evmRawTxMethods: keccak-256 of the raw transaction, 0x-hex, as the node reports it, and
//     none for a ZKsync EIP-712 transaction, whose hash is not that (zkSyncEIP712TxType);
//   - Solana, sendTransaction: the transaction's first signature, in base58;
//   - a REST submit: the hash reply names, when the client gets a node's reply that names one (a
//     rejected write's best-ranked reply: java-tron's txid, Horizon's hash, a Cosmos txhash), and
//     otherwise its chain's formula for the submit's path (restSubmitTxHash, MAG-5257), as relay_end
//     names it.
//
// reply is the node's reply the client gets, nil when the router makes the reply itself (an unknown
// or not-sent write). Only a REST submit reads it. Every other chain has no formula here yet, and its
// reply carries the no-hash sentence.
func (rpcss *RPCSmartRouterServer) writeTxHash(protocolMessage chainlib.ProtocolMessage, reply []byte) string {
	if protocolMessage.IsBatch() {
		return ""
	}
	api := protocolMessage.GetApi()
	if api == nil {
		return ""
	}
	if collection := protocolMessage.GetApiCollection(); collection != nil && collection.CollectionData.ApiInterface == spectypes.APIInterfaceRest {
		var chainID string
		if rpcss.listenEndpoint != nil {
			chainID = rpcss.listenEndpoint.ChainID
		}
		return restSubmitTxHash(chainID, protocolMessage, reply)
	}
	_, evmRawTx := evmRawTxMethods[api.Name]
	switch {
	case evmRawTx:
		return evmRawTxHash(protocolMessage)
	case api.Name == solanaSendMethod && rpcss.directRelayChainFamily() == common.ChainFamilySolana:
		return solanaRequestSignature(protocolMessage)
	default:
		return ""
	}
}

// zkSyncEIP712TxType is the type of a ZKsync EIP-712 transaction, on ZKsync Era and the chains built
// on its stack. Its hash is not keccak-256 of its bytes: ZKsync hashes the transaction's EIP-712
// digest followed by keccak-256 of its signature (zksync-era, core/lib/types/src/transaction_request.rs,
// get_tx_hash_with_signed_message). Such a chain's Ethereum types hash as Ethereum's do.
const zkSyncEIP712TxType = 0x71

// evmRawTxHash is the hash of the transaction an EVM raw-transaction submit sends, "" when its first
// parameter is not hex: keccak-256 of the signed transaction (evmSignedTransaction), the hash the
// nodes report and relay_end computes (evmTxHash). A ZKsync EIP-712 transaction gets "" too: keccak-256
// of its bytes names a transaction no node knows, which the client would be told to look up before
// signing anything new.
func evmRawTxHash(protocolMessage chainlib.ProtocolMessage) string {
	rawHex, ok := firstStringParam(protocolMessage)
	if !ok {
		return ""
	}
	raw, err := hexutil.Decode(rawHex)
	if err != nil || len(raw) == 0 || raw[0] == zkSyncEIP712TxType {
		return ""
	}
	return hexutil.Encode(crypto.Keccak256(evmSignedTransaction(raw)))
}

// evmSignedTransaction is the signed transaction in raw, the bytes its hash is taken of. A blob
// transaction is submitted in its network form, its type and then [transaction, blobs,
// commitments, proofs] (EIP-4844; EIP-7594 puts a wrapper version after the transaction), and its
// hash leaves that sidecar out: it is the type and the transaction alone. The transaction is the
// first item, a list where every other type has an integer, as evmTxSenderAndHash reads it. Any
// other raw transaction is hashed whole.
func evmSignedTransaction(raw []byte) []byte {
	if raw[0] > 0x7f {
		return raw // legacy: the RLP list itself
	}
	content, _, err := rlp.SplitList(raw[1:])
	if err != nil {
		return raw
	}
	kind, _, rest, err := rlp.Split(content)
	if err != nil || kind != rlp.List {
		return raw
	}
	return append([]byte{raw[0]}, content[:len(content)-len(rest)]...)
}

// solanaSignatureSize is the size of an ed25519 signature, the first of which is a Solana
// transaction's id.
const solanaSignatureSize = 64

// solanaRequestSignature is the first signature of the transaction sendTransaction sends, in base58:
// the transaction's id. The transaction is params[0], encoded as params[1].encoding says, base58 by
// default; on the wire it starts with its signature count as a compact-u16, then the signatures.
func solanaRequestSignature(protocolMessage chainlib.ProtocolMessage) string {
	encoded, ok := firstStringParam(protocolMessage)
	if !ok {
		return ""
	}
	var raw []byte
	var err error
	switch solanaTxEncoding(protocolMessage) {
	case "base64":
		raw, err = base64.StdEncoding.DecodeString(encoded)
	case "base58":
		raw, err = base58Decode(encoded)
	default:
		return ""
	}
	if err != nil {
		return ""
	}
	count, size, ok := decodeCompactU16(raw)
	if !ok || count == 0 || len(raw) < size+solanaSignatureSize {
		return ""
	}
	return base58Encode(raw[size : size+solanaSignatureSize])
}

// solanaTxEncoding is the encoding sendTransaction's config names, base58 when it names none.
func solanaTxEncoding(protocolMessage chainlib.ProtocolMessage) string {
	params, ok := protocolMessage.GetRPCMessage().GetParams().([]interface{})
	if !ok || len(params) < 2 {
		return "base58"
	}
	config, ok := params[1].(map[string]interface{})
	if !ok {
		return "base58"
	}
	encoding, ok := config["encoding"].(string)
	if !ok || encoding == "" {
		return "base58"
	}
	return encoding
}

// decodeCompactU16 reads Solana's compact-u16 at the start of data: up to three bytes, seven bits
// each, low bits first. size is how many bytes it took.
func decodeCompactU16(data []byte) (value, size int, ok bool) {
	for i := 0; i < 3 && i < len(data); i++ {
		value |= int(data[i]&0x7f) << (7 * i)
		if data[i]&0x80 == 0 {
			return value, i + 1, true
		}
	}
	return 0, 0, false
}

// base58Encode writes data in base58, Bitcoin's alphabet, which Solana writes ids in.
func base58Encode(data []byte) string {
	leadingZeros := len(data) - len(bytes.TrimLeft(data, "\x00"))
	value, radix, digit := new(big.Int).SetBytes(data), big.NewInt(58), new(big.Int)
	var out []byte
	for value.Sign() > 0 {
		value.DivMod(value, radix, digit)
		out = append(out, base58Alphabet[digit.Int64()])
	}
	for i := 0; i < leadingZeros; i++ {
		out = append(out, base58Alphabet[0])
	}
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return string(out)
}

// errNotBase58 is base58Decode's error for a character outside the alphabet.
var errNotBase58 = errors.New("not base58")

// base58MaxTextLength is the longest text base58Decode reads. Every text it is given is shorter: the
// longest is a Solana transaction in base58, at most 1683 characters (1232 bytes), and agave refuses
// a longer one (rpc/src/rpc.rs, MAX_BASE58_SIZE: base58 is deprecated and not extended to larger
// transactions).
const base58MaxTextLength = 2048

// errBase58TooLong is base58Decode's error for a text longer than base58MaxTextLength.
var errBase58TooLong = errors.New("base58 text too long")

// base58Decode reads text in base58, Bitcoin's alphabet. A text longer than base58MaxTextLength is
// refused.
func base58Decode(text string) ([]byte, error) {
	if len(text) > base58MaxTextLength {
		return nil, errBase58TooLong
	}
	leadingZeros := len(text) - len(strings.TrimLeft(text, base58Alphabet[:1]))
	value, radix, digit := new(big.Int), big.NewInt(58), new(big.Int)
	for i := 0; i < len(text); i++ {
		index := strings.IndexByte(base58Alphabet, text[i])
		if index < 0 {
			return nil, errNotBase58
		}
		value.Mul(value, radix).Add(value, digit.SetInt64(int64(index)))
	}
	return append(make([]byte, leadingZeros), value.Bytes()...), nil
}

// errWriteNotSent is a not-sent write's error when the relay ended with none of its own.
var errWriteNotSent = errors.New("no copy of the write left the router")

// writeOutcomeReplyError is the error a write whose reply the router makes returns beside it: why
// the outcome is unknown, or the relay's own error for a write that was not sent.
func writeOutcomeReplyError(verdict writeVerdict, cause error) error {
	if verdict.unclear != nil {
		return verdict.unclear
	}
	if cause != nil {
		return cause
	}
	return errWriteNotSent
}
