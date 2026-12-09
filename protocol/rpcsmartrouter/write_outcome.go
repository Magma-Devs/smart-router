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

// statesWriteOutcome reports whether protocolMessage is a write whose verdict this file states: a
// write on JSON-RPC or Tendermint RPC. GraphQL states its own (MAG-5122), and REST's replies are
// MAG-5256's.
func statesWriteOutcome(protocolMessage chainlib.ProtocolMessage) bool {
	if chainlib.GetStateful(protocolMessage) != common.CONSISTENCY_SELECT_ALL_PROVIDERS {
		return false
	}
	collection := protocolMessage.GetApiCollection()
	if collection == nil {
		return false
	}
	switch collection.CollectionData.ApiInterface {
	case spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC:
		return true
	default:
		return false
	}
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
)

// writeVerdictFor is the verdict of a JSON-RPC or Tendermint RPC write that no copy served. ok is
// false when there is none to state: not such a write, a copy served it, or a copy answered with the
// node's own JSON-RPC reply and the outcome is not unknown (that reply is forwarded as today).
// scope is the chain's, as the JSON-RPC sender reads its replies (common.ChainScopeOf).
func writeVerdictFor(protocolMessage chainlib.ProtocolMessage, relayProcessor *relaycore.RelayProcessor, scope common.ChainScope) (verdict writeVerdict, ok bool) {
	if !statesWriteOutcome(protocolMessage) || relayProcessor == nil {
		return writeVerdict{}, false
	}
	successes, nodeErrors, protocolErrors := relayProcessor.GetResultsDetail()
	if len(successes) > 0 {
		return writeVerdict{}, false
	}

	// A copy that never came back was dispatched and is silent: it may hold the transaction.
	mayHaveRun := len(nodeErrors)+len(protocolErrors) < relayProcessor.GetUsedProviders().SessionsDispatched()
	under2xx, slotUsed, nodesVerdict, refused := false, false, false, false
	note := func(answer jsonRPCAnswer, evidence copyEvidence) {
		switch answer {
		case answerUnder2xx:
			under2xx = true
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
	for _, nodeError := range nodeErrors {
		note(nodeErrorAnswer(nodeError, scope), nodeErrorEvidence(nodeError))
	}
	for _, protocolError := range protocolErrors {
		note(protocolErrorAnswer(protocolError, scope), protocolErrorEvidence(protocolError))
	}

	switch {
	case under2xx:
		// Main's handling, beside a copy that may have run too: the ticket leaves a node's 2xx reply as
		// it is (MAG-5232 test 10).
		return mainsHandling(protocolMessage, relayProcessor)
	case mayHaveRun:
		unclear := unclearWriteOutcomeFor(protocolMessage, relayProcessor)
		if unclear == nil {
			unclear = errUnclearWriteErrorAnswer
		}
		return writeVerdict{outcome: writeOutcomeUnknown, unclear: unclear}, true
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
// main's rule finds the outcome unclear (unclearWriteOutcomeFor), else none, and that reply is
// forwarded as it came.
func mainsHandling(protocolMessage chainlib.ProtocolMessage, relayProcessor *relaycore.RelayProcessor) (writeVerdict, bool) {
	if unclear := unclearWriteOutcomeFor(protocolMessage, relayProcessor); unclear != nil {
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
//   - one the results manager flagged as saying the transaction's slot is used (slotAlreadyUsed:
//     rippled's tefPAST_SEQ, a nonce too low), under any other status but 401, 402, 403, 429 and the
//     statuses the registry reads as may have reached the node: the node's word on this very
//     transaction (MAG-5593), which keeps main's handling when no copy may have run
//     (slotUsedUnderStatus). Under those statuses it is read by its status, as under a 429;
//   - one under any other status but those is the node's verdict when the registry flags it
//     (forwardsWriteAnswer): bitcoind answers every error to a legacy JSON-RPC request under
//     HTTP 500, a gateway can pass a node's "insufficient funds" on under a 5xx, and a node answers a
//     method it does not serve with -32601 under a 404 or a 405;
//   - anything else is not the node's answer, and that copy may have run.
//
// A 401, 402, 403 or 429 is read by its status (statusEvidence), whatever its body says, and so is a
// status the registry reads as one that may have reached the node
// (rpcInterfaceMessages.ServerStatusMayHaveReachedNode).
func readJSONRPCAnswer(status int, body []byte, scope common.ChainScope, slotAlreadyUsed bool) jsonRPCAnswer {
	if status == http.StatusTooManyRequests || statusEvidence(status) == copyRefused || rpcInterfaceMessages.ServerStatusMayHaveReachedNode(status) || !rpcInterfaceMessages.IsJsonrpcReply(body) {
		return notTheNodesAnswer
	}
	if status >= http.StatusOK && status < http.StatusMultipleChoices {
		return answerUnder2xx
	}
	if slotAlreadyUsed {
		return slotUsedUnderStatus
	}
	verdict, _ := classifyDirectRPCErrorIn(&routersession.HTTPStatusError{StatusCode: status, Body: body}, scope, common.TransportJsonRPC)
	if forwardsWriteAnswer(verdict) {
		return nodesVerdictUnderStatus
	}
	return notTheNodesAnswer
}

// forwardsWriteAnswer reports whether verdict, the registry's reading of a write copy's JSON-RPC
// reply under a status other than a 2xx, 401, 402, 403 and 429, is the node's answer that goes back
// as it came: only a verdict the registry flags (RouterError.WriteAnswerForwarded). Every other
// verdict, or none, leaves the copy one that may have run, a verdict the registry adds later
// included until it is flagged. A row added later that names a flagged verdict is forwarded at once.
//
// The session's score reads the same body by its own rule (answerInsideStatusError), which takes
// more of it as the node's answer: a throttle, a verdict that may have reached the node (CometBFT's
// commit timeout), EIP-1474's generic -32001 and -32002 (geth answers a request of its own that
// timed out with -32002), the catch-all for what no row recognizes, and a transaction already known.
// A write reads each of them as a copy that may have run.
func forwardsWriteAnswer(verdict *common.RouterError) bool {
	return verdict != nil && verdict.WriteAnswerForwarded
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
	if errors.Is(protocolError.Err, common.StatusCodeError429) {
		// A throttle with no status to read (a WebSocket handshake's 429, a gRPC RESOURCE_EXHAUSTED):
		// as a 429 under a status, it does not prove the node did not run the transaction.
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

// unknownWriteMessage is Part I's sentence for a write whose outcome is unknown: it names the hash
// when the router computed it, and otherwise tells the client how to get it.
func unknownWriteMessage(txHash string) string {
	return chainlib.UnknownWriteMessage(txHash)
}

// notSentWriteReply is the router's code and sentence for a write that was not sent: cause is the
// error the relay ended with. One plain sentence, naming no provider and no transport. The code is
// chainlib.NotServedRouterReplyCode's, the reading the gRPC listener's own reply takes too.
func notSentWriteReply(cause error, dispatched int) (chainlib.RouterReplyCode, string) {
	switch code := chainlib.NotServedRouterReplyCode(cause, dispatched == 0); code {
	case chainlib.RouterReplyProviderUnavailable:
		return code, "The selected provider cannot be asked - this transaction was not sent."
	case chainlib.RouterReplyNoProviders:
		return code, "No provider can serve this request - this transaction was not sent."
	default:
		return chainlib.RouterReplyNoProviderAnswer, "No provider answered - this transaction was not sent."
	}
}

// errBatchHoldsAWriteAndAnAddOnRequest is why a batch that holds a write and a request that needs an
// add-on no write in it needs is refused before anything is sent (refusesWriteBatchForAddOn).
var errBatchHoldsAWriteAndAnAddOnRequest = errors.New("a batch that holds a write and a request that needs an add-on no write in it needs is refused")

// refusesWriteBatchForAddOn reports whether protocolMessage is a JSON-RPC or Tendermint RPC batch that
// holds a write and takes an add-on, one a request in it needs, that no write in it needs. Such a
// batch is refused before anything is sent (MAG-5953), with refusedWriteBatchReply.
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
		if element.Write && element.AddOn == addon {
			return false
		}
	}
	return true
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
// (writeOutcomeList). The batch is read from its parse (BatchElements): no request is parsed again.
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
	ensureWriteOutcomeHeader(reply, writeOutcomeList(elements, writeOutcomeNotSent))
	return reply
}

// maxWriteOutcomeValues is how many values a per-request Router-Write-Outcome carries: Part I R-O,
// "Each list holds at most 100 values; a longer batch carries the first 100 and then see-log".
const maxWriteOutcomeValues = 100

// writeOutcomeList is Router-Write-Outcome for a batch, one value per request in the batch's order,
// notifications included (Part I R-O): writeOutcome for a write and "-" for a read, comma-separated.
func writeOutcomeList(elements []chainlib.BatchElement, writeOutcome string) string {
	values := make([]string, len(elements))
	for i, element := range elements {
		if element.Write {
			values[i] = writeOutcome
		} else {
			values[i] = "-"
		}
	}
	return batchHeaderList(values)
}

// batchHeaderList is a batch's per-request header, values comma-separated in the batch's order: the
// first maxWriteOutcomeValues, then "see-log" when there are more (Part I R-O).
func batchHeaderList(values []string) string {
	if len(values) > maxWriteOutcomeValues {
		values = append(append([]string(nil), values[:maxWriteOutcomeValues]...), "see-log")
	}
	return strings.Join(values, ", ")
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
func (noAttempt) NodeErrors() []common.RelayResult { return nil }
func (noAttempt) GetDegradedExtensions() []string  { return nil }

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
// base is the result the reply is built on, nil for none: its reply headers are kept, except the
// node-error flag, which a router-made reply does not carry. base is not changed: it can alias a
// stored result. The caller adds Router-Write-Outcome and Router-Tx-Hash (stampWriteOutcome, with the
// txHash returned here) once the request's own headers are on: a result with no reply is how
// appendHeadersToRelayResult knows no upstream answered.
func (rpcss *RPCSmartRouterServer) writeOutcomeReply(ctx context.Context, protocolMessage chainlib.ProtocolMessage, base *common.RelayResult, verdict writeVerdict, cause error, dispatched int) (reply *common.RelayResult, txHash string) {
	guid := requestGUID(ctx)
	txHash = rpcss.writeTxHash(protocolMessage, nil) // the router's own reply names no hash
	code, message := chainlib.RouterReplyOutcomeUnknown, unknownWriteMessage(txHash)
	if verdict.outcome == writeOutcomeNotSent {
		code, message = notSentWriteReply(cause, dispatched)
	}
	relayData := protocolMessage.RelayPrivateData()
	var requestBody []byte
	if relayData != nil {
		requestBody = relayData.Data
	}
	writeFields := map[string]string{
		"write_outcome": verdict.outcome,
		"tx_hash":       txHash,
		"guid":          guid,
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

	stamped := common.RelayResult{}
	if base != nil {
		stamped = *base
	}
	stamped.StatusCode = http.StatusOK
	stamped.IsNodeError = false
	stamped.ClientFacing = &common.ClientFacingError{
		UpstreamStatus:      http.StatusOK,
		UpstreamBody:        body,
		UpstreamContentType: common.JSONContentType,
	}
	stamped.Reply = nil
	if baseReply := base.GetReply(); baseReply != nil {
		stamped.Reply = &pairingtypes.RelayReply{}
		for _, md := range baseReply.GetMetadata() {
			if !strings.EqualFold(md.Name, common.IDENTIFIED_NODE_ERROR_HEADER) {
				stamped.Reply.Metadata = append(stamped.Reply.Metadata, md)
			}
		}
	}
	return &stamped, txHash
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

// evmRawTxMethods are the EVM submits whose first parameter is the signed transaction itself, so its
// hash is keccak-256 of those bytes: eth_sendRawTransaction and the variants chains add beside it
// (a synchronous one, a conditional one, a private one, MegaETH's realtime one, Filecoin's EVM one).
var evmRawTxMethods = map[string]struct{}{
	rywWriteMethod:                      {},
	"eth_sendRawTransactionSync":        {},
	"eth_sendRawTransactionConditional": {},
	"eth_sendPrivateRawTransaction":     {},
	"realtime_sendRawTransaction":       {},
	"Filecoin.EthSendRawTransaction":    {},
}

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

// base58Decode reads text in base58, Bitcoin's alphabet.
func base58Decode(text string) ([]byte, error) {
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
