package common

import (
	"encoding/json"
	"regexp"
)

// ---------------------------------------------------------------------------
// A chain's own error under a REST 500, or a 5xx that no status row names
// ---------------------------------------------------------------------------
//
// A REST 5xx that no status row names (505-511, 528, 529, 531-599) is NODE_UNLISTED_SERVER_ERROR:
// a provider fault that may have reached the node, so the relay path takes it as a transport failure
// and never serves its body (ServerErrorIsNodeReply, MAG-5490). That is right for a proxy's page or
// an unknown body. It is wrong when the body is a chain's own structured error that the chain sends
// under such a status: the node answered, and the REST table's contract is "what the node SAID,
// then what status it used". So a chain row below that reads the body decides the reply instead:
// it is the node's answer, a node error, with that row's verdict. GraphQL's own rows already decide
// a reply under any 5xx the same way (MAG-5121).
//
// Only the rows listed here claim a reply, each one a chain's structured error identified by its own
// error code, never by free text. A body no row here reads keeps NODE_UNLISTED_SERVER_ERROR.
//
// A JSON 500 is claimed whenever its verdict excuses the endpoint (MAG-4061), by whichever row
// reads it: a REST chain row (the Cosmos gateway's pruned height, the Sidecar's unknown block hash),
// a family row (Cosmos's account sequence mismatch on a simulate) or a generic one. The node answered
// about the request, and unclaimed, the session release read the status and scored the endpoint for
// it anyway. This is the rule JSON-RPC already keeps for a 5xx with a body (answerInsideStatusError,
// MAG-5674). A 500 whose verdict blames the endpoint, NODE_INTERNAL_ERROR for an unexplained body,
// keeps that verdict and stays scored.
//
// Only a JSON body is claimed, under any status. The rows read free text, so a proxy's HTML or plain
// text page that quotes a row's words ("transaction not found" in a stack trace) would otherwise be
// served as the node's answer and excused.

// aptosErrorPrefix starts every message AptosErrorMessage writes.
const aptosErrorPrefix = "aptos error "

// AptosErrorMessage is the message an Aptos API error body under a 5xx is classified by: its
// error_code and its message (AptosError, aptos-core api/types/src/error.rs).
//
//	aptos error mempool_is_full: Mempool is full. Mempool size: 2000000, Capacity: 2000000
func AptosErrorMessage(errorCode, message string) string {
	return aptosErrorPrefix + errorCode + ": " + message
}

// aptosError matches AptosErrorMessage's message for one error_code, with or without the direct-RPC
// sender's "HTTP <status>: " prefix, under a 5xx no status row names only.
func aptosError(errorCode string) ErrorMatcher {
	return underUnlistedServerStatus{MessageRegex(`^(?:HTTP \d+: )?` + regexp.QuoteMeta(aptosErrorPrefix+errorCode+":"))}
}

// underUnlistedServerStatus matches what its matcher matches, under a REST status no status row
// names only: the statuses ChainClaimsServerErrorReply claims a reply under. A row here then decides
// only the replies it claims. Under any other status (a 503, a 4xx) the reply gets the verdict any
// chain's would, and the session release, which reads that status, agrees with it. A 500 is
// claimed by its verdict instead (ChainClaimsServerErrorReply), never by a row here.
type underUnlistedServerStatus struct{ ErrorMatcher }

func (m underUnlistedServerStatus) Matches(errorCode int, errorMessage string) bool {
	return m.ErrorMatcher.Matches(errorCode, errorMessage) && isUnlistedServerStatus(errorCode)
}

// isUnlistedServerStatus reports whether status is a REST 5xx no status row names
// (NODE_UNLISTED_SERVER_ERROR: 505-511, 528, 529, 531-599).
func isUnlistedServerStatus(status int) bool {
	return ClassifyError(nil, ChainFamilyUnknown, TransportREST, status, "") == RouterErrorNodeUnlistedServerError
}

// aptosServerErrorRows are Aptos's own errors under a 5xx. A submitted transaction the node's
// mempool does not take is answered 507 with error_code mempool_is_full, for a full mempool and for
// a sender over its per-account capacity alike (aptos-core api/src/transactions.rs; the messages
// are mempool/src/core_mempool/transaction_store.rs's). The transaction was not submitted, and the
// endpoint is not at fault.
var aptosServerErrorRows = []errorMapping{
	{aptosError("mempool_is_full"), RouterErrorChainMempoolFull},
}

// chainServerErrorReplyRows are the rows that claim a REST reply under a 5xx no status row names,
// by family. Each list also opens its family's chain rows (chainErrorMappings), so the verdict the
// claim serves the reply with is the one ClassifyError gives.
var chainServerErrorReplyRows = map[ChainFamily][]errorMapping{
	ChainFamilyAptos: aptosServerErrorRows,
}

// ChainClaimsServerErrorReply reports whether a REST reply under statusCode, with body read as message,
// is the node's own answer: body is JSON, and either statusCode is a 500 whose verdict does not put
// the endpoint at fault, or statusCode is a 5xx no status row names and a row in
// chainServerErrorReplyRows matches. The relay path then serves the reply as the node's answer rather
// than taking the status as a transport failure, and the session is scored by the verdict rather
// than by the status.
func ChainClaimsServerErrorReply(family ChainFamily, statusCode int, body []byte, message string) bool {
	if !json.Valid(body) {
		return false
	}
	if statusCode == 500 {
		verdict := ClassifyError(nil, family, TransportREST, statusCode, message)
		return verdict != nil && verdict != RouterErrorUnknown && !verdict.EndpointAtFault()
	}
	rows, found := chainServerErrorReplyRows[family]
	if !found || !isUnlistedServerStatus(statusCode) {
		return false
	}
	for _, row := range rows {
		if row.Matcher.Matches(statusCode, message) {
			return true
		}
	}
	return false
}
