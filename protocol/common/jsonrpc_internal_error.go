package common

import "regexp"

// JSONRPCInternalErrorCode is JSON-RPC 2.0's "Internal error".
const JSONRPCInternalErrorCode = -32603

// JSONRPCErrorText is the text a node's JSON-RPC error object is classified by: its message, and for
// an internal error (-32603) whose data is a string, "<message>: <data>".
//
// CometBFT answers most failures as -32603 "Internal error" and puts the reason in data: a
// duplicate transaction, a full mempool, a pruned or future height, an unknown transaction
// (rpc/jsonrpc/types.RPCInternalError). Read without it, every one of them was NODE_INTERNAL_ERROR,
// retried and blamed on the endpoint (MAG-5325). The CometBFT rows of the JSON-RPC table
// (cometBFTInternalError) read the data, and run before the -32603 row.
//
// Only -32603 takes its data. Every other code's text stays the message alone: its code row decides
// it, and a data string an EVM node sends beside a revert (code 3, the revert's hex) must not reach
// the message rows. -32603's own row takes any message, so its data changes a verdict only through
// a row placed before it.
func JSONRPCErrorText(code int, message string, data any) string {
	if code != JSONRPCInternalErrorCode {
		return message
	}
	if text, ok := data.(string); ok && text != "" {
		return message + ": " + text
	}
	return message
}

// cometBFTInternalError matches CometBFT's internal error whose data is the sentence given, a regular
// expression, as JSONRPCErrorText writes it: "Internal error: <data>". broadcast_tx_commit wraps a
// mempool's refusal as "error on broadcastTxCommit: <refusal>"; broadcast_tx_sync does not.
//
// The sentence is read where the readers write it: at the start of the text, behind the direct-RPC
// sender's "HTTP <status>: " prefix, or at the start of a batch element (a batch joins its elements'
// messages with ",-,"). And only under a code such a text is classified with (cometBFTText), so a
// reply under any other code keeps the verdict its code and the rows after these give it.
// "Internal error: " and the sentences are CometBFT's own words, so the rows apply on any chain
// family: 28 of the 48 chains that serve Tendermint RPC have no Cosmos SDK family (MAG-5325).
func cometBFTInternalError(sentence string) ErrorMatcher {
	return cometBFTInternalErrorMatcher{
		re: regexp.MustCompile(`(?:^(?:HTTP \d+: )?|,-,)Internal error: (?:error on broadcastTxCommit: )?` + sentence),
	}
}

type cometBFTInternalErrorMatcher struct {
	re *regexp.Regexp
}

func (m cometBFTInternalErrorMatcher) Matches(errorCode int, errorMessage string) bool {
	return cometBFTText(errorCode, errorMessage) && m.re.MatchString(errorMessage)
}

// cometBFTSubscribeRefusal matches CometBFT's refusal of a WebSocket subscribe: an internal error
// under its own -32603 whose data is the whole sentence given, a regular expression. A subscribe is
// answered alone, never in a batch, so the text is read whole, from "Internal error: " to the
// sentence's end: a refusal of another kind whose data quotes the caller's query, which can say
// anything, a batch's separator included, does not read as one.
//
// broadcast_tx_commit subscribes to its own transaction before it hands the transaction to the
// mempool, and checks the same two limits first, in the same words (rpc/core/mempool.go in v0.34,
// v0.37, v0.38 and v1.0): refused there, the transaction was never sent. Asked as a GET URI request,
// that refusal comes under HTTP 500, which the sender's status pass writes ahead of the text, so the
// whole text may also start with "HTTP <status>: ", as cometBFTInternalError's may.
func cometBFTSubscribeRefusal(sentence string) ErrorMatcher {
	return cometBFTSubscribeRefusalMatcher{re: regexp.MustCompile(`^(?:HTTP \d+: )?Internal error: (?:` + sentence + `)$`)}
}

type cometBFTSubscribeRefusalMatcher struct {
	re *regexp.Regexp
}

func (m cometBFTSubscribeRefusalMatcher) Matches(errorCode int, errorMessage string) bool {
	return errorCode == JSONRPCInternalErrorCode && m.re.MatchString(errorMessage)
}

// cometBFTText reports whether a text under errorCode can be a CometBFT internal error's, as the
// readers write it: under -32603, its own code (a single reply, inside a 2xx or read from a 5xx's
// body by ExtractNodeErrorDetails), or under an HTTP status (cometBFTTextUnderAStatus).
func cometBFTText(errorCode int, errorMessage string) bool {
	return errorCode == JSONRPCInternalErrorCode || cometBFTTextUnderAStatus(errorCode, errorMessage)
}

// revertText is what the revert row reads a revert by.
var revertText = regexp.MustCompile(`(?i)execution reverted`)

// cometBFTTextUnderAStatus reports whether a text under errorCode, an HTTP status, can hold a
// CometBFT internal error's: a batch is classified with its status, and so is the direct-RPC
// sender's second pass over a 4xx or a 5xx.
//
// A text the revert row reads as a revert is left to it. A revert's reason is the contract's own
// text and can say anything, CometBFT's words and a batch's separator included, so these rows,
// which run before the revert row, must not read it; under its own code (3, -32000, none) a revert
// is no CometBFT text either.
func cometBFTTextUnderAStatus(errorCode int, errorMessage string) bool {
	return errorCode >= 100 && errorCode <= 599 && !revertText.MatchString(errorMessage)
}

// batchElementInternalError matches a batch element's internal error with data: "Internal error: "
// at the start of an element's text (a batch joins its elements' messages with ",-,"). An element
// may echo the caller's text, so its row's verdict blames no endpoint (UNKNOWN_ERROR).
//
// A batch is classified with its HTTP status for a code, so the -32603 code row never reaches an
// element. A single reply is classified with its own JSON-RPC code, and its code row decides it:
// only -32603 carries its data, and a message under another code (-32000, -32005) that a node
// itself starts with "Internal error: " keeps the verdict its code and words give it.
type batchElementInternalErrorMatcher struct{}

var batchElementInternalErrorText = regexp.MustCompile(`(?:^|,-,)Internal error: `)

func (batchElementInternalErrorMatcher) Matches(errorCode int, errorMessage string) bool {
	return cometBFTTextUnderAStatus(errorCode, errorMessage) && batchElementInternalErrorText.MatchString(errorMessage)
}

func batchElementInternalError() ErrorMatcher {
	return batchElementInternalErrorMatcher{}
}

// cometBFTQueryQuoteText finds CometBFT's answer to an event query it could not read, where the
// readers write an internal error's text (cometBFTInternalError): tx_search, block_search and
// subscribe quote the query, or a part of it, in the reason. From v0.38 on the reason is
// "compile <the condition>: <why>"; before, "\nparse error near <rule> (...):\n<the part, quoted>\n".
// subscribe writes "failed to parse query: " ahead of either. The results manager, the one caller
// today, never reads a subscribe's reply, so that branch counts only once a subscribe's reply is read
// there; it is kept so this reads the same texts the rows that classify them do.
var cometBFTQueryQuoteText = regexp.MustCompile(`(?:^(?:HTTP \d+: )?|,-,)Internal error: (?:failed to parse query: )?(?:compile |\nparse error near )`)

// cometBFTQuotesTheQuery reports whether text holds CometBFT's answer to a query it could not read.
// The quote is the request's own text, which can say anything, so the answer says nothing of the
// connection the router reached the node over (DetectConnectionErrorInReplyText). The rows give the
// answer USER_INVALID_PARAMS. As for an application's text, a batch that holds such an answer as one
// of its elements is not read for a connection fault at all: an element's text is not split from its
// neighbours', since the quote itself may hold a batch's separator.
func cometBFTQuotesTheQuery(text string) bool {
	return cometBFTQueryQuoteText.MatchString(text)
}
