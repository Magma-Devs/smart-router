package common

import (
	"regexp"
	"strings"
)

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
	return cometBFTInternalErrorMatcher{re: regexp.MustCompile(cometBFTInternalErrorLead + sentence)}
}

// cometBFTInternalErrorLead is what comes before an internal error's sentence where the readers write
// it (cometBFTInternalError).
const cometBFTInternalErrorLead = `(?:^(?:HTTP \d+: )?|,-,)` + cometBFTInternalErrorWords + `(?:error on broadcastTxCommit: )?`

// cometBFTInternalErrorWords are the words every CometBFT internal error's text holds. The matchers
// look for them before they run a regular expression: a lead that opens with an alternation gives
// Go's regexp no literal prefix to look for, so it tries the pattern from every position of the text.
const cometBFTInternalErrorWords = "Internal error: "

type cometBFTInternalErrorMatcher struct {
	re *regexp.Regexp
}

func (m cometBFTInternalErrorMatcher) Matches(errorCode int, errorMessage string) bool {
	return strings.Contains(errorMessage, cometBFTInternalErrorWords) && cometBFTText(errorCode, errorMessage) && m.re.MatchString(errorMessage)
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
	return errorCode == JSONRPCInternalErrorCode && strings.Contains(errorMessage, cometBFTInternalErrorWords) && m.re.MatchString(errorMessage)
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
	return strings.Contains(errorMessage, cometBFTInternalErrorWords) && cometBFTTextUnderAStatus(errorCode, errorMessage) &&
		batchElementInternalErrorText.MatchString(errorMessage)
}

func batchElementInternalError() ErrorMatcher {
	return batchElementInternalErrorMatcher{}
}

// cometBFTRequestSentences are CometBFT's reasons for an internal error that answer the request as the
// caller sent it (rpc/core and libs/pubsub/query, the same sentences in v0.34, v0.37, v0.38 and v1.0
// unless noted). Each is wrong on every node: the caller's mistake, answered by the first node and
// blamed on none (USER_INVALID_PARAMS). The JSON-RPC table's rows for them are built from the whole list
// (cometBFTRequestRows), and the Cosmos gateway's REST rows from the sentences GetTxsEvent hands on
// (cometBFTRelayedRequestRESTRows).
//
// Some can carry the caller's text (quotesTheRequest): v1.0's order_by sentence ends with the value
// sent, a query that does not parse (v0.37) or compile quotes the query or a part of it, and evidence
// that does not validate can quote the evidence. A quote can say anything, so a reply's text that holds
// such a sentence is not read for a connection fault (cometBFTQuotesTheRequest). A sentence that quotes
// nothing, or only a number or one character, leaves the text read as before.
var cometBFTRequestSentences = []cometBFTRequestSentence{
	{pattern: `height must be greater than 0, but got -?\d+`},
	{pattern: `heights must be non-negative`},
	{pattern: `page should be within \[1, \d+\] range, given (?:0|-\d+)\b`},
	// tx_search and block_search. GetTxsEvent sends tx_search "asc", "desc" or none, so it never hands
	// on either order_by sentence.
	{pattern: "expected order_by to be either `asc` or `desc` or empty"},
	// v1.0's tx_search, which ends with the value sent.
	{pattern: "invalid order_by: expected ", quotesTheRequest: true},
	{pattern: `maximum query length exceeded`, throughGetTxsEvent: true},
	// A query that does not parse (v0.38 on): the offset, and at most one character of the query.
	{pattern: `(?:failed to parse query: )?(?:offset \d+: |invalid input (?s:.) at offset \d+)`, throughGetTxsEvent: true},
	// The same mistake as v0.37 words it: its query parser (libs/pubsub/query, a PEG parser) starts its
	// error on a line of its own, behind subscribe's "failed to parse query: ", and bare from tx_search
	// and block_search. It quotes the part of the query it could not parse.
	{pattern: `(?:failed to parse query: )?\nparse error near `, quotesTheRequest: true, throughGetTxsEvent: true},
	// A condition that does not compile (v0.38 on), behind subscribe's "failed to parse query: " as
	// well. The condition quotes its string as the caller sent it, and a string may hold any character,
	// a line break included.
	{pattern: `(?:failed to parse query: )?compile (?s:.*): (?:missing argument for|unknown argument type|invalid op/arg combination)`, quotesTheRequest: true, throughGetTxsEvent: true},
	{pattern: `no evidence was provided`},
	{pattern: `(?:evidence\.ValidateBasic failed: |failed to add evidence: Invalid evidence: )`, quotesTheRequest: true},
	// A tx_search whose tx.hash is not hex (state/txindex/kv lookForHash), which names one character of
	// it at most, and a genesis_chunked chunk past the last one: every node of the chain answers both the
	// same.
	{pattern: `error during searching for a hash in the query: encoding/hex: `, throughGetTxsEvent: true},
	{pattern: `there are \d+ chunks, -?\d+ is invalid`},
}

// cometBFTRequestSentence is one of cometBFTRequestSentences.
type cometBFTRequestSentence struct {
	// pattern is the sentence, a regular expression.
	pattern string
	// quotesTheRequest: the sentence can carry the caller's text.
	quotesTheRequest bool
	// throughGetTxsEvent: tx_search answers with the sentence, and a Cosmos SDK node hands that answer on
	// through GetTxsEvent (cometBFTRelayedSentence).
	throughGetTxsEvent bool
}

// cometBFTRequestRows are the JSON-RPC table's rows for cometBFTRequestSentences, in the list's order.
var cometBFTRequestRows = func() []errorMapping {
	rows := make([]errorMapping, 0, len(cometBFTRequestSentences))
	for _, sentence := range cometBFTRequestSentences {
		rows = append(rows, errorMapping{Matcher: cometBFTInternalError(sentence.pattern), RouterError: RouterErrorUserInvalidParams})
	}
	return rows
}()

// cometBFTRequestQuote reads a sentence of cometBFTRequestSentences that can quote the request, where
// cometBFTInternalError reads one; cometBFTRelayedRequestQuote reads one GetTxsEvent hands on, where
// cometBFTRelayedSentence reads it.
var (
	cometBFTRequestQuote = regexp.MustCompile(cometBFTInternalErrorLead + cometBFTRequestSentencesWhere(func(sentence cometBFTRequestSentence) bool {
		return sentence.quotesTheRequest
	}))
	cometBFTRelayedRequestQuote = regexp.MustCompile(cometBFTRelayedLead + cometBFTRequestSentencesWhere(func(sentence cometBFTRequestSentence) bool {
		return sentence.quotesTheRequest && sentence.throughGetTxsEvent
	}))
)

// cometBFTRequestSentencesWhere is the sentences of cometBFTRequestSentences that keep holds for, as one
// regular expression.
func cometBFTRequestSentencesWhere(keep func(cometBFTRequestSentence) bool) string {
	var alternatives []string
	for _, sentence := range cometBFTRequestSentences {
		if keep(sentence) {
			alternatives = append(alternatives, `(?:`+sentence.pattern+`)`)
		}
	}
	return `(?:` + strings.Join(alternatives, `|`) + `)`
}

// cometBFTQuotesTheRequest reports whether text holds CometBFT's answer to the request as the caller
// sent it, in a sentence that can quote the request (cometBFTRequestSentences, quotesTheRequest). Such an
// answer says nothing of the connection the router reached the node over
// (DetectConnectionErrorInReplyText). It is read where the Tendermint RPC rows read it, and where a
// Cosmos SDK node hands it on through GetTxsEvent: the REST message, the gRPC status message, and that
// message inside the router's JSON for a gRPC status, which is a gRPC reply's text to the results
// manager.
//
// As for an application's text, a batch that holds such an answer as one of its elements is not read
// for a connection fault at all: an element's text is not split from its neighbours', since a quote may
// hold a batch's separator. A subscribe's answers ("failed to parse query: ") are among them, though
// the results manager, the one caller today, never reads a subscribe's reply.
func cometBFTQuotesTheRequest(text string) bool {
	return cometBFTRequestQuote.MatchString(text) || cometBFTRelayedRequestQuote.MatchString(grpcStatusMessage(text))
}
