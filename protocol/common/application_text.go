package common

import (
	"regexp"
	"strconv"
)

// abciQueryFailurePrefix starts every message ABCIQueryFailureMessage writes.
const abciQueryFailurePrefix = "abci query failed: code "

// ABCIQueryFailureMessage is the message a failed abci_query is classified by: the application's
// code, its codespace and its log, the result.response a Tendermint node answers it with inside an
// ordinary reply.
//
//	abci query failed: code 6, codespace sdk: unknown query: [app foo]: unknown request
//
// The log is the application's text, not the node's: an application error, or a CosmWasm
// contract's own error. ClassifyError never lets it take a verdict about the node
// (applicationText).
func ABCIQueryFailureMessage(codespace string, code int, log string) string {
	message := abciQueryFailurePrefix + strconv.Itoa(code)
	if codespace != "" {
		message += ", codespace " + codespace
	}
	return message + ": " + log
}

// contractQueryFailurePrefix starts every message ContractQueryFailureMessage writes.
const contractQueryFailurePrefix = "contract query failed: "

// ContractQueryFailureMessage is the message a failed CosmWasm smart query is classified by on gRPC
// and REST: the node's text for the failure, behind a prefix no node writes.
//
//	contract query failed: Generic error: unknown request: query wasm contract failed
//
// That text is the contract's own error, or the contract virtual machine's (CosmWasmQueryFailure),
// not the node's, as a failed abci_query's log is the application's: ClassifyError never lets it
// take a verdict about the node (applicationText). The gRPC and REST readers write it, each on
// wasmd's smart query alone.
func ContractQueryFailureMessage(nodeText string) string {
	return contractQueryFailurePrefix + nodeText
}

// cosmWasmQueryFailureText finds wasmd's error for a smart query whose contract run failed, as
// x/wasm's keeper wraps it (QuerySmart): ErrQueryFailed, "query wasm contract failed", around the
// contract's own error, and ErrVMError, "wasmvm error", around the contract virtual machine's. The
// wrap writes its description after the text it wraps ("<text>: query wasm contract failed", the
// error's own string, which the ABCI log and a gRPC status built through errors.As carry), or, in a
// gRPC status the error builds itself, after "codespace wasm code <code>: " and before that text.
var cosmWasmQueryFailureText = regexp.MustCompile(`(?:^|: )(?:query wasm contract failed|wasmvm error)(?:: |$)`)

// CosmWasmQueryFailure reports whether nodeText, a node's error for a CosmWasm smart query, is
// wasmd's error for a contract run that failed (cosmWasmQueryFailureText), rather than an error of
// the node's own. The readers ask it of a smart query's error only.
func CosmWasmQueryFailure(nodeText string) bool {
	return cosmWasmQueryFailureText.MatchString(nodeText)
}

// applicationTextInMessage finds a message ABCIQueryFailureMessage or ContractQueryFailureMessage
// wrote, where the readers write it: at the start of the text, behind the direct-RPC sender's
// "HTTP <status>: " prefix, or at the start of a batch element (a batch joins its elements'
// messages with ",-,").
var applicationTextInMessage = regexp.MustCompile(`(?:^(?:HTTP \d+: )?|,-,)(?:` +
	regexp.QuoteMeta(abciQueryFailurePrefix) + `-?\d+|` + regexp.QuoteMeta(contractQueryFailurePrefix) + `)`)

// applicationText reports whether errorMessage holds an application's own text, which can say
// anything, the node's words included. The same move as for a revert's reason: such text is
// kept away from the rows that speak about the node.
func applicationText(errorMessage string) bool {
	return applicationTextInMessage.MatchString(errorMessage)
}

// IsApplicationText reports whether errorMessage holds an application's own text (applicationText):
// a failed abci_query's log (ABCIQueryFailureMessage) or a failed contract query's text
// (ContractQueryFailureMessage). A reader outside the registry that reads the same text, such as the
// gRPC transport's rate-limit texts, asks it so that it does not read such text about the node either.
func IsApplicationText(errorMessage string) bool {
	return applicationText(errorMessage)
}

// speaksForTheNode reports whether a verdict says something about the node itself: that it is at
// fault (a strike on the endpoint) or that it rate-limits the router (a hold-off). An application's
// text is evidence of neither, so ClassifyError skips such a row for it, and the text keeps any
// verdict about the request or the chain that a later row gives it, or UNKNOWN_ERROR.
func speaksForTheNode(verdict *RouterError) bool {
	return verdict.EndpointAtFault() || verdict.IsRateLimited()
}
