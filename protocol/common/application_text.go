package common

import (
	"regexp"
	"strconv"
	"strings"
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

// abciQueryHeightRefusal matches Cosmos SDK's own refusal of an abci_query for a height, as
// ABCIQueryFailureMessage writes it: under one of codes (a regular expression's alternatives), in
// codespace sdk, its log opening with sentence (a regular expression). It is read where the readers
// write the message: at the start of the text, behind the direct-RPC sender's "HTTP <status>: "
// prefix, or at the start of a batch element. A log is the application's text and can say anything
// (applicationText), so the code, the codespace and the sentence's place at the log's start are what
// make it the SDK's own: baseapp writes the sentence first under ErrNotFound (38; ErrInvalidRequest,
// 18, before v0.50) or ErrInvalidHeight (26), while a module's or a contract's error reaches the log
// under its own code, or behind its own words (a gRPC query's error is rewrapped as ErrUnknownRequest,
// 6). Its verdicts say where the data is, never that the node failed, so even a forged log only sends
// the request to another node.
func abciQueryHeightRefusal(codes, sentence string) ErrorMatcher {
	return MessageRegex(`(?:^(?:HTTP \d+: )?|,-,)` + regexp.QuoteMeta(abciQueryFailurePrefix) + `(?:` + codes + `), codespace sdk: ` + sentence)
}

// contractQueryFailurePrefix starts every message ContractQueryFailureMessage writes.
const contractQueryFailurePrefix = "contract query failed: "

// ContractQueryFailureMessage is the message a failed contract query is classified by on gRPC and
// REST: the node's text for the failure, behind a prefix no node writes.
//
//	contract query failed: Generic error: unknown request: query wasm contract failed
//
// That text is wasmd's error for a smart query's run (CosmWasmQueryFailure): the contract's own
// error, the contract virtual machine's, no contract at the address, or the query's gas used up; or
// Secret Network's error for a contract query: the contract's own error, or no contract at the
// address (SecretContractQueryFailure). It is not the node's, as a failed abci_query's log is the
// application's: ClassifyError never lets it take a verdict about the node (applicationText). The
// gRPC and REST readers write it, each on those two queries alone.
func ContractQueryFailureMessage(nodeText string) string {
	return contractQueryFailurePrefix + nodeText
}

// cosmWasmQueryFailureText finds wasmd's error for a smart query whose run failed, as x/wasm wraps
// it, by the description of the error it wraps:
//   - ErrQueryFailed, "query wasm contract failed", around the contract's own error (QuerySmart);
//   - ErrVMError, "wasmvm error", around the contract virtual machine's (QuerySmart);
//   - ErrNoSuchContractFn, "no such contract", for an address that holds no contract;
//   - Cosmos SDK's ErrOutOfGas, "out of gas", for a query that used up its gas (SmartContractState
//     recovers the gas meter's panic as that error).
//
// The wrap writes its description after the text it wraps ("<text>: query wasm contract failed", the
// error's own string, which the ABCI log and a gRPC status built through errors.As carry), or, in a
// gRPC status the error builds itself, after "codespace <codespace> code <code>: " and before that
// text. None of the four registers a gRPC code, so each arrives as UNKNOWN.
var cosmWasmQueryFailureText = regexp.MustCompile(`(?:^|: )(?:query wasm contract failed|wasmvm error|no such contract|out of gas)(?:: |$)`)

// grpcStatusTextLead is grpc-go's rendering of a status ahead of its message, which a gateway that
// renders the status a gRPC client got writes.
var grpcStatusTextLead = regexp.MustCompile(`^rpc error: code = \w+ desc = `)

// wasmVMErrorStatusLead opens the status an ErrVMError builds itself.
var wasmVMErrorStatusLead = regexp.MustCompile(`^codespace wasm code \d+: wasmvm error: `)

// queryFailedWrapEnd ends ErrQueryFailed's own string. Cosmos SDK's ABCI query path (baseapp
// handleQueryGRPC), which a gateway reaches the query service through when it does not use the
// node's gRPC server, rewraps a handler's error as ErrUnknownRequest, so ": unknown request" may follow.
var queryFailedWrapEnd = regexp.MustCompile(`: query wasm contract failed(?:: unknown request)?$`)

// wasmVMErrorWrapEnd ends ErrVMError's own string, with the ABCI query path's rewrap after it as for
// queryFailedWrapEnd.
var wasmVMErrorWrapEnd = regexp.MustCompile(`: wasmvm error(?:: unknown request)?$`)

// vmCallLead opens every error libwasmvm returns from a call into the VM (RustError::VmErr).
const vmCallLead = "Error calling the VM: "

// vmStorageErrorLeads open cosmwasm-vm's errors about the VM's own storage, read after vmCallLead:
// its cache (VmError::CacheErr, such as "Error opening Wasm file for reading", "Error reading Wasm
// file" or "Wasm file does not exist") and the integrity of the code it stores (VmError::IntegrityErr).
var vmStorageErrorLeads = []string{"Cache error: ", "Hash doesn't match stored data"}

// cosmWasmVMStorageError reports whether nodeText is an ErrVMError whose VM error is about the VM's
// own storage (vmStorageErrorLeads) rather than the contract's run. It is read only where a
// contract's text cannot reach: at the start of the VM's text, which opens the node's text in the
// error's own string ("Error calling the VM: Cache error: …: wasmvm error", ": unknown request" after
// it over the ABCI query path) and follows
// wasmVMErrorStatusLead in the status the error builds. A contract's own error is wrapped in
// ErrQueryFailed, whose description ends the error's own string, so a contract's text that starts
// with these words is never read as one. A contract's panic reaches ErrVMError as a runtime error,
// whose words come after the VM's own.
func cosmWasmVMStorageError(nodeText string) bool {
	text := grpcStatusTextLead.ReplaceAllString(nodeText, "")
	var vmText string
	if lead := wasmVMErrorStatusLead.FindString(text); lead != "" {
		if queryFailedWrapEnd.MatchString(text) {
			return false
		}
		vmText = text[len(lead):]
	} else if end := wasmVMErrorWrapEnd.FindStringIndex(text); end != nil {
		vmText = text[:end[0]]
	} else {
		return false
	}
	vmError, isVMCall := strings.CutPrefix(vmText, vmCallLead)
	if !isVMCall {
		return false
	}
	for _, lead := range vmStorageErrorLeads {
		if strings.HasPrefix(vmError, lead) {
			return true
		}
	}
	return false
}

// CosmWasmQueryFailure reports whether nodeText, a node's error for a CosmWasm smart query, is
// wasmd's error for a run that failed (cosmWasmQueryFailureText), rather than an error of the node's
// own. A VM error about the VM's own storage is the node's (cosmWasmVMStorageError). The readers ask
// it of a smart query's error only.
func CosmWasmQueryFailure(nodeText string) bool {
	return cosmWasmQueryFailureText.MatchString(nodeText) && !cosmWasmVMStorageError(nodeText)
}

// secretContractErrorText is Secret Network's error for a contract query that the contract's run
// answered with an error, or that named an address holding no contract, as x/compute writes it, in
// each form a node sends it:
//   - querySmartImpl wraps the contract's error in ErrQueryFailed, "query contract failed"
//     (codespace compute, code 4). The enclave encrypts the contract's error for the querier, and
//     go-cosmwasm writes it as "encrypted: " and its standard base64 (GenericErr). The wrap's own
//     string is "encrypted: <base64>: query contract failed", the form the enclave itself reads in a
//     contract's answer to another contract's query.
//   - contractInstance wraps "contract" in ErrNotFound (code 9) for an address that holds no
//     contract: "contract: not found".
//
// Cosmos SDK's ABCI query path adds ": unknown request" after the wrap's own string
// (gRPCErrorToSDKError), and the gRPC status the wrap builds puts the description first
// ("codespace compute code 4: query contract failed: encrypted: <base64>", "codespace compute code
// 9: not found: contract"). Neither error registers a gRPC code, so both arrive as UNKNOWN. Only
// these whole texts are read so. The enclave's and the VM's own errors, which querySmartImpl wraps
// in ErrQueryFailed too, and the keeper's other not-found errors (a contract's code info or key
// missing from the node's store, a query with no answer) stay the node's.
var secretContractErrorText = regexp.MustCompile(`^(?:` +
	`encrypted: [A-Za-z0-9+/]+={0,2}: query contract failed(?:: unknown request)?|` +
	`codespace compute code 4: query contract failed: encrypted: [A-Za-z0-9+/]+={0,2}|` +
	`contract: not found(?:: unknown request)?|` +
	`codespace compute code 9: not found: contract` +
	`)$`)

// SecretContractQueryFailure reports whether nodeText, a node's error for a Secret Network contract
// query, is the contract's own error or the answer that no contract is at the address
// (secretContractErrorText), rather than an error of the node's own. The readers ask it of a
// contract query's error only.
func SecretContractQueryFailure(nodeText string) bool {
	return secretContractErrorText.MatchString(grpcStatusTextLead.ReplaceAllString(nodeText, ""))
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
//
// It looks for the two prefixes before it runs the regular expression, as the CometBFT matchers
// look for their words (cometBFTInternalErrorWords): the pattern opens with an alternation, which
// gives Go's regexp no literal prefix to look for, so it tries the pattern from every position of
// the text. Every text the pattern finds holds one of the two prefixes, so the answer is the same.
func applicationText(errorMessage string) bool {
	return (strings.Contains(errorMessage, abciQueryFailurePrefix) || strings.Contains(errorMessage, contractQueryFailurePrefix)) &&
		applicationTextInMessage.MatchString(errorMessage)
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
