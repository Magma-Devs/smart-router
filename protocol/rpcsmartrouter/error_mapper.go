package rpcsmartrouter

import (
	"context"
	"errors"
	"net/http"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// ---------------------------------------------------------------------------
// Classification helpers
// ---------------------------------------------------------------------------

// classifyDirectRPCError classifies a direct RPC error into a RouterError for
// internal use (logging, metrics, endpoint health). The original error is never
// modified — the router is a transparent hop for the user.
// Returns both the classification and a classifiedError that wraps the original.
//
// The two can differ for a status error whose body is the node's JSON-RPC error: the
// classification is the body's, for endpoint health, and the wrapped error carries the retry
// verdict (see retryVerdict).
func classifyDirectRPCError(err error, chainFamily common.ChainFamily, transport common.TransportType) (*common.RouterError, error) {
	return classifyDirectRPCErrorIn(err, common.FamilyScope(chainFamily), transport)
}

// classifyDirectRPCErrorIn is classifyDirectRPCError for a chain known by its scope
// (common.ChainScopeOf), as the JSON-RPC sender classifies its chain's replies.
func classifyDirectRPCErrorIn(err error, scope common.ChainScope, transport common.TransportType) (*common.RouterError, error) {
	if err == nil {
		return common.RouterErrorUnknown, nil
	}

	// A JSON gRPC request this node gave no method definition for, from its own lookup or from
	// the chain's other providers, was never sent (MAG-5675, MAG-5134). NODE_UNIMPLEMENTED is the
	// method not being available here: retried on a provider that may describe it, and
	// node-capability, which keeps the endpoint off MarkUnhealthy and out of scoring. As an
	// unrecognised error it marked the endpoint unhealthy, so a client calling a method no
	// provider knows took healthy endpoints out.
	// A type the request names that this node's lookup failed is the node's gap the same way
	// (MAG-5676): another node may describe it.
	if errors.Is(err, routersession.ErrNoMethodDescriptor) || errors.Is(err, routersession.ErrTypeLookupFailed) {
		return common.RouterErrorNodeUnimplemented, common.NewRouterErrorWrapping(common.RouterErrorNodeUnimplemented, err)
	}
	// A JSON gRPC request that is not JSON the method's message reads was never sent either, and
	// every node that describes the method refuses it the same way (MAG-5676). USER_INVALID_PARAMS is
	// the caller's mistake: not retried, and not the endpoint's fault.
	if errors.Is(err, routersession.ErrGRPCRequestNotValidJSON) {
		return common.RouterErrorUserInvalidParams, common.NewRouterErrorWrapping(common.RouterErrorUserInvalidParams, err)
	}

	// The one classification pipeline every node-error path uses: connection shape first, then
	// the JSON-RPC / gRPC / HTTP code and message, then the registry.
	classified, _, _ := chainlib.ClassifyNodeErrorWithDetailsIn(err, scope, transport)

	// Wrap rather than flatten: the returned error must keep the original reachable so
	// errors.Is still resolves its sentinel downstream. Flattening to err.Error() here
	// is what severed context.Canceled and left the relay-race carve-out at the endpoint
	// health decision permanently false (MAG-2648).
	return classified, common.NewRouterErrorWrapping(retryVerdict(err, classified, scope, transport), err)
}

// classifyDirectRPCErrorWithSpecRows is classifyDirectRPCErrorIn, on the JSON-RPC table, with the
// chain's spec rows in the family rows' place where the switch lets them act (MAG-5609). An upstream's
// JSON-RPC 5xx carries the node's error in its body; a spec row that reads it gives the verdict, and
// that verdict decides the retry too, as a family row's does (MAG-5248 item 5, retryVerdict).
func classifyDirectRPCErrorWithSpecRows(err error, scope common.ChainScope, request specRowsRequest) (*common.RouterError, error) {
	const transport = common.TransportJsonRPC
	var httpErr *routersession.HTTPStatusError
	if errors.As(err, &httpErr) && len(httpErr.Body) > 0 {
		policy := common.ChainErrorPolicyOf(request.chainID)
		if policy.ActsOn(request.ctx.IsWrite) {
			if records := chainlib.RecordsFromUpstreamBody(policy.Section(), request.apiInterface, request.ctx.Method, httpErr.StatusCode, httpErr.Body); len(records) > 0 {
				ctx := request.ctx
				ctx.Body = httpErr.Body
				if verdict, acts := policy.ActingVerdict(common.ChainScopeOf(request.chainID), records[0], ctx); acts {
					classified := verdict.Classified()
					retry := classified
					if rowPendingInsideA5xx(httpErr, scope) {
						retry = retryVerdict(err, classified, scope, transport)
					}
					return classified, common.NewRouterErrorWrapping(retry, err)
				}
			}
		}
	}
	return classifyDirectRPCErrorIn(err, scope, transport)
}

// retryVerdict is the verdict an attempt's error carries into retry, failover and the client
// reply. It is the classification, which reads a status error's JSON-RPC body, except for one case:
// a body that a generic row would end the relay for where its status alone would not. Such an
// attempt keeps its status's verdict, so the relay still fails over to the next provider, which may
// answer: a node's own limit or index, a code whose meaning the chain rows have not settled, a
// verdict read from the message text alone (review of #613, 613-1).
//
// Two exceptions keep the body's verdict, so the relay ends and the client gets this node's reply,
// as the same error does under a 2xx (rulebook Part IV, Appendix C row 14):
//   - the caller's own request (callersMistake): every provider answers it the same;
//   - a verdict the chain's own rows gave (common.ChainRowVerdictIn; a spec row's, in
//     classifyDirectRPCErrorWithSpecRows): the chain says what its node meant, under any status
//     (MAG-5248 item 5, MAG-4448). Except a row whose reading inside a 5xx waits for a ruling
//     (common.ChainRowPendingInsideA5xx), which keeps main's reading by its status.
//
// Both hold under any 5xx, a gateway's 502 or 504 included: a well-formed JSON-RPC error in the body
// decides whatever the status, and only 429, 401, 402 and 403 are read by their status alone (Part
// I, "Which decides the class"; Part IV, 3.1 P5). A gateway's own error page carries no JSON-RPC
// error, so its status decides it.
func retryVerdict(err error, classified *common.RouterError, scope common.ChainScope, transport common.TransportType) *common.RouterError {
	httpErr, ok := err.(*routersession.HTTPStatusError)
	if !ok || httpErr == nil || len(httpErr.Body) == 0 || !endsRelay(classified, err) {
		return classified
	}
	if callersMistake(classified, httpErr.Body) || (chainRowRead(err, classified, scope) && !rowPendingInsideA5xx(err, scope)) {
		return classified
	}
	statusOnly, _, _ := chainlib.ClassifyNodeErrorWithDetailsIn(
		&routersession.HTTPStatusError{StatusCode: httpErr.StatusCode, Status: httpErr.Status}, scope, transport)
	if endsRelay(statusOnly, err) {
		return classified
	}
	return statusOnly
}

// callersMistake reports whether classified, the verdict a 5xx's JSON-RPC body was read as, is the
// caller's own request, which every provider answers the same (C2 in rulebook Part IV, 3.2). Inside
// a 5xx it ends the relay. Two verdicts are:
//   - USER_INVALID_PARAMS, which the JSON-RPC table gives by code (-32602) and by chain rows;
//   - CHAIN_EXECUTION_REVERTED under code 3, the revert row of 3.2. The table matches a revert by
//     its text under any code, and "execution reverted" under -32000 is text alone, so only code 3
//     counts here.
//
// USER_INVALID_BLOCK_FORMAT, USER_INVALID_ADDRESS and USER_INVALID_HEX are left out: the JSON-RPC
// table gives them by message text alone, mostly under -32000, and wording decides only through a
// chain row. Under a non-2xx status, -32000 with no chain row is decided by the status (Part IV,
// 3.2 and 3.3); so is "nonce too low". A node's -32700 and -32600 are no caller's mistake either: the
// router sent the node a well-formed request (row 13), and they are NODE_PARSE_ERROR and
// NODE_REFUSED_REQUEST since MAG-5248 item 4, retryable. -32003 follows decision 4 (per chain, main
// unchanged) and -32005 has two meanings told apart by template (MAG-4410), so both keep the
// status's verdict.
func callersMistake(classified *common.RouterError, body []byte) bool {
	switch classified {
	case common.RouterErrorUserInvalidParams:
		return true
	case common.RouterErrorChainExecutionReverted:
		return common.ExtractJSONRPCErrorCode(body) == 3
	}
	return false
}

// chainRowRead reports whether classified, the verdict err's JSON-RPC body was read as, is the one the
// chain's own family rows give that body (common.ChainRowVerdictIn), not a generic row's.
func chainRowRead(err error, classified *common.RouterError, scope common.ChainScope) bool {
	errorCode, errorMessage := chainlib.ExtractNodeErrorDetails(err)
	return classified != nil && common.ChainRowVerdictIn(scope, errorCode, errorMessage) == classified
}

// rowPendingInsideA5xx reports whether err's JSON-RPC body is read by a chain row whose reading
// inside a 5xx still waits (common.ChainRowPendingInsideA5xx): Solana's -32010. Its status decides
// its retry there, as on main, so the relay fails over and another provider is asked. Solana's -32009
// no longer waits: its row is a retryable not-found row, so it fails over by its own verdict.
func rowPendingInsideA5xx(err error, scope common.ChainScope) bool {
	errorCode, errorMessage := chainlib.ExtractNodeErrorDetails(err)
	return common.ChainRowPendingInsideA5xx(scope, errorCode, errorMessage)
}

// callersMistakeInStatusError reports whether err is an upstream's error status whose JSON-RPC body
// is the caller's own mistake (callersMistake), read as endpoint health reads it (healthVerdictIn).
// Such an attempt is the node's answer, the same from every provider, and Part I R-0.3 counts it
// against no provider: the per-endpoint metrics count it as they count the same error under a 2xx.
func callersMistakeInStatusError(err error, scope common.ChainScope) bool {
	var httpErr *routersession.HTTPStatusError
	if !errors.As(err, &httpErr) || httpErr == nil || len(httpErr.Body) == 0 {
		return false
	}
	return callersMistake(healthVerdictIn(httpErr, scope, common.TransportJsonRPC), httpErr.Body)
}

// endsRelay reports whether an attempt failing with err under verdict stops the relay: the
// relay processor's own test for a permanent protocol error (GetResultsSummary).
func endsRelay(verdict *common.RouterError, err error) bool {
	wrapped := common.NewRouterErrorWrapping(verdict, err)
	return chainlib.IsUnsupportedMethodError(wrapped) || !chainlib.ShouldRetryError(wrapped)
}

// healthVerdict is the classification endpoint health uses for a direct attempt's error. An error
// that wraps a status error is judged by that status error's body,
// since the verdict the wrapper carries may be the retry verdict instead (retryVerdict). Only
// the JSON-RPC sender produces a status error, and it classifies one on the JSON-RPC table, so
// that table is used here too, whatever the endpoint's transport.
func healthVerdict(err error, chainFamily common.ChainFamily, transport common.TransportType) *common.RouterError {
	return healthVerdictIn(err, common.FamilyScope(chainFamily), transport)
}

// healthVerdictIn is healthVerdict for a chain known by its scope (common.ChainScopeOf).
func healthVerdictIn(err error, scope common.ChainScope, transport common.TransportType) *common.RouterError {
	var httpErr *routersession.HTTPStatusError
	if errors.As(err, &httpErr) && httpErr != nil {
		classified, _ := classifyDirectRPCErrorIn(httpErr, scope, common.TransportJsonRPC)
		return classified
	}
	if classified := common.AsRouterError(err); classified != nil {
		return classified
	}
	// Not classified by the sender: classify from scratch through the same pipeline.
	classified, _, _ := chainlib.ClassifyNodeErrorWithDetailsIn(err, scope, transport)
	return classified
}

// requestNeverSent reports whether err is a relay the router gave up on before the request reached
// the node: a JSON gRPC request this node gave no method definition for (MAG-5675), one whose type
// lookup this node failed, or one that is not JSON the method's message reads (MAG-5676). Such an
// attempt tested nothing about the endpoint and cannot have delivered a write
// (routersession.RequestNeverSent).
func requestNeverSent(err error) bool {
	return routersession.RequestNeverSent(err)
}

// attemptLineLevel is the level a failed attempt's sender writes its line at.
type attemptLineLevel int

const (
	attemptLineInfo attemptLineLevel = iota
	attemptLineDebug
	attemptLineError
)

// failedAttemptLineLevel is the level of "direct RPC relay failed in goroutine" for one failed
// attempt. A cancellation the router or the client made is debug. An attempt that ends after the
// request stopped is read by no relay processor, so the sender's line stands in for the ERROR
// "could not send relay to provider" and is ERROR. A not-found is the node's answer, and an attempt
// the router never sent has no ERROR line to stand in for (its processor line is the debug "relay
// not sent to provider"): both stay INFO.
func failedAttemptLineLevel(cancelled, neverSent, notFound, requestStopped bool) attemptLineLevel {
	switch {
	case cancelled:
		return attemptLineDebug
	case requestStopped && !notFound && !neverSent:
		return attemptLineError
	default:
		return attemptLineInfo
	}
}

// requestHasStopped reports whether no relay processor reads an attempt that ends now. The request
// has stopped once the state machine has named its stop reason, or once the batch's context, which
// the state machine and its reader run under, has ended: the caller's deadline or hang-up, or the
// end of one try of the router's own relay, whose processor is never given a stop reason. The
// context is read too because a hang at the caller's deadline ends together with the request, and
// the task loop may set the stop reason only after the attempt has written its line.
func requestHasStopped(batchCtx context.Context, relayProcessor *relaycore.RelayProcessor) bool {
	return batchCtx.Err() != nil || relayProcessor.GetStopReason() != ""
}

// answerInsideStatusError returns the answer the JSON-RPC sender's 5xx carries in its body, flagged
// as the same answer inside a 2xx is, with the body's verdict and the 5xx's status, when the endpoint
// is not at fault for it; nil otherwise. The session release reads that instead of the error
// (MAG-5674); servedAnswerInsideStatusError says which of these answers also count as served.
//
// The body already decides the endpoint's health (healthVerdict) and the retry (retryVerdict); this
// makes it decide the session's score too, as the rulebook's order of checks has it (Part IV, 3.1
// P5). Without it, every such 5xx scored as a failed relay: an availability sample of 0 and a
// consecutive error for each provider asked. bitcoind sends every error to a JSON-RPC 1.0 request
// under a 500, so a request the node refused as malformed did that to every provider asked, while
// the same reply inside a 200 scored as an answer.
//
// What stays a failure: a body the classifier reads as the endpoint's fault or cannot read, and a
// status error with no body, such as a gateway's own page. The relay still fails with the status
// error, so the retry and the client's reply do not change. Only the sender's 5xx qualifies: it is
// the error the sender classified (classifyAndWrap), while the status errors relayInnerDirect makes
// for a REST 5xx and for any 429 are not, and a 429 is read by its status alone.
func answerInsideStatusError(err error, scope common.ChainScope) (answer *relaycore.AnswerInsideError, status int) {
	var httpErr *routersession.HTTPStatusError
	if common.AsRouterError(err) == nil || !errors.As(err, &httpErr) || httpErr == nil ||
		httpErr.StatusCode < http.StatusInternalServerError || len(httpErr.Body) == 0 {
		return nil, 0
	}
	verdict := healthVerdictIn(err, scope, common.TransportJsonRPC)
	if !answerVerdict(verdict) {
		return nil, 0
	}
	answer = &relaycore.AnswerInsideError{Result: common.RelayResult{StatusCode: http.StatusOK, IsNodeError: true}, Verdict: verdict}
	answer.Result.ApplyRouterErrorClassification(verdict)
	return answer, httpErr.StatusCode
}

// answerVerdict reports whether verdict, read from a JSON-RPC 5xx's body, is an answer the endpoint
// is not at fault for, which answerInsideStatusError releases: a verdict the classifier gives, not
// UNKNOWN_ERROR and not the endpoint's fault.
func answerVerdict(verdict *common.RouterError) bool {
	return verdict != nil && verdict != common.RouterErrorUnknown && !verdict.EndpointAtFault()
}

// servedAnswerInsideStatusError is the released answer (answerInsideStatusError) that counts as the
// same reply inside a 2xx everywhere an attempt is counted: served in the per-endpoint attempt
// series and the per-url count, and metered by the relay processor as a node error unless it is the
// caller's mistake (relaycore.RelayResponse.AnswerInsideError) (MAG-5674). One value feeds both, so
// they cannot disagree. Only an answer about the request or the data it names counts so
// (requestOrDataAnswer).
//
// nil for every other released answer, which counts as the attempt's failure, as before: the
// node's own capacity or timeout, the node refusing the router (its key or plan), the node's own
// state, and a verdict that cannot tell which it is. A node that says it is unavailable or
// overloaded otherwise is at fault (EndpointAtFault) and never released. The session release still
// reads every released answer, as before.
func servedAnswerInsideStatusError(released *relaycore.AnswerInsideError) *relaycore.AnswerInsideError {
	if released == nil || !requestOrDataAnswer(released.Verdict) {
		return nil
	}
	return released
}

// requestOrDataAnswer reports whether verdict, an answer the release reads (answerVerdict), is an
// answer about the request or the data the request names: a method or a feature the node does not
// serve, the request as sent, data the node does not hold, a reply too large for the request, the
// chain's answer about a transaction or a call, and the caller's mistake. No field of the registry
// tells these apart from the rest. A verdict the release reads is placed on one side or the other
// in TestEveryReleasedVerdictHasASide.
//
// Not here, so counted as before:
//   - The node's capacity or timeout: a rate limit, a full mempool, as many subscribing clients as
//     the node serves, a resource it cannot serve now (such as a -32002 request timeout), and a
//     transaction not committed within the node's timeout.
//   - The node refusing the router: NODE_UNAUTHORIZED, NODE_ACCESS_DENIED, and
//     NODE_SUBSCRIPTION_LIMIT, the subscriptions the node allows one client.
//   - The node's own state: an account index it does not keep (CHAIN_SOLANA_EXCLUDED_FROM_INDEX),
//     a transaction it did not take in (CHAIN_STARKNET_FAILED_TO_RECEIVE_TX), its own wallet's
//     balance (CHAIN_BITCOIN_WALLET_INSUFFICIENT_FUNDS).
//   - A verdict that cannot tell which it is: NODE_LIMIT_EXCEEDED, which every non-Solana -32005
//     reads as whatever its text, a limit on the request and the node's own rate limit alike; and
//     NODE_UNRECOGNIZED_ERROR.
func requestOrDataAnswer(verdict *common.RouterError) bool {
	switch verdict {
	case
		// A method or a feature the node does not serve, and the request as sent.
		common.RouterErrorNodeMethodNotFound, common.RouterErrorNodeMethodNotSupported,
		common.RouterErrorNodeUnimplemented, common.RouterErrorNodeEndpointNotFound,
		common.RouterErrorNodeMethodNotAllowed, common.RouterErrorNodeRefusedRequest,
		common.RouterErrorNodeParseError,
		// Data the node does not hold, and a reply too large for the request.
		common.RouterErrorNodeResourceNotFound, common.RouterErrorNodeDataNotHeld,
		common.RouterErrorChainBlockNotFound, common.RouterErrorChainTxNotFound,
		common.RouterErrorChainReceiptNotFound, common.RouterErrorChainStatePruned,
		common.RouterErrorChainDataNotAvailable, common.RouterErrorChainBlockTooOld,
		common.RouterErrorChainLogResponseTooLarge, common.RouterErrorChainResponseTooLarge,
		// The chain's answer about a transaction or a call.
		common.RouterErrorChainNonceTooLow, common.RouterErrorChainNonceTooHigh,
		common.RouterErrorChainInsufficientFunds, common.RouterErrorChainGasTooLow,
		common.RouterErrorChainGasLimitExceeded, common.RouterErrorChainTxUnderpriced,
		common.RouterErrorChainTxAlreadyKnown, common.RouterErrorChainTxReplacementUnderpriced,
		common.RouterErrorChainTxTooLarge, common.RouterErrorChainMaxFeeBelowBase,
		common.RouterErrorChainInvalidSequence, common.RouterErrorChainInsufficientFee,
		common.RouterErrorChainTxRejected, common.RouterErrorChainDoubleSpend,
		common.RouterErrorChainInvalidSignature, common.RouterErrorChainExecutionReverted,
		common.RouterErrorChainOutOfGas, common.RouterErrorChainStackOverflow,
		common.RouterErrorChainInvalidOpcode, common.RouterErrorChainWriteProtection,
		common.RouterErrorChainContractSizeExceeded, common.RouterErrorChainAccountNotFound,
		common.RouterErrorChainZkEVMOutOfCounters,
		// Solana's rows.
		common.RouterErrorChainSolanaMissingLongTerm, common.RouterErrorChainSolanaLedgerJump,
		common.RouterErrorChainSolanaBlockhashNotFound, common.RouterErrorChainSolanaSimulationFailed,
		common.RouterErrorChainSolanaSignatureVerifyFailed, common.RouterErrorChainSolanaSignatureLengthMismatch,
		common.RouterErrorChainSolanaBlockStatusUnavailable, common.RouterErrorChainSolanaTxVersionUnsupported,
		common.RouterErrorChainSolanaMinContextSlotNotReached,
		// Starknet's rows.
		common.RouterErrorChainStarknetClassNotFound, common.RouterErrorChainStarknetCompilationFailed,
		common.RouterErrorChainStarknetClassAlreadyDeclared, common.RouterErrorChainStarknetContractError,
		common.RouterErrorChainStarknetTxExecError, common.RouterErrorChainStarknetInvalidNonce,
		common.RouterErrorChainStarknetInsufficientFee, common.RouterErrorChainStarknetInsufficientBalance,
		common.RouterErrorChainStarknetValidationFailure, common.RouterErrorChainStarknetContractNotFound,
		common.RouterErrorChainStarknetBlockNotFound, common.RouterErrorChainStarknetTxHashNotFound,
		common.RouterErrorChainStarknetDuplicateTx, common.RouterErrorChainStarknetTxVersionUnsupported,
		// Bitcoin's rows.
		common.RouterErrorChainBitcoinVerifyError, common.RouterErrorChainBitcoinVerifyRejected,
		common.RouterErrorChainBitcoinAlreadyInChain, common.RouterErrorChainBitcoinInvalidParameter,
		common.RouterErrorChainBitcoinInvalidAddressOrKey, common.RouterErrorChainBitcoinDeserializationError,
		common.RouterErrorChainBitcoinTypeError,
		// NEAR's and Tron's rows.
		common.RouterErrorChainNEARUnknownBlock, common.RouterErrorChainNEARUnknownChunk,
		common.RouterErrorChainNEARInvalidShardID, common.RouterErrorChainTronBlockHashNotHeld,
		// The caller's mistake.
		common.RouterErrorUserParseError, common.RouterErrorUserInvalidRequest,
		common.RouterErrorUserInvalidParams, common.RouterErrorUserInvalidBlockFormat,
		common.RouterErrorUserInvalidAddress, common.RouterErrorUserRequestTooLarge,
		common.RouterErrorUserInvalidHex:
		return true
	}
	return false
}

// classifyAndWrap is a convenience that calls classifyDirectRPCError and returns
// only the wrapped error (discarding the *RouterError for call sites that don't need it).
func classifyAndWrap(err error, chainFamily common.ChainFamily, transport common.TransportType) error {
	return classifyAndWrapIn(err, common.FamilyScope(chainFamily), transport)
}

// classifyAndWrapIn is classifyAndWrap for a chain known by its scope (common.ChainScopeOf).
func classifyAndWrapIn(err error, scope common.ChainScope, transport common.TransportType) error {
	if err == nil {
		return nil
	}
	_, wrapped := classifyDirectRPCErrorIn(err, scope, transport)
	return wrapped
}

// endpointCancellationIsExempt reports whether a cancelled attempt should keep the
// client-cancellation exemption from the per-URL health machinery.
//
// A relay-race loser and an endpoint still silent when the budget expired both arrive as a cancelled
// context and are otherwise indistinguishable, so the exemption that protects the first was also
// swallowing the second: a single bad URL behind a provider with several was never disabled and
// never probed for recovery, even though the provider's own QoS availability did drop.
//
// Exactly one condition lifts the exemption — the REQUEST ran out of budget. Every other way an
// attempt can be cut short stays exempt, unchanged. budgetExpired is a function because the answer is
// only knowable once the attempt has ended; nil means "not expired", the safe default for callers
// with no request context.
func endpointCancellationIsExempt(isClientCancel bool, budgetExpired func() bool) bool {
	if !isClientCancel {
		return false
	}
	return budgetExpired == nil || !budgetExpired()
}

// isProtocolFailure decides whether a direct relay attempt whose sender returned err is a protocol
// error: the attempt went out on the wire and came back with no answer from the upstream. It feeds
// the router's own count on GET /debug/relay-errors (MAG-4718). The cuts are structural rather than
// read from the error classification: a verdict names what failed, not whether the attempt reached
// the wire or the router refused it before dialling.
//
//   - Not gRPC. The gRPC sender wraps every error that carries no status, including the ones its
//     connection returns before invoking anything, such as a request body it could not parse, so
//     the wire test below cannot tell the router's refusal from the endpoint's failure there. And a
//     dead gRPC upstream mostly arrives as a status such as UNAVAILABLE, which is a reply and a node
//     error. Counting gRPC would count client mistakes and still miss the outages.
//   - It reached the wire. Every error a sender brings back from the wire goes through
//     classifyAndWrap. An error from before dialling, such as a request the sender could not build
//     or a connection of the wrong kind, comes back plain: that is the router refusing, not the
//     endpoint failing. The one refusal that does get wrapped, an HTTP request DoHTTPRequest could
//     not build, carries routersession.ErrBuildHTTPRequest and is left out by name.
//   - The upstream did not answer. An HTTP status the JSON-RPC sender turned into an error is an
//     answer, so it is a node or gateway fault, not a protocol one. So is a redirect the REST sender
//     did not follow (routersession.ErrRedirectNotFollowed, MAG-5254): the url answered, with a
//     redirect. Every other REST status takes relayInnerDirect's status branch and never reaches this
//     test.
//   - The router did not cut it short inside its window. An attempt cancelled before its window
//     (relayTimeout) ran out, by a race it lost or by a client that hung up, is exempt, the same
//     rule endpoint health follows. Two things lift that: the request ran out of budget, which makes
//     the silence a hang, or the attempt was still silent when its own window ran out
//     (silentThroughWindow). Then the silence came first, and a retry answering afterwards only cut
//     it short, so the attempt counts however it ended (MAG-4718 criterion 2, review 626-4).
//     Endpoint health keeps its own rule, endpointCancellationIsExempt, unchanged.
func isProtocolFailure(transport common.TransportType, err error, isClientCancel bool, budgetExpired func() bool, silentThroughWindow bool) bool {
	if transport == common.TransportGRPC || err == nil || common.AsRouterError(err) == nil || errors.Is(err, routersession.ErrBuildHTTPRequest) {
		return false
	}
	var statusErr *routersession.HTTPStatusError
	if errors.As(err, &statusErr) || errors.Is(err, routersession.ErrRedirectNotFollowed) {
		return false
	}
	if isClientCancel && silentThroughWindow {
		return true
	}
	return !endpointCancellationIsExempt(isClientCancel, budgetExpired)
}

// classifyEndpointHealth decides whether an endpoint should be marked unhealthy
// and/or backed off based on the classified error.
//
// Rules:
// Rules, in the order the switch below applies them — the order is load-bearing, so read it as a
// sequence rather than a set:
//
//   - isClientCancellation (relay race loser / client disconnect) → neither, regardless of
//     category. The endpoint is not at fault.
//   - unsupported method / node capability / data scope → neither. The endpoint answered
//     truthfully about what it serves or holds; the relay processor steers the request elsewhere
//   - rate limited → backoff only (endpoint is healthy, just busy), whatever its category. This
//     now precedes the category checks, which changes two verdicts, both inert today:
//     NODE_LIMIT_EXCEEDED 2011 gains backoff, and PROTOCOL_RATE_LIMITED 1020 — the only
//     CategoryInternal code carrying the rate-limit subcategory — loses unhealthy. 1020 has no
//     producer in the tree, and needsBackoff is discarded at relayInnerDirect's only call site.
//   - unrecognised error → unhealthy + backoff. Reaching here means the relay produced no usable
//     answer, so it is a fault even unnamed. Decision 4's carve-out is for unrecognised ANSWERS,
//     which arrive on the node-error path instead
//   - everything else defers to RouterError.EndpointAtFault, which resolves to: CategoryInternal
//     (timeout, connection refused, DNS) → unhealthy + backoff; CategoryExternal + Retryable
//     (5xx, syncing) → unhealthy + backoff; CategoryExternal + !Retryable (4xx, caller fault)
//     → neither.
//
// The isClientCancellation carve-out lives here so callers have exactly one
// source of truth for endpoint-health decisions — see common.IsClientCancellation
// for the rule that produces the bool.
func classifyEndpointHealth(classified *common.RouterError, isClientCancellation bool) (shouldMarkUnhealthy bool, needsBackoff bool) {
	if classified == nil {
		return false, false
	}
	// Client-side cancellations (relay race / client disconnect) are not an
	// endpoint fault. Skip before anything else so a ContextCanceled classification
	// (CategoryInternal) doesn't fall into the unhealthy arm.
	if isClientCancellation {
		return false, false
	}

	switch {
	// The endpoint answered truthfully about what it serves or holds. Not a fault, and no backoff
	// either — it is neither broken nor busy, so steering THIS request elsewhere is the relay
	// processor's job (Retryable stays true).
	//
	// Data scope is the amplification case: one customer polling for a transaction that is not
	// mined yet gets not-found from EVERY endpoint, and each retry lands on a different one, so a
	// single unanswerable question used to write a mark against the whole fleet.
	case classified.SubCategory.IsUnsupportedMethod(),
		classified.SubCategory.IsNodeCapability(),
		classified.SubCategory.IsDataScope():
		return false, false

	// Healthy but busy. Layer 6 (the hold-off registry) owns the recovery.
	case classified.IsRateLimited():
		return false, true

	// An unclassified error DOES blame here, and that is not a contradiction of decision 4.
	//
	// This function is only reached when the relay returned a Go error — the request did not
	// complete and we have no answer at all. An EOF, a novel dial failure, a transport we have
	// never catalogued: the endpoint failed us, whether or not the registry has a name for it.
	// RouterErrorUnknown is CategoryExternal by construction, so without saying this explicitly the
	// clause below would excuse every uncatalogued transport failure — which
	// TestGenuineFaults_StillPenalised exists to prevent.
	//
	// Decision 4's "absence of information is not fault" is about an ANSWER we cannot interpret:
	// the node replied, in a shape the registry does not recognise. That case is handled where
	// answers are — relayInnerDirect's node-error arm, via RouterError.EndpointAtFault.
	case classified == common.RouterErrorUnknown:
		return true, true
	}

	// Everything else follows the one fault rule, which also decides backoff: an endpoint we are
	// blaming is one we should slow down on, and a caller-fault rejection is neither.
	atFault := classified.EndpointAtFault()
	return atFault, atFault
}

// endpointDisableReasonFor maps a classified relay error to the reason recorded on the disable.
//
// It is consulted once the endpoint has already been judged at fault — by classifyEndpointHealth on
// the error path, or by classifyHTTPStatus on the status path — so it does not repeat that
// judgement. It only names which KIND of fault, which is the distinction the provider-level
// `all-endpoints-disabled` cannot express.
//
// The split is the registry's own category boundary: Internal means the request never got an answer,
// External means the node answered and the answer was its own failure. Those lead an operator to
// different places — the network path versus the node process. Both disable sites route through
// here, so one upstream fault gets one reason regardless of which api-interface carried it.
//
// KNOWN GAP: x509 certificate faults still arrive here classified External and are therefore
// reported as node-error, though no node answered (DNS, EOF and http-served-as-https were fixed in
// the shared classifier under MAG-4242; MAG-3563 investigated the gap). The gap is in the shared classifier, not this
// mapping — see the KNOWN-WRONG rows in endpoint_disable_reason_mapping_test.go.
func endpointDisableReasonFor(classified *common.RouterError) routersession.EndpointDisableReason {
	if classified == nil {
		// Unreachable today: ClassifyError never returns nil (its Step 3 falls back to
		// RouterErrorUnknown) and common.AsRouterError's nil result is replaced before reaching here. Kept
		// as a guard so a future caller cannot silently record an empty reason, which would read as
		// "enabled" in /debug/endpoint-state. Pinned by
		// TestEndpointDisableReasonFor_MapsRegistryCategory.
		return routersession.EndpointDisableUnspecified
	}
	if classified.Category == common.CategoryInternal {
		return routersession.EndpointDisableUnreachable
	}
	return routersession.EndpointDisableNodeError
}
