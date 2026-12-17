package relaypolicy

import "github.com/magma-Devs/smart-router/protocol/relaycore"

// Verify Policy implements RelayPolicyInf at compile time.
var _ relaycore.RelayPolicyInf = (*Policy)(nil)

// Policy is the central retry decision engine. Pure Go, no external libraries.
type Policy struct {
	config                   PolicyConfig
	consecutiveBatchErrors   int
	consecutivePairingErrors int
}

func NewPolicy(config PolicyConfig) *Policy {
	return &Policy{config: config}
}

// Decide makes all post-relay retry decisions. Called from the state machine's
// gotResults and ticker.C cases. Replaces DP#1, DP#2, DP#3 and DP#5. It never rewrites the
// request: see step 6 for why the archive mutation that used to live here is gone.
func (p *Policy) Decide(input relaycore.DecisionInput) relaycore.DecisionOutput {
	// 1. MODE CHECKS
	if input.Selection == relaycore.CrossValidation {
		return relaycore.DecisionOutput{Action: relaycore.ActionStop, Reason: "CrossValidation"}
	}
	// A pinned request (a strict pin: router-stickiness, or router-select-provider without
	// router-select-provider-allow-retry: true; see relaycore.PinnedByDirectives) is served by the
	// pinned upstream or not at all (MAG-2280, MAG-4123, MAG-5711). The caller chose the node; a retry or
	// a hedge on another one would be the silent substitution the pin exists to prevent. For the
	// sequence a sticky session protects, read the head then
	// fetch that block, it is exactly how a false gap is produced: nothing here checks that the
	// other node has reached the block. The pinned node's own answer, error included, goes back
	// to the caller with Router-Retries 0. Cross-validation overrides pins and stopped above.
	if input.Pinned {
		return relaycore.DecisionOutput{Action: relaycore.ActionStop, Reason: "Pinned"}
	}
	// A write (a stateful relay) is sent once to each provider, all at once, and never again
	// (MAG-5232, Part I R-L; MAG-5061 item 4), on every interface, single write or batch: not after
	// every copy answered 429, and not after a refused connection. A 429 from a gateway in front of
	// the node does not prove the node did not run the transaction, and a second send can come back
	// as a refusal of bytes that already ran ("nonce too low"), which the client reads as "failed"
	// and answers by signing a new transaction. Main used to send a write again, to a provider not
	// yet used, when every copy so far had been refused for rate; MAG-5122 had already removed that
	// for GraphQL writes, and MAG-5186 for Sui's gRPC write.
	if input.Selection == relaycore.Stateful {
		return relaycore.DecisionOutput{Action: relaycore.ActionStop, Reason: "Stateful"}
	}

	// A batch of reads that every upstream refused for rate executed nothing, so it may be sent again
	// even with batch retries off. That is a claim about attempts that have COMPLETED, and only the
	// gotResults path guarantees it: the ticker fires on a timer with a relay still in flight, so the
	// carve-out does not extend to a hedge. The limit checks below still bound it.
	rateLimitRetrySafe := input.Summary.OnlyRateLimited && !input.IsTickerHedge

	// 2. PERMANENT FAILURE CHECKS
	// HasNonRetryableNodeError is the umbrella flag — covers unsupported method,
	// user error, and any future non-retryable subcategory from the error registry.
	if input.Summary.HasNonRetryableNodeError {
		return relaycore.DecisionOutput{Action: relaycore.ActionStop, Reason: "NonRetryableNodeError"}
	}
	if input.Summary.HasPermanentProtocolError {
		return relaycore.DecisionOutput{Action: relaycore.ActionStop, Reason: "PermanentProtocolError"}
	}
	// A node's refusal is retried on a peer because providers really do differ in what they serve
	// (MAG-2771). That holds for a method the spec lists, not for one it does not: the parser
	// forwards an unlisted method (a typo, a scanner, another chain's method) only because the spec
	// cannot rule it out, and every provider is expected to refuse it. Retrying there costs a call
	// per provider and serves nobody, so the first refusal is the answer. Only the node refusing the
	// method is such a refusal (ResultsSummary.HasNodeCapabilityRefusal): on a REST read a 404, 405 or
	// 501 (MAG-5254); on JSON-RPC and Tendermint RPC not a 401, 402 or 403, an unknown reply or a
	// -32600 (MAG-5248). Those ask another provider.
	if input.IsDefaultApi && input.Summary.HasNodeCapabilityRefusal {
		return relaycore.DecisionOutput{Action: relaycore.ActionStop, Reason: "UnlistedMethodRefused"}
	}
	// The not-found rule (rulebook R-F; MAG-4448): a not-found it treats as the answer (a not-found
	// row, a verdict that declares C3 not_found, common.IsNotFoundRow, MAG-5279; bitcoind's -5
	// transaction and block not-found, common.IsNotFoundAnswer; a null Sui transaction looked up by
	// its digest, MAG-4909 R23; a JSON-RPC null for a block named by its number, MAG-5933) is
	// asked of one more provider, then the node's reply is the answer. So is a batch of reads every
	// element of which is one (common.JSONRPCBatchNotFound), when batch retries let it go further.
	//   - Two not-founds answer the request: it ends now, without waiting for an attempt still out.
	//   - After one, an attempt still out is the one more provider, and no other is sent: neither a
	//     retry nor a hedge.
	//   - Except when every attempt still out has been out a whole attempt window: that silence is
	//     a failure without an answer, so the ticker may send one hedge in its place. A retry after
	//     an answer still waits for it, so a slow first provider and its hedge stay two calls.
	//   - An attempt that fails without answering is not the one more provider: the request goes on
	//     to another, within the limits below.
	if input.Summary.NotFoundAnswers >= 2 {
		return relaycore.DecisionOutput{Action: relaycore.ActionStop, Reason: "NotFound", Answered: true}
	}
	if input.Summary.NotFoundAnswers == 1 && input.AttemptsInFlight > 0 {
		replacesSilentAttempt := input.IsTickerHedge && input.AttemptsInFlightWithinWindow == 0 && input.NotFoundHedges == 0
		if !replacesSilentAttempt {
			return relaycore.DecisionOutput{Action: relaycore.ActionStop, Reason: "NotFound"}
		}
	}

	// 3. LIMIT CHECKS
	//
	// A read whose failures are all faults held until another provider answers the same request
	// (DecisionInput.DecidingAttemptOpen) makes one attempt past these limits, its deciding attempt,
	// when a provider not yet asked could take it. Without it, a read every attempt of which met
	// such a fault ended unanswered before the next provider or tier was asked, so nothing was ever
	// counted against those providers and the read never reached one that serves it. The deciding
	// attempt's answer counts the held faults; if it fails alike, nothing is counted.
	if input.AttemptNumber >= p.config.MaxRetries {
		if p.decidingAttempt(input) {
			return relaycore.DecisionOutput{Action: relaycore.ActionRetry, Reason: relaycore.DecisionReasonDecidingAttempt}
		}
		return relaycore.DecisionOutput{Action: relaycore.ActionStop, Reason: "MaxRetriesReached", AtLimit: true}
	}
	if input.IsBatch && p.config.DisableBatchRetry && !rateLimitRetrySafe {
		return relaycore.DecisionOutput{Action: relaycore.ActionStop, Reason: "BatchDisabled"}
	}

	// 4. RESULT CHECKS — epoch mismatch always retries
	if input.Summary.HasEpochMismatch && input.Summary.SuccessCount == 0 {
		return relaycore.DecisionOutput{Action: relaycore.ActionRetry, Reason: "EpochMismatch"}
	}

	// Step 5 only applies to post-relay retry decisions (gotResults path).
	// Ticker hedges skip it — the old retryCondition() never checked error
	// tolerance, only mode/limits/unsupported.
	//
	// A "hash computation failed" stop used to sit here, fed by the request's raw hash. A
	// JSON-RPC batch has no such hash (WontCalculateBatchHash), so once an attempt had
	// completed every batch stopped here under that reason: --disable-batch-request-retry=false
	// changed nothing, and the rate-limit carve-out in step 3 could skip the BatchDisabled stop
	// but never reach a retry. Whether a batch retries is decided by IsBatch and the flag above,
	// nowhere else (MAG-4242).
	if !input.IsTickerHedge {
		// 5. ERROR TOLERANCE
		totalErrors := input.Summary.NodeErrors + input.Summary.SpecialNodeErrors + input.Summary.ProtocolErrors
		if totalErrors > p.config.RelayRetryLimit {
			if p.decidingAttempt(input) {
				return relaycore.DecisionOutput{Action: relaycore.ActionRetry, Reason: relaycore.DecisionReasonDecidingAttempt}
			}
			return relaycore.DecisionOutput{Action: relaycore.ActionStop, Reason: "ErrorToleranceExceeded", AtLimit: true}
		}
	}

	// 6. DEFAULT: RETRY
	//
	// A retry re-sends the SAME request to a different endpoint. It does not rewrite it.
	//
	// This used to add the archive extension on attempt 1 and take it off again on attempt 2,
	// keyed on the attempt number and nothing else. That came from a network where a
	// misclassified historical request was cheap to paper over by forcing archive and seeing
	// what happened. It does not hold here: the spec's own archive rule
	// (extensionslib.ArchiveParserRule) already decides whether a request needs archive, and it
	// decides on attempt 0, from the requested block. A historical request whose block the parser
	// can read is therefore ALREADY on an archive endpoint before any retry exists, and the
	// upgrade fired on requests that rule had just judged non-archive — including plain `latest`
	// reads, which no reading of "archive" covers.
	//
	// The rule can only judge a block it can read. Two kinds of request parse to NOT_APPLICABLE,
	// never reach it, and lose their only automatic route to archive with this removal:
	//   - methods that name a block or transaction by hash (eth_getTransactionReceipt,
	//     debug_traceTransaction, trace_transaction, block_by_hash, ...), whose spec parsing is
	//     DEFAULT/latest;
	//   - EIP-1898 block objects, {"blockHash": ...} AND {"blockNumber": ...}, on eth_call,
	//     eth_getBalance, eth_getStorageAt, eth_getTransactionCount, eth_getCode and eth_getProof.
	// A rule.block change cannot fix either. For the forms that name a hash, the caller sends
	// `router-extension: archive`: by product decision (MAG-4142) that header is the supported
	// route and no automatic one is planned. The {"blockNumber": ...} form is a parser fix (MAG-4758).
	//
	// Adding it anyway inverted the retry: the extension filter dropped every endpoint without
	// archive, so one failed attempt narrowed a five-endpoint pool to whichever single endpoint
	// declared the addon — skipping healthy untried endpoints, reaching into the backup tier,
	// and charging the archive CU multiplier for a request that was never archive.
	//
	// So a misclassified block height is now fixed where it is made — in the spec's rule.block
	// threshold for that chain — and not compensated for once per request by spending a retry.
	return relaycore.DecisionOutput{Action: relaycore.ActionRetry, Reason: "Default"}
}

// decidingAttempt reports whether a request stopped at its limits makes its deciding attempt
// instead: the state machine opened it (DecisionInput.DecidingAttemptOpen), the decision follows a
// completed attempt rather than a hedge, no other attempt of the request is still out, and the
// request is not a batch with batch retries off. Cross-validation, pinned requests and writes stop
// before the limits are read.
//
// A stop with an attempt still out does not end the request: it waits for that attempt, which may
// still answer, and decides again when it comes back. A deciding attempt made beside it would end
// the request one attempt window later and cut that attempt off.
func (p *Policy) decidingAttempt(input relaycore.DecisionInput) bool {
	return input.DecidingAttemptOpen && !input.IsTickerHedge && input.AttemptsInFlight == 0 &&
		!(input.IsBatch && p.config.DisableBatchRetry)
}

// OnSendRelayResult handles pre-relay send decisions. Called from the state machine's
// batchUpdate case. Merges DP#11 (circuit breaker) and DP#12 (batch send retry).
func (p *Policy) OnSendRelayResult(err error, isPairingListEmpty bool, selection relaycore.Selection) relaycore.SendResult {
	if err == nil {
		p.consecutiveBatchErrors = 0
		p.consecutivePairingErrors = 0
		return relaycore.SendSuccess
	}

	// CrossValidation cannot meaningfully retry at the batch level — the
	// SendRetry path forces NumOfProviders=1, which silently violates the
	// user's quorum requirement and lets a generic "failed relay,
	// insufficient results" error mask the precise cause (e.g. consistency-
	// filter shortfall). Stop immediately so the original err is what the
	// state machine surfaces, mirroring the CrossValidation short-circuit
	// at the top of Decide.
	if selection == relaycore.CrossValidation {
		return relaycore.SendStop
	}
	// A selection error that names the pin is terminal within this request (MAG-4123): the pinned
	// upstream is unknown, blocked, busy, or too far behind the chain tip, and a resend of the same
	// pinned request changes none of that. Stop now, before a resend could run selection without
	// the pin, and without SendRelayAttempts identical refusals first. This also covers a plain
	// router-select-provider: nothing has been dispatched, so its resend would keep the pin and be
	// refused again; the outcome is the same, only sooner.
	if relaycore.PinnedUpstreamUnservable(err) {
		return relaycore.SendStop
	}

	p.consecutiveBatchErrors++

	// Circuit breaker
	if p.config.EnableCircuitBreaker && isPairingListEmpty {
		p.consecutivePairingErrors++
		if p.consecutivePairingErrors >= p.config.CircuitBreakerThreshold {
			return relaycore.SendStop
		}
	} else if p.config.EnableCircuitBreaker {
		p.consecutivePairingErrors = 0
	}

	// Batch send retry limit
	if p.consecutiveBatchErrors > p.config.SendRelayAttempts {
		return relaycore.SendStop
	}

	return relaycore.SendRetry
}

// GetConsecutiveBatchErrors returns the current consecutive batch error count (for logging).
func (p *Policy) GetConsecutiveBatchErrors() int {
	return p.consecutiveBatchErrors
}
