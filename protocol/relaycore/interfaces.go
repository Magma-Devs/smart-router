package relaycore

import (
	"context"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// RelayStateMachine interface for managing relay state
type RelayStateMachine interface {
	GetProtocolMessage() chainlib.ProtocolMessage
	GetDebugState() bool
	GetRelayTaskChannel() (chan RelayStateSendInstructions, error)
	UpdateBatch(err error)
	GetSelection() Selection
	GetCrossValidationParams() *common.CrossValidationParams // nil for Stateless/Stateful, non-nil for CrossValidation
	GetUsedProviders() *routersession.UsedProviders
	SetResultsChecker(resultsChecker ResultsCheckerInf)
}

// ResultsCheckerInf interface for checking results
type ResultsCheckerInf interface {
	WaitForResults(ctx context.Context) error
	HasRequiredNodeResults(tries int) (bool, int)
	GetResultsSummary() ResultsSummary
	// CrossValidationMissingOnlyGroups reports whether a cross-validation request should stop at its attempt
	// window: some response hash has reached the agreement threshold without satisfying the quorum rule, and
	// only providers of under-staffed groups, still silent, could complete a quorum on any hash.
	CrossValidationMissingOnlyGroups() bool
}

// MetricsInterface for relay processor metrics
type MetricsInterface interface {
	SetRelayNodeErrorMetric(chainId string, apiInterface string, providerAddress string, method string)
	// SetRelayNodeResultMetric counts a client read the provider answered with a result: the
	// answers handleResponse does not meter as node errors, less the ones that are not reads.
	SetRelayNodeResultMetric(chainId string, apiInterface string, providerAddress string, method string)
	// SetProviderRefusalMetric counts a reply in which the provider refused the router itself: HTTP
	// 401, 402 or 403 (MAG-5248 item 1).
	SetProviderRefusalMetric(chainId string, apiInterface string, providerAddress string, status int)
}

// ChainIdAndApiInterfaceGetter interface
type ChainIdAndApiInterfaceGetter interface {
	GetChainIdAndApiInterface() (string, string)
}

// NodeErrorRecorder is implemented by a ChainIdAndApiInterfaceGetter that keeps the router's own
// count of node errors (RelayErrorTally, MAG-4718). handleResponse records each node error it
// meters through it, beside the metric rather than inside it. It is given the request, not a
// method name, so the recorder names the request as its other debug routes do (MAG-5422).
type NodeErrorRecorder interface {
	RecordNodeError(chainID, apiInterface, providerAddress string, protocolMessage chainlib.ProtocolMessage)
}

// RelayStateSendInstructions struct for relay instructions
type RelayStateSendInstructions struct {
	Analytics      *metrics.RelayMetrics
	Err            error
	Done           bool
	RelayState     *RelayState
	NumOfProviders int
	// StopReason is why the state machine stopped ("Stateful", "MaxRetriesReached", …), carried
	// on the Done instruction so the request's final log line can say why there was no further
	// attempt. Empty on a non-Done instruction.
	StopReason string
	// DecidingAttempt marks the instruction that sends a read's deciding attempt
	// (DecidingAttemptGate), so the relay path can tell that dispatch from every other one.
	DecidingAttempt bool
	// BudgetEnds is when the request's budget ends, the state machine's processing deadline, on
	// every instruction that sends: the end of the router's own budget, or a gRPC caller's own
	// deadline when that comes first. A copy goes out only within the router timeout (rulebook Part I
	// R-Q), and none after the caller's deadline, so the relay path sends none once it has passed
	// (MAG-6428). Zero when no end is known.
	BudgetEnds time.Time
	// SendBy is the last moment the copies of this instruction may go out with their whole attempt
	// window inside the router's own budget. A copy goes out only with its whole window inside the
	// router timeout, so the state machine asks for none after it, and the relay path sends none
	// later: neither when the instruction reaches it late, nor when the copy reaches the point where
	// it would leave late (ErrNoWindowLeft, MAG-6428).
	//
	// For a retry, a send repeated after a dispatch that reached no provider, and a read's deciding
	// attempt, it is the end of the router's budget less one attempt window (LastSendWithAWindow).
	// For a hedge it is the end of the last whole attempt window inside that budget, as the window
	// ticker's schedule counts them (LastHedgeOnTheSchedule): a hedge's fit is decided on the
	// schedule, not on the moment its tick arrives. Both are measured on the router's own budget,
	// not on a caller's earlier deadline: that deadline only ends the request (BudgetEnds), and a
	// copy it cuts counts against no one (common.CallerDeadlinePassed). Zero on the request's first
	// instruction, whose copies always go out, and when no window is known.
	SendBy time.Time
}

func (rssi *RelayStateSendInstructions) IsDone() bool {
	return rssi.Done || rssi.Err != nil
}

// BudgetSpent reports whether a budget that ends at ends had ended by now. A zero end never has.
func BudgetSpent(ends, now time.Time) bool {
	return !ends.IsZero() && !now.Before(ends)
}

// WindowFits reports whether a copy sent at now has its whole attempt window inside what is left of
// the request's budget, sendBy being the last moment it does. A window that ends exactly as the
// budget ends fits. A zero sendBy always fits.
func WindowFits(sendBy, now time.Time) bool {
	return sendBy.IsZero() || !now.After(sendBy)
}

// LastSendWithAWindow is the last moment a copy can go out with its whole attempt window inside a
// budget that ends at budgetEnds (RelayStateSendInstructions.SendBy). Zero, so any moment fits, when
// the end or the window is not known.
func LastSendWithAWindow(budgetEnds time.Time, window time.Duration) time.Time {
	if budgetEnds.IsZero() || window <= 0 {
		return time.Time{}
	}
	return budgetEnds.Add(-window)
}

// LastHedgeOnTheSchedule is the last moment a hedge can go out with its whole attempt window inside
// a budget of the given length that started at budgetStart, decided on the window ticker's schedule
// rather than on the moment a tick arrives (RelayStateSendInstructions.SendBy, MAG-6428).
//
// The ticker's k-th tick is due k windows after the start, and its copy's window is the (k+1)-th,
// so that copy fits when (k+1)·window ≤ budget. A tick arrives a moment after it is due, inside the
// (k+1)-th window, so it arrives at or before the end of the last whole window inside the budget,
// budgetStart + ⌊budget/window⌋·window, exactly when its copy fits. Read on the clock instead, the
// copy due as the budget's last whole window opens would never fit: its tick always arrives a moment
// after the budget's end less one window, so a budget of whole windows lost its last hedge. A tick
// late by less than one window cannot decline its copy here; one later than that is read as the next
// window's.
//
// Zero, so any moment fits, when the start or the window is not known.
func LastHedgeOnTheSchedule(budgetStart time.Time, budget, window time.Duration) time.Time {
	if budgetStart.IsZero() || window <= 0 {
		return time.Time{}
	}
	return budgetStart.Add(budget / window * window)
}

// RelaySenderInf is what the relay state machine needs from the router that owns it: the
// processing timeout for a message. It is all the state machine calls through this type.
//
// It used to also embed RelayParserInf (ParseRelay) and declare GetChainIdAndApiInterface.
// Neither was ever called through RelaySenderInf: the router calls ParseRelay on its concrete
// type, chainlib calls it through its own chainlib.RelaySender, and the relay processor reads
// the chain id through ChainIdAndApiInterfaceGetter (MAG-4243). Every sender mock implemented
// both for nothing. Implementations keep the methods; only the requirement is gone.
type RelaySenderInf interface {
	GetProcessingTimeout(chainMessage chainlib.ChainMessage) (processingTimeout time.Duration, relayTimeout time.Duration)
}

// ResultsSummary is pure data reported by the RelayProcessor for the policy engine.
type ResultsSummary struct {
	SuccessCount              int
	NodeErrors                int
	SpecialNodeErrors         int
	ProtocolErrors            int
	HasNonRetryableNodeError  bool // any node error with IsNonRetryable flag (umbrella — THE RETRY GATE)
	HasNodeCapabilityRefusal  bool // any node error that says the node does not serve this method: IsNodeCapability; on JSON-RPC and Tendermint RPC not a refusal of the router, an unknown reply or a refused request; on a REST read a 404, 405 or 501 only (refusesTheRequest)
	HasUnsupportedMethod      bool // subset of non-retryable, for caching decisions and zero-CU
	HasPermanentProtocolError bool // any non-retryable protocol error (excluding epoch mismatch)
	HasEpochMismatch          bool // any protocol error is epoch mismatch
	// OnlyRateLimited is true when at least one attempt failed and every failure so far was
	// an upstream rate limit: the one failure a batch of reads may be sent again after with batch
	// retries off. A write is never sent again, whatever its copies answered (MAG-5232).
	OnlyRateLimited bool
	// SlotAlreadyUsed is true when a failed copy's reply says the write's nonce or sequence is
	// already used (common.RelayResult.IsSlotAlreadyUsed; MAG-5593): this very transaction may be
	// what used it, so the write is not sent again, whatever else the copies answered, and even
	// when every one of them also read as a rate limit.
	SlotAlreadyUsed bool
	// NotFoundAnswers counts the node errors that answer a single read with a not-found the
	// not-found rule treats as the answer (rulebook R-F): a not-found row, a verdict that declares C3
	// not_found (common.IsNotFoundRow, MAG-5279), bitcoind's -5 transaction and block
	// not-found (common.IsNotFoundAnswer, MAG-4448), a null Sui transaction looked up by its digest
	// (MAG-4909 R23) and a JSON-RPC null for a block named by its number (MAG-5933), the last
	// two flagged by their sender (common.RelayResult.IsNotFoundAnswer). A batch of reads counts when
	// every element of its reply is such a not-found (common.JSONRPCBatchNotFound). The policy asks one
	// more provider after the first, then stops.
	NotFoundAnswers int
}

// Action represents the post-relay decision action.
type Action int

const (
	ActionRetry Action = iota
	ActionStop
)

// String makes Action readable in logs. Without it the retry decision line renders the
// bare iota — every entry read "action=0", which is worse than not logging it at all.
func (a Action) String() string {
	switch a {
	case ActionRetry:
		return "retry"
	case ActionStop:
		return "stop"
	default:
		return "unknown"
	}
}

// SendResult represents the pre-relay send result decision.
type SendResult int

const (
	SendSuccess SendResult = iota
	SendRetry
	SendStop
)

// DecisionOutput tells the state machine what to do.
//
// There is no mutation field: a retry re-sends the same request elsewhere, it does not rewrite
// it. See Policy.Decide for why the archive add/remove that used to live here is gone.
type DecisionOutput struct {
	Action Action
	Reason string
	// Answered is set on a stop whose request already has its answer, so it ends now rather than
	// waiting for an attempt still out: the not-found rule's second not-found (MAG-4448).
	Answered bool
	// AtLimit is set on a stop at the request's limits, its error tolerance or its attempt ceiling:
	// the one stop a deciding attempt may replace (DecisionInput.DecidingAttemptOpen).
	AtLimit bool
}

// DecisionInput is assembled by the state machine for the policy engine.
type DecisionInput struct {
	Selection     Selection
	AttemptNumber int
	IsBatch       bool
	Summary       ResultsSummary
	IsTickerHedge bool // true when called from ticker.C (hedge), false from gotResults (retry)
	// IsDefaultApi is true when the request names a method the spec does not list: the parser
	// forwarded it as a Default- API only because the spec cannot rule it out.
	IsDefaultApi bool
	// Pinned is true when the request is a strict pin (PinnedByDirectives): router-stickiness, or
	// router-select-provider without router-select-provider-allow-retry: true. A pinned request is
	// answered by that upstream or not at all: Decide never retries or hedges it on another one
	// (MAG-2280, MAG-4123). A sticky request for a method the session's provider has no url for in
	// its config is answered by the one provider selection hands it to, or not at all (MAG-5857). A
	// router-select-provider sent with the allow-retry header is not Pinned and keeps its failover
	// (MAG-5711).
	Pinned bool
	// AttemptsInFlight is how many of the request's attempts are still out: dispatched and not yet
	// released (UsedProviders.CurrentlyUsed). Once one attempt has answered not-found, an attempt
	// still out is the one more provider the not-found rule asks, so no other is sent (MAG-4448).
	AttemptsInFlight int
	// AttemptsInFlightWithinWindow is how many of those went out less than one attempt window ago,
	// by their dispatch time. An attempt out longer is silent: after a not-found, the ticker may send
	// one hedge in its place (MAG-4448).
	AttemptsInFlightWithinWindow int
	// NotFoundHedges is how many hedges the ticker has sent in place of a silent one more provider,
	// after a not-found (MAG-4448).
	NotFoundHedges int
	// DecidingAttemptOpen is true when the request may make one attempt past its limits, its deciding
	// attempt: the request's DecidingAttemptGate says every failure so far is a fault held until
	// another provider answers, that none has answered, and that a provider not yet asked could take
	// the request; and no deciding attempt has been made for it yet. The state machine asks the gate
	// only when a completed attempt's decision stops at the limits (DecisionOutput.AtLimit), and then
	// decides again with this set.
	DecidingAttemptOpen bool
}

// StopReasonDecidingAttemptUnanswered marks a read that answered its client because its deciding
// attempt had not answered within its attempt window. The read's own attempts had all failed, and
// the client gets what they returned. The deciding attempt is not cut off: it runs on to its own
// budget, detached from the read, and its outcome still settles the faults held for the read.
const StopReasonDecidingAttemptUnanswered = "DecidingAttemptUnanswered"

// DecisionReasonDecidingAttempt is the reason of the policy's retry that is a request's deciding
// attempt (DecisionInput.DecidingAttemptOpen).
const DecisionReasonDecidingAttempt = "DecidingAttempt"

// DecidingAttemptGate decides a read's deciding attempt: the one attempt past the request's limits
// a read may make when every failure so far is a fault held until another provider answers the same
// request. Such a read is counted by nothing if it ends at its limits, and the deciding attempt is
// the answer that settles it. The rpcsmartrouter layer puts one in the request's context
// (WithDecidingAttemptGate).
type DecidingAttemptGate interface {
	// Open reports whether the request may make its deciding attempt now. The state machine asks
	// it only when a completed attempt's decision stops at the limits.
	Open() bool
	// Aim is called once, just before the instruction that sends the deciding attempt
	// (RelayStateSendInstructions.DecidingAttempt), so it goes to a tier the request has not
	// reached when there is one: past primaries that would fail alike, to the backups.
	Aim()
}

type decidingAttemptGateKey struct{}

// WithDecidingAttemptGate gives a request's context its DecidingAttemptGate.
func WithDecidingAttemptGate(ctx context.Context, gate DecidingAttemptGate) context.Context {
	return context.WithValue(ctx, decidingAttemptGateKey{}, gate)
}

// decidingAttemptGateOf is the request's DecidingAttemptGate, nil when it has none.
func decidingAttemptGateOf(ctx context.Context) DecidingAttemptGate {
	if ctx == nil {
		return nil
	}
	gate, _ := ctx.Value(decidingAttemptGateKey{}).(DecidingAttemptGate)
	return gate
}

type notFoundAnswerHookKey struct{}

// WithNotFoundAnswerHook gives a request's context a hook its relay processor calls each time it
// stores a node error it counts as a not-found the not-found rule treats as the answer (rulebook
// R-F, ResultsSummary.NotFoundAnswers): read by the verdict the request's policy acts on, on every
// interface. The hook is given the provider that gave the not-found (the reply's
// ProviderInfo.ProviderAddress). The rpcsmartrouter layer settles the faults held for the read's
// other providers with it (MAG-6332). Once ctx is done the hook is not called: a reply the
// processor reads after the request ended (a later NodeResults) is counted, but settles nothing.
// Nor is it called for a request that itself carries the words of a row that reads a not-found
// (common.RequestCarriesNotFoundWords): a node may quote the request in its own error, so such a
// not-found settles nothing.
func WithNotFoundAnswerHook(ctx context.Context, hook func(provider string)) context.Context {
	return context.WithValue(ctx, notFoundAnswerHookKey{}, hook)
}

// notFoundAnswerHookOf is the request's not-found answer hook, nil when it has none.
func notFoundAnswerHookOf(ctx context.Context) func(provider string) {
	if ctx == nil {
		return nil
	}
	hook, _ := ctx.Value(notFoundAnswerHookKey{}).(func(provider string))
	return hook
}

// RelayPolicyInf is the interface that the policy engine must implement.
type RelayPolicyInf interface {
	Decide(input DecisionInput) DecisionOutput
	OnSendRelayResult(err error, isPairingListEmpty bool, selection Selection) SendResult
	GetConsecutiveBatchErrors() int
}

// StateMachineConfig configures behavior differences between Consumer and SmartRouter state machines
type StateMachineConfig struct {
	// EnableCircuitBreaker enables the PairingListEmptyError circuit breaker (SmartRouter only)
	EnableCircuitBreaker bool
	// CircuitBreakerThreshold is the number of consecutive pairing errors before tripping (default: 2)
	CircuitBreakerThreshold int
	// EnableTimeoutPriority enables priority timeout checks before each select case (SmartRouter only)
	EnableTimeoutPriority bool
	// MaxRetries is the maximum number of ticker relay retries
	MaxRetries int
	// SendRelayAttempts is the number of consecutive batch errors before giving up
	SendRelayAttempts int
	// CallerCVIgnoredReason names, for the debug line only, why a request's cross-validation headers
	// are ignored when forbidCallerCrossValidation is set. Empty reads as the operator's
	// forbid-caller-cv policy, which is the only way a CLIENT request reaches that branch. The
	// router's own internal relays set it, so a health check does not log a policy nobody wrote
	// (MAG-3746).
	CallerCVIgnoredReason string
}
