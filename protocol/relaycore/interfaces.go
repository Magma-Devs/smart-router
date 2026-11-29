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
}

func (rssi *RelayStateSendInstructions) IsDone() bool {
	return rssi.Done || rssi.Err != nil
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
	HasNodeCapabilityRefusal  bool // any node error with IsNodeCapability: the node said it does not serve this request
	HasUnsupportedMethod      bool // subset of non-retryable, for caching decisions and zero-CU
	HasPermanentProtocolError bool // any non-retryable protocol error (excluding epoch mismatch)
	HasEpochMismatch          bool // any protocol error is epoch mismatch
	// OnlyRateLimited is true when at least one attempt failed and every failure so far was
	// an upstream rate limit — the one failure that is safe to retry even for a stateful
	// relay or a batch, because the upstream refused before executing anything.
	OnlyRateLimited bool
	// SlotAlreadyUsed is true when a failed copy's reply says the write's nonce or sequence is
	// already used (common.RelayResult.IsSlotAlreadyUsed; MAG-5593): this very transaction may be
	// what used it, so the write is not sent again, whatever else the copies answered, and even
	// when every one of them also read as a rate limit.
	SlotAlreadyUsed bool
	// NotFoundAnswers counts the node errors that answer a single read with a not-found the
	// not-found rule treats as the answer (common.IsNotFoundAnswer; rulebook R-F, MAG-4448). The
	// policy asks one more provider after the first, then stops.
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
	// answered by the upstream selection holds it to, or not at all: Decide never retries or hedges it
	// on another one (MAG-2280, MAG-4123). For a sticky request that upstream is the session's node for
	// the request's method: its pin, or its gap pin for a method the pinned provider has no url for
	// (MAG-5857). A router-select-provider sent with the allow-retry header is not Pinned and keeps its
	// failover (MAG-5711).
	Pinned bool
	// IsGraphQLWrite is true when the request is a GraphQL mutation (MAG-5122). It turns off the
	// Stateful rate-limit carve-out below: a GraphQL write is never re-sent, including when every
	// copy answered 429, because the interface's own clients treat one send as final and a second
	// send risks the double-spend this subtask exists to prevent. Every other interface keeps the
	// carve-out until MAG-5061 decides whether to remove it there too.
	IsGraphQLWrite bool
	// IsChainListWrite is true when the request is the chain's gRPC write on a chain whose list reads
	// each copy (MAG-5186, Sui). That list files a throttle as a rate limit the client retries after,
	// and the router never re-sends the write, so the carve-out is off for it as for a GraphQL write.
	IsChainListWrite bool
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
