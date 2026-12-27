package relaycore

import (
	context "context"
	"errors"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	common "github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	routersession "github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
)

// UnifiedRelayStateMachine is the single state machine implementation used by both
// Consumer and SmartRouter. Behavior differences are controlled via StateMachineConfig.
// Retry decisions are centralized in the policy engine (RelayPolicyInf).
type UnifiedRelayStateMachine struct {
	ctx                   context.Context
	relaySender           RelaySenderInf
	resultsChecker        ResultsCheckerInf
	analytics             *metrics.RelayMetrics
	selection             Selection
	crossValidationParams *common.CrossValidationParams
	debugRelays           bool
	batchUpdate           chan error
	usedProviders         *routersession.UsedProviders
	relayState            []*RelayState
	protocolMessage       chainlib.ProtocolMessage
	relayStateLock        sync.RWMutex
	config                StateMachineConfig
	policy                RelayPolicyInf

	// stopReason is why the state machine stopped, carried out on the Done instruction so the
	// request's final line can report it. Written and read only on the state machine's own
	// goroutine; stopReasonLock guards it against a future caller off that goroutine.
	stopReason     string
	stopReasonLock sync.RWMutex

	// hedgePending records that the ticker has asked for a hedge whose dispatch has not yet been
	// reported back. HedgeCount is incremented when that dispatch SUCCEEDS rather than when the
	// ticker asks, because the two are not the same event: with an attempt in flight and the pool
	// empty, the ticker asks every window and every ask fails, which inflated the count by one per
	// window for the life of the request.
	//
	// pairingEmptyWarned keeps the "all providers exhausted" WARNING to the first time it is true
	// for a request. It is a fact about the request, not about the window, so repeating it once per
	// window says nothing new — roughly 180 identical lines on a 180s request.
	//
	// pendingStopReason holds a reason that was decided while attempts were STILL IN FLIGHT, so it
	// describes the dispatcher rather than the request's ending. It becomes the stop reason only if
	// the request goes on to end with nothing in flight — see recordStopReason and settleStopReason.
	//
	// All three are touched only from the select loop in GetRelayTaskChannel, which is a single
	// goroutine, so none needs a lock.
	hedgePending       bool
	pairingEmptyWarned bool
	pendingStopReason  string

	// attemptWindow is the request's attempt window, set when GetRelayTaskChannel starts, and
	// notFoundHedges counts the hedges the ticker sent in place of a silent one more provider after
	// a not-found (MAG-4448). Both are the select loop's, like the three above.
	attemptWindow  time.Duration
	notFoundHedges int

	// decidingAttemptMade records that the request has made its deciding attempt, the one attempt
	// past its limits the policy allows a read whose failures are all held faults
	// (DecisionInput.DecidingAttemptOpen). Once it is made, no other attempt is sent, hedges
	// included. The select loop's, like the fields above.
	decidingAttemptMade bool
	// decidingSendPending is set from the deciding attempt's instruction until its dispatch is
	// confirmed or the sends stop, so a send the policy repeats after a failed dispatch
	// (SendRetry) is still the deciding attempt: the failed one reached no provider.
	decidingSendPending bool

	// now is the clock the select loop reads to decide whether a further copy's attempt window fits
	// in what is left of the request's budget (windowFits); time.Now outside tests.
	now func() time.Time
}

// setStopReason records why the state machine is stopping. Last writer wins: a request that
// exhausts retries and then hits the processing timeout stopped for the timeout.
func (sm *UnifiedRelayStateMachine) setStopReason(reason string) {
	sm.stopReasonLock.Lock()
	defer sm.stopReasonLock.Unlock()
	sm.stopReason = reason
}

func (sm *UnifiedRelayStateMachine) getStopReason() string {
	sm.stopReasonLock.RLock()
	defer sm.stopReasonLock.RUnlock()
	return sm.stopReason
}

// stopReasonOr returns the recorded reason, falling back to a caller-supplied one. The deadline
// paths use it so a policy decision that already stopped the request — "Stateful", which is why
// there was no retry — survives the timeout that ends the wait.
func (sm *UnifiedRelayStateMachine) stopReasonOr(fallback string) string {
	if reason := sm.getStopReason(); reason != "" {
		return reason
	}
	return fallback
}

// relaysInFlight reports whether any attempt from this request is still running.
func (sm *UnifiedRelayStateMachine) relaysInFlight() bool {
	return sm.usedProviders != nil && sm.usedProviders.CurrentlyUsed() > 0
}

// recordStopReason records why there will be no further attempt — which is not the same claim as
// "the request is over", now that an attempt outlives the window that dispatched it.
//
// Every reason on these paths is decided while relays may still be running: the policy's own branch
// says so ("in-flight relays from earlier batches may still succeed"), and the circuit breaker's
// warning says so too ("relays already in flight may still answer"). A reason filed then describes
// the dispatcher, and it would take the slot the timeout needs — availability scoring blames an
// endpoint only on StopReasonProcessingTimeout, so a hung endpoint on a request that really did run
// out of budget would be forgiven because the pool had emptied, or the retries had run out, minutes
// earlier. That was harmless while an attempt died at its window, because "cannot start more" and
// "the request is over" were then the same instant.
//
// So it is held rather than dropped: if the last attempt finishes before the budget, this is still
// the honest reason and settleStopReason promotes it. If the budget expires first, the timeout is.
func (sm *UnifiedRelayStateMachine) recordStopReason(reason string) {
	if sm.relaysInFlight() {
		sm.pendingStopReason = reason
		return
	}
	sm.setStopReason(reason)
}

// settleStopReason names the request's stop reason at the one moment it is certainly over: the
// return condition, which fires only once nothing is in flight. A reason held back by
// recordStopReason is the right answer here and nowhere earlier.
func (sm *UnifiedRelayStateMachine) settleStopReason() string {
	if reason := sm.getStopReason(); reason != "" {
		return reason
	}
	if sm.pendingStopReason != "" {
		sm.setStopReason(sm.pendingStopReason)
	}
	return sm.getStopReason()
}

func NewUnifiedRelayStateMachine(
	ctx context.Context,
	usedProviders *routersession.UsedProviders,
	relaySender RelaySenderInf,
	protocolMessage chainlib.ProtocolMessage,
	analytics *metrics.RelayMetrics,
	debugRelays bool,
	config StateMachineConfig,
	policy RelayPolicyInf,
	// cvOverride, when non-nil, forces CrossValidation with these already-resolved params. The
	// rpcsmartrouter layer sets it from a per-method policy (it owns the policy resolver; relaycore
	// must not import it). nil => the header-driven decision below, which applies to stateless
	// methods only: a write routes as a write whatever headers arrive with it (MAG-3603).
	cvOverride *common.CrossValidationParams,
	// forbidCallerCrossValidation, when true, suppresses the caller-header-driven CrossValidation decision
	// for this method: the request's router-cross-validation-* headers are ignored entirely (not even
	// validated) and the method routes by its normal stateful/stateless category. It is what an operator
	// reaches for on a STATELESS method, since a write now ignores those headers on its own account
	// (MAG-3603) and needs no policy written for it. The rpcsmartrouter layer
	// sets it from a per-method `forbid-caller-cv` policy. It is moot when cvOverride != nil. One method
	// cannot carry both (Validate rejects that combination upstream), but a GraphQL request can bundle a
	// root whose policy mandates CV with a root whose policy forbids caller CV. Both arrive set, and the
	// mandate wins (MAG-4361).
	forbidCallerCrossValidation bool,
) (RelayStateMachine, error) {
	var selection Selection
	var cvParams *common.CrossValidationParams

	if cvOverride != nil {
		// Per-method policy forced cross-validation. Checked BEFORE the Stateful branch so a
		// policy-enabled method is never silently routed to Stateful (Finding A).
		selection = CrossValidation
		cvParams = cvOverride
		// The caller's groups narrow a policy's cross-validation too, unless the operator keeps the
		// caller's cross-validation headers out of this method.
		if !forbidCallerCrossValidation {
			groups, _, err := chainlib.CrossValidationGroups(protocolMessage)
			if err != nil {
				return nil, utils.FormatError("invalid cross-validation headers", err, utils.LogAttr("GUID", ctx))
			}
			if len(groups) > 0 {
				narrowed := *cvOverride
				narrowed.Groups = groups
				if !cvOverride.FromCallerHeaders {
					// The policy alone shaped the rest, so without the caller's groups the request
					// is the policy's (MAG-6223, common.CrossValidationParams.WithoutCallerHeaders).
					policyOnly := *cvOverride
					narrowed.FromCallerHeaders = true
					narrowed.WithoutCallerHeaders = &policyOnly
				}
				cvParams = &narrowed
			}
			// The caller's field is compared only where its own headers alone cross-validate the
			// request. Under an operator's policy it is ignored: a field every reply carries alike
			// ("jsonrpc") would make any replies agree, and the policy would check nothing (MAG-6645).
			if cvOverride.FromCallerHeaders && cvOverride.WithoutCallerHeaders == nil {
				field, _, err := chainlib.CrossValidationCompareField(protocolMessage)
				if err != nil {
					return nil, utils.FormatError("invalid cross-validation headers", err, utils.LogAttr("GUID", ctx))
				}
				if field != "" {
					compared := *cvParams
					compared.CompareField = field
					cvParams = &compared
				}
			}
		}
		utils.FormatDebug("[StateMachine] CrossValidation mode enabled (policy-resolved)",
			utils.LogAttr("maxParticipants", cvOverride.MaxParticipants),
			utils.LogAttr("agreementThreshold", cvOverride.AgreementThreshold),
			utils.LogAttr("minGroups", cvOverride.MinGroups),
			utils.LogAttr("GUID", ctx))
	} else if forbidCallerCrossValidation {
		// Operator policy forbids caller-driven CV for this method. Ignore any cross-validation headers
		// (deliberately disregarded, so they are not even parsed/validated) and route by the method's normal
		// category — exactly as if the request had sent no CV headers. This is what makes `forbid-caller-cv`
		// truly disable cross-validation for the method; without skipping the header read below, a caller
		// could still turn CV on via headers.
		reason := config.CallerCVIgnoredReason
		if reason == "" {
			reason = "forbidden by per-method policy"
		}
		utils.FormatDebug("[StateMachine] caller cross-validation headers ignored",
			utils.LogAttr("reason", reason),
			utils.LogAttr("GUID", ctx))
		if chainlib.GetStateful(protocolMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS {
			selection = Stateful
		} else {
			selection = Stateless
		}
	} else if chainlib.GetStateful(protocolMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS {
		// A method in the stateful category routes by that category, whatever the caller asked
		// for. Tested BEFORE the caller-header branch below, which it used to sit after — and
		// that ordering let two request headers turn a transaction submission into a
		// cross-validated one (MAG-3603).
		//
		// For a transaction submission, which is what the category is for, cross-validation
		// cannot succeed at all: the write is broadcast to the whole stateful tier, only the
		// first node can accept it, and every other node answers "already known" or "nonce too
		// low" — node errors, which never count as successes. The success count is stuck at one
		// while the caller asked for two or more to agree, so the threshold is unreachable and
		// the relay ended as HTTP 500 after the transaction had already gone to every node: a
		// caller told their transaction failed, with no hash to follow it by, for whom
		// resubmitting is the obvious next step and the one thing the write path exists to
		// prevent.
		//
		// The branch keys on the spec's stateful category, not on whether the method actually
		// broadcasts, so it is exactly as right as the spec. A read the spec marks stateful loses
		// caller-driven cross-validation here, and a submit the spec does not mark stateful still
		// takes the caller's headers. That is deliberate: the router already refuses an operator's
		// cross-validation policy on every stateful method (ValidateNoStatefulPolicies, which fails
		// closed), so keying on the category keeps one definition of the boundary instead of two
		// that can drift, and a narrower rule would need a signal the spec does not carry. A
		// mismark is the spec's to repair: the shipped lava-specs fixed the two known ones — the
		// cosmos REST tx encode, encode/amino, decode and simulate endpoints are stateful:0
		// (MAG-4034) and Aptos POST /transactions and /transactions/batch are stateful:1
		// (MAG-4035). The in-repo specs/ mirror predates both fixes.
		//
		// The operator-forced branch above stays ahead of this one: Finding A ordered it that
		// way. What keeps a policy override off a write is not that branch's own guard but the
		// skip in NewSmartRouterRelayStateMachineWithPolicy, which is where the caller's headers
		// would otherwise be resolved into one.
		selection = Stateful
	} else if crossValidationParams, headersPresent, err := protocolMessage.GetCrossValidationParameters(); headersPresent && err != nil {
		return nil, utils.FormatError("invalid cross-validation headers", err, utils.LogAttr("GUID", ctx))
	} else if groups, groupsPresent, err := chainlib.CrossValidationGroups(protocolMessage); groupsPresent && err != nil {
		return nil, utils.FormatError("invalid cross-validation headers", err, utils.LogAttr("GUID", ctx))
	} else if groupsPresent && !headersPresent {
		// Groups on a request that is not cross-validated: refused, so the caller never takes an
		// answer from any provider for one from the groups it named (MAG-6214).
		return nil, utils.FormatError("invalid cross-validation headers", chainlib.CrossValidationGroupsWithoutCrossValidationError(), utils.LogAttr("GUID", ctx))
	} else if field, fieldPresent, err := chainlib.CrossValidationCompareField(protocolMessage); fieldPresent && err != nil {
		return nil, utils.FormatError("invalid cross-validation headers", err, utils.LogAttr("GUID", ctx))
	} else if fieldPresent && !headersPresent {
		// A field to compare on a request that is not cross-validated: refused, so the caller never
		// takes one provider's answer for a compared one (MAG-6645).
		return nil, utils.FormatError("invalid cross-validation headers", chainlib.CrossValidationCompareFieldWithoutCrossValidationError(), utils.LogAttr("GUID", ctx))
	} else if headersPresent {
		selection = CrossValidation
		crossValidationParams.Groups = groups
		crossValidationParams.CompareField = field
		// The caller's headers alone cross-validate it: without them it would not be
		// (WithoutCallerHeaders stays nil; MAG-6223).
		crossValidationParams.FromCallerHeaders = true
		cvParams = &crossValidationParams
		utils.FormatDebug("[StateMachine] CrossValidation mode enabled",
			utils.LogAttr("maxParticipants", crossValidationParams.MaxParticipants),
			utils.LogAttr("agreementThreshold", crossValidationParams.AgreementThreshold),
			utils.LogAttr("GUID", ctx))
	} else {
		selection = Stateless
	}

	return &UnifiedRelayStateMachine{
		ctx:                   ctx,
		usedProviders:         usedProviders,
		relaySender:           relaySender,
		protocolMessage:       protocolMessage,
		analytics:             analytics,
		selection:             selection,
		crossValidationParams: cvParams,
		debugRelays:           debugRelays,
		batchUpdate:           make(chan error, config.MaxRetries),
		relayState:            make([]*RelayState, 0),
		config:                config,
		policy:                policy,
		now:                   time.Now,
	}, nil
}

func (sm *UnifiedRelayStateMachine) Initialized() bool {
	return sm.resultsChecker != nil
}

func (sm *UnifiedRelayStateMachine) SetResultsChecker(resultsChecker ResultsCheckerInf) {
	sm.resultsChecker = resultsChecker
}

func (sm *UnifiedRelayStateMachine) GetUsedProviders() *routersession.UsedProviders {
	return sm.usedProviders
}

func (sm *UnifiedRelayStateMachine) GetSelection() Selection {
	return sm.selection
}

func (sm *UnifiedRelayStateMachine) GetCrossValidationParams() *common.CrossValidationParams {
	return sm.crossValidationParams
}

func (sm *UnifiedRelayStateMachine) appendRelayState(nextState *RelayState) {
	sm.relayStateLock.Lock()
	defer sm.relayStateLock.Unlock()
	sm.relayState = append(sm.relayState, nextState)
}

func (sm *UnifiedRelayStateMachine) getLatestState() *RelayState {
	sm.relayStateLock.RLock()
	defer sm.relayStateLock.RUnlock()
	if len(sm.relayState) == 0 {
		return nil
	}
	return sm.relayState[len(sm.relayState)-1]
}

// stateTransition creates the next relay state.
//
// The next state carries the SAME protocol message as the one before it. A retry changes which
// endpoint serves the request, never what the request asks for — see Policy.Decide for why the
// archive add/remove that used to happen here is gone. Nothing here changes the routerKey, so
// MAG-2228's exclusion migration has nothing left to migrate at this site.
func (sm *UnifiedRelayStateMachine) stateTransition(relayState *RelayState) {
	var nextState *RelayState
	if relayState == nil {
		nextState = NewRelayState(sm.protocolMessage, 0, &ArchiveStatus{})
	} else {
		nextState = NewRelayState(sm.GetProtocolMessage(), relayState.GetStateNumber()+1, relayState.GetArchiveStatus())
	}
	sm.appendRelayState(nextState)
}

// getResultsSummary retrieves the ResultsSummary from the results checker.
func (sm *UnifiedRelayStateMachine) getResultsSummary() ResultsSummary {
	if sm.resultsChecker == nil {
		return ResultsSummary{}
	}
	return sm.resultsChecker.GetResultsSummary()
}

// signalReturnCondition hands the main loop a return reason without ever blocking.
//
// The loop reads returnCondition at most once and may already have left on another
// branch, so only the first signal can matter. A plain send from the third trigger in
// one burst parked its goroutine forever, pinning the whole state machine and the
// request it carries (MAG-3722).
func signalReturnCondition(returnCondition chan<- error, err error) {
	select {
	case returnCondition <- err:
	default:
	}
}

// buildDecisionInput assembles the DecisionInput for the policy engine.
func (sm *UnifiedRelayStateMachine) buildDecisionInput(isTickerHedge bool) DecisionInput {
	return DecisionInput{
		Selection:     sm.selection,
		AttemptNumber: sm.usedProviders.BatchNumber(),
		IsBatch:       sm.protocolMessage.IsBatch(),
		Summary:       sm.getResultsSummary(),
		IsTickerHedge: isTickerHedge,
		IsDefaultApi:  sm.protocolMessage.IsDefaultApi(),
		Pinned:        PinnedByDirectives(sm.protocolMessage.GetDirectiveHeaders()),
		// An attempt is released before its answer reaches the processor, so the one that just
		// answered is not counted here (MAG-4448).
		AttemptsInFlight:             sm.usedProviders.CurrentlyUsed(),
		AttemptsInFlightWithinWindow: sm.attemptsOutWithinWindow(time.Now()),
		NotFoundHedges:               sm.notFoundHedges,
	}
}

// decideAfterResults is the policy's decision after a completed attempt. A stop at the request's
// limits asks the request's DecidingAttemptGate, if the request has one and has not made its
// deciding attempt yet, whether it may make it now; if so the policy decides again with the
// deciding attempt open. The gate is asked at the limits only: it scans the session manager.
func (sm *UnifiedRelayStateMachine) decideAfterResults() DecisionOutput {
	input := sm.buildDecisionInput(false)
	output := sm.policy.Decide(input)
	if !output.AtLimit || sm.decidingAttemptMade {
		return output
	}
	summary := input.Summary
	if summary.NodeErrors+summary.SpecialNodeErrors+summary.ProtocolErrors == 0 {
		return output
	}
	gate := decidingAttemptGateOf(sm.ctx)
	if gate == nil || !gate.Open() {
		return output
	}
	input.DecidingAttemptOpen = true
	return sm.policy.Decide(input)
}

// attemptsOutWithinWindow counts the attempts still out that went out less than one attempt window
// before now, by their dispatch time. With no window known every attempt still out counts, so none
// is ever taken for silent.
func (sm *UnifiedRelayStateMachine) attemptsOutWithinWindow(now time.Time) int {
	stillOut := sm.usedProviders.CurrentlyUsedAddresses()
	if len(stillOut) == 0 || sm.attemptWindow <= 0 {
		return len(stillOut)
	}
	sentAt := map[string]time.Time{}
	for _, dispatch := range sm.usedProviders.Dispatches() {
		sentAt[dispatch.Provider] = dispatch.At // the latest dispatch of a provider wins
	}
	within := 0
	for _, provider := range stillOut {
		at, ok := sentAt[provider]
		if !ok || now.Sub(at) < sm.attemptWindow {
			within++
		}
	}
	return within
}

// PinnedByDirectives reports whether the request is a strict pin: answered by one upstream or not
// at all, never retried, hedged or rerouted by the consistency gate onto another one (MAG-2280,
// MAG-4123). Two ways in:
//
//   - router-stickiness, always. A sticky session that straddles two nodes is the false gap the
//     header exists to prevent, and the sticky-sessions docs promise "route to the session's node,
//     or fail". This holds whatever else the request sends, so adding router-select-provider, with
//     or without router-select-provider-allow-retry, to a sticky request can never make it leak.
//     A request for a method the session's provider has no url for in its config is answered by
//     the one provider selection hands it to, while the session keeps its node (MAG-5857).
//   - router-select-provider, unless the caller also sent router-select-provider-allow-retry: true
//     (SelectProviderAllowsRetry). The header names one upstream, so that upstream answers or the
//     request fails (MAG-5711). With the allow-retry header the selection is not a strict pin: the
//     named upstream gets the first attempt, and failover may use the rest of the pool.
//
// Read from the request's ORIGINAL headers: the pin is a property of the request, not of one
// attempt, and a message rebuilt for an archive toggle carries every directive header over
// (metadataFromDirectiveHeaders). It must also be read here, from headers, and not from what
// routersession selects on: routersession turns a cross-pod sticky claim into a selected provider,
// and the allow-retry header must never loosen that claim. For router-stickiness the presence of
// the header is what counts, as in resolvePinDirectives. A router-select-provider with an empty
// value names no upstream, and selection treats it as no selection at all, so it is not a pin:
// now that a selection is strict by default, calling it one would take the failover away from a
// request that chose nobody. A request that cross-validation overrides is not pinned in effect,
// so callers check the selection first.
func PinnedByDirectives(directiveHeaders map[string]string) bool {
	if _, sticky := directiveHeaders[common.STICKINESS_HEADER_NAME]; sticky {
		return true
	}
	return directiveHeaders[common.SELECT_PROVIDER_HEADER_NAME] != "" && !SelectProviderAllowsRetry(directiveHeaders)
}

// SelectProviderAllowsRetry reports whether the caller sent router-select-provider-allow-retry:
// true. Only the value "true" (any case) turns it on, unlike the presence-only
// router-force-cache-refresh: "false" must not silently mean yes. It only matters next to
// router-select-provider; alone it changes nothing, and it never loosens router-stickiness.
func SelectProviderAllowsRetry(directiveHeaders map[string]string) bool {
	return strings.EqualFold(strings.TrimSpace(directiveHeaders[common.SELECT_PROVIDER_ALLOW_RETRY_HEADER_NAME]), "true")
}

// PinnedUpstreamUnservable reports a selection error that names the pin: the pinned upstream is
// unknown, blocked, busy, or too far behind the chain tip (MAG-4123). Resending the same pinned
// request changes none of that, so the policy stops on it at once instead of after
// SendRelayAttempts identical refusals, and, for the consistency case, before a resend could run
// selection without the pin.
func PinnedUpstreamUnservable(err error) bool {
	return errors.Is(err, routersession.SelectedProviderUnavailableError) || errors.Is(err, routersession.SelectedProviderAlreadyFailedError)
}

func (sm *UnifiedRelayStateMachine) GetDebugState() bool {
	return sm.debugRelays
}

func (sm *UnifiedRelayStateMachine) GetProtocolMessage() chainlib.ProtocolMessage {
	latestState := sm.getLatestState()
	if latestState == nil {
		return sm.protocolMessage
	}
	return latestState.GetProtocolMessage()
}

// endOfRoadReason names why processingCtx ended, distinguishing our own budget expiring from the
// caller cancelling from outside.
//
// Both arrive here as a non-nil ctx.Err(), and both used to be labelled ProcessingTimeout. That
// label is what availability scoring reads to decide an endpoint "ran out of road" and may be
// blamed, so a websocket or gRPC client hanging up mid-request could record a failure against an
// endpoint that was healthy and still working. Only a genuine deadline earns the timeout label.
//
// A reason already recorded by the policy still wins over both — see stopReasonOr.
func (sm *UnifiedRelayStateMachine) endOfRoadReason(err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return sm.stopReasonOr(StopReasonProcessingTimeout)
	}
	return sm.stopReasonOr(StopReasonCallerGone)
}

// processingEndReason is endOfRoadReason for processingCtx once it has ended. processingCtx is bounded
// by the router's processing timeout and by the caller's own deadline, whichever is earlier. When the
// caller's grpc-timeout was the earlier one, the request ended from outside, as a hang-up does: it is
// not the budget running out, and no endpoint still working on it is blamed (rulebook D10).
//
// A write keeps the processing timeout's reading. Its deliveries are detached from the caller and run
// on after the request ends, until the router cuts them off (statefulDeliveryLinger in rpcsmartrouter),
// so the caller's deadline ends none of them. A delivery still silent at that cut-off is a hang, and
// the write's outcome is unknown, as before. A write whose caller hung up still stops as CallerGone.
//
// The request ends when its deadline passes, read from the clock (budgetEnded), even before
// processingCtx's own timer has run.
func (sm *UnifiedRelayStateMachine) processingEndReason(processingCtx context.Context) string {
	now := time.Now()
	if sm.selection != Stateful && common.CallerDeadlinePassed(processingCtx, now) {
		return sm.stopReasonOr(StopReasonCallerGone)
	}
	return sm.endOfRoadReason(budgetEnded(processingCtx, now))
}

// budgetEnded is the error the request's budget ended with, nil while it lasts: processingCtx's own
// error, or DeadlineExceeded once its deadline has passed and its timer has not closed it yet. That
// timer can run a moment after the deadline, after the attempt-window ticker due at the same moment
// has already fired. In that gap the context still reads as live, and an attempt asked for then went
// out after the budget (MAG-6428). The clock decides, as it does for the caller's own deadline
// (common.CallerDeadlinePassed).
func budgetEnded(processingCtx context.Context, now time.Time) error {
	if err := processingCtx.Err(); err != nil {
		return err
	}
	if deadline, ok := processingCtx.Deadline(); ok && BudgetSpent(deadline, now) {
		return context.DeadlineExceeded
	}
	return nil
}

// windowFits reports whether a copy the select loop asks for now has its whole attempt window inside
// what is left of the request's budget, sendBy being the last moment it does (WindowFits, MAG-6428).
func (sm *UnifiedRelayStateMachine) windowFits(sendBy time.Time) bool {
	return WindowFits(sendBy, sm.now())
}

// checkAndHandleTimeout checks if processingCtx has expired and handles cleanup if so.
func (sm *UnifiedRelayStateMachine) checkAndHandleTimeout(
	processingCtx context.Context,
	relayTaskChannel chan RelayStateSendInstructions,
	processingTimeout time.Duration,
	location string,
) bool {
	ended := budgetEnded(processingCtx, time.Now())
	if ended == nil {
		return false
	}

	userData := sm.GetProtocolMessage().GetUserData()
	utils.FormatWarning("Relay processing timeout expired",
		nil,
		utils.LogAttr("location", location),
		utils.LogAttr("processingTimeout", processingTimeout),
		utils.LogAttr("dappId", userData.DappId),
		utils.LogAttr("consumerIp", userData.ClientIp),
		utils.LogAttr("api", sm.GetProtocolMessage().GetApi().Name),
		utils.LogAttr("GUID", sm.ctx),
		utils.LogAttr("batchNumber", sm.usedProviders.BatchNumber()),
		utils.LogAttr("consecutiveBatchErrors", sm.policy.GetConsecutiveBatchErrors()),
	)

	relayTaskChannel <- RelayStateSendInstructions{Err: ended, Done: true, StopReason: sm.processingEndReason(processingCtx)}
	return true
}

func (sm *UnifiedRelayStateMachine) GetRelayTaskChannel() (chan RelayStateSendInstructions, error) {
	if !sm.Initialized() {
		return nil, utils.FormatError("UnifiedRelayStateMachine was not initialized properly", nil)
	}

	relayTaskChannel := make(chan RelayStateSendInstructions, 1)
	go func() {
		gotResults := make(chan bool, 1)
		processingTimeout, relayTimeout := sm.relaySender.GetProcessingTimeout(sm.GetProtocolMessage())
		if sm.debugRelays {
			utils.FormatDebug("Relay initiated with the following timeout schedule", utils.LogAttr("processingTimeout", processingTimeout), utils.LogAttr("attemptWindow", relayTimeout), utils.LogAttr("GUID", sm.ctx))
		}
		// The router's budget, the window ticker's schedule and every window check are measured from
		// this one start (MAG-6428).
		budgetStart := time.Now()
		routerBudgetEnds := budgetStart.Add(processingTimeout)
		processingCtx, processingCtxCancel := context.WithDeadline(sm.ctx, routerBudgetEnds)
		defer processingCtxCancel()
		// Carried on every instruction that sends, so the relay path sends no copy once it has passed:
		// the router's budget's end, or a gRPC caller's own deadline when that comes first.
		budgetEnds, _ := processingCtx.Deadline()
		// Every copy after the first goes out only with its whole attempt window inside the router's
		// budget (MAG-6428). A retry, a repeated send and the deciding attempt are decided on the
		// clock: none is asked for after sendBy (windowFits). A hedge is decided on the ticker's
		// schedule: none is asked for after hedgeSendBy, the end of the last whole window inside the
		// budget (LastHedgeOnTheSchedule). Both are measured on the router's own budget, not on a
		// caller's earlier deadline: that deadline only ends the request, and a copy it cuts counts
		// against no one (common.CallerDeadlinePassed). Read on it, a caller that allows no more than
		// one window would get no retry even after a first attempt that failed at once. The first
		// attempt always goes out: the budget is never shorter than one window
		// (common.GetTimeoutForProcessing).
		sendBy := LastSendWithAWindow(routerBudgetEnds, relayTimeout)
		hedgeSendBy := LastHedgeOnTheSchedule(budgetStart, processingTimeout, relayTimeout)

		readResultsFromProcessor := func() {
			utils.FormatTrace("[StateMachine] Waiting for results", utils.LogAttr("batch", sm.usedProviders.BatchNumber()), utils.LogAttr("GUID", sm.ctx))
			sm.resultsChecker.WaitForResults(processingCtx)
			metRequiredNodeResults, _ := sm.resultsChecker.HasRequiredNodeResults(sm.usedProviders.BatchNumber())
			gotResults <- metRequiredNodeResults
		}
		go readResultsFromProcessor()
		returnCondition := make(chan error, 1)
		// retriesAfterAnswers counts the retries decided after an attempt came back (the gotResults
		// arm). A return check armed before one of them stands down: that retry's attempt may not be
		// selected yet, so neither the batch number nor CurrentlyUsed shows it. A stop with an attempt
		// still out can be followed by such a retry: the not-found rule's stop while the one more
		// provider is out is, when that provider fails without answering (MAG-4448). The check it had
		// armed then ended the request while the retry was being dispatched. The ticker's hedges are
		// not counted, so a window shorter than the check's wait cannot keep the check from firing.
		var retriesAfterAnswers atomic.Int64
		validateReturnCondition := func(err error, retriesOnStop int64) {
			batchOnStart := sm.usedProviders.BatchNumber()
			time.Sleep(15 * time.Millisecond)
			utils.FormatTrace("[StateMachine] validating return condition", utils.LogAttr("batch", sm.usedProviders.BatchNumber()), utils.LogAttr("GUID", sm.ctx))
			if batchOnStart == sm.usedProviders.BatchNumber() && retriesOnStop == retriesAfterAnswers.Load() && sm.usedProviders.CurrentlyUsed() == 0 {
				utils.FormatTrace("[StateMachine] return condition triggered", utils.LogAttr("batch", sm.usedProviders.BatchNumber()), utils.LogAttr("err", err), utils.LogAttr("GUID", sm.ctx))
				signalReturnCondition(returnCondition, err)
			}
		}

		// noWindowLeft is the loop's answer when the copy it would ask for next would go out with less
		// than one attempt window of the budget left: it asks for none, names NoWindowLeft as the reason
		// there is no further attempt, and lets the request end as soon as nothing is in flight, with the
		// best reply so far (MAG-6428). A copy still out keeps the request waiting until it answers or
		// the budget ends, and the budget is then what the request stopped for (recordStopReason).
		noWindowLeft := func(err error) {
			utils.FormatDebug("[StateMachine] less than one attempt window of the request's budget is left, sending no further copy",
				utils.LogAttr("GUID", sm.ctx),
				utils.LogAttr("attemptWindow", relayTimeout),
				utils.LogAttr("batch", sm.usedProviders.BatchNumber()),
			)
			sm.recordStopReason(StopReasonNoWindowLeft)
			go validateReturnCondition(err, retriesAfterAnswers.Load())
		}

		// initialize relay state
		sm.stateTransition(nil)

		// Determine number of providers for initial batch
		var numProviders int
		if sm.selection == CrossValidation && sm.crossValidationParams != nil {
			numProviders = sm.crossValidationParams.MaxParticipants
		} else {
			numProviders = 1
		}

		// Send First Message
		relayTaskChannel <- RelayStateSendInstructions{
			Analytics:      sm.analytics,
			RelayState:     sm.getLatestState(),
			NumOfProviders: numProviders,
			BudgetEnds:     budgetEnds,
		}

		// relayTimeout is the attempt WINDOW: when to dispatch another endpoint. It no longer also
		// kills the attempt in flight, so this genuinely hedges rather than replaces.
		//
		// time.NewTicker panics on a non-positive interval, and nothing recovers a panic in this
		// goroutine: it ends the process, for every request on it (MAG-3600). GetRelayTimeout never
		// returns one, but the window arrives through an interface, so the line is held here too.
		// A window that means nothing means no hedging, not a crash and not a hedge storm.
		if relayTimeout <= 0 {
			utils.FormatWarning("[StateMachine] non-positive attempt window, this relay will not hedge", nil,
				utils.LogAttr("attemptWindow", relayTimeout),
				utils.LogAttr("GUID", sm.ctx),
			)
			relayTimeout = time.Duration(math.MaxInt64) // never fires within the request
		}
		sm.attemptWindow = relayTimeout
		startNewBatchTicker := time.NewTicker(relayTimeout)
		defer startNewBatchTicker.Stop()

		// decidingDeadline fires one attempt window after the deciding attempt is sent: the wait
		// a normal attempt gets before a hedge goes out. Nil, so never selected, until then.
		var decidingDeadline <-chan time.Time
		var decidingTimer *time.Timer
		defer func() {
			if decidingTimer != nil {
				decidingTimer.Stop()
			}
		}()

		// sendErr is the error of the latest dispatch the relay path reported, nil once one went out. A
		// copy the relay path then sends none of ends the request with it, as the SendRetry arm's own
		// decline ends it with the error of the dispatch it would have repeated.
		var sendErr error

		// declineCopy is the loop's answer to a copy that will not go out because less than one attempt
		// window of the budget is left (MAG-6428). A hedge the ticker asked for, or the deciding
		// attempt, is then never sent, so it is neither counted as sent nor waited for.
		declineCopy := func(err error) {
			sm.hedgePending = false
			if sm.decidingSendPending {
				sm.decidingSendPending = false
				if decidingTimer != nil {
					decidingTimer.Stop()
				}
				decidingDeadline = nil
			}
			noWindowLeft(err)
		}

		// Start the relay state machine
		for {
			// SmartRouter: Priority check for processing timeout before select
			if sm.config.EnableTimeoutPriority {
				if sm.checkAndHandleTimeout(processingCtx, relayTaskChannel, processingTimeout, "priority_check") {
					return
				}
			}

			select {
			case err := <-sm.batchUpdate:
				if errors.Is(err, ErrNoWindowLeft) {
					// The relay path sent no copy of the last instruction: by the time the copy could go
					// out, the budget had ended or less than one attempt window of it was left (MAG-6428).
					// No send failed, so the policy is not asked and no send attempt is spent.
					if sm.config.EnableTimeoutPriority && sm.checkAndHandleTimeout(processingCtx, relayTaskChannel, processingTimeout, "batchUpdate_no_window") {
						return
					}
					declineCopy(sendErr)
					continue
				}
				sendErr = err
				isPairingListEmpty := err != nil && errors.Is(err, routersession.PairingListEmptyError)
				result := sm.policy.OnSendRelayResult(err, isPairingListEmpty, sm.selection)

				switch result {
				case SendSuccess:
					sm.decidingSendPending = false
					// An attempt actually went out. If the ticker asked for this one, that is a
					// hedge that fired, and the only point at which counting it is truthful.
					if sm.hedgePending {
						sm.hedgePending = false
						if sm.analytics != nil {
							sm.analytics.HedgeCount++
						}
					}
				case SendStop:
					// This arm stops without consulting the policy, so it names its own reason:
					// Decide never runs here, and the field would otherwise be blank on exactly
					// the exhaustion cases an operator reads the line to understand.
					if isPairingListEmpty && sm.config.EnableCircuitBreaker {
						// "Exhausted" describes the dispatcher, not the endpoints: the pool is empty
						// because every provider is already busy on this request. recordStopReason
						// holds it back while that is true, so it cannot take the slot the timeout
						// needs for availability scoring.
						// Read once: the log is the evidence for this decision, so it has to report
						// the value the decision actually used.
						stillInFlight := sm.usedProviders.CurrentlyUsed()
						sm.recordStopReason("AllProvidersExhausted")
						// Once per request, not once per window. The ticker keeps asking for a hedge
						// while an attempt is in flight, and every ask lands here; repeats carry no new
						// information, so they are trace. The first is debug: the request's relay_end
						// records the stop as stop_reason AllProvidersExhausted, and the fleet Loki
						// counts it from there (smartrouter_relay_errors).
						if sm.pairingEmptyWarned {
							utils.FormatTrace("[StateMachine] circuit breaker: pool still empty",
								utils.LogAttr("GUID", sm.ctx),
								utils.LogAttr("stillInFlight", stillInFlight),
							)
						} else {
							sm.pairingEmptyWarned = true
							utils.FormatDebug("Circuit breaker: all providers exhausted, stopping new attempts — relays already in flight may still answer",
								utils.LogAttr("GUID", sm.ctx),
								utils.LogAttr("batchNumber", sm.usedProviders.BatchNumber()),
								utils.LogAttr("stillInFlight", stillInFlight),
							)
						}
					} else if PinnedUpstreamUnservable(err) {
						// A pinned request whose upstream cannot take it: unknown, blocked, busy, or too far
						// behind the chain tip (MAG-4123). The policy stops at once; nothing was sent.
						sm.recordStopReason("PinnedProviderUnavailable")
					} else if sm.usedProviders.BatchNumber() == 0 && sm.policy.GetConsecutiveBatchErrors() == sm.config.SendRelayAttempts+1 {
						sm.recordStopReason("FirstMessageFailed")
						utils.FormatWarning("Failed Sending First Message", err, utils.LogAttr("consecutive errors", sm.policy.GetConsecutiveBatchErrors()), utils.LogAttr("GUID", sm.ctx))
					} else {
						sm.recordStopReason("BatchSendFailed")
					}
					// The request is ending; a hedge the ticker asked for will never go out.
					sm.hedgePending = false
					sm.decidingSendPending = false
					go validateReturnCondition(err, retriesAfterAnswers.Load())
				case SendRetry:
					if sm.config.EnableTimeoutPriority {
						if sm.checkAndHandleTimeout(processingCtx, relayTaskChannel, processingTimeout, "batchUpdate_error") {
							return
						}
					}
					if sm.windowFits(sendBy) {
						utils.FormatTrace("[StateMachine] batchUpdate - send retry", utils.LogAttr("batch", sm.usedProviders.BatchNumber()), utils.LogAttr("GUID", sm.ctx))
						relayTaskChannel <- RelayStateSendInstructions{RelayState: sm.getLatestState(), NumOfProviders: 1, DecidingAttempt: sm.decidingSendPending, BudgetEnds: budgetEnds, SendBy: sendBy}
					} else {
						// The send is not repeated: its copy would go out with less than one attempt
						// window of the budget left (MAG-6428).
						declineCopy(err)
					}
				}

			case success := <-gotResults:
				utils.FormatTrace("[StateMachine] success := <-gotResults", utils.LogAttr("batch", sm.usedProviders.BatchNumber()), utils.LogAttr("GUID", sm.ctx))
				if success {
					utils.FormatTrace("[StateMachine] successfully sent message", utils.LogAttr("GUID", sm.ctx))
					relayTaskChannel <- RelayStateSendInstructions{Done: true, StopReason: "Success"}
					return
				}

				if sm.config.EnableTimeoutPriority {
					if sm.checkAndHandleTimeout(processingCtx, relayTaskChannel, processingTimeout, "gotResults_retry") {
						return
					}
				}

				output := sm.decideAfterResults()
				// Each retry and its batch are in the relay's relay_end (attempts[].batch,
				// stop_reason), which is written at every level.
				utils.FormatDebug("[StateMachine] policy.Decide",
					utils.LogAttr("GUID", sm.ctx),
					utils.LogAttr("action", output.Action),
					utils.LogAttr("reason", output.Reason),
					utils.LogAttr("batchNumber", sm.usedProviders.BatchNumber()),
				)

				// The request has its answer (the not-found rule's second not-found): it ends now, as
				// on a success, and an attempt still out is cut off rather than waited for.
				if output.Action == ActionStop && output.Answered {
					sm.setStopReason(output.Reason)
					relayTaskChannel <- RelayStateSendInstructions{Done: true, StopReason: output.Reason}
					return
				}

				switch {
				case output.Action == ActionRetry && !sm.windowFits(sendBy):
					// The retry, the deciding attempt included, would go out with less than one attempt
					// window of the budget left, so none is sent (MAG-6428). A read's held faults then
					// stay counted by nothing, as at its limits with no deciding attempt.
					noWindowLeft(nil)
				case output.Action == ActionRetry:
					if output.Reason == DecisionReasonDecidingAttempt {
						sm.decidingAttemptMade = true
						sm.decidingSendPending = true
						if gate := decidingAttemptGateOf(sm.ctx); gate != nil {
							gate.Aim()
						}
						decidingTimer = time.NewTimer(relayTimeout)
						decidingDeadline = decidingTimer.C
					}
					// A retry after a completed attempt, not a hedge. Clear any hedge the ticker asked
					// for and never got out, so this dispatch is not counted as that hedge firing.
					sm.hedgePending = false
					retriesAfterAnswers.Add(1)
					sm.stateTransition(sm.getLatestState())
					relayTaskChannel <- RelayStateSendInstructions{RelayState: sm.getLatestState(), NumOfProviders: 1, DecidingAttempt: output.Reason == DecisionReasonDecidingAttempt, BudgetEnds: budgetEnds, SendBy: sendBy}
				default:
					// Held back, not filed, while relays are still in flight — the same reason the
					// line below does not return immediately. One of them may still answer, and if
					// none does because the budget ran out, that timeout is what the request stopped
					// for and what availability scoring has to read.
					sm.recordStopReason(output.Reason)
					// Don't return immediately — in-flight relays from earlier batches
					// may still succeed. validateReturnCondition waits 15ms and checks
					// whether any relays are still CurrentlyUsed before concluding.
					go validateReturnCondition(nil, retriesAfterAnswers.Load())
				}
				go readResultsFromProcessor()

			case <-startNewBatchTicker.C:
				if sm.config.EnableTimeoutPriority {
					if sm.checkAndHandleTimeout(processingCtx, relayTaskChannel, processingTimeout, "ticker_retry") {
						return
					}
				}

				// Cross-validation never hedges, so for it the window means only this: the providers that
				// have not answered have had their turn. When the agreement count is met but not the
				// quorum, and only providers of under-staffed groups could still complete one, waiting on
				// them for the rest of the budget turned one quiet group into a fixed 30s stall on every
				// request. So stop here and let the final evaluation report the unmet quorum (MAG-3993).
				// While a provider from any other group could still complete a quorum, keep waiting.
				if sm.selection == CrossValidation && sm.resultsChecker != nil && sm.resultsChecker.CrossValidationMissingOnlyGroups() {
					utils.FormatDebug("[StateMachine] cross-validation stopped at the attempt window: agreement reached, but the providers from the missing groups have not answered",
						utils.LogAttr("GUID", sm.ctx),
						utils.LogAttr("attemptWindow", relayTimeout),
						utils.LogAttr("processingTimeout", processingTimeout),
					)
					relayTaskChannel <- RelayStateSendInstructions{Err: ErrCrossValidationGroupsQuiet, Done: true, StopReason: StopReasonCrossValidationGroupsQuiet}
					return
				}

				// After the deciding attempt nothing more is sent: it is the request's one attempt
				// past its limits, and a hedge beside it would be another. The request waits for it.
				if sm.decidingAttemptMade {
					continue
				}

				// A hedge too goes out only with its whole attempt window inside the router's budget,
				// decided on the ticker's schedule rather than on the moment this tick arrived
				// (LastHedgeOnTheSchedule, MAG-6428): the tick always arrives a moment after it was due,
				// and that moment must not decline a copy whose window ends as the budget ends. Once no
				// further window fits, the request waits for the copies already out.
				if !sm.windowFits(hedgeSendBy) {
					continue
				}

				input := sm.buildDecisionInput(true)
				output := sm.policy.Decide(input)
				if output.Action == ActionRetry {
					utils.FormatTrace("[StateMachine] ticker triggered", utils.LogAttr("batch", sm.usedProviders.BatchNumber()), utils.LogAttr("GUID", sm.ctx))
					// A hedge after a not-found while an attempt is still out replaces that silent one
					// more provider; the policy allows one (MAG-4448).
					if input.Summary.NotFoundAnswers > 0 && input.AttemptsInFlight > 0 {
						sm.notFoundHedges++
					}
					sm.stateTransition(sm.getLatestState())
					// The relay path holds the hedge to the same schedule where its copy would leave.
					relayTaskChannel <- RelayStateSendInstructions{RelayState: sm.getLatestState(), NumOfProviders: 1, BudgetEnds: budgetEnds, SendBy: hedgeSendBy}
					// Counted when the dispatch is confirmed, in the batchUpdate arm — asking for a
					// hedge is not the same as sending one.
					sm.hedgePending = true
				}

			case <-decidingDeadline:
				// The deciding attempt has not answered within its attempt window. The client gets
				// what the read's own attempts returned, now, and no hedge goes out in its place. The
				// deciding attempt itself runs on, detached from the read, to its own budget: its
				// answer, or its failure, still settles the faults held for the read.
				utils.FormatDebug("[StateMachine] the deciding attempt did not answer within its attempt window; the read answers its client",
					utils.LogAttr("GUID", sm.ctx),
					utils.LogAttr("attemptWindow", relayTimeout),
				)
				sm.setStopReason(StopReasonDecidingAttemptUnanswered)
				relayTaskChannel <- RelayStateSendInstructions{Done: true, StopReason: StopReasonDecidingAttemptUnanswered}
				return

			case returnErr := <-returnCondition:
				utils.FormatTrace("[StateMachine] returnErr := <-returnCondition", utils.LogAttr("batch", sm.usedProviders.BatchNumber()), utils.LogAttr("GUID", sm.ctx))
				// validateReturnCondition only fires with nothing in flight, so this is the moment a
				// reason held back by recordStopReason becomes the truth about the whole request.
				relayTaskChannel <- RelayStateSendInstructions{Err: returnErr, Done: true, StopReason: sm.settleStopReason()}
				return

			case <-processingCtx.Done():
				if sm.config.EnableTimeoutPriority {
					sm.checkAndHandleTimeout(processingCtx, relayTaskChannel, processingTimeout, "processingCtx_done_backup")
				} else {
					userData := sm.GetProtocolMessage().GetUserData()
					utils.FormatWarning("Relay Got processingCtx timeout", nil,
						utils.LogAttr("processingTimeout", processingTimeout),
						utils.LogAttr("dappId", userData.DappId),
						utils.LogAttr("consumerIp", userData.ClientIp),
						utils.LogAttr("protocolMessage.GetApi().Name", sm.GetProtocolMessage().GetApi().Name),
						utils.LogAttr("GUID", sm.ctx),
						utils.LogAttr("batchNumber", sm.usedProviders.BatchNumber()),
						utils.LogAttr("consecutiveBatchErrors", sm.policy.GetConsecutiveBatchErrors()),
					)
					relayTaskChannel <- RelayStateSendInstructions{Err: processingCtx.Err(), Done: true, StopReason: sm.processingEndReason(processingCtx)}
				}
				return
			}
		}
	}()
	return relayTaskChannel, nil
}

func (sm *UnifiedRelayStateMachine) UpdateBatch(err error) {
	sm.batchUpdate <- err
}
