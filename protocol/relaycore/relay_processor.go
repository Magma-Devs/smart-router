package relaycore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

type RelayProcessor struct {
	usedProviders                *routersession.UsedProviders
	responses                    chan *RelayResponse
	crossValidationParams        *common.CrossValidationParams // nil for Stateless/Stateful, non-nil for CrossValidation
	lock                         sync.RWMutex
	guid                         uint64
	selection                    Selection
	debugRelay                   bool
	allowSessionDegradation      uint32 // used in the scenario where extension was previously used.
	metricsInf                   MetricsInterface
	chainIdAndApiInterfaceGetter ChainIdAndApiInterfaceGetter
	ResultsManager
	RelayStateMachine
	// quorumMap tracks, per identical response hash, how many providers returned it and which distinct
	// cross-validation groups they span. Both must be updated together (in handleResponse) so the
	// diversity-aware early-exit cannot drift; see quorumStat.
	quorumMap                       map[[32]byte]*quorumStat
	currentQuorumEqualResults       int      // max count across hashes — kept for logging only, not for decisions
	statefulRelayTargets            []string // stores all providers that received a stateful relay
	crossValidationQueriedProviders []string // stores all providers that were queried for cross-validation (even if response not received)
	// crossValidationRelayDeadline is the latest batch's relay upper bound, stamped at launch:
	// launch time + relayTimeout + attemptBudget + the largest per-endpoint url.Timeout override (mirroring
	// LowerContextTimeoutWithDuration, the actual bound on each detached relay). The straggler
	// watcher uses it so its deadline neither undershoots a slow-RPC endpoint's legitimate late
	// response nor outlives the true bound (MAG-2187). Guarded by rp.lock.
	crossValidationRelayDeadline time.Time
	// crossValidationFailFastReason carries the structured reason for a request-time cross-validation
	// fail-fast (capacity/diversity checks that abort before any relay completes, so no RelayResult is
	// produced). It rides on the shared processor back to the caller, which synthesizes the
	// router-cross-validation-failure-reason header from it — the error returns are left byte-for-byte
	// unchanged so the state machine's PairingListEmptyError stop logic is unaffected. Guarded by rp.lock.
	crossValidationFailFastReason string
	// crossValidationProviderGroups maps each provider the request was sent to onto its group, folded like
	// quorumGroupOf, and crossValidationUnderstaffedGroups holds the groups smaller than the agreement
	// threshold. The dispatcher records both (SetCrossValidationGroupLayout). crossValidationAnswered
	// holds the providers whose response has been filed, success or error. The attempt-window check
	// reads all three to find who could still complete the quorum (MAG-3993). Guarded by rp.lock.
	crossValidationProviderGroups     map[string]string
	crossValidationUnderstaffedGroups map[string]struct{}
	crossValidationAnswered           map[string]struct{}
	// crossValidationConsensus is the delivered reply, kept for the comparisons made against it
	// after the decision. It has its own lock.
	crossValidationConsensus crossValidationConsensus

	// stopReason is why the state machine stopped this request ("Stateful", "MaxRetriesReached",
	// "ProcessingTimeout", "Success", …), so the request's final log line can say why there was
	// no further attempt. Guarded by rp.lock.
	stopReason string

	// degradedExtensions are the extensions the caller asked for (router-extension) that an attempt
	// of this request was sent without: no node serving them could take it, so the attempt went to
	// a regular node instead (see GetAllowSessionDegradation). The reply names them as it names an
	// extension no node offers (MAG-4729). Guarded by rp.lock.
	degradedExtensions []string

	// ctx is the request's context, kept so SetResponse can tell "the buffer is momentarily full"
	// from "the request is over and nothing will ever read this". Read-only after construction, so
	// it needs no lock. See SetResponse.
	ctx context.Context

	// startedAt is when the request's relay processing started, the zero of an answer's Elapsed on
	// the debug answer record. Read-only after construction.
	startedAt time.Time
}

// quorumStat is the per-hash agreement tally for cross-validation: how many providers returned this exact
// response, and the per-group breakdown of those providers (group label -> count, empty label folded into
// common.DefaultProviderGroup). len(groupCounts) is the number of distinct groups (the diversity count used by MinGroups);
// the per-group values are what PerGroupQuorum needs (each group's own internal tally for this hash).
type quorumStat struct {
	count       int
	groupCounts map[string]int
}

// responseBufferSize is the capacity of a processor's response channel. It mirrors the state machine's own
// fan-out decision (see NewUnifiedRelayStateMachine's initial batch): a cross-validation request launches
// MaxParticipants relays at once, every other selection launches one at a time. Sizing the buffer to the
// real fan-out means the buffer can never be what limits a request — the only meaningful bound on
// MaxParticipants is the number of candidate endpoints that actually exist, which
// validateCrossValidationCapacity checks per request before this processor is constructed. RelayRetryLimit
// of headroom covers a retry landing before the previous batch's response has been drained.
// statefulFanOutCeiling mirrors the session manager's per-tier cap on a stateful broadcast. A write
// is sent to every provider selected, not to one, so sizing its buffer at a fan-out of 1 left the
// channel far smaller than the number of attempts that can post to it.
//
// A ceiling rather than the exact number, because the buffer is allocated before selection has run
// and the real count is not known yet. Getting it wrong is no longer fatal — SetResponse gives up
// once the request is over — so this only keeps a legitimate response from being crowded out while
// the request is still reading.
const statefulFanOutCeiling = 10

func responseBufferSize(selection Selection, crossValidationParams *common.CrossValidationParams) int {
	fanOut := 1
	switch {
	case selection == CrossValidation && crossValidationParams != nil:
		fanOut = crossValidationParams.MaxParticipants
	case selection == Stateful:
		fanOut = statefulFanOutCeiling
	}
	return fanOut + RelayRetryLimit
}

func NewRelayProcessor(
	ctx context.Context,
	crossValidationParams *common.CrossValidationParams, // nil for Stateless/Stateful
	metricsInf MetricsInterface,
	chainIdAndApiInterfaceGetter ChainIdAndApiInterfaceGetter,
	relayStateMachine RelayStateMachine,
) *RelayProcessor {
	guid, _ := utils.GetUniqueIdentifier(ctx)
	selection := relayStateMachine.GetSelection()

	// Defensive validation - these should never fail in production as params
	// are validated at parse time, but guards against programming errors
	if selection == CrossValidation && crossValidationParams == nil {
		utils.FormatFatal("CrossValidation selection requires non-nil crossValidationParams", nil)
	}
	if crossValidationParams != nil {
		if crossValidationParams.AgreementThreshold < 1 {
			utils.FormatFatal("invalid cross-validation AgreementThreshold", nil,
				utils.LogAttr("AgreementThreshold", crossValidationParams.AgreementThreshold))
		}
		if crossValidationParams.MaxParticipants < 1 {
			utils.FormatFatal("invalid cross-validation MaxParticipants", nil,
				utils.LogAttr("MaxParticipants", crossValidationParams.MaxParticipants))
		}
	}

	chainID, _ := chainIdAndApiInterfaceGetter.GetChainIdAndApiInterface()
	relayProcessor := &RelayProcessor{
		ctx:                          ctx,
		startedAt:                    time.Now(),
		crossValidationParams:        crossValidationParams,
		responses:                    make(chan *RelayResponse, responseBufferSize(selection, crossValidationParams)), // buffered to prevent blocking
		ResultsManager:               newResultsManager(guid, chainID, common.ErrorSourceOf(ctx), selection == CrossValidation),
		guid:                         guid,
		debugRelay:                   relayStateMachine.GetDebugState(),
		metricsInf:                   metricsInf,
		chainIdAndApiInterfaceGetter: chainIdAndApiInterfaceGetter,
		RelayStateMachine:            relayStateMachine,
		selection:                    selection,
		usedProviders:                relayStateMachine.GetUsedProviders(),
		quorumMap:                    make(map[[32]byte]*quorumStat),
		currentQuorumEqualResults:    0,
	}
	relayProcessor.RelayStateMachine.SetResultsChecker(relayProcessor)
	return relayProcessor
}

func (rp *RelayProcessor) GetCrossValidationParams() *common.CrossValidationParams {
	return rp.crossValidationParams
}

// getAgreementThreshold returns the agreement threshold, or noCrossValidationRequirement when not in
// CrossValidation mode.
func (rp *RelayProcessor) getAgreementThreshold() int {
	if rp.crossValidationParams != nil {
		return rp.crossValidationParams.AgreementThreshold
	}
	return noCrossValidationRequirement
}

// getMaxParticipants returns the max participants, or noCrossValidationRequirement when not in
// CrossValidation mode.
func (rp *RelayProcessor) getMaxParticipants() int {
	if rp.crossValidationParams != nil {
		return rp.crossValidationParams.MaxParticipants
	}
	return noCrossValidationRequirement
}

// getMinGroups returns the required number of distinct provider groups
// (noCrossValidationRequirement = no diversity requirement).
func (rp *RelayProcessor) getMinGroups() int {
	if rp.crossValidationParams != nil && rp.crossValidationParams.MinGroups > noCrossValidationRequirement {
		return rp.crossValidationParams.MinGroups
	}
	return noCrossValidationRequirement
}

// perGroupQuorum reports whether the stronger per-group-quorum variant is active (each of MinGroups groups
// must independently reach AgreementThreshold matching responses, then per-group winners must agree).
func (rp *RelayProcessor) perGroupQuorum() bool {
	return rp.crossValidationParams != nil && rp.crossValidationParams.PerGroupQuorum
}

// compareField is the path of the one reply field this request compares, "" for the whole reply.
func (rp *RelayProcessor) compareField() string {
	if rp.crossValidationParams != nil {
		return rp.crossValidationParams.CompareField
	}
	return ""
}

// QualifyingGroupCount returns how many groups in the per-group breakdown independently reached the
// agreement threshold for a single hash — i.e. the number of groups that "corroborate" that hash. This is
// the per-group-quorum analogue of "distinct groups" (len(groupCounts)). The router's capacity and
// post-filter guards count groups of providers/sessions with it the same way.
func QualifyingGroupCount(groupCounts map[string]int, threshold int) int {
	n := 0
	for _, c := range groupCounts {
		if c >= threshold {
			n++
		}
	}
	return n
}

// hashQuorumReached reports whether a single hash's tally satisfies the active quorum rule. In the default
// (MinGroups) mode: total count >= threshold AND distinct groups >= minGroups. In per-group-quorum mode:
// at least minGroups groups each independently reached the threshold for this hash.
//
// Core semantic worth stating outright: once minGroups > 1, a hash whose matching providers all fall in a
// single group can NEVER win, no matter how many providers returned it — len(groupCounts) is 1 and fails the
// diversity gate. Diversity is weighed over raw count: a smaller multi-group agreement beats a larger
// single-group one (e.g. with threshold 2 / minGroups 2, two single-node groups B+C outvote a 3-node group
// A, and A is then the cross_validation_mismatch outlier). This is the anti-Sybil intent — one group is
// treated as one operator/failure domain, so cross-group agreement is trusted over node count — but it
// assumes groups are independent; the startup SPOF warning in validateCrossValidationStartup flags fleets
// where that diversity rests on groups too small to corroborate a value on their own.
func (rp *RelayProcessor) hashQuorumReached(count int, groupCounts map[string]int, threshold, minGroups int) bool {
	if rp.perGroupQuorum() {
		return QualifyingGroupCount(groupCounts, threshold) >= minGroups
	}
	return count >= threshold && len(groupCounts) >= minGroups
}

// crossValidationQuorumReached reports whether some response hash satisfies the active quorum rule. This is
// the single diversity-aware early-exit predicate used by both checkEndProcessing and HasRequiredNodeResults
// so the two cannot disagree. With MinGroups <= 1 and per-group disabled it reduces exactly to "some hash
// reached the threshold" (the pre-1.2 behavior). In per-group mode it must NOT early-exit on the weaker
// cross-group condition, or selection could stop before each group reaches its own internal quorum and then
// fail the stricter check. Assumes rp.lock is held.
func (rp *RelayProcessor) crossValidationQuorumReached() bool {
	threshold := rp.getAgreementThreshold()
	minGroups := rp.getMinGroups()
	for hash, stat := range rp.quorumMap {
		// Empty/nil replies keep the zero hash (handleResponse only hashes non-empty data). A nil/empty
		// consensus is a FALLBACK: responsesCrossValidation accepts it only when no real hash formed a
		// quorum (the real-over-nil preference). Early-exiting on the zero bucket would commit to that
		// fallback before real responses still in flight could form a (preferred) real quorum — and in
		// per-group mode the final check excludes nils entirely. So the early-exit ignores the zero bucket
		// in ALL modes; the nil fallback is resolved at final eval once every response is in (or the batch
		// is exhausted). The cost is at most waiting out an all-nil batch instead of exiting at threshold.
		//
		// Backwards-compat note (UC-7): this skip applies even to the legacy header-only path (MinGroups<=1,
		// not per-group), so an all-nil batch no longer early-exits there either. It STILL forms a quorum at
		// final eval via the nil fallback, so no empty-response quorum case is broken — only the latency
		// changes. This is a deliberate decision (commit c0c77a8) and supersedes development-plan item
		// 2.3-R1's "default mode still counts the zero hash". Pinned by
		// TestCrossValidationQuorumReached_LegacyHeaderOnlyNilBackwardsCompat + TestResponsesCrossValidation_LegacyNilFallback.
		if hash == ([32]byte{}) {
			continue
		}
		if rp.hashQuorumReached(stat.count, stat.groupCounts, threshold, minGroups) {
			return true
		}
	}
	return false
}

// CrossValidationMissingOnlyGroups reports whether a cross-validation request should stop at its attempt
// window rather than hold out for its whole budget (MAG-3993). Two conditions, both required:
//
//   - Some real response hash has reached the agreement count without satisfying the quorum rule. In
//     default mode its answers span too few groups; in per-group mode too few groups corroborate it on
//     their own.
//   - No response bucket could still satisfy the rule if every provider still in flight answered it,
//     leaving out the providers of under-staffed groups: groups smaller than the agreement threshold,
//     the shape the startup SPOF warning names.
//
// The first condition alone does not mean that only a group with no answers yet can complete the quorum.
// In default mode a quorum can still form on another hash, from groups that have already answered. In
// per-group mode a group that has answered once completes the quorum with its second answer. While any
// provider outside an under-staffed group could still complete a quorum, the request keeps waiting as
// before. In per-group mode an under-staffed group cannot corroborate a hash at all, so the stop there
// only ends a request that could no longer succeed. In default mode it changes the outcome only when a
// member of an under-staffed group, still silent at the window, was the last way to complete the quorum.
//
// Without a recorded group layout, or with a provider in flight whose group is unknown, it cannot tell,
// so it does not stop. The zero hash is skipped for the first condition for the same reason
// crossValidationQuorumReached skips it: a nil reply is a fallback resolved at final evaluation, not a
// value to stop early on. A nil quorum that could still form keeps the request waiting all the same.
func (rp *RelayProcessor) CrossValidationMissingOnlyGroups() bool {
	if rp == nil || rp.selection != CrossValidation {
		return false
	}
	rp.lock.RLock()
	defer rp.lock.RUnlock()
	threshold := rp.getAgreementThreshold()
	minGroups := rp.getMinGroups()
	for hash, stat := range rp.quorumMap {
		if hash == ([32]byte{}) {
			continue
		}
		if stat.count >= threshold && !rp.hashQuorumReached(stat.count, stat.groupCounts, threshold, minGroups) {
			return !rp.crossValidationQuorumStillCompletable(threshold, minGroups)
		}
	}
	return false
}

// crossValidationQuorumStillCompletable reports whether some response bucket, the zero hash included, would
// satisfy the quorum rule if every provider still in flight answered it, except the providers of
// under-staffed groups. It reuses hashQuorumReached, so both quorum modes are judged by the rule the
// request is held to. A new hash needs no check of its own: the caller has already found a bucket with
// answers, and adding the same providers to that bucket can only do better. It reports true when it cannot
// tell: no layout was recorded, or a provider in flight has no recorded group. Assumes rp.lock is held.
func (rp *RelayProcessor) crossValidationQuorumStillCompletable(threshold, minGroups int) bool {
	if rp.crossValidationProviderGroups == nil {
		return true
	}
	inFlight := 0
	inFlightByGroup := make(map[string]int)
	for _, provider := range rp.crossValidationQueriedProviders {
		if _, answered := rp.crossValidationAnswered[provider]; answered {
			continue
		}
		group, known := rp.crossValidationProviderGroups[provider]
		if !known {
			return true
		}
		if _, understaffed := rp.crossValidationUnderstaffedGroups[group]; understaffed {
			continue
		}
		inFlight++
		inFlightByGroup[group]++
	}
	if inFlight == 0 {
		return false
	}
	for _, stat := range rp.quorumMap {
		groupCounts := make(map[string]int, len(stat.groupCounts)+len(inFlightByGroup))
		for group, count := range stat.groupCounts {
			groupCounts[group] = count
		}
		for group, count := range inFlightByGroup {
			groupCounts[group] += count
		}
		if rp.hashQuorumReached(stat.count+inFlight, groupCounts, threshold, minGroups) {
			return true
		}
	}
	return false
}

// quorumGroupOf returns the group label used for diversity counting for a result, folding an empty label
// into the implicit common.DefaultProviderGroup.
func quorumGroupOf(result common.RelayResult) string {
	if result.ProviderInfo.ProviderGroup == "" {
		return common.DefaultProviderGroup
	}
	return result.ProviderInfo.ProviderGroup
}

// true if we never got an extension. (default value)
func (rp *RelayProcessor) GetAllowSessionDegradation() bool {
	return atomic.LoadUint32(&rp.allowSessionDegradation) == 0
}

// in case we had an extension and managed to get a session successfully, we prevent session degradation.
func (rp *RelayProcessor) SetDisallowDegradation() {
	atomic.StoreUint32(&rp.allowSessionDegradation, 1)
}

// AddDegradedExtensions records extensions the caller asked for that an attempt of this request
// was sent without. Every attempt that degrades drops the same ones, so each is kept once.
func (rp *RelayProcessor) AddDegradedExtensions(extensions []string) {
	rp.lock.Lock()
	defer rp.lock.Unlock()
	for _, extension := range extensions {
		if !slices.Contains(rp.degradedExtensions, extension) {
			rp.degradedExtensions = append(rp.degradedExtensions, extension)
		}
	}
}

// GetDegradedExtensions returns the extensions AddDegradedExtensions recorded, in the order they
// were first dropped.
func (rp *RelayProcessor) GetDegradedExtensions() []string {
	rp.lock.RLock()
	defer rp.lock.RUnlock()
	return slices.Clone(rp.degradedExtensions)
}

// SetStatefulRelayTargets stores the list of providers that received a stateful relay
func (rp *RelayProcessor) SetStatefulRelayTargets(providers []string) {
	rp.lock.Lock()
	defer rp.lock.Unlock()
	rp.statefulRelayTargets = providers
}

// GetStatefulRelayTargets returns the list of providers that received a stateful relay
func (rp *RelayProcessor) GetStatefulRelayTargets() []string {
	rp.lock.RLock()
	defer rp.lock.RUnlock()
	return rp.statefulRelayTargets
}

// SetCrossValidationQueriedProviders stores the list of all providers that were queried for cross-validation
// This includes providers whose responses may not have been received (due to early exit when threshold met)
func (rp *RelayProcessor) SetCrossValidationQueriedProviders(providers []string) {
	rp.lock.Lock()
	defer rp.lock.Unlock()
	rp.crossValidationQueriedProviders = providers
}

// GetCrossValidationQueriedProviders returns the list of all providers that were queried for cross-validation
func (rp *RelayProcessor) GetCrossValidationQueriedProviders() []string {
	rp.lock.RLock()
	defer rp.lock.RUnlock()
	return rp.crossValidationQueriedProviders
}

// SetCrossValidationGroupLayout records the group of each provider a cross-validation request was sent to
// (providerGroups, address to group label) and which groups are under-staffed: smaller than the request's
// agreement threshold, which at a policy's own threshold are the groups the startup SPOF warning names.
// An empty label folds into common.DefaultProviderGroup, as quorumGroupOf folds it for answers. Only the
// attempt-window check reads it (CrossValidationMissingOnlyGroups); without it that check never stops a
// request early.
func (rp *RelayProcessor) SetCrossValidationGroupLayout(providerGroups map[string]string, understaffedGroups []string) {
	fold := func(group string) string {
		if group == "" {
			return common.DefaultProviderGroup
		}
		return group
	}
	groups := make(map[string]string, len(providerGroups))
	for provider, group := range providerGroups {
		groups[provider] = fold(group)
	}
	understaffed := make(map[string]struct{}, len(understaffedGroups))
	for _, group := range understaffedGroups {
		understaffed[fold(group)] = struct{}{}
	}
	rp.lock.Lock()
	defer rp.lock.Unlock()
	rp.crossValidationProviderGroups = groups
	rp.crossValidationUnderstaffedGroups = understaffed
}

// SetCrossValidationRelayDeadline stamps the latest batch's relay upper bound at launch time
// (launch + relayTimeout + attemptBudget + max per-endpoint url.Timeout). See the field comment.
func (rp *RelayProcessor) SetCrossValidationRelayDeadline(deadline time.Time) {
	rp.lock.Lock()
	defer rp.lock.Unlock()
	rp.crossValidationRelayDeadline = deadline
}

// GetCrossValidationRelayDeadline returns the stamped relay upper bound, or the zero time if no
// batch was launched (callers fall back to a relayTimeout-based bound).
func (rp *RelayProcessor) GetCrossValidationRelayDeadline() time.Time {
	rp.lock.RLock()
	defer rp.lock.RUnlock()
	return rp.crossValidationRelayDeadline
}

// SetStopReason records why the state machine stopped this request. Set once, on the Done
// instruction — the same carrier idea as the cross-validation fail-fast reason below.
func (rp *RelayProcessor) SetStopReason(reason string) {
	rp.lock.Lock()
	defer rp.lock.Unlock()
	rp.stopReason = reason
}

// GetStopReason returns why the request stopped, or "" if the state machine never said.
func (rp *RelayProcessor) GetStopReason() string {
	rp.lock.RLock()
	defer rp.lock.RUnlock()
	return rp.stopReason
}

// SetCrossValidationFailFastReason records why a cross-validation request was aborted before any relay
// completed (a capacity/diversity check that fails fast). The caller reads it back off the shared
// processor to synthesize the failure-reason header, since no RelayResult exists on this path.
func (rp *RelayProcessor) SetCrossValidationFailFastReason(reason string) {
	rp.lock.Lock()
	defer rp.lock.Unlock()
	rp.crossValidationFailFastReason = reason
}

// GetCrossValidationFailFastReason returns the request-time fail-fast reason, or "" if the request did
// not abort on a capacity/diversity check.
func (rp *RelayProcessor) GetCrossValidationFailFastReason() string {
	rp.lock.RLock()
	defer rp.lock.RUnlock()
	return rp.crossValidationFailFastReason
}

func (rp *RelayProcessor) String() string {
	if rp == nil {
		return ""
	}

	usedProviders := rp.GetUsedProviders()

	currentlyUsedAddresses := usedProviders.CurrentlyUsedAddresses()
	unwantedAddresses := usedProviders.AllUnwantedAddresses()
	return fmt.Sprintf("relayProcessor {%s, unwantedAddresses: %s,currentlyUsedAddresses:%s}",
		rp.ResultsManager.String(), strings.Join(unwantedAddresses, ";"), strings.Join(currentlyUsedAddresses, ";"))
}

func (rp *RelayProcessor) GetUsedProviders() *routersession.UsedProviders {
	if rp == nil {
		utils.FormatError("RelayProcessor.GetUsedProviders is nil, misuse detected", nil)
		return nil
	}
	rp.lock.RLock()
	defer rp.lock.RUnlock()
	return rp.usedProviders
}

// this function returns all results that came from a node, meaning success, and node errors
func (rp *RelayProcessor) NodeResults() []common.RelayResult {
	if rp == nil {
		return nil
	}
	rp.readExistingResponses()
	return rp.ResultsManager.NodeResults()
}

// SetResponse hands a finished attempt's result to whoever is still reading.
//
// The send must not be unconditional. Attempts used to die staggered at their own window, while the
// reader was re-armed between batches, so a full buffer drained itself. Now an attempt lives until
// the request ends, which means every in-flight attempt finishes at once AFTER the last reader has
// gone: WaitForResults has returned on processingCtx, and on the non-cross-validation path nothing
// reads this channel again. One attempt past the buffer's capacity then parked its goroutine
// forever, and with it the whole RelayProcessor it holds — one leak per request.
//
// Giving up on rp.ctx rather than dropping on a full buffer: while the request is alive a full
// buffer is transient and the response is still wanted, so blocking is correct. Only once the
// request is over is the result genuinely unreadable.
//
// The send is attempted on its own FIRST, and that ordering is the whole contract for
// cross-validation. rp.ctx is ProcessRelaySend's, cancelled the moment the quorum early-exits —
// which is BEFORE the straggler watcher starts, so every detached straggler pushes into an
// already-cancelled ctx. Both cases of a two-arm select would then be ready (a closed Done, and a
// buffer with room, because WaitForResults drained everything that arrived before the exit) and Go
// picks among ready cases at random: roughly half of all late responses would vanish, be missing
// from the ResultsManager too, and so be reported not-received by a watcher that was about to read
// them. Trying the send alone keeps the give-up arm for the state it was written for — a buffer
// that is genuinely full — and nothing else.
func (rp *RelayProcessor) SetResponse(response *RelayResponse) {
	if rp == nil {
		return
	}
	if response == nil {
		return
	}
	rp.recordAnswer(response)
	select {
	case rp.responses <- response:
		return
	default:
		// Buffer full. Only now is giving up a choice between a dropped response and a leak.
	}
	select {
	case rp.responses <- response:
	case <-rp.ctx.Done():
		// Request is over; nobody will read this. Dropping it is the only alternative to leaking.
	}
}

func (rp *RelayProcessor) checkEndProcessing(responsesCount int) bool {
	rp.lock.RLock()
	defer rp.lock.RUnlock()

	// Common exit condition: all responses received from all providers in the batch
	if responsesCount >= rp.usedProviders.SessionsLatestBatch() {
		utils.FormatDebug("[RelayProcessor] checkEndProcessing - all responses received",
			utils.LogAttr("GUID", rp.guid),
			utils.LogAttr("selection", rp.selection),
			utils.LogAttr("responsesCount", responsesCount),
			utils.LogAttr("SessionsLatestBatch", rp.usedProviders.SessionsLatestBatch()))
		return true
	}

	// Mode-specific early exit conditions
	switch rp.selection {
	case CrossValidation:
		// Early exit only once the agreement threshold is met AND spans the required number of distinct
		// groups — exiting on count alone could stop before a later same-hash response from a new group
		// arrives, then fail the diversity gate (the seam bug 1.2 must avoid).
		if rp.crossValidationQuorumReached() {
			utils.FormatDebug("[RelayProcessor] checkEndProcessing - CrossValidation quorum (count+diversity) met",
				utils.LogAttr("GUID", rp.guid),
				utils.LogAttr("agreementThreshold", rp.getAgreementThreshold()),
				utils.LogAttr("minGroups", rp.getMinGroups()),
				utils.LogAttr("currentEqualResults", rp.currentQuorumEqualResults))
			return true
		}
	case Stateless, Stateful:
		// Early exit if we have a successful result
		if rp.ResultsManager.RequiredResults(1, rp.selection) {
			utils.FormatDebug("[RelayProcessor] checkEndProcessing - RequiredResults met",
				utils.LogAttr("GUID", rp.guid),
				utils.LogAttr("selection", rp.selection))
			return true
		}
	}

	return false
}

// GetResultsSummary returns a pure data summary for the policy engine. No decisions.
func (rp *RelayProcessor) GetResultsSummary() ResultsSummary {
	if rp == nil {
		return ResultsSummary{}
	}
	rp.lock.RLock()
	defer rp.lock.RUnlock()

	resultsCount, nodeErrors, specialNodeErrors, protocolErrors := rp.GetResults()
	_, nodeErrorResults, protocolErrorResults := rp.GetResultsData()

	// Check node errors: IsNonRetryable is the umbrella retry gate.
	// IsUnsupportedMethod is a subset kept for zero-CU and caching only.
	hasNonRetryableNodeError := false
	hasUnsupportedMethod := false
	hasNodeCapabilityRefusal := false
	restRead := rp.servesRESTRead()
	apiInterface := ""
	if rp.chainIdAndApiInterfaceGetter != nil {
		_, apiInterface = rp.chainIdAndApiInterfaceGetter.GetChainIdAndApiInterface()
	}
	for _, result := range nodeErrorResults {
		if result.IsNonRetryable {
			hasNonRetryableNodeError = true
		}
		if refusesTheRequest(result, apiInterface, restRead) {
			hasNodeCapabilityRefusal = true
		}
		if result.IsUnsupportedMethod {
			hasUnsupportedMethod = true
		}
	}

	// Check protocol errors for permanent failures and epoch mismatch
	hasPermanentProtocolError := false
	hasEpochMismatch := false
	for _, protocolError := range protocolErrorResults {
		if errors.Is(protocolError.GetError(), routersession.EpochMismatchError) {
			hasEpochMismatch = true
			continue
		}
		if chainlib.IsUnsupportedMethodError(protocolError.GetError()) {
			hasPermanentProtocolError = true
			continue
		}
		if !chainlib.ShouldRetryError(protocolError.GetError()) {
			hasPermanentProtocolError = true
		}
	}

	return ResultsSummary{
		SuccessCount:              resultsCount,
		NodeErrors:                nodeErrors,
		SpecialNodeErrors:         specialNodeErrors,
		ProtocolErrors:            protocolErrors,
		HasNonRetryableNodeError:  hasNonRetryableNodeError,
		HasNodeCapabilityRefusal:  hasNodeCapabilityRefusal,
		HasUnsupportedMethod:      hasUnsupportedMethod,
		HasPermanentProtocolError: hasPermanentProtocolError,
		HasEpochMismatch:          hasEpochMismatch,
		OnlyRateLimited:           onlyRateLimited(nodeErrorResults, protocolErrorResults),
		SlotAlreadyUsed:           slotAlreadyUsed(nodeErrorResults, protocolErrorResults),
		NotFoundAnswers:           rp.notFoundAnswers(),
	}
}

// servesRESTRead reports whether the request is a REST read: neither a write nor a broadcast
// (isRESTRead, as its sender reads it).
func (rp *RelayProcessor) servesRESTRead() bool {
	if rp.RelayStateMachine == nil {
		return false
	}
	protocolMessage := rp.RelayStateMachine.GetProtocolMessage()
	return protocolMessage != nil && isRESTRead(protocolMessage)
}

// refusesTheRequest reports whether a node error is the node saying it does not serve this request
// (ResultsSummary.HasNodeCapabilityRefusal), the refusal that ends a request for a method the spec
// does not list. Only the node refusing the method is one (rulebook Part I, "Unknown methods": "Only
// a node's method refusal ends it, per interface"):
//
//   - On a REST read (rulebook Part V row 0, MAG-5254) only a 404, 405 or 501, by its status,
//     whatever a row made of the body: the node does not serve the path. Every other reply asks
//     another provider: a 401, 402 or 403 is the provider refusing the router (row 27), and any other
//     status, an unknown reply included, is not the node saying the path is not there.
//   - On JSON-RPC and Tendermint RPC (MAG-5248) a capability verdict, except the three the chapter
//     files as capability only so that they are retried without blame, which RelayResult.Unscored
//     names: the provider refusing the router (401, 402, 403: "retried elsewhere like any C6"), an
//     unknown reply (a 1xx or 3xx, an error no row reads under a 2xx, a bare 400 or 409: rulebook
//     R-G, retried like a fault) and a request the node turned down or could not parse (-32600, a
//     bare 413, -32700: C3, which another provider may accept). None of them says the method is not
//     served. -32601, a "not supported" row and a bare 404, 405 or 501 still end the request, as on
//     main.
//   - Anywhere else, a REST broadcast included, a capability verdict, read by its flag, as on main.
func refusesTheRequest(result common.RelayResult, apiInterface string, restRead bool) bool {
	switch {
	case restRead:
		switch result.StatusCode {
		case http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented:
			return true
		}
		return false
	case apiInterface == spectypes.APIInterfaceJsonRPC || apiInterface == spectypes.APIInterfaceTendermintRPC:
		return result.IsNodeCapability && result.Unscored == common.ScoredAsBefore
	}
	return result.IsNodeCapability
}

// notFoundAnswers counts the node errors that answer a single stateless read with a not-found the
// not-found rule treats as the answer (rulebook R-F): a not-found row, a verdict that declares C3
// not_found (common.IsNotFoundRow, MAG-5279), bitcoind's -5 transaction and block not-found
// (common.IsNotFoundAnswer, MAG-4448), a null Sui transaction looked up by its digest (MAG-4909 R23)
// and a JSON-RPC null for a block named by its number (MAG-5933), the last two flagged by
// their sender (common.RelayResult.IsNotFoundAnswer). bitcoind
// answers a JSON-RPC 1.0 request's not-found with HTTP 500, and the direct dispatcher files that
// reply as the node's too (rpcsmartrouter's notFoundAnswerInStatusError), so it is counted with the
// same reply inside a 200.
//
// A batch of reads is read element by element: its reply counts when every element is such a
// not-found (common.JSONRPCBatchNotFound), so a batch of not-found rows, with batch retries switched
// on, is asked of one more provider and then answered, as a single read is (rulebook R-F). A batch
// one element of which was answered or failed otherwise is not a not-found answer and fails over as
// before, and so is a reply not of the batch's shape (common.RelayResult.UnpairedReply), whatever
// its elements say. With batch retries off (the default) a batch is asked of one provider either way.
func (rp *RelayProcessor) notFoundAnswers() int {
	isNotFoundAnswer := rp.notFoundAnswerReader()
	if isNotFoundAnswer == nil {
		return 0
	}
	_, nodeErrors, _ := rp.GetResultsDetail()
	count := 0
	for _, nodeError := range nodeErrors {
		if isNotFoundAnswer(nodeError) {
			count++
		}
	}
	return count
}

// notFoundAnswerReader is how notFoundAnswers reads one of the request's node errors, nil when the
// request is no single stateless read or batch of reads, none of whose node errors counts.
func (rp *RelayProcessor) notFoundAnswerReader() func(RelayError) bool {
	if rp.selection != Stateless || rp.RelayStateMachine == nil {
		return nil
	}
	protocolMessage := rp.RelayStateMachine.GetProtocolMessage()
	if protocolMessage == nil || isWrite(protocolMessage) {
		return nil
	}
	chainID, _ := rp.chainIdAndApiInterfaceGetter.GetChainIdAndApiInterface()
	if protocolMessage.IsBatch() {
		scope, apiInterface := common.ChainScopeOf(chainID), apiInterfaceOf(protocolMessage)
		return func(nodeError RelayError) bool {
			// A reply not of the batch's shape is the provider's fault whatever its elements say
			// (common.RelayResult.UnpairedReply, rulebook R-O; MAG-5248, 956-8): its not-founds answer
			// nothing, so they neither end the read nor settle a held strike, its own included.
			return nodeError.Response != nil && nodeError.Response.RelayResult.Reply != nil &&
				nodeError.Response.RelayResult.UnpairedReply == nil &&
				common.JSONRPCBatchNotFound(scope, apiInterface, nodeError.Response.RelayResult.StatusCode, nodeError.Response.RelayResult.Reply.Data)
		}
	}
	family := common.GetChainFamilyOrDefault(chainID)
	return func(nodeError RelayError) bool {
		// A null Sui transaction looked up by its digest (MAG-4909 R23) and a JSON-RPC null for a block
		// named by its number (MAG-5933) are filed as node errors so that another provider is
		// asked, and their sender marks them not-found answers.
		flagged := nodeError.Response != nil && nodeError.Response.RelayResult.IsNotFoundAnswer
		return flagged || common.IsNotFoundRow(nodeError.RouterError) || common.IsNotFoundAnswer(family, nodeError.JSONRPCErrorCode, nodeError.RouterError)
	}
}

// reportNotFoundAnswer calls the request's not-found answer hook (WithNotFoundAnswerHook) with the
// provider that gave response when response, whose node error the results manager has just stored,
// is one notFoundAnswers counts: the hook hears of the not-founds the policy acts on, read by the
// same verdict. It hears of none once the request is over: rp.ctx is ProcessRelaySend's, cancelled
// when it returns, and a reply a later NodeResults reads (readExistingResponses) is still stored and
// counted but settles nothing. Nor of one to a request that itself carries the words of a not-found
// row (requestCarriesNotFoundWords): it settles no held strike.
func (rp *RelayProcessor) reportNotFoundAnswer(response *RelayResponse) {
	hook := notFoundAnswerHookOf(rp.ctx)
	if hook == nil || rp.ctx.Err() != nil {
		return
	}
	isNotFoundAnswer := rp.notFoundAnswerReader()
	if isNotFoundAnswer == nil {
		return
	}
	_, nodeErrors, _ := rp.GetResultsDetail()
	for i := len(nodeErrors) - 1; i >= 0; i-- {
		if nodeErrors[i].Response == response {
			if isNotFoundAnswer(nodeErrors[i]) && !rp.requestCarriesNotFoundWords() {
				hook(response.RelayResult.ProviderInfo.ProviderAddress)
			}
			return
		}
	}
}

// requestCarriesNotFoundWords reports whether the request itself carries the words of a row that reads
// a not-found on its chain (common.RequestCarriesNotFoundWords). A node may quote a request in its own
// error, so a not-found read from a reply to such a request may be the request's words and not the
// node's: it settles none of the read's held strikes (MAG-6332).
func (rp *RelayProcessor) requestCarriesNotFoundWords() bool {
	protocolMessage := rp.RelayStateMachine.GetProtocolMessage()
	if protocolMessage == nil {
		return false
	}
	data := protocolMessage.RelayPrivateData()
	if data == nil {
		return false
	}
	chainID, _ := rp.chainIdAndApiInterfaceGetter.GetChainIdAndApiInterface()
	return common.RequestCarriesNotFoundWords(chainID, common.RequestWords(data.Data, data.ApiUrl))
}

func (rp *RelayProcessor) HasRequiredNodeResults(tries int) (bool, int) {
	if rp == nil {
		return false, 0
	}
	rp.lock.RLock()
	defer rp.lock.RUnlock()
	resultsCount, nodeErrors, specialNodeErrors, protocolErrors := rp.GetResults()

	// CrossValidation mode: check if agreementThreshold is met across the required number of groups
	if rp.selection == CrossValidation {
		if rp.crossValidationQuorumReached() {
			if rp.debugRelay {
				utils.FormatDebug("HasRequiredNodeResults CrossValidation quorum (count+diversity) met",
					utils.LogAttr("GUID", rp.guid),
					utils.LogAttr("tries", tries),
					utils.LogAttr("agreementThreshold", rp.getAgreementThreshold()),
					utils.LogAttr("minGroups", rp.getMinGroups()),
					utils.LogAttr("currentQuorumEqualResults", rp.currentQuorumEqualResults),
					utils.LogAttr("resultsCount", resultsCount),
				)
			}
			return true, nodeErrors
		}
		// CrossValidation doesn't retry - return true only when all expected responses received
		// (The state machine handles no-retry logic)
		if rp.debugRelay {
			utils.FormatDebug("HasRequiredNodeResults CrossValidation threshold not met",
				utils.LogAttr("GUID", rp.guid),
				utils.LogAttr("tries", tries),
				utils.LogAttr("agreementThreshold", rp.getAgreementThreshold()),
				utils.LogAttr("currentQuorumEqualResults", rp.currentQuorumEqualResults),
				utils.LogAttr("resultsCount", resultsCount),
			)
		}
		return false, nodeErrors
	}

	// Original logic for Stateless and Stateful modes
	// For Stateless/Stateful, we need at least 1 successful response
	if resultsCount >= 1 {
		if rp.debugRelay {
			utils.FormatDebug("HasRequiredNodeResults requirements met",
				utils.LogAttr("GUID", rp.guid),
				utils.LogAttr("tries", tries),
				utils.LogAttr("resultsCount", resultsCount),
				utils.LogAttr("nodeErrors", nodeErrors),
				utils.LogAttr("specialNodeErrors", specialNodeErrors),
				utils.LogAttr("currentQuorumEqualResults", rp.currentQuorumEqualResults),
			)
		}
		return true, nodeErrors
	}

	// No successful results — signal false unconditionally.
	// The state machine calls policy.Decide() to determine whether to retry.
	if rp.debugRelay {
		utils.FormatDebug("HasRequiredNodeResults no success, signaling false",
			utils.LogAttr("GUID", rp.guid),
			utils.LogAttr("tries", tries),
			utils.LogAttr("resultsCount", resultsCount),
			utils.LogAttr("nodeErrors", nodeErrors),
			utils.LogAttr("specialNodeErrors", specialNodeErrors),
			utils.LogAttr("protocolErrors", protocolErrors),
		)
	}
	return false, nodeErrors
}

// canonicalResponseHash returns a hash of a provider response that is invariant
// to JSON object key ordering and insignificant whitespace. Cross-validation
// must place two providers that return the same semantic answer in the same
// quorum bucket even when their JSON envelope keys are serialized in a different
// order — e.g. {"jsonrpc","id","result"} from one provider vs
// {"id","jsonrpc","result"} from another. Hashing the raw bytes would split
// these into separate buckets and falsely fail agreement (see MAG-2062).
//
// The canonical form is the reply decoded into an interface{} and re-marshalled;
// Go's encoding/json sorts map keys alphabetically on marshal, yielding a
// deterministic byte form. canonicalReplyForm writes those same bytes without the
// decode, and a reply it does not take is decoded here. The compliance record
// publishes this hash as a versioned digest (crossValidationRecordDigestAlgorithmVersion),
// so the two must never differ.
//
// json.Number (via UseNumber) preserves the literal numeric token rather than
// coercing through float64 — without this, two distinct large integers could
// round to the same float64 and produce a *false agreement*, which is worse
// than the false negative this fixes.
//
// Canonicalization normalizes structure only (key order, whitespace), never
// values: json.Number keeps numeric literals distinct, so the same value sent
// as 1.0 vs 1, or 100 vs 1e2, still hashes differently. That is intentional —
// the alternative (collapsing numerics) would risk a false agreement.
//
// If the data is not valid JSON (e.g. binary gRPC payloads), is not exactly one
// JSON value (trailing bytes or multiple concatenated documents), or fails to
// re-marshal, it falls back to hashing the raw bytes. The single-value check
// matters for safety: json.Decoder.Decode reads only the first value and
// silently ignores any trailing data, so without it two byte-different payloads
// (e.g. "{...}A" vs "{...}B") would collapse into one bucket — a false agreement
// that the raw-byte hash would otherwise have caught.
func canonicalResponseHash(data []byte) [32]byte {
	if canonical, ok := canonicalReplyForm(data); ok {
		return sha256.Sum256(canonical)
	}
	// Not exactly one JSON value (invalid, trailing bytes, concatenated documents): hash the raw bytes.
	v, ok := decodeSingleJSONValue(data)
	if !ok {
		return sha256.Sum256(data)
	}
	canonical, err := json.Marshal(v)
	if err != nil {
		return sha256.Sum256(data)
	}
	return sha256.Sum256(canonical)
}

// canonicalReplyFormMaxDepth is the deepest nesting canonicalReplyForm takes. To sort an object's
// names jsontext copies the object's whole body, so a reply is copied once for each level it is
// nested, and the depth is the provider's to choose. The decode copies nothing per level. The two
// cost about the same at 64 levels (BenchmarkCanonicalReplyFormDepth), so at half of that this is
// still the faster one. An EVM block with its access lists has 7 levels.
const canonicalReplyFormMaxDepth = 32

// nestsDeeperThan reports whether data opens more than limit objects and lists inside each other.
// It does not validate: for data that is not JSON either answer is safe, since the decode takes it.
func nestsDeeperThan(data []byte, limit int) bool {
	depth := 0
	for i := 0; i < len(data); i++ {
		switch data[i] {
		case '"':
			// Skip to the quote that ends the string: one with an even number of backslashes before it.
			for escaped := true; escaped; {
				next := bytes.IndexByte(data[i+1:], '"')
				if next < 0 {
					return false
				}
				i += 1 + next
				escaped = false
				for back := i - 1; data[back] == '\\'; back-- {
					escaped = !escaped
				}
			}
		case '{', '[':
			if depth++; depth > limit {
				return true
			}
		case '}', ']':
			depth--
		}
	}
	return false
}

// canonicalReplyForm returns the bytes json.Marshal gives for data decoded by
// decodeSingleJSONValue, without building the decoded tree. It reports false for a
// reply whose bytes it cannot promise to be the same, and the caller decodes it:
//   - one that is not a single JSON object or array. The first byte tells a protobuf
//     payload apart before anything is allocated for it;
//   - one with a member name twice in an object, or with invalid UTF-8 or half a
//     surrogate pair: the decode keeps the last member and writes U+FFFD, and jsontext
//     refuses all three;
//   - one that holds a character outside the Basic Multilingual Plane, an emoji for
//     one: jsontext orders names by their UTF-16 units and json.Marshal by their UTF-8
//     bytes, and the two orders differ only for such characters;
//   - one nested deeper than canonicalReplyFormMaxDepth, which this would write slower.
func canonicalReplyForm(data []byte) ([]byte, bool) {
	trimmed := bytes.TrimLeft(data, " \t\r\n")
	if len(trimmed) == 0 || (trimmed[0] != '{' && trimmed[0] != '[') || nestsDeeperThan(trimmed, canonicalReplyFormMaxDepth) {
		return nil, false
	}
	// json.Marshal escapes <, >, & and U+2028/U+2029, so the two escape options are part of the form.
	canonical, err := jsontext.AppendFormat(make([]byte, 0, len(trimmed)), trimmed,
		jsontext.ReorderRawObjects(true), jsontext.EscapeForHTML(true), jsontext.EscapeForJS(true))
	if err != nil {
		return nil, false
	}
	// 0xF0 to 0xF4 are the bytes that start a four-byte UTF-8 character, and canonical is valid UTF-8.
	for lead := byte(0xF0); lead <= 0xF4; lead++ {
		if bytes.IndexByte(canonical, lead) >= 0 {
			return nil, false
		}
	}
	return canonical, true
}

// responseContentHash is the single content-hash rule for every cross-validation comparison:
// the canonical hash for non-empty data, the zero sentinel for empty/nil (so an empty reply only
// ever matches the nil-fallback consensus). handleResponse, the responsesCrossValidation
// recompute fallback, and the straggler classifier all go through here — one rule, no manual
// mirroring to drift (a canonicalization change like MAG-2062 lands everywhere at once).
func responseContentHash(data []byte) [32]byte {
	if len(data) == 0 {
		return [32]byte{}
	}
	return canonicalResponseHash(data)
}

// comparedHash is the hash a request's replies are compared by: responseContentHash, or for a request that
// compares one field (MAG-6645) the canonical hash of that field's value. It is zero for a reply that does
// not carry the field, or carries null there. With a field named, a zero hash is no vote: every reader
// leaves such a reply out, so two replies without the field never agree.
func comparedHash(data []byte, compareField string) [32]byte {
	if compareField == "" {
		return responseContentHash(data)
	}
	value, ok := decodeSingleJSONValue(data)
	if !ok {
		return [32]byte{}
	}
	for _, key := range strings.Split(compareField, ".") {
		object, isObject := value.(map[string]interface{})
		if !isObject {
			return [32]byte{}
		}
		value = object[key]
	}
	if value == nil {
		return [32]byte{}
	}
	canonical, err := json.Marshal(value)
	if err != nil {
		return [32]byte{}
	}
	return sha256.Sum256(canonical)
}

// comparedHashOf is the hash a stored result is compared by: the one handleResponse computed, or comparedHash
// where it computed none. ResponseHashComputed tells a hash that was not computed from one that is zero
// because the reply does not carry the compared field, so such a reply is decoded once.
func comparedHashOf(result common.RelayResult, compareField string) [32]byte {
	if result.ResponseHashComputed || result.ResponseHash != ([32]byte{}) {
		return result.ResponseHash
	}
	return comparedHash(result.GetReply().GetData(), compareField)
}

// meteredNodeError is the node error handleResponse meters for response, with the verdict and the
// reply it is metered by: the results manager's node error, or, for an attempt that failed with a
// JSON-RPC 5xx whose answer its sender counts as the same reply inside a 2xx
// (RelayResponse.AnswerInsideError), Err with that answer, metered as that reply is. nil
// for any other response.
func meteredNodeError(response *RelayResponse, nodeError error) (*common.RouterError, common.RelayResult, error) {
	if response == nil {
		return nil, common.RelayResult{}, nil
	}
	if nodeError == nil && response.Err != nil && response.AnswerInsideError != nil {
		return response.AnswerInsideError.Verdict, response.AnswerInsideError.Result, response.Err
	}
	return verdictOfNodeError(nodeError), response.RelayResult, nodeError
}

func (rp *RelayProcessor) handleResponse(response *RelayResponse) {
	// Cache the SHA256 of the reply data BEFORE storing it. ResultsManager keeps RelayResult BY VALUE, so
	// if we hashed after SetResponse the stored copy in successResults would keep the zero hash and the
	// header path would compare zero hashes and treat real dissent as agreement. Computed for any reply
	// with data; only successful replies are counted toward quorum below (empty/nil replies stay zero).
	//
	// Gated on CrossValidation mode: the hash is only consumed by the CV quorum/header path, so canonicalizing
	// a potentially large body for Stateless/Stateful traffic would be wasted work.
	// The winner path in responsesCrossValidation recomputes on a zero hash, so a missed cache stays correct.
	if rp.selection == CrossValidation && response != nil && response.RelayResult.GetReply() != nil && len(response.RelayResult.GetReply().GetData()) > 0 {
		// Canonicalize before hashing so semantically-identical responses that
		// differ only in JSON key order share a quorum bucket (MAG-2062).
		// comparedHash is the shared rule with the responsesCrossValidation
		// fallback and the straggler classifier.
		response.RelayResult.ResponseHash = comparedHash(response.RelayResult.GetReply().GetData(), rp.compareField())
		response.RelayResult.ResponseHashComputed = true
	}

	nodeError := rp.ResultsManager.SetResponse(response, rp.RelayStateMachine.GetProtocolMessage())
	if response != nil {
		recordAnswerOutcome(response, nodeError)
	}
	if nodeError != nil && response != nil {
		rp.reportNotFoundAnswer(response)
	}

	// A provider that refused the router itself, its key, plan or address (HTTP 401, 402, 403; rulebook
	// class C6, MAG-5248 item 1), is counted by provider, on reads and writes alike: the alert that a
	// key is dead reads it before a customer sees every provider refuse.
	if nodeError != nil && response != nil && common.RESTStatusRefusesRouter(response.RelayResult.StatusCode) {
		chainId, apiInterface := rp.chainIdAndApiInterfaceGetter.GetChainIdAndApiInterface()
		rp.metricsInf.SetProviderRefusalMetric(chainId, apiInterface, response.RelayResult.ProviderInfo.ProviderAddress, response.RelayResult.StatusCode)
	}

	// send relay error metrics only on non stateful queries, as stateful queries always return X-1/X errors.
	// A caller's mistake (C2) is the same from every provider and no provider's fault: it moves no
	// provider failure count, the node-error metric and the debug tally included (Part I R-0.3,
	// MAG-5250). A node's request or data answer inside a JSON-RPC 5xx is metered as the same reply
	// inside a 2xx (meteredNodeError).
	if verdict, result, metered := meteredNodeError(response, nodeError); metered != nil && rp.selection != Stateful &&
		ClassOfAnswer(result.StatusCode, verdict, result) != AnswerClassCallersMistake {
		chainId, apiInterface := rp.chainIdAndApiInterfaceGetter.GetChainIdAndApiInterface()
		rp.metricsInf.SetRelayNodeErrorMetric(chainId, apiInterface, response.RelayResult.ProviderInfo.ProviderAddress, rp.RelayStateMachine.GetProtocolMessage().GetApi().Name)
		// The router's own health check is not a client request, so its attempts stay out of the
		// tally a test reads (review 626-5); the metric above keeps counting them, as before.
		if recorder, ok := rp.chainIdAndApiInterfaceGetter.(NodeErrorRecorder); ok && !rp.GetUsedProviders().IsRouterHealthCheck() {
			recorder.RecordNodeError(chainId, apiInterface, response.RelayResult.ProviderInfo.ProviderAddress, rp.RelayStateMachine.GetProtocolMessage())
		}
		utils.FormatDebug("Relay received a node error", utils.LogAttr("GUID", rp.guid), utils.LogAttr("Error", metered), utils.LogAttr("provider", response.RelayResult.ProviderInfo), utils.LogAttr("Request", rp.RelayStateMachine.GetProtocolMessage().GetApi().Name))
	}

	// A client read the provider answered with a result. rpc_endpoint_total_relays_serviced counts
	// every relay the node answered, an error body included, so a reader asking "is this provider
	// serving clients" needs this count instead (MAG-5179). Left out, each for its own reason:
	//   - a node error: metered above;
	//   - an attempt with no answer (response.Err, or no reply): the protocol-error counter's;
	//   - a stateful request: a write goes to every provider and only one accepts it, so its answers
	//     say nothing about who serves reads, and the refusals are kept off the node-error counter;
	//   - the router's own health check: not a client's request.
	if nodeError == nil && response != nil && response.Err == nil && response.RelayResult.GetReply() != nil &&
		rp.selection != Stateful && !rp.GetUsedProviders().IsRouterHealthCheck() {
		chainId, apiInterface := rp.chainIdAndApiInterfaceGetter.GetChainIdAndApiInterface()
		rp.metricsInf.SetRelayNodeResultMetric(chainId, apiInterface, response.RelayResult.ProviderInfo.ProviderAddress, rp.RelayStateMachine.GetProtocolMessage().GetApi().Name)
	}

	// Only successful responses (not errors) count toward cross-validation quorum, though every
	// response marks its provider as answered. Gate on CrossValidation mode: the quorumMap and per-group
	// tally are only consumed in CV mode (checkEndProcessing / HasRequiredNodeResults), so
	// Stateless/Stateful traffic skips the bookkeeping entirely — the hash was
	// already canonicalized above (before SetResponse) only when in CV mode.
	if rp.selection == CrossValidation && response != nil {
		rp.recordCrossValidationResponse(response, nodeError == nil && response.Err == nil)
	}

	// The per-user consistency seenBlock feed used to live here (Topic C F15): it wrote the served
	// provider's Reply.LatestBlock straight into the consistency reference with only a
	// monotonic-increase guard and no anti-lie cross-check. That made it the write-side root cause
	// of the confirmed F14 production bug — a provider reporting a fake-high block poisoned the
	// reference, honest providers then read as "behind" and were filtered out, and the value never
	// descended (monotonic-max, TTL kept alive by ongoing traffic) so the pod stayed broken until a
	// manual reset. Consistency now measures each endpoint against the anti-lie-guarded chain tip
	// (C-G), so this write has no reader and is deliberately gone rather than left live-but-unread.
}

// recordCrossValidationResponse marks the response's provider as answered and, when the response counts
// toward the quorum, adds it to the per-hash tally. Both are written in one critical section: the state
// machine's ticker reads them together from its own goroutine (CrossValidationMissingOnlyGroups), and must
// never see a provider as answered whose answer is not yet in the tally. The lock covers this
// bookkeeping only, not the rest of handleResponse.
func (rp *RelayProcessor) recordCrossValidationResponse(response *RelayResponse, countsTowardQuorum bool) {
	rp.lock.Lock()
	defer rp.lock.Unlock()
	if rp.crossValidationAnswered == nil {
		rp.crossValidationAnswered = make(map[string]struct{})
	}
	rp.crossValidationAnswered[response.RelayResult.ProviderInfo.ProviderAddress] = struct{}{}
	if !countsTowardQuorum {
		return
	}
	hash := response.RelayResult.ResponseHash // already cached in handleResponse (before SetResponse), canonicalized
	if hash == ([32]byte{}) && rp.compareField() != "" {
		return // the reply does not carry the compared field: no vote (comparedHash)
	}
	stat := rp.quorumMap[hash]
	if stat == nil {
		stat = &quorumStat{groupCounts: make(map[string]int)}
		rp.quorumMap[hash] = stat
	}
	stat.count++
	stat.groupCounts[quorumGroupOf(response.RelayResult)]++ // total count and per-group count recorded together
	if stat.count > rp.currentQuorumEqualResults {
		rp.currentQuorumEqualResults = stat.count
	}
}

func (rp *RelayProcessor) readExistingResponses() {
	for {
		select {
		case response := <-rp.responses:
			rp.handleResponse(response)
		default:
			// No more responses immediately available, exit the loop
			return
		}
	}
}

// CrossValidationStragglerResult describes how a cross-validation straggler resolved (MAG-2187): a
// provider that was queried but whose response had not arrived when the quorum early-exit built the
// reply (surfaced to the client in the pending-providers header).
type CrossValidationStragglerResult struct {
	ProviderAddress string
	ProviderGroup   string        // "" folds to common.DefaultProviderGroup at the metric layer
	Outcome         string        // one of common.CrossValidationStragglerOutcome*
	Delay           time.Duration // how long after the reply the straggler resolved (watch duration for not-received)
	// ResponseHash is the late response's own content hash, the value compared against the consensus
	// to produce Outcome. Zero when there was no content to hash (node-error, protocol-error,
	// not-received), which the debug event surface renders as "no hash" rather than as a differing
	// one (MAG-2772).
	ResponseHash [32]byte
}

// WatchCrossValidationStragglers consumes responses that arrive on the processor's channel AFTER the
// early-exit reply, classifies each against the reached consensus, and reports it via record. It returns
// once every pending provider is accounted for, maxWait elapses, or ctx is done; providers still missing
// at that point are reported once with the not-received outcome. Responses from providers outside
// pendingProviders (e.g. an earlier retry batch's straggler, which the pending header does not cover)
// are consumed and dropped.
//
// Concurrency contract: start this only after the reply headers are built. WaitForResults has returned
// by then and nothing else reads rp.responses post-reply (readExistingResponses only runs inside
// NodeResults, which has no post-reply caller), so the watcher is the channel's sole reader. It never
// touches ResultsManager/quorumMap — classification is pure — so it cannot race the header path's reads.
func (rp *RelayProcessor) WatchCrossValidationStragglers(ctx context.Context, pendingProviders []string, consensusHash [32]byte, maxWait time.Duration, record func(CrossValidationStragglerResult)) {
	if rp == nil || record == nil {
		return
	}
	pending := make(map[string]struct{}, len(pendingProviders))
	for _, addr := range pendingProviders {
		if addr != "" {
			pending[addr] = struct{}{}
		}
	}
	if len(pending) == 0 {
		return
	}
	protocolMessage := rp.RelayStateMachine.GetProtocolMessage()
	start := time.Now()
	timer := time.NewTimer(maxWait)
	defer timer.Stop()
	resolve := func(response *RelayResponse) {
		if response == nil {
			return
		}
		addr := response.RelayResult.ProviderInfo.ProviderAddress
		if _, watched := pending[addr]; !watched {
			return
		}
		delete(pending, addr)
		outcome, responseHash := classifyStragglerResponse(response, consensusHash, protocolMessage, rp.compareField())
		if outcome == common.CrossValidationStragglerOutcomeDisagreed {
			// A reply read off the channel was not hashed by handleResponse; the classifier just did.
			late := response.RelayResult
			late.ResponseHash = responseHash
			if rp.CrossValidationAgrees(consensusHash, late) {
				outcome = common.CrossValidationStragglerOutcomeAgreed
			}
		}
		record(CrossValidationStragglerResult{
			ProviderAddress: addr,
			ProviderGroup:   response.RelayResult.ProviderInfo.ProviderGroup,
			Outcome:         outcome,
			Delay:           time.Since(start),
			ResponseHash:    responseHash,
		})
	}
	// resolveFromRecorded resolves pending providers whose response never reaches this watcher's
	// channel reads because another reader consumed it: a state-machine reader still blocked on
	// rp.responses when processing timed out drains responses while dying (select prefers ready
	// channels over its cancelled ctx pseudo-randomly). Whatever it consumed went through
	// handleResponse and is recorded in the ResultsManager, so classify from the stored result
	// instead of misreporting the provider as not-received. Checked at watcher start (theft happens
	// at reply time) and again at give-up as the final word before declaring not-received.
	resolveFromRecorded := func() {
		if len(pending) == 0 {
			return
		}
		// resolveOne records a watched provider from its stored result and drops it from pending;
		// a no-op for providers not in the pending set (already resolved, or never watched).
		// responseHash is the stored content hash, zero for the outcomes with nothing to hash.
		resolveOne := func(addr, group, outcome string, responseHash [32]byte) {
			if _, watched := pending[addr]; !watched {
				return
			}
			delete(pending, addr)
			record(CrossValidationStragglerResult{
				ProviderAddress: addr,
				ProviderGroup:   group,
				Outcome:         outcome,
				Delay:           time.Since(start),
				ResponseHash:    responseHash,
			})
		}
		successResults, nodeErrorResults, protocolErrorResults := rp.GetResultsData()
		for _, result := range successResults {
			// handleResponse cached ResponseHash via comparedHash (zero for empty replies),
			// so this is the same comparison classifyStragglerResponse would have made.
			outcome := common.CrossValidationStragglerOutcomeDisagreed
			if rp.CrossValidationAgrees(consensusHash, result) {
				outcome = common.CrossValidationStragglerOutcomeAgreed
			}
			resolveOne(result.ProviderInfo.ProviderAddress, result.ProviderInfo.ProviderGroup, outcome, result.ResponseHash)
		}
		for _, result := range nodeErrorResults {
			resolveOne(result.ProviderInfo.ProviderAddress, result.ProviderInfo.ProviderGroup, common.CrossValidationStragglerOutcomeNodeError, [32]byte{})
		}
		for _, relayError := range protocolErrorResults {
			resolveOne(relayError.ProviderInfo.ProviderAddress, relayError.ProviderInfo.ProviderGroup, common.CrossValidationStragglerOutcomeProtocolError, [32]byte{})
		}
	}
	// giveUp runs on deadline/cancel. It first drains responses already sitting in the buffered
	// channel: select picks among ready cases pseudo-randomly, so the timer can win a round even
	// though a response arrived in time (and record()'s log+metric I/O can push the loop past the
	// deadline while later responses sit buffered) — those must be classified by content, not
	// misreported as not-received. Then it consults the recorded results (responses another reader
	// consumed). Only providers with genuinely no response are reported missing.
	giveUp := func() {
		for len(pending) > 0 {
			select {
			case response := <-rp.responses:
				resolve(response)
			default:
				resolveFromRecorded()
				for addr := range pending {
					record(CrossValidationStragglerResult{
						ProviderAddress: addr,
						Outcome:         common.CrossValidationStragglerOutcomeNotReceived,
						Delay:           time.Since(start),
					})
				}
				return
			}
		}
	}
	resolveFromRecorded()
	for len(pending) > 0 {
		select {
		case response := <-rp.responses:
			resolve(response)
		case <-timer.C:
			giveUp()
			return
		case <-ctx.Done():
			giveUp()
			return
		}
	}
}

// classifyStragglerResponse maps a late cross-validation response to its straggler outcome, and
// returns the content hash that decision was made on. Hashing goes through comparedHash — the
// same rule as handleResponse — so a late empty reply only "agrees" with a nil-fallback consensus,
// exactly as it would have at quorum time.
//
// The returned hash is zero for the outcomes where no content was hashed (protocol error, node
// error), so a caller can tell "this provider's answer differed" from "this provider had no answer"
// rather than reading a zero hash as a differing one.
func classifyStragglerResponse(response *RelayResponse, consensusHash [32]byte, protocolMessage chainlib.ProtocolMessage, compareField string) (outcome string, responseHash [32]byte) {
	if response.Err != nil {
		return common.CrossValidationStragglerOutcomeProtocolError, [32]byte{}
	}
	reply := response.RelayResult.GetReply()
	if reply == nil {
		return common.CrossValidationStragglerOutcomeProtocolError, [32]byte{}
	}
	// A reply that does not pair with the ids the router sent (Part I §1), or a read batch reply that
	// is not the batch's shape (Part I R-O), is the provider's fault (C5), as the sender filed it
	// (common.RelayResult.UnpairedReply): its bytes are not read again.
	if response.RelayResult.UnpairedReply != nil {
		return common.CrossValidationStragglerOutcomeNodeError, [32]byte{}
	}
	if protocolMessage != nil {
		// A not-found answer is an answer under cross-validation, as at quorum time (notFoundIsAnswer).
		if foundError, _ := protocolMessage.CheckResponseError(reply.Data, response.RelayResult.StatusCode); foundError && !response.RelayResult.IsNotFoundAnswer {
			return common.CrossValidationStragglerOutcomeNodeError, [32]byte{}
		}
	}
	responseHash = comparedHash(reply.Data, compareField)
	if responseHash == consensusHash {
		return common.CrossValidationStragglerOutcomeAgreed, responseHash
	}
	return common.CrossValidationStragglerOutcomeDisagreed, responseHash
}

// this function waits for the processing results, they are written by multiple go routines and read by this go routine
// it then updates the responses in their respective place, node errors, protocol errors or success results
func (rp *RelayProcessor) WaitForResults(ctx context.Context) error {
	if rp == nil {
		return utils.FormatError("RelayProcessor.WaitForResults is nil, misuse detected", nil)
	}
	responsesCount := 0
	for {
		select {
		case response := <-rp.responses:
			responsesCount++
			rp.handleResponse(response)
			if rp.checkEndProcessing(responsesCount) {
				// we can finish processing
				return nil
			}
		case <-ctx.Done():
			return utils.FormatDebug("cancelled relay processor", utils.LogAttr("total responses", responsesCount))
		}
	}
}

// resultCount is the per-hash agreement tally built while scanning cross-validation responses: how many
// providers returned this exact response hash, one representative result for it, and the per-group breakdown
// of those providers (len(groupCounts) is the distinct-group count).
type resultCount struct {
	count       int
	result      common.RelayResult
	groupCounts map[string]int // per-group tally among the providers with this hash (len = distinct groups)
}

// quorumWinner is the outcome of selecting a cross-validation consensus winner over the per-hash tallies.
// `found` reports whether any candidate (a real response hash, or the nil-reply fallback) satisfied the
// quorum; the remaining fields let the caller both build the success result and, when found is false,
// classify the failure (no-agreement vs diversity-unmet vs group-quorum-unmet).
type quorumWinner struct {
	found            bool
	result           common.RelayResult
	hash             [32]byte // zero for a nil-reply winner (the empty-reply sentinel), as before
	count            int      // total agreement count of the chosen winner
	distinctGroups   int      // distinct groups of the chosen winner (for logging)
	qualifyingGroups int      // per-group: groups that EACH independently corroborated the chosen winner

	// Auxiliary counts for the failure-reason split, valid even when found is false:
	maxCount              int  // highest agreement count across ALL candidates, including nil replies
	maxRealCount          int  // highest REAL response-hash count, before nil replies inflate maxCount
	anyGroupReachedQuorum bool // per-group: did any single group reach its internal threshold at all
}

// selectQuorumWinner picks the cross-validation consensus winner from the per-hash agreement tallies. It is
// a pure function of its inputs (no RelayProcessor state) so the selection matrix can be unit-tested directly.
//
// Default (MinGroups) mode: the highest-count response hash that meets BOTH the agreement threshold AND the
// group-diversity requirement — a higher-count hash that fails diversity must NOT shadow a lower-count hash
// that satisfies both (P1). Per-group mode: the hash corroborated by the most groups that EACH independently
// reached the threshold, requiring at least minGroups such groups (tie-broken by total count). maxCount
// tracks the best total count regardless, only to distinguish the failure reasons.
//
// Nil replies are a fallback consensus, preferred only when no real response hash formed a diverse quorum.
// Per-group mode excludes them entirely: an empty reply is not an independent corroboration of a value.
// Ties on the deciding metric resolve to whichever hash map iteration visits first (unspecified order);
// callers and tests must not depend on the identity of a winner among equal candidates.
func selectQuorumWinner(guid uint64, countMap map[[32]byte]*resultCount, results []common.RelayResult, nilReplies, nilReplyIdx int, nilReplyGroups map[string]struct{}, crossValidationSize, minGroups int, perGroup bool) quorumWinner {
	var w quorumWinner
	for hash, count := range countMap {
		if utils.IsDebugEnabled() {
			utils.FormatDebug("🔍 [Quorum] Response group details",
				utils.LogAttr("GUID", guid),
				utils.LogAttr("responseHashHex", hex.EncodeToString(hash[:8])),
				utils.LogAttr("matchingProviders", count.count),
				utils.LogAttr("distinctGroups", len(count.groupCounts)),
				utils.LogAttr("provider", count.result.ProviderInfo.ProviderAddress),
			)
		}
		if count.count > w.maxCount {
			w.maxCount = count.count
		}
		if perGroup {
			qualGroups := QualifyingGroupCount(count.groupCounts, crossValidationSize)
			if qualGroups > 0 {
				w.anyGroupReachedQuorum = true
			}
			if qualGroups >= minGroups {
				if !w.found || qualGroups > w.qualifyingGroups || (qualGroups == w.qualifyingGroups && count.count > w.count) {
					w.found = true
					w.qualifyingGroups = qualGroups
					w.count = count.count
					w.result = count.result
					w.hash = hash
					w.distinctGroups = len(count.groupCounts)
				}
			}
		} else if count.count >= crossValidationSize && len(count.groupCounts) >= minGroups {
			// Default mode: count alone is never enough — len(groupCounts) >= minGroups means a single-group
			// hash can't win regardless of count (see hashQuorumReached for the full rule and rationale).
			if !w.found || count.count > w.count {
				w.found = true
				w.count = count.count
				w.result = count.result
				w.hash = hash
				w.distinctGroups = len(count.groupCounts)
			}
		}
	}

	// Capture the best REAL response-hash agreement count before nil replies inflate maxCount. The
	// no-agreement vs diversity-unmet split must key off real agreement: a large nil count that did NOT form
	// a diverse quorum means nothing agreed (no-agreement), not "a quorum agreed but failed to span the
	// required groups" (diversity-unmet).
	w.maxRealCount = w.maxCount

	if nilReplies > w.maxCount {
		w.maxCount = nilReplies
	}
	if !perGroup && !w.found && nilReplies >= crossValidationSize && len(nilReplyGroups) >= minGroups {
		w.found = true
		w.count = nilReplies
		w.result = results[nilReplyIdx]
		w.distinctGroups = len(nilReplyGroups)
		// Note: w.hash is intentionally left zero — the nil/empty-reply consensus has no real response hash.
		utils.FormatDebug("🔍 [Quorum] Nil replies reached quorum",
			utils.LogAttr("GUID", guid),
			utils.LogAttr("nilRepliesCount", nilReplies),
			utils.LogAttr("requiredQuorumSize", crossValidationSize),
		)
	}
	return w
}

// CrossValidationPlurality reports the largest set of successful results that returned the same response
// (MAG-2192): its size, and its providers sorted — or nil when two or more sets tie for largest, because a
// tie names no plurality. Only real responses count; nil/empty replies are not agreement on a value, which
// is why this matches quorumWinner.maxRealCount rather than maxCount. It is a pure function of the results
// so the header path can describe a failed quorum without the relay processor carrying winner state out.
// It reads the hashes handleResponse computed, so on a request that compares one field a reply without that
// field is in no set.
func CrossValidationPlurality(results []common.RelayResult) (size int, providers []string) {
	members := make(map[[32]byte][]string)
	counts := make(map[[32]byte]int)
	for _, result := range results {
		hash := comparedHashOf(result, "") // no field: a result that went through handleResponse has its hash
		if hash == [32]byte{} {
			continue
		}
		counts[hash]++
		if address := result.ProviderInfo.ProviderAddress; address != "" {
			members[hash] = append(members[hash], address)
		}
	}
	tied := false
	var pluralityHash [32]byte
	for hash, count := range counts {
		switch {
		case count > size:
			size, pluralityHash, tied = count, hash, false
		case count == size:
			tied = true
		}
	}
	if size == 0 || tied {
		return size, nil
	}
	providers = members[pluralityHash]
	sort.Strings(providers)
	return size, slices.Compact(providers)
}

func (rp *RelayProcessor) responsesCrossValidation(results []common.RelayResult, crossValidationSize int) (returnedResult *common.RelayResult, failureReason string, processingError error) {
	if crossValidationSize <= 0 {
		return nil, "", errors.New("crossValidationSize must be greater than zero")
	}

	// Log quorum validation start
	utils.FormatDebug("🔍 [Quorum Validation] Starting consensus check",
		utils.LogAttr("GUID", rp.guid),
		utils.LogAttr("totalResults", len(results)),
		utils.LogAttr("requiredQuorumSize", crossValidationSize),
		utils.LogAttr("agreementThreshold", rp.getAgreementThreshold()),
		utils.LogAttr("maxParticipants", rp.getMaxParticipants()),
	)

	countMap := make(map[[32]byte]*resultCount)
	nilReplies := 0
	nilReplyIdx := -1
	nilReplyGroups := make(map[string]struct{}) // distinct groups among nil/empty repliers (for the diversity gate)

	// Helper function to check if response data is valid
	isValidResponse := func(data []byte) bool {
		return len(data) > 0
	}

	compareField := rp.compareField()
	for idx, result := range results {
		// The hash handleResponse cached, or the same rule applied now, so the cached and recomputed
		// hashes agree (MAG-2062).
		hash := comparedHashOf(result, compareField)
		if compareField != "" && hash == ([32]byte{}) {
			// No compared field in this reply, an empty one included: it votes for nothing, not
			// even for the empty-reply fallback below.
			utils.FormatDebug("🔍 [Quorum] Response does not carry the compared field",
				utils.LogAttr("GUID", rp.guid),
				utils.LogAttr("provider", result.ProviderInfo.ProviderAddress),
				utils.LogAttr("compareField", compareField),
			)
			continue
		}
		if result.Reply != nil && result.Reply.Data != nil && isValidResponse(result.Reply.Data) {
			if count, exists := countMap[hash]; exists {
				count.count++
				count.groupCounts[quorumGroupOf(result)]++
				if utils.IsDebugEnabled() {
					utils.FormatDebug("🔍 [Quorum] Response hash matches existing group",
						utils.LogAttr("GUID", rp.guid),
						utils.LogAttr("providerIdx", idx),
						utils.LogAttr("provider", result.ProviderInfo.ProviderAddress),
						utils.LogAttr("responseHashHex", hex.EncodeToString(hash[:8])),
						utils.LogAttr("groupCount", count.count),
					)
				}
			} else {
				countMap[hash] = &resultCount{
					count:       1,
					result:      result,
					groupCounts: map[string]int{quorumGroupOf(result): 1},
				}
				if utils.IsDebugEnabled() {
					utils.FormatDebug("🔍 [Quorum] New unique response hash detected",
						utils.LogAttr("GUID", rp.guid),
						utils.LogAttr("providerIdx", idx),
						utils.LogAttr("provider", result.ProviderInfo.ProviderAddress),
						utils.LogAttr("responseHashHex", hex.EncodeToString(hash[:8])),
						utils.LogAttr("uniqueHashesCount", len(countMap)),
					)
				}
			}
		} else {
			nilReplies++
			nilReplyIdx = idx
			nilReplyGroups[quorumGroupOf(result)] = struct{}{}
			utils.FormatDebug("🔍 [Quorum] Nil or invalid response detected",
				utils.LogAttr("GUID", rp.guid),
				utils.LogAttr("providerIdx", idx),
				utils.LogAttr("nilRepliesCount", nilReplies),
			)
		}
	}

	minGroups := rp.getMinGroups()
	perGroup := rp.perGroupQuorum()

	utils.FormatDebug("🔍 [Quorum] Response groups summary",
		utils.LogAttr("GUID", rp.guid),
		utils.LogAttr("uniqueResponseGroups", len(countMap)),
		utils.LogAttr("nilReplies", nilReplies),
		utils.LogAttr("minGroups", minGroups),
		utils.LogAttr("perGroupQuorum", perGroup),
	)

	winner := selectQuorumWinner(rp.guid, countMap, results, nilReplies, nilReplyIdx, nilReplyGroups, crossValidationSize, minGroups, perGroup)

	// No response hash reached the quorum (the winner, if any, is the empty-reply fallback): look for
	// a reply that enough providers contain. It ranks below an exact agreement and above the fallback.
	// It compares whole replies, so it has no part in a request that compares one field.
	var contained containedWinner
	if compareField == "" && (!winner.found || winner.hash == ([32]byte{})) {
		contained = selectContainedWinner(results, func(count int, groupCounts map[string]int) bool {
			return rp.hashQuorumReached(count, groupCounts, crossValidationSize, minGroups)
		})
		if contained.found {
			winner.found = true
			winner.result = contained.result
			winner.hash = contained.hash
			winner.count = contained.count
			winner.distinctGroups = len(contained.groupCounts)
			winner.qualifyingGroups = 0
			if perGroup {
				winner.qualifyingGroups = QualifyingGroupCount(contained.groupCounts, crossValidationSize)
			}
		} else if !winner.found && (contained.conflictPath != "" || len(contained.oneSidedPaths) > 0) {
			utils.FormatInfo("cross-validation replies differ",
				utils.LogAttr("GUID", rp.guid),
				utils.LogAttr("conflictPath", contained.conflictPath),
				utils.LogAttr("oneSidedPaths", formatReplyPaths(contained.oneSidedPaths)))
		}
	}

	if !winner.found {
		if compareField != "" && len(countMap) == 0 && len(results) > 0 {
			// Nothing was compared: no reply carries the field, so no provider disagreed with another.
			// Most often the path is mistyped, or the requested object does not exist.
			return nil, common.CrossValidationReasonCompareFieldMissing, utils.FormatInfo("cross-validation failed: no reply carries the compared field",
				utils.LogAttr("GUID", rp.guid),
				utils.LogAttr("compareField", compareField),
				utils.LogAttr("results", len(results)),
				utils.LogAttr("agreementThreshold", crossValidationSize),
				utils.LogAttr("maxParticipants", rp.getMaxParticipants()))
		}
		if perGroup {
			// Per-group mode: either too few groups reached their own internal quorum, or the per-group
			// winners disagreed across groups (no single hash was corroborated by MinGroups groups). Both
			// surface as group-quorum-unmet, distinct from the MinGroups-mode diversity-unmet/no-agreement.
			return nil, common.CrossValidationReasonGroupQuorumUnmet, utils.FormatInfo("cross-validation failed: per-group quorum not reached",
				utils.LogAttr("GUID", rp.guid),
				utils.LogAttr("anyGroupReachedInternalQuorum", winner.anyGroupReachedQuorum),
				utils.LogAttr("minGroups", minGroups),
				utils.LogAttr("agreementThreshold", crossValidationSize),
				utils.LogAttr("maxParticipants", rp.getMaxParticipants()))
		}
		if winner.maxRealCount < crossValidationSize {
			// No REAL response hash reached the agreement threshold (a plentiful nil count that failed to
			// form a diverse quorum is still "nothing agreed", not a diversity failure).
			if rp.selection == CrossValidation {
				return nil, common.CrossValidationReasonNoAgreement, utils.FormatInfo("cross-validation failed: agreement threshold not reached",
					utils.LogAttr("GUID", rp.guid),
					utils.LogAttr("nilReplies", nilReplies),
					utils.LogAttr("results", len(results)),
					utils.LogAttr("maxMatchingResults", winner.maxCount),
					utils.LogAttr("agreementThreshold", crossValidationSize),
					utils.LogAttr("maxParticipants", rp.getMaxParticipants()))
			}
			// Stateless/Stateful modes - return original error message
			return nil, common.CrossValidationReasonNoAgreement, utils.FormatInfo("❌ [Quorum] FAILED - Majority count is less than required quorum size",
				utils.LogAttr("GUID", rp.guid),
				utils.LogAttr("nilReplies", nilReplies),
				utils.LogAttr("totalResults", len(results)),
				utils.LogAttr("maxCount", winner.maxCount),
				utils.LogAttr("crossValidationSize", crossValidationSize))
		}
		// Some hash reached the agreement threshold, but none spanned MinGroups distinct groups (1.2c).
		// A quorum within too few groups is a failure, not a success (a single-group outage/compromise
		// must not satisfy quorum on its own).
		return nil, common.CrossValidationReasonDiversityUnmet, utils.FormatInfo("cross-validation failed: group-diversity requirement not met",
			utils.LogAttr("GUID", rp.guid),
			utils.LogAttr("bestAgreementCount", winner.maxCount),
			utils.LogAttr("minGroups", minGroups),
			utils.LogAttr("agreementThreshold", crossValidationSize))
	}

	mostCommonResult := winner.result
	mostCommonResult.CrossValidation = winner.count
	mostCommonResult.ResponseHash = winner.hash // ensure the returned consensus carries the winning hash
	mostCommonResult.CrossValidationContained = contained.found
	if mostCommonResult.Reply != nil {
		rp.crossValidationConsensus.set(winner.hash, mostCommonResult.Reply.Data)
	}
	if contained.found {
		utils.FormatInfo("cross-validation agreed on a contained reply",
			utils.LogAttr("GUID", rp.guid),
			utils.LogAttr("consensusProvider", mostCommonResult.ProviderInfo.ProviderAddress),
			utils.LogAttr("agreementCount", winner.count),
			utils.LogAttr("shareOfFullestReply", contained.share),
			utils.LogAttr("fieldsOnlyInFullerReplies", formatReplyPaths(contained.toleratedPaths)))
	}

	// Log successful quorum consensus
	utils.FormatDebug("✅ [Quorum] CONSENSUS REACHED",
		utils.LogAttr("GUID", rp.guid),
		utils.LogAttr("consensusProvider", mostCommonResult.ProviderInfo.ProviderAddress),
		utils.LogAttr("consensusHashHex", hex.EncodeToString(winner.hash[:8])),
		utils.LogAttr("agreementCount", winner.count),
		utils.LogAttr("requiredQuorumSize", crossValidationSize),
		utils.LogAttr("totalResults", len(results)),
		utils.LogAttr("uniqueResponseGroups", len(countMap)),
		utils.LogAttr("consensusDistinctGroups", winner.distinctGroups),
		utils.LogAttr("perGroupQuorum", perGroup),
		utils.LogAttr("corroboratingGroups", winner.qualifyingGroups),
		utils.LogAttr("latestBlock", mostCommonResult.Reply.LatestBlock),
	)

	return &mostCommonResult, "", nil
}

// this function returns the results according to the defined strategy
// results were stored in WaitForResults and now there's logic to select which results are returned to the user
// will return an error if we did not meet quota of replies, if we did we follow the strategies:
// if return strategy == get_first: return the first success, if none: get best node error
// if strategy == stateless get majority of node responses
// on error: we will return a placeholder relayResult, with a provider address and a status code
func (rp *RelayProcessor) ProcessingResult() (returnedResult *common.RelayResult, processingError error) {
	if rp == nil {
		return nil, utils.FormatError("RelayProcessor.ProcessingResult is nil, misuse detected", nil)
	}

	rp.lock.RLock()
	defer rp.lock.RUnlock()

	successResults, nodeErrors, protocolErrors := rp.GetResultsDetail()
	successResultsCount, nodeErrorCount, protocolErrorCount := len(successResults), len(nodeErrors), len(protocolErrors)

	if rp.debugRelay {
		// adding as much debug info as possible. all successful relays, all node errors and all protocol errors
		utils.FormatDebug("[Processing Result] Debug Relay",
			utils.LogAttr("GUID", rp.guid),
			utils.LogAttr("selection", rp.selection),
			utils.LogAttr("agreementThreshold", rp.getAgreementThreshold()),
			utils.LogAttr("maxParticipants", rp.getMaxParticipants()))
		utils.FormatDebug("[Processing Debug] number of node results", utils.LogAttr("GUID", rp.guid), utils.LogAttr("successResultsCount", successResultsCount), utils.LogAttr("nodeErrorCount", nodeErrorCount), utils.LogAttr("protocolErrorCount", protocolErrorCount))
		for idx, result := range successResults {
			utils.FormatDebug("[Processing Debug] success result", utils.LogAttr("GUID", rp.guid), utils.LogAttr("idx", idx), utils.LogAttr("result", result))
		}
		for idx, result := range nodeErrors {
			utils.FormatDebug("[Processing Debug] node result", utils.LogAttr("GUID", rp.guid), utils.LogAttr("idx", idx), utils.LogAttr("result", result))
		}
		for idx, result := range protocolErrors {
			utils.FormatDebug("[Processing Debug] protocol error", utils.LogAttr("GUID", rp.guid), utils.LogAttr("idx", idx), utils.LogAttr("result", result))
		}
		utils.FormatDebug("[ProcessingResult]:", utils.LogAttr("GUID", rp.guid), utils.LogAttr("successResultsCount", successResultsCount))
	}

	// Process results based on selection mode
	switch rp.selection {
	case CrossValidation:
		return rp.processCrossValidationResult(successResults, successResultsCount, nodeErrorCount, rp.getAgreementThreshold())

	case Stateful, Stateless:
		// Stateful (fan-out, no retries) and Stateless (sequential retries) differ only in the state
		// machine; result selection here is identical for both.
		return rp.processNonCrossValidationResult(successResults, nodeErrors, protocolErrors)

	default:
		return nil, utils.FormatError("unknown selection mode", nil, utils.LogAttr("selection", rp.selection))
	}
}

// processCrossValidationResult handles result processing for CrossValidation mode.
// Only successful responses count towards consensus - node errors are ignored.
func (rp *RelayProcessor) processCrossValidationResult(
	successResults []common.RelayResult,
	successResultsCount, nodeErrorCount, requiredCrossValidationSize int,
) (*common.RelayResult, error) {
	// Check if we have enough successful responses
	if successResultsCount >= requiredCrossValidationSize {
		result, failureReason, err := rp.responsesCrossValidation(successResults, requiredCrossValidationSize)
		if err == nil {
			// Successes formed a quorum
			utils.FormatDebug("✅ [ProcessingResult] Quorum formed with success responses",
				utils.LogAttr("GUID", rp.guid),
				utils.LogAttr("successCount", successResultsCount),
				utils.LogAttr("quorumCount", result.CrossValidation),
				utils.LogAttr("selectedProvider", result.ProviderInfo.ProviderAddress),
				utils.LogAttr("nodeErrorCount", nodeErrorCount),
			)
			return result, nil
		}
		// Successful responses exist but did not form a quorum (either no agreement or insufficient group
		// diversity). Carry the specific reason on the minimal result so the client header can expose it.
		// The description is the router's sentence for a gRPC caller (common.WithRouterSentence); the
		// reason is in the failure-reason header.
		const noQuorum = "cross-validation failed: successful responses did not reach a diverse quorum"
		return &common.RelayResult{StatusCode: http.StatusInternalServerError, CrossValidationFailureReason: failureReason},
			common.WithRouterSentence(noQuorum, utils.FormatError(noQuorum,
				err,
				utils.LogAttr("GUID", rp.guid),
				utils.LogAttr("failureReason", failureReason),
				utils.LogAttr("successCount", successResultsCount),
				utils.LogAttr("agreementThreshold", requiredCrossValidationSize),
				utils.LogAttr("nodeErrorCount", nodeErrorCount),
			))
	}

	// Not enough successful responses
	// Return a minimal result so headers can be attached. The description is the router's sentence
	// for a gRPC caller (common.WithRouterSentence).
	const tooFewResponses = "cross-validation failed: insufficient successful responses"
	return &common.RelayResult{StatusCode: http.StatusInternalServerError, CrossValidationFailureReason: common.CrossValidationReasonInsufficientResponses},
		common.WithRouterSentence(tooFewResponses, utils.FormatError(tooFewResponses,
			nil,
			utils.LogAttr("GUID", rp.guid),
			utils.LogAttr("successCount", successResultsCount),
			utils.LogAttr("agreementThreshold", requiredCrossValidationSize),
			utils.LogAttr("nodeErrorCount", nodeErrorCount),
			utils.LogAttr("maxParticipants", rp.getMaxParticipants()),
		))
}

// processNonCrossValidationResult handles Stateful and Stateless modes, which share the same result
// selection: the first success, else the provider's answer of the best kind, else a failure result
// built from the protocol errors. (Stateful fans out without retries and Stateless retries
// sequentially, but that difference lives in the state machine, not here.)
//
// When every provider failed, the answers are ranked by kind, not by arrival (Part I R-K, MAG-5061
// item 2, MAG-5232 Expected 8; failureKind): C2 > C3 > C5 / unknown > C4 > C6, a node error and an
// upstream's error status alike. A 429 beats a 403, and a revert beats the "method not found" of a
// provider that refused first (MAG-2771). Among answers of one kind a node error comes first, then
// the first to arrive. One exception: a provider's answer that it does not hold the record
// (IsNotFoundAnswer, MAG-5121 P6) is the reply, as an answer, unless another answer is the caller's
// mistake (C2). A transport failure is no provider's answer and has no kind: the router
// speaks for itself only when no provider answered (buildFailureResult, MAG-4218).
func (rp *RelayProcessor) processNonCrossValidationResult(
	successResults []common.RelayResult,
	nodeErrors, protocolErrors []RelayError,
) (*common.RelayResult, error) {
	// Return first success if available
	if len(successResults) > 0 {
		result := successResults[0]
		return &result, nil
	}

	best, nodeKind := bestNodeError(nodeErrors)
	if best >= 0 {
		upstreamKind, answered := bestUpstreamAnswerKind(protocolErrors)
		// No provider held the record, and one answered that it does not (MAG-5121 P6): that
		// answer is the reply, as an answer (no node-error header), and it is never cached
		// (IsNotFoundAnswer). It beats a fault, a limit or a refusal from another provider: those
		// are claims about the provider, this one is about the record. Only the caller's mistake
		// (C2), the same from every provider, still comes first.
		if nodeKind < kindCallersMistake && (!answered || upstreamKind < kindCallersMistake) {
			for i := range nodeErrors {
				if nodeErrors[i].Response != nil && nodeErrors[i].Response.RelayResult.IsNotFoundAnswer {
					result := nodeErrors[i].Response.RelayResult
					result.IsNodeError = false
					return &result, nil
				}
			}
		}
		if !answered || nodeKind >= upstreamKind {
			result := nodeErrors[best].Response.RelayResult
			return &result, nil
		}
	}

	// No node error, or an upstream's answer of a better kind: build the failure result from the
	// protocol errors.
	return rp.buildFailureResult(protocolErrors)
}

// onlyRateLimited reports whether at least one attempt failed and every failure was an
// upstream rate limit — a typed 429 protocol error, or a node error the classifier flagged
// IsRateLimited (a batch reply only when every element is one).
//
// Pure over the slices handed to it: it takes no lock of its own, and it does not depend on
// rp.lock. Callers pass the results they already read via GetResultsData, which snapshots
// them under the results manager's own rm.lock — a different mutex from rp.lock, and the one
// that actually guards this memory.
func onlyRateLimited(nodeErrorResults []common.RelayResult, protocolErrorResults []RelayError) bool {
	if len(nodeErrorResults)+len(protocolErrorResults) == 0 {
		return false
	}
	for _, result := range nodeErrorResults {
		// A batch whose worst element is a rate limit beside answers or other errors was not refused
		// for rate as a whole: it is not sent again (rulebook Part I R-O, "a read batch whose every
		// attempt was rate-limited is retried on another provider, as on main"; MAG-5248 item 8).
		if !result.IsRateLimited || result.BatchReading.Mixed() {
			return false
		}
	}
	for _, protocolError := range protocolErrorResults {
		if !errors.Is(protocolError.GetError(), common.StatusCodeError429) {
			return false
		}
	}
	return true
}

// slotAlreadyUsed reports whether a failed copy's reply carries a slot-already-used signature
// (common.RelayResult.IsSlotAlreadyUsed, set by the results manager on a write's node errors and on
// the upstream answers its protocol errors carry). Pure over the slices, like onlyRateLimited.
func slotAlreadyUsed(nodeErrorResults []common.RelayResult, protocolErrorResults []RelayError) bool {
	for _, result := range nodeErrorResults {
		if result.IsSlotAlreadyUsed {
			return true
		}
	}
	for _, protocolError := range protocolErrorResults {
		if protocolError.Response != nil && protocolError.Response.RelayResult.IsSlotAlreadyUsed {
			return true
		}
	}
	return false
}

// buildFailureResult constructs an error result from the protocol errors when no provider's answer
// was better (processNonCrossValidationResult). It returns the best protocol error's own RelayResult,
// whose ProviderInfo.ProviderAddress is a SINGLE provider — the source of the error body being
// returned. It must never be a comma-joined list: packing the whole attempted set here made
// appendHeadersToRelayResult treat the joined blob as the resolver name and append it after the
// per-attempt names, so on the all-transport-errors path Router-Provider-Address listed ~2x the
// providers and disagreed with Router-Retries (MAG-2351).
func (rp *RelayProcessor) buildFailureResult(protocolErrors []RelayError) (*common.RelayResult, error) {
	returnedResult := &common.RelayResult{StatusCode: http.StatusInternalServerError}
	var processingError error

	var bestRouterError *common.RouterError
	if len(protocolErrors) > 0 {
		protocolErr := rp.GetBestProtocolErrorMessageForUser()
		processingError = protocolErr.Err
		bestRouterError = protocolErr.RouterError
		// The reply may come from a different error than the one logged and returned: the
		// majority pick breaks ties at random, and here it would decide the client's status.
		replyErr := replyProtocolError(protocolErr, protocolErrors)
		if replyErr.Response != nil {
			returnedResult = &replyErr.Response.RelayResult
		}
		// MAG-4218, MAG-4481: hand the listener the upstream's own answer (status + body, as is,
		// a 429 included), or the kind of failure with a 502 (504 for a timeout) when no upstream
		// answered.
		//
		// Copy before stamping: returnedResult aliases the STORED RelayResult (the assignment above
		// takes its address), and this runs under a read lock holding nothing of rm.lock. Mutating
		// in place would write shared state without the write lock and make the stamp permanent
		// for every later ProcessingResult call.
		if cf := clientFacingFromProtocolError(replyErr.Err, replyErr.RouterError); cf != nil {
			stamped := *returnedResult
			stamped.ClientFacing = cf
			if cf.UpstreamStatus != 0 {
				stamped.StatusCode = cf.UpstreamStatus
			} else {
				stamped.StatusCode = NoAnswerStatus(cf)
			}
			returnedResult = &stamped
		} else if onlyRateLimited(nil, protocolErrors) {
			// Every attempt was refused for rate, but none carried a node status to forward: a 429
			// on a WebSocket handshake, or a gRPC RESOURCE_EXHAUSTED. Without a status the HTTP
			// listeners would send 500, so say what the nodes said: 429. A forwarded node answer
			// never reaches this branch, so its status is never overwritten.
			stamped := *returnedResult
			stamped.StatusCode = http.StatusTooManyRequests
			returnedResult = &stamped
		}
	}

	// One line per failed relay: the classified one when there is a classification, and the plain
	// one otherwise. The returned error reads the same either way. Each attempt was counted by its
	// sender, so a client's request is counted once more under source="request", apart from them;
	// the router's own relays are not.
	if bestRouterError != nil {
		chainID, apiInterface := rp.chainIdAndApiInterfaceGetter.GetChainIdAndApiInterface()
		if common.ErrorSourceOf(rp.ctx) == common.ErrorSourceClient {
			common.EmitErrorMetric(bestRouterError, chainID, common.ErrorOrigin{APIInterface: apiInterface, Source: common.ErrorSourceRequest})
		}
		common.LogCodedErrorLine("failed relay, insufficient results", processingError, bestRouterError,
			chainID, 0, "", utils.LogAttr("GUID", rp.guid))
		return returnedResult, utils.FormatErrorSilent("failed relay, insufficient results", processingError, utils.LogAttr("GUID", rp.guid))
	}

	return returnedResult, utils.FormatError("failed relay, insufficient results", processingError, utils.LogAttr("GUID", rp.guid))
}
