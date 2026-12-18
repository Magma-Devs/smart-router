package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	commonlib "github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/stretchr/testify/require"
)

// verificationLogLines returns the buffered log records about one provider's
// verification checks, oldest first.
func verificationLogLines(t *testing.T, provider string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, raw := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 0) {
		var record map[string]any
		require.NoError(t, json.Unmarshal(raw, &record))
		if record["provider"] != provider {
			continue
		}
		if message, _ := record["message"].(string); message == "verification check failing" || message == "verification check passes again" {
			out = append(out, record)
		}
	}
	return out
}

// One line when a check starts failing and one when it passes again, not one per pass. A
// check that takes another's place is one line naming it, and the failure keeps its start
// (MAG-4505 comment 30715: "one error log line when a check starts failing, one info line
// when it passes again").
func TestTrackFailures_LogsEachTransitionOnce(t *testing.T) {
	requireLogStateRestored(t, "each transition", testTrackFailures_LogsEachTransitionOnce)
}

func testTrackFailures_LogsEachTransitionOnce(t *testing.T) {
	utils.EnableDebugLogBuffer(1000)
	t.Cleanup(utils.DisableDebugLogBuffer)
	utils.ClearDebugLogBuffer()
	const provider = "track-logs-provider"
	inputs := &chainReverifyInputs{rpcEndpoint: bootTestEndpoint()}
	start := time.Date(2026, 10, 25, 20, 0, 0, 0, time.UTC)
	out := func(check string) []metrics.ProviderVerificationFailure {
		return []metrics.ProviderVerificationFailure{{Scope: metrics.VerificationScopeProvider, Check: check}}
	}

	inputs.trackFailures(reverifyTierStatic, provider, out(chainlib.CheckConnect), start)
	inputs.trackFailures(reverifyTierStatic, provider, out(chainlib.CheckConnect), start.Add(time.Minute))
	tracked := inputs.trackFailures(reverifyTierStatic, provider, out("chain-id"), start.Add(2*time.Minute))
	require.Equal(t, start, tracked[0].Since, "a provider that moves to another check keeps when it started failing")
	inputs.trackFailures(reverifyTierStatic, provider, nil, start.Add(5*time.Minute))
	inputs.trackFailures(reverifyTierStatic, provider, []metrics.ProviderVerificationFailure{
		{Scope: metrics.VerificationScopeNone, Check: "tokens-owner-indexed", Severity: metrics.VerificationSeverityWarning},
	}, start.Add(6*time.Minute))

	lines := verificationLogLines(t, provider)
	require.Len(t, lines, 4)
	require.Equal(t, "error", lines[0]["level"])
	require.Equal(t, "verification check failing", lines[0]["message"])
	require.Equal(t, chainlib.CheckConnect, lines[0]["check"])

	require.Equal(t, "chain-id", lines[1]["check"], "the change of check is one line")
	require.Equal(t, chainlib.CheckConnect, lines[1]["previousCheck"])
	require.Equal(t, start.Format(time.RFC3339), lines[1]["since"])

	require.Equal(t, "info", lines[2]["level"])
	require.Equal(t, "verification check passes again", lines[2]["message"])
	require.Equal(t, "chain-id", lines[2]["check"])
	require.Equal(t, "5m0s", lines[2]["failedFor"])

	require.Equal(t, "warn", lines[3]["level"], "a Warning check failing is a warning, not an error")
	require.Empty(t, inputs.failing["static|"+provider][0].Service)
}

// A provider out of the pairing is listed by the check that took it out alone, but it
// did not pass what else it failed (review of #602). Its missing websocket url logs no
// "passes again" when it goes out and no second line when it is back, and keeps its
// start; an archive check that it passes when it is back passes again then, counted
// from its own start.
func TestTrackFailures_AProviderOutOfThePairingPassesNothingItFailed(t *testing.T) {
	requireLogStateRestored(t, "a provider out of the pairing", testTrackFailures_AProviderOutOfThePairingPassesNothingItFailed)
}

func testTrackFailures_AProviderOutOfThePairingPassesNothingItFailed(t *testing.T) {
	utils.EnableDebugLogBuffer(1000)
	t.Cleanup(utils.DisableDebugLogBuffer)
	utils.ClearDebugLogBuffer()
	const provider = "track-held-provider"
	inputs := &chainReverifyInputs{rpcEndpoint: bootTestEndpoint()}
	start := time.Date(2026, 11, 12, 10, 0, 0, 0, time.UTC)
	missing := metrics.ProviderVerificationFailure{Scope: metrics.VerificationScopeService, Service: chainlib.WebSocketExtension, Check: chainlib.CheckMissingURL}
	archive := metrics.ProviderVerificationFailure{Scope: metrics.VerificationScopeService, Service: "archive", Check: "pruning"}
	out := []metrics.ProviderVerificationFailure{{Scope: metrics.VerificationScopeProvider, Check: "chain-id"}}

	inputs.trackFailures(reverifyTierStatic, provider, []metrics.ProviderVerificationFailure{missing, archive}, start)
	tracked := inputs.trackFailures(reverifyTierStatic, provider, out, start.Add(20*time.Minute))
	require.Len(t, tracked, 1, "while it is out, the provider is published by the check that took it out")
	inputs.trackFailures(reverifyTierStatic, provider, out, start.Add(21*time.Minute))
	tracked = inputs.trackFailures(reverifyTierStatic, provider, []metrics.ProviderVerificationFailure{missing}, start.Add(25*time.Minute))

	require.Len(t, tracked, 1)
	require.Equal(t, chainlib.CheckMissingURL, tracked[0].Check)
	require.Equal(t, start, tracked[0].Since, "the url is missing since the start, not since the readmit")
	require.Empty(t, inputs.heldWhileOut, "nothing is held once the provider is back")

	lines := verificationLogLines(t, provider)
	checks := make([]any, 0, len(lines))
	for _, line := range lines {
		checks = append(checks, line["check"])
	}
	require.Equal(t, []any{chainlib.CheckMissingURL, "pruning", "chain-id", "chain-id", "pruning"}, checks,
		"the start fails missing-url and pruning, the demote fails chain-id alone, the readmit passes chain-id and pruning")
	require.Equal(t, "verification check failing", lines[2]["message"])
	require.Nil(t, lines[2]["previousCheck"], "chain-id takes no part's place")
	require.Equal(t, "verification check passes again", lines[3]["message"])
	require.Equal(t, "5m0s", lines[3]["failedFor"])
	require.Equal(t, "verification check passes again", lines[4]["message"])
	require.Equal(t, "25m0s", lines[4]["failedFor"], "pruning failed from the start until the readmit")
}

// GET /debug/verification shows, per configured provider, what it is failing with the
// start the gauge publishes, whether it is in the pairing, and each check's next retry.
func TestDebugVerification_ShowsFailingChecksAndRetries(t *testing.T) {
	const spec = "VERIFYDEBUG"
	const chainKey = spec + "jsonrpc" // RPCEndpoint.Key()
	out, served := &routersession.RPCStaticProviderEndpoint{Name: "out"}, &routersession.RPCStaticProviderEndpoint{Name: "served"}
	inputs := &chainReverifyInputs{
		configuredStatic: []*routersession.RPCStaticProviderEndpoint{out, served},
		refusedFor: func(p *routersession.RPCStaticProviderEndpoint) []metrics.ProviderVerificationFailure {
			if p.Name == "served" {
				return []metrics.ProviderVerificationFailure{{Scope: metrics.VerificationScopeService, Service: "archive", Check: "pruning"}}
			}
			return nil
		},
		retries: newRetrySchedule(),
	}
	rpsr := newVerificationFailedRouter(t, spec, inputs)
	rpsr.providerSessions[chainKey] = sessionsFor("served")
	inputs.noteFailure(reverifyTierStatic, "out", &chainlib.VerificationFailure{Check: "chain-id", Err: errors.New("0x89")})
	chainID := chainlib.CheckID{Name: "chain-id"}
	inputs.retries.reconcile(reverifyTierStatic, "out", nil, []chainlib.CheckID{chainID}, time.Time{}, true)
	inputs.retries.reconcile(reverifyTierStatic, "served", nil, []chainlib.CheckID{{Name: "pruning", Extension: "archive"}, {}}, time.Time{}, true)
	rpsr.publishServingTierLocked(chainKey)

	state := getVerificationDebugState(t, rpsr)
	require.Equal(t, VerificationRetryDelay.String(), state.RetryDelay)
	require.Len(t, state.Chains, 1)
	providers := state.Chains[0].Providers
	require.Len(t, providers, 2)

	require.Equal(t, "out", providers[0].Provider)
	require.False(t, providers[0].InPairing)
	require.Len(t, providers[0].Failing, 1)
	require.Equal(t, "chain-id", providers[0].Failing[0].Check)
	require.Equal(t, metrics.VerificationSeverityFail, providers[0].Failing[0].Severity)
	require.Len(t, providers[0].Retries, 1)
	require.Equal(t, "chain-id", providers[0].Retries[0].Check)
	require.Equal(t, 1, providers[0].Retries[0].Attempts)
	require.False(t, providers[0].Retries[0].WholePass)

	require.Equal(t, "served", providers[1].Provider)
	require.True(t, providers[1].InPairing)
	require.Equal(t, "archive", providers[1].Failing[0].Service)
	require.Len(t, providers[1].Retries, 2, "each check on its own schedule")
	var archive, whole bool
	for _, retry := range providers[1].Retries {
		archive = archive || (retry.Check == "pruning" && retry.Extension == "archive" && retry.Addon == "")
		whole = whole || (retry.WholePass && retry.Check == "")
	}
	require.True(t, archive, "the archive check, named by its verification and extension")
	require.True(t, whole, "a failure no check owns retries the whole pass")

	require.Nil(t, state.Chains[0].Dark, "a chain that serves has no dark cadence")

	gauge := verificationFailedSeries(t, spec)
	require.Equal(t, float64(providers[0].Failing[0].Since.Unix()), gauge["out|static|provider||chain-id|Fail"], "the debug endpoint and the gauge agree on the start")
	require.Equal(t, float64(providers[1].Failing[0].Since.Unix()), gauge["served|static|service|archive|pruning|PartialFail"])
}

// With metrics off (--metrics-listen-address disabled, the default), the router still
// tracks what its providers fail: the logs and the debug endpoint do not depend on it.
func TestDebugVerification_WorksWithMetricsOff(t *testing.T) {
	rpsr := createTestRPCSmartRouter()
	_, endpoint := createTestSessionManager("BSC", "jsonrpc")
	chainKey := endpoint.Key()
	inputs := &chainReverifyInputs{rpcEndpoint: endpoint, configuredStatic: bootTestProviders("out")}
	rpsr.reverifyInputs = map[string]*chainReverifyInputs{chainKey: inputs}
	inputs.noteFailure(reverifyTierStatic, "out", &chainlib.VerificationFailure{Check: chainlib.CheckConnect, Err: errors.New("refused")})
	require.Nil(t, rpsr.smartRouterMetricsManager)
	rpsr.publishServingTierLocked(chainKey)

	state := getVerificationDebugState(t, rpsr)
	require.Len(t, state.Chains, 1)
	require.Equal(t, chainlib.CheckConnect, state.Chains[0].Providers[0].Failing[0].Check)
}

// While a chain serves nothing, GET /debug/verification shows its dark cadence (MAG-5728):
// when the next dark pass starts, how many have started since the chain went dark, and
// whether one is in progress. The provider's own retry does not move meanwhile, as a dark
// pass counts as no attempt. Before, the endpoint showed only that retry, its nextRetryAt in
// the past, and none of the passes the router ran.
func TestDebugVerification_ShowsADarkChainsCadence(t *testing.T) {
	prev := retryDarkBaseInterval
	retryDarkBaseInterval = 300 * time.Millisecond
	t.Cleanup(func() { retryDarkBaseInterval = prev })
	gate := newProbeGate()
	var down atomic.Bool
	down.Store(true)
	rig := darkRig(t, []string{"only"}, func(ctx context.Context, _ *routersession.RPCStaticProviderEndpoint, _ []chainlib.CheckID) error {
		if !down.Load() {
			return nil
		}
		_ = gate.wait(ctx)
		return errors.New("timed out")
	})
	t.Cleanup(gate.open)
	failingWhole(rig.inputs.retries, reverifyTierStatic, "only", time.Time{})
	chain := func() verificationDebugChain {
		t.Helper()
		state := getVerificationDebugState(t, rig.rpsr)
		require.Len(t, state.Chains, 1)
		return state.Chains[0]
	}
	ownRetry := func() time.Time {
		t.Helper()
		retries := chain().Providers[1].Retries // steady, then only
		require.Len(t, retries, 1)
		return retries[0].NextRetryAt
	}
	retryAt := ownRetry()

	rig.run(t)
	require.Eventually(t, func() bool { return chain().Dark != nil }, 2*time.Second, 5*time.Millisecond, "the loop finds the chain dark")
	dark := chain().Dark
	require.Zero(t, dark.Passes, "no dark pass has started yet")
	require.False(t, dark.PassInProgress)
	require.NotNil(t, dark.NextPassAt)
	require.InDelta(t, retryDarkBaseInterval, dark.NextPassAt.Sub(dark.Since), float64(50*time.Millisecond),
		"the first pass starts a dark backoff after the chain went dark")

	waitFor(t, gate.entered, "the first dark pass to probe")
	dark = chain().Dark
	require.Equal(t, 1, dark.Passes)
	require.True(t, dark.PassInProgress)
	require.Nil(t, dark.NextPassAt, "the next pass starts only once this one has ended")

	time.Sleep(400 * time.Millisecond) // the pass outlasts the next backoff's first half
	ended := time.Now()
	gate.open()
	require.Eventually(t, func() bool { d := chain().Dark; return d != nil && !d.PassInProgress }, 2*time.Second, 5*time.Millisecond)
	dark = chain().Dark
	require.Equal(t, 1, dark.Passes)
	require.NotNil(t, dark.NextPassAt)
	require.False(t, dark.NextPassAt.Before(ended.Add(2*retryDarkBaseInterval)), "the next pass starts a doubled backoff after this one ended")
	require.True(t, dark.NextPassAt.Before(ended.Add(2*retryDarkBaseInterval+time.Second)))
	require.Equal(t, retryAt, ownRetry(), "the provider's own retry does not move")

	down.Store(false)
	require.Eventually(t, func() bool { return chain().Dark == nil }, 5*time.Second, 10*time.Millisecond,
		"the next pass admits it, and the chain serves: no dark cadence")
	require.True(t, rig.serving(reverifyTierStatic, "only"))
}

// A chain that serves again shows no dark cadence at once, before its loop looks at it again.
// And a chain that goes dark again starts its cadence over: its first pass comes a base dark
// backoff after it went dark, not after the backoff the last dark spell had doubled to.
func TestDebugVerification_ADarkChainThatServesAndGoesDarkAgainStartsOver(t *testing.T) {
	prevBase, prevMax := retryDarkBaseInterval, retryMaxInterval
	retryDarkBaseInterval, retryMaxInterval = 200*time.Millisecond, 800*time.Millisecond
	t.Cleanup(func() { retryDarkBaseInterval, retryMaxInterval = prevBase, prevMax })
	rig := darkRig(t, []string{"only"}, func(context.Context, *routersession.RPCStaticProviderEndpoint, []chainlib.CheckID) error {
		return errors.New("still down")
	})
	// only's own retry is an hour away, so no retry but the dark passes runs: a retry of the
	// chain while it serves would put the backoff back to base by itself.
	failingWhole(rig.inputs.retries, reverifyTierStatic, "only", time.Now().Add(time.Hour))
	chain := func() verificationDebugChain {
		t.Helper()
		state := getVerificationDebugState(t, rig.rpsr)
		require.Len(t, state.Chains, 1)
		return state.Chains[0]
	}
	setSessions := func(sessions map[uint64]*routersession.ConsumerSessionsWithProvider) {
		rig.rpsr.mu.Lock()
		defer rig.rpsr.mu.Unlock()
		rig.rpsr.providerSessions[rig.chainKey] = sessions
	}

	rig.run(t)
	require.Eventually(t, func() bool { d := chain().Dark; return d != nil && d.Passes >= 3 }, 5*time.Second, 5*time.Millisecond,
		"three dark passes double the backoff to its cap")

	setSessions(map[uint64]*routersession.ConsumerSessionsWithProvider{0: createTestProviderSession("steady", 1)})
	require.Nil(t, chain().Dark, "a chain that serves shows no dark cadence, before its loop looks again")
	rig.inputs.retries.signal()
	require.Eventually(t, func() bool { _, dark := rig.inputs.retries.darkState(); return !dark }, 2*time.Second, 5*time.Millisecond,
		"the loop clears the cadence")

	setSessions(map[uint64]*routersession.ConsumerSessionsWithProvider{})
	rig.inputs.retries.signal()
	var dark *verificationDebugDark
	require.Eventually(t, func() bool { dark = chain().Dark; return dark != nil }, 2*time.Second, 5*time.Millisecond,
		"the loop finds the chain dark again")
	require.Zero(t, dark.Passes, "the count starts over")
	require.NotNil(t, dark.NextPassAt)
	require.InDelta(t, retryDarkBaseInterval, dark.NextPassAt.Sub(dark.Since), float64(100*time.Millisecond),
		"the first pass of the new spell comes a base dark backoff after it went dark")
}

// The schedule's dark cadence: since when the chain has been dark, the passes started
// since, the next one's start, and nothing once the chain serves.
func TestRetrySchedule_DarkCadence(t *testing.T) {
	schedule := newRetrySchedule()
	now := time.Now()
	schedule.now = func() time.Time { return now }
	_, dark := schedule.darkState()
	require.False(t, dark)

	schedule.darkNext(now.Add(2 * time.Second))
	cadence, dark := schedule.darkState()
	require.True(t, dark)
	require.Equal(t, darkCadence{since: now, next: now.Add(2 * time.Second)}, cadence)

	schedule.now = func() time.Time { return now.Add(time.Minute) }
	schedule.darkPassStarted()
	cadence, _ = schedule.darkState()
	require.Equal(t, darkCadence{since: now, passes: 1}, cadence, "a pass in progress has no next start, and since stays")
	schedule.darkNext(now.Add(2 * time.Minute))
	schedule.darkPassStarted()
	cadence, _ = schedule.darkState()
	require.Equal(t, 2, cadence.passes)

	schedule.clearDark()
	_, dark = schedule.darkState()
	require.False(t, dark, "the chain serves again")
	schedule.darkNext(now.Add(3 * time.Minute))
	cadence, _ = schedule.darkState()
	require.Equal(t, darkCadence{since: now.Add(time.Minute), next: now.Add(3 * time.Minute)}, cadence, "dark again: a new since, and the count starts over")
}

type verificationDebugBody struct {
	RetryDelay    string                   `json:"retryDelay"`
	RetryMaxDelay string                   `json:"retryMaxDelay"`
	Chains        []verificationDebugChain `json:"chains"`
}

func getVerificationDebugState(t *testing.T, rpsr *RPCSmartRouter) verificationDebugBody {
	t.Helper()
	var offsetNano atomic.Int64
	mux := buildDebugMux(debugMuxDeps{optimizers: newEmptyOptimizersRouter(), offsetNano: &offsetNano, router: rpsr})
	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/debug/verification", nil))
	require.Equal(t, http.StatusOK, rr.Code)
	require.Equal(t, "application/json", rr.Header().Get("Content-Type"))
	var body verificationDebugBody
	require.NoError(t, json.Unmarshal(rr.Body.Bytes(), &body))
	return body
}

// A retry /debug/verification lists by the check it re-runs also names the check its failure
// was published under, when the two differ (MAG-5729). A url whose head read fails on a reply
// that decides (its node does not know the method, Q156) fails the checks that measure from
// the head as latest-block: the gauge and the failing list name
// latest-block, and the retry re-runs pruning. Before, the endpoint listed a pruning retry
// next to a latest-block failure, and nothing matched the two. A failure under the check's
// own name, the archive check on a pruned node here, gets no failedAs.
func TestDebugVerification_ARetryNamesItsFailureAsTheGaugeDoes(t *testing.T) {
	up := newFakeUpstreams(t)
	headless := staticProvider("ETH1",
		commonlib.NodeUrl{Url: up.httpURL("/fa/a/" + upArchive)},
		commonlib.NodeUrl{Url: up.httpURL("/fa/b/" + upHeadUnknown)},
	)
	headless.Name = "headless"
	pruned := staticProvider("ETH1", commonlib.NodeUrl{Url: up.httpURL("/fa/c/" + upPruned), Addons: []string{"archive"}})
	pruned.Name = "pruned"
	rig := newPairedRetryRig(t, headless, pruned)
	rig.inputs.refusedFor = func(p *routersession.RPCStaticProviderEndpoint) []metrics.ProviderVerificationFailure {
		return refusalsOf(rig.inputs.chainParser, p, rig.admissions.admissionFor(p))
	}
	// Out of the pairing, as boot leaves a provider whose only url fails the head read: its
	// retry keeps the verdicts of the pass that refused it.
	gone := staticProvider("ETH1", commonlib.NodeUrl{Url: up.httpURL("/fa/d/" + upHeadUnknown)})
	gone.Name = "gone"
	_, err := validateProviderCollections(t.Context(), gone, rig.inputs.chainParser, 20*time.Second)
	require.Error(t, err, "setup: a provider whose only url fails the head read is refused")
	rig.inputs.configuredStatic = append(rig.inputs.configuredStatic, gone)
	rig.rpsr.mu.Lock()
	rig.rpsr.failedStaticProviders[rig.chainKey] = []*routersession.RPCStaticProviderEndpoint{gone}
	rig.inputs.noteFailure(reverifyTierStatic, gone.Name, err)
	rig.inputs.rescheduleFailed(reverifyTierStatic, gone, nil, chainlib.ProviderAdmission{}, err, true)
	rig.rpsr.publishVerificationFailedLocked(rig.chainKey, rig.inputs)
	rig.rpsr.mu.Unlock()

	state := getVerificationDebugState(t, rig.rpsr)
	require.Len(t, state.Chains, 1)
	providers := state.Chains[0].Providers
	require.Len(t, providers, 3)
	failingChecks := func(row verificationDebugProvider, scope, service string) []string {
		var checks []string
		for _, f := range row.Failing {
			if f.Scope == scope && f.Service == service {
				checks = append(checks, f.Check)
			}
		}
		return checks
	}

	require.Equal(t, "headless", providers[0].Provider)
	require.Equal(t, []string{chainlib.CheckLatestBlock}, failingChecks(providers[0], metrics.VerificationScopeURL, ""), "the url is published as failing latest-block")
	require.Len(t, providers[0].Retries, 1)
	require.Equal(t, "pruning", providers[0].Retries[0].Check, "its retry re-runs the check that measures from the head")
	require.Equal(t, chainlib.CheckLatestBlock, providers[0].Retries[0].FailedAs, "and names the failure as the gauge does")

	require.Equal(t, "pruned", providers[1].Provider)
	require.Equal(t, []string{"pruning"}, failingChecks(providers[1], metrics.VerificationScopeService, "archive"))
	require.Len(t, providers[1].Retries, 1)
	require.Equal(t, "pruning", providers[1].Retries[0].Check)
	require.Equal(t, "archive", providers[1].Retries[0].Extension)
	require.Empty(t, providers[1].Retries[0].FailedAs, "a failure under the check's own name needs none")

	require.Equal(t, "gone", providers[2].Provider)
	require.False(t, providers[2].InPairing)
	require.Equal(t, []string{chainlib.CheckLatestBlock}, failingChecks(providers[2], metrics.VerificationScopeProvider, ""))
	require.NotEmpty(t, providers[2].Retries)
	for _, retry := range providers[2].Retries {
		require.Equal(t, chainlib.CheckLatestBlock, retry.FailedAs, "out of the pairing too: %s", retry.Check)
	}
}

// A paired provider whose last pass failed, serving under the demote grace, names its retry's
// failure from that pass, not from the admission it still serves on (MAG-5729): the registry
// keeps the admission that passed until the grace runs out, and has no failure to name.
func TestDebugVerification_AProviderUnderTheDemoteGraceNamesItsFailureFromTheFailedPass(t *testing.T) {
	up := newFakeUpstreams(t)
	graced := staticProvider("ETH1", commonlib.NodeUrl{Url: up.httpURL("/fg/a/" + upArchive)})
	graced.Name = "graced"
	rig := newPairedRetryRig(t, graced)
	// Its next pass finds the head read failing: as the same provider whose node lost its head.
	headless := staticProvider("ETH1", commonlib.NodeUrl{Url: up.httpURL("/fg/b/" + upHeadUnknown)})
	headless.Name = graced.Name
	_, err := validateProviderCollections(t.Context(), headless, rig.inputs.chainParser, 20*time.Second)
	require.Error(t, err, "setup: the pass fails the head read")
	rig.rpsr.mu.Lock()
	rig.inputs.noteFailure(reverifyTierStatic, graced.Name, err)
	rig.inputs.rescheduleFailed(reverifyTierStatic, graced, nil, chainlib.ProviderAdmission{}, err, true)
	rig.rpsr.mu.Unlock()
	pruning := chainlib.CheckID{Name: "pruning"}
	require.Empty(t, rig.admissions.admissionFor(graced).FailedAs(pruning), "setup: the admission it serves on failed nothing")

	state := getVerificationDebugState(t, rig.rpsr)
	require.Len(t, state.Chains, 1)
	providers := state.Chains[0].Providers
	require.Len(t, providers, 1)
	require.True(t, providers[0].InPairing, "still serving, under the grace")
	var found bool
	for _, retry := range providers[0].Retries {
		if retry.Check == pruning.Name && retry.Addon == "" && retry.Extension == "" {
			found = true
			require.Equal(t, chainlib.CheckLatestBlock, retry.FailedAs, "named from the pass that failed")
		}
	}
	require.True(t, found, "its pruning check is on the schedule: %+v", providers[0].Retries)
}
