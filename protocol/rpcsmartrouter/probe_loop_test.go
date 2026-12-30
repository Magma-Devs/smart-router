package rpcsmartrouter

import (
	"context"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointstate"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/probing"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// TestProbeVerdictConfigFor_SourcesLagToleranceFromConsistency locks the fix that keeps the probe
// and the relay path agreeing on "lagging": the verdict's LagToleranceBlocks is sourced from the
// per-chain relaycore.EndpointLagThreshold, not the probing package's compile-time default of 10.
func TestProbeVerdictConfigFor_SourcesLagToleranceFromConsistency(t *testing.T) {
	const blockTime = time.Second

	t.Run("per-chain threshold overrides the default", func(t *testing.T) {
		// A large QoS-sync lag derives EndpointLagThreshold well above 10.
		cc := relaycore.NewConsistencyValidationConfig(32 /*blockLagForQosSync*/, blockTime, 0)
		require.Greater(t, cc.EndpointLagThreshold, int64(10), "precondition: derived threshold exceeds the default")

		cfg := probeVerdictConfigFor(blockTime, cc)
		require.Equal(t, cc.EndpointLagThreshold, cfg.LagToleranceBlocks,
			"the probe tolerance must match the per-chain consistency threshold, not the default 10")
	})

	t.Run("nil consistency config falls back to the compile-time default", func(t *testing.T) {
		cfg := probeVerdictConfigFor(blockTime, nil)
		require.Equal(t, probing.DefaultLagToleranceBlocks, cfg.LagToleranceBlocks)
	})
}

// A gRPC url whose poll fails only because no provider of the chain has given a definition of the
// poll method has a height nobody can read; the url itself may be fine. Unknown is not dead: it is
// left out of its provider's sample, as a held-off url is, instead of feeding the provider
// availability 0 every cycle (MAG-5134).
func TestProbeCycle_EndpointWithNoMethodDefinitionIsNotScoredUnavailable(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	unknown := endpointstate.EndpointObservation{LastPollAttempt: now.Add(-time.Second), ConsecutivePollFailures: 5, LastPollNoDefinition: true}
	down := endpointstate.EndpointObservation{LastPollAttempt: now.Add(-time.Second), ConsecutivePollFailures: 5}
	fresh := freshObs(1000, now.Add(-time.Second), now.Add(-time.Second), 20*time.Millisecond)
	ref := provideroptimizer.SyncReference{ConsensusConfigured: true, Block: 1000, Time: now, Fresh: true}
	run := func(obsByURL map[string]endpointstate.EndpointObservation, endpoints ...*routersession.EndpointWithDirectConnection) []probeCall {
		swapRelayHoldoff(t, holdoff.NewRegistryWithClock(func() time.Time { return now }))
		getObs := func(url string) (endpointstate.EndpointObservation, bool) {
			obs, ok := obsByURL[url]
			return obs, ok
		}
		rec := &recordingAppender{}
		runProbeCycleCore(endpoints, getObs, 1000, true, ref, now, probeCfg(), rec, nil)
		return rec.calls
	}

	calls := run(map[string]endpointstate.EndpointObservation{"grpc://a:9090": unknown}, ep("grpc://a:9090", "provider1", true))
	require.Empty(t, calls, "a provider whose only endpoint has no definition is not sampled")

	calls = run(map[string]endpointstate.EndpointObservation{"grpc://a:9090": unknown, "grpc://b:9090": fresh},
		ep("grpc://a:9090", "provider1", true), ep("grpc://b:9090", "provider1", true))
	require.Len(t, calls, 1)
	require.Equal(t, 1.0, calls[0].availability, "the endpoint with no definition is neither healthy nor counted")

	calls = run(map[string]endpointstate.EndpointObservation{"grpc://a:9090": down}, ep("grpc://a:9090", "provider1", true))
	require.Len(t, calls, 1)
	require.Equal(t, 0.0, calls[0].availability, "an endpoint whose polls fail for any other reason is still unavailable")
}

// recordingAppender captures AppendProbeData calls so tests can assert the one-sample-per-provider
// rule and the fed values.
type recordingAppender struct {
	calls []probeCall
}

type probeCall struct {
	provider     string
	availability float64
	latency      time.Duration
	hasLatency   bool
	block        uint64
	hasSync      bool
	syncRef      provideroptimizer.SyncReference
}

func (r *recordingAppender) AppendProbeData(provider string, availability float64, latency time.Duration, hasLatency bool, syncBlock uint64, hasSync bool, syncRef provideroptimizer.SyncReference) {
	r.calls = append(r.calls, probeCall{provider, availability, latency, hasLatency, syncBlock, hasSync, syncRef})
}

func ep(url, provider string, enabled bool) *routersession.EndpointWithDirectConnection {
	return &routersession.EndpointWithDirectConnection{
		Endpoint:        &routersession.Endpoint{NetworkAddress: url, Enabled: enabled},
		ProviderAddress: provider,
		HoldoffKey:      holdoff.ProviderKey("ETH1", "jsonrpc", provider),
	}
}

func probeCfg() probing.VerdictConfig {
	return probing.VerdictConfig{StalenessWindow: 10 * time.Second, LagToleranceBlocks: 10, ReEnableHysteresis: 3}
}

// freshObs is a healthy poll observation: fresh, keeping up, with a successful poll at pollTime.
func freshObs(block int64, observedAt, pollTime time.Time, latency time.Duration) endpointstate.EndpointObservation {
	return endpointstate.EndpointObservation{
		LatestBlock:             block,
		ObservedAt:              observedAt,
		LastSuccessfulPoll:      pollTime,
		LastPollLatency:         latency,
		ConsecutivePollFailures: 0,
	}
}

// TestProbeCycle_ReEnablesRecoveredEndpoint is the headline O1 + F1 + F2 behavior: a DISABLED endpoint
// whose telemetry shows DISTINCT successful polls is proactively re-enabled after K cycles, AND the
// prober restores its provider's routing state (onRecover fires). (The pre-disable / edge-triggered
// disabledAt cases are pinned in routersession's endpoint_probe_reenable_test.go, which can drive the
// disable instant directly; here we prove the prober→endpoint→routing wiring.)
func TestProbeCycle_ReEnablesRecoveredEndpoint(t *testing.T) {
	const url = "http://ep:8545"
	base := time.Unix(1_700_000_000, 0)

	// Endpoint constructed disabled (disabledAt zero); recovery needs DISTINCT advancing polls.
	dc := ep(url, "provider1", false)
	endpoints := []*routersession.EndpointWithDirectConnection{dc}

	var recovered []string
	onRecover := func(p string) { recovered = append(recovered, p) }
	cycle := func(i int) {
		pollTime := base.Add(time.Duration(i) * time.Second) // strictly advancing distinct polls
		now := pollTime.Add(time.Millisecond)
		getObs := func(string) (endpointstate.EndpointObservation, bool) {
			return freshObs(1000, now.Add(-time.Second), pollTime, 20*time.Millisecond), true
		}
		runProbeCycleCore(endpoints, getObs, 1000, true, provideroptimizer.SyncReference{}, now, probeCfg(), nil, onRecover)
	}

	// K-1 distinct polls: still disabled, no recovery callback.
	for i := 1; i < int(probeCfg().ReEnableHysteresis); i++ {
		cycle(i)
		require.False(t, dc.Endpoint.Enabled, "must not re-enable before K distinct healthy polls")
		require.Empty(t, recovered)
	}
	// K-th distinct poll re-enables AND restores routing.
	cycle(int(probeCfg().ReEnableHysteresis))
	require.True(t, dc.Endpoint.Enabled, "the probe re-enables a recovered endpoint after K distinct polls")
	require.Equal(t, []string{"provider1"}, recovered, "recovery restores the provider's routing state (F2)")
}

// TestProbeCycle_ReEnabledButHeadStalledKeepsProviderBlocked (MAG-4737): the probe turns a url back
// on from good polls, but the url is still head-stalled, so it cannot take traffic. The probe must
// not let the provider back in: selection would find nothing to dial and block it again at once.
// The stall comes off only in the head-stall step, which releases the provider behind its own
// IsUsable check.
func TestProbeCycle_ReEnabledButHeadStalledKeepsProviderBlocked(t *testing.T) {
	const url = "http://ep:8545"
	base := time.Unix(1_700_000_000, 0)

	dc := ep(url, "provider1", false)
	require.True(t, dc.Endpoint.AddStateReason(routersession.EndpointDisableHeadStalled, base, 1000))
	endpoints := []*routersession.EndpointWithDirectConnection{dc}

	var recovered []string
	onRecover := func(p string) { recovered = append(recovered, p) }
	for i := 1; i <= int(probeCfg().ReEnableHysteresis); i++ {
		pollTime := base.Add(time.Duration(i) * time.Second)
		now := pollTime.Add(time.Millisecond)
		getObs := func(string) (endpointstate.EndpointObservation, bool) {
			// Within the lag tolerance of the tip, so the poll counts as keeping up: the one shape in
			// which a stalled url is turned back on.
			return freshObs(1000, now.Add(-time.Second), pollTime, 20*time.Millisecond), true
		}
		runProbeCycleCore(endpoints, getObs, 1005, true, provideroptimizer.SyncReference{}, now, probeCfg(), nil, onRecover)
	}

	require.True(t, dc.Endpoint.Enabled, "precondition: the probe turned the url back on")
	require.False(t, dc.Endpoint.IsUsable(), "precondition: the url is still held out by the stall")
	require.Empty(t, recovered, "a url that cannot take traffic must not release its provider")
}

// TestProbeCycle_FailedPollDoesNotReEnable: a disabled endpoint whose last poll FAILED
// (ConsecutivePollFailures > 0) is never re-enabled — PollHealthy is false even if a stale relay keeps
// ObservedAt fresh (F1: recovery is poll-driven, and a trailing failure invalidates it).
func TestProbeCycle_FailedPollDoesNotReEnable(t *testing.T) {
	const url = "http://ep:8545"
	now := time.Unix(1_700_000_000, 0)
	dc := ep(url, "provider1", false)
	endpoints := []*routersession.EndpointWithDirectConnection{dc}
	getObs := func(string) (endpointstate.EndpointObservation, bool) {
		// Fresh block/ObservedAt, but the last poll FAILED.
		return endpointstate.EndpointObservation{
			LatestBlock:             1000,
			ObservedAt:              now.Add(-time.Second),
			LastSuccessfulPoll:      now.Add(-2 * time.Second),
			ConsecutivePollFailures: 3,
		}, true
	}
	var recovered []string
	for i := 0; i < 10; i++ {
		runProbeCycleCore(endpoints, getObs, 1000, true, provideroptimizer.SyncReference{}, now, probeCfg(), nil, func(p string) { recovered = append(recovered, p) })
	}
	require.False(t, dc.Endpoint.Enabled, "a failed last poll must never re-enable")
	require.Empty(t, recovered)
}

// TestProbeCycle_StaleEndpointStaysDisabled: a disabled endpoint with stale telemetry (no recent
// successful poll) is never re-enabled.
func TestProbeCycle_StaleEndpointStaysDisabled(t *testing.T) {
	const url = "http://ep:8545"
	now := time.Unix(1_700_000_000, 0)
	dc := ep(url, "provider1", false)
	endpoints := []*routersession.EndpointWithDirectConnection{dc}
	getObs := func(string) (endpointstate.EndpointObservation, bool) {
		// Last observation well past the staleness window and no fresh poll.
		return endpointstate.EndpointObservation{LatestBlock: 1000, ObservedAt: now.Add(-60 * time.Second)}, true
	}
	for i := 0; i < 10; i++ {
		runProbeCycleCore(endpoints, getObs, 1000, true, provideroptimizer.SyncReference{}, now, probeCfg(), nil, nil)
	}
	require.False(t, dc.Endpoint.Enabled, "a still-stale endpoint must not be re-enabled")
}

// TestProbeCycle_OneSamplePerProvider: a provider with multiple endpoints yields exactly ONE
// AppendProbeData call (rule E2), with fraction-healthy availability.
func TestProbeCycle_OneSamplePerProvider(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	healthy := func(string) (endpointstate.EndpointObservation, bool) {
		return freshObs(1000, now.Add(-time.Second), now.Add(-time.Second), 20*time.Millisecond), true
	}
	obsByURL := map[string]func(string) (endpointstate.EndpointObservation, bool){
		"http://a:8545": healthy,
		"http://b:8545": healthy,
		"http://c:8545": func(string) (endpointstate.EndpointObservation, bool) {
			return endpointstate.EndpointObservation{LatestBlock: 1000, ObservedAt: now.Add(-60 * time.Second)}, true // stale
		},
	}
	getObs := func(url string) (endpointstate.EndpointObservation, bool) { return obsByURL[url](url) }
	endpoints := []*routersession.EndpointWithDirectConnection{
		ep("http://a:8545", "provider1", true),
		ep("http://b:8545", "provider1", true),
		ep("http://c:8545", "provider1", true),
	}

	rec := &recordingAppender{}
	ref := provideroptimizer.SyncReference{ConsensusConfigured: true, Block: 1000, Time: now, Fresh: true}
	runProbeCycleCore(endpoints, getObs, 1000, true, ref, now, probeCfg(), rec, nil)

	require.Len(t, rec.calls, 1, "exactly one QoS sample per provider per cycle (rule E2)")
	require.Equal(t, "provider1", rec.calls[0].provider)
	require.InDelta(t, 2.0/3.0, rec.calls[0].availability, 1e-9, "2 of 3 endpoints healthy")
	require.True(t, rec.calls[0].hasLatency)
	require.Equal(t, 20*time.Millisecond, rec.calls[0].latency, "min latency over healthy endpoints")
	require.True(t, rec.calls[0].hasSync, "a fresh baseline → sync is fed")
	require.Equal(t, ref, rec.calls[0].syncRef, "the per-interface consensus reference is threaded through")
}

// TestProbeCycle_NoBaselineOmitsSync: with no consensus baseline this cycle, availability/latency
// still feed but hasSync is false — the F5 guard wired through the prober.
func TestProbeCycle_NoBaselineOmitsSync(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	getObs := func(string) (endpointstate.EndpointObservation, bool) {
		return freshObs(1000, now.Add(-time.Second), now.Add(-time.Second), 10*time.Millisecond), true
	}
	endpoints := []*routersession.EndpointWithDirectConnection{ep("http://a:8545", "provider1", true)}
	rec := &recordingAppender{}
	// hasBaseline=false → the prober must not set hasSync.
	runProbeCycleCore(endpoints, getObs, 0, false, provideroptimizer.SyncReference{ConsensusConfigured: true}, now, probeCfg(), rec, nil)

	require.Len(t, rec.calls, 1)
	require.Equal(t, 1.0, rec.calls[0].availability)
	require.False(t, rec.calls[0].hasSync, "no baseline → sync omitted (F5)")
}

// TestProbeCycle_CoversBackupsAndMultipleProviders: every endpoint across multiple providers
// (including a backup-tier provider) is scored — one sample each.
func TestProbeCycle_CoversBackupsAndMultipleProviders(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	getObs := func(string) (endpointstate.EndpointObservation, bool) {
		return freshObs(1000, now.Add(-time.Second), now.Add(-time.Second), 10*time.Millisecond), true
	}
	endpoints := []*routersession.EndpointWithDirectConnection{
		ep("http://a:8545", "regular-provider", true),
		ep("http://b:8545", "backup-provider", true), // GetAllDirectRPCEndpoints includes backups
	}
	rec := &recordingAppender{}
	runProbeCycleCore(endpoints, getObs, 1000, true, provideroptimizer.SyncReference{}, now, probeCfg(), rec, nil)

	require.Len(t, rec.calls, 2, "both the regular and backup providers get a sample")
	seen := map[string]bool{}
	for _, c := range rec.calls {
		seen[c.provider] = true
		require.Equal(t, 1.0, c.availability)
	}
	require.True(t, seen["regular-provider"] && seen["backup-provider"], "backups are covered, not just pairingList")
}

// TestProbeCycle_NoObservationIsUnhealthy: an endpoint the monitor has never observed (no telemetry)
// is scored unhealthy (availability 0), not skipped.
func TestProbeCycle_NoObservationIsUnhealthy(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	getObs := func(string) (endpointstate.EndpointObservation, bool) {
		return endpointstate.EndpointObservation{}, false // never observed
	}
	endpoints := []*routersession.EndpointWithDirectConnection{ep("http://a:8545", "provider1", true)}
	rec := &recordingAppender{}
	runProbeCycleCore(endpoints, getObs, 0, false, provideroptimizer.SyncReference{}, now, probeCfg(), rec, nil)

	require.Len(t, rec.calls, 1)
	require.Equal(t, 0.0, rec.calls[0].availability, "an unobserved endpoint scores unhealthy")
	require.False(t, rec.calls[0].hasLatency, "no telemetry → no latency sample")
	require.False(t, rec.calls[0].hasSync, "no telemetry → no sync sample")
}

// TestProbeCycleCore_ReturnsCycleCounts asserts the per-cycle telemetry runProbeCycleCore returns for
// /debug/probe-loop (MAG-2202 endpoint 4): endpoints scored, endpoints re-enabled (F1), and providers
// whose sample fed no sync evidence (F5).
func TestProbeCycleCore_ReturnsCycleCounts(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	healthy := func(string) (endpointstate.EndpointObservation, bool) {
		return freshObs(1000, now.Add(-time.Second), now.Add(-time.Second), 20*time.Millisecond), true
	}
	endpoints := []*routersession.EndpointWithDirectConnection{
		ep("http://a:8545", "p1", true),
		ep("http://b:8545", "p2", true),
	}

	// Fresh baseline → sync fed for both providers, nothing omitted.
	scored, reEnabled, syncOmitted := runProbeCycleCore(
		endpoints, healthy, 1000, true,
		provideroptimizer.SyncReference{ConsensusConfigured: true, Block: 1000, Time: now, Fresh: true},
		now, probeCfg(), &recordingAppender{}, nil)
	require.Equal(t, 2, scored, "both endpoints scored")
	require.Equal(t, 0, reEnabled, "already-enabled endpoints are never re-enabled")
	require.Equal(t, 0, syncOmitted, "fresh baseline → no sync omitted")

	// No baseline → F5: sync omitted for every provider sample.
	_, _, syncOmitted = runProbeCycleCore(
		endpoints, healthy, 0, false,
		provideroptimizer.SyncReference{ConsensusConfigured: true},
		now, probeCfg(), &recordingAppender{}, nil)
	require.Equal(t, 2, syncOmitted, "no fresh baseline → both providers' sync omitted (F5)")
}

// TestProbeCycleCore_CountsReEnable: the cycle that crosses the K-hysteresis reports exactly one
// re-enable, and earlier cycles report none.
func TestProbeCycleCore_CountsReEnable(t *testing.T) {
	base := time.Unix(1_700_000_000, 0)
	dc := ep("http://ep:8545", "provider1", false) // disabled, disabledAt zero
	endpoints := []*routersession.EndpointWithDirectConnection{dc}

	K := int(probeCfg().ReEnableHysteresis)
	var lastReEnabled int
	for i := 1; i <= K; i++ {
		pollTime := base.Add(time.Duration(i) * time.Second) // strictly advancing distinct polls
		now := pollTime.Add(time.Millisecond)
		getObs := func(string) (endpointstate.EndpointObservation, bool) {
			return freshObs(1000, now.Add(-time.Second), pollTime, 20*time.Millisecond), true
		}
		_, reEnabled, _ := runProbeCycleCore(endpoints, getObs, 1000, true, provideroptimizer.SyncReference{}, now, probeCfg(), nil, nil)
		lastReEnabled = reEnabled
		if i < K {
			require.Equal(t, 0, reEnabled, "no re-enable before the K-th distinct healthy poll")
		}
	}
	require.True(t, dc.Endpoint.Enabled)
	require.Equal(t, 1, lastReEnabled, "the K-th cycle reports exactly one re-enable")
}

// TestValidatedProbeCadence pins the F6 validation: a non-positive configured cadence is rejected to
// the default; a positive value passes through.
func TestValidatedProbeCadence(t *testing.T) {
	require.Equal(t, defaultProbeCadence, validatedProbeCadence(0), "zero falls back to default")
	require.Equal(t, defaultProbeCadence, validatedProbeCadence(-time.Second), "negative falls back to default")
	require.Equal(t, 7*time.Second, validatedProbeCadence(7*time.Second), "a positive cadence is honored")
}

// A rate-limit hold-off stops the url's poll on purpose, so its observation goes stale for that
// reason alone. The probe read that as "not alive" and fed the provider availability 0 every cycle:
// after one burst of 429s a healthy vendor's availability fell 1.0 → 0.845 in a minute with no
// traffic, and below 0.80 it contributes nothing to selection (MAG-4387, part of MAG-4370). Busy is
// not dead. A held-off endpoint whose observation is stale is left out of its provider's sample,
// under either key the url is held off by, and a provider whose every endpoint is in that state
// gets no sample this cycle. A fresh observation is judged as usual, held off or not.
func TestProbeCycle_HeldOffEndpointIsNotScoredUnavailable(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	stale := endpointstate.EndpointObservation{LatestBlock: 1000, ObservedAt: now.Add(-60 * time.Second), LastSuccessfulPoll: now.Add(-60 * time.Second)}
	fresh := freshObs(1000, now.Add(-time.Second), now.Add(-time.Second), 20*time.Millisecond)
	ref := provideroptimizer.SyncReference{ConsensusConfigured: true, Block: 1000, Time: now, Fresh: true}

	run := func(t *testing.T, holdOff func(reg *holdoff.Registry), obsByURL map[string]endpointstate.EndpointObservation, endpoints ...*routersession.EndpointWithDirectConnection) []probeCall {
		t.Helper()
		reg := holdoff.NewRegistryWithClock(func() time.Time { return now })
		swapRelayHoldoff(t, reg)
		holdOff(reg)
		getObs := func(url string) (endpointstate.EndpointObservation, bool) {
			obs, ok := obsByURL[url]
			return obs, ok
		}
		rec := &recordingAppender{}
		runProbeCycleCore(endpoints, getObs, 1000, true, ref, now, probeCfg(), rec, nil)
		return rec.calls
	}

	t.Run("held off on the relay path's key, stale: no sample", func(t *testing.T) {
		calls := run(t, func(reg *holdoff.Registry) {
			reg.RecordRateLimit(holdoff.ProviderKey("ETH1", "jsonrpc", "provider1"), "http://a:8545", 0)
		},
			map[string]endpointstate.EndpointObservation{"http://a:8545": stale},
			ep("http://a:8545", "provider1", true))
		require.Empty(t, calls, "a provider whose every endpoint is held off and unobserved is not sampled")
	})
	t.Run("held off on the url-only key, stale: no sample", func(t *testing.T) {
		// The chain tracker records its own 429s under the url alone.
		calls := run(t, func(reg *holdoff.Registry) { reg.RecordRateLimit("http://a:8545", "http://a:8545", 0) },
			map[string]endpointstate.EndpointObservation{"http://a:8545": stale},
			ep("http://a:8545", "provider1", true))
		require.Empty(t, calls)
	})
	t.Run("held off and never observed: no sample", func(t *testing.T) {
		calls := run(t, func(reg *holdoff.Registry) {
			reg.RecordRateLimit(holdoff.ProviderKey("ETH1", "jsonrpc", "provider1"), "http://a:8545", 0)
		},
			map[string]endpointstate.EndpointObservation{},
			ep("http://a:8545", "provider1", true))
		require.Empty(t, calls)
	})
	t.Run("a held-off stale endpoint is left out, its healthy sibling still counts", func(t *testing.T) {
		calls := run(t, func(reg *holdoff.Registry) {
			reg.RecordRateLimit(holdoff.ProviderKey("ETH1", "jsonrpc", "provider1"), "http://a:8545", 0)
		},
			map[string]endpointstate.EndpointObservation{"http://a:8545": stale, "http://b:8545": fresh},
			ep("http://a:8545", "provider1", true), ep("http://b:8545", "provider1", true))
		require.Len(t, calls, 1)
		require.Equal(t, 1.0, calls[0].availability, "the held-off endpoint is neither healthy nor counted")
		require.True(t, calls[0].hasLatency)
		require.True(t, calls[0].hasSync)
	})
	t.Run("a held-off endpoint with a fresh observation is judged as usual", func(t *testing.T) {
		calls := run(t, func(reg *holdoff.Registry) {
			reg.RecordRateLimit(holdoff.ProviderKey("ETH1", "jsonrpc", "provider1"), "http://a:8545", 0)
		},
			map[string]endpointstate.EndpointObservation{"http://a:8545": fresh},
			ep("http://a:8545", "provider1", true))
		require.Len(t, calls, 1)
		require.Equal(t, 1.0, calls[0].availability)
	})
	t.Run("a stale endpoint that is not held off is still unavailable", func(t *testing.T) {
		calls := run(t, func(reg *holdoff.Registry) {
			reg.RecordRateLimit(holdoff.ProviderKey("ETH1", "jsonrpc", "provider2"), "http://b:8545", 0)
		},
			map[string]endpointstate.EndpointObservation{"http://a:8545": stale},
			ep("http://a:8545", "provider1", true))
		require.Len(t, calls, 1)
		require.Equal(t, 0.0, calls[0].availability, "only the hold-off excuses a stale observation")
	})
}

// The probe loop is what tells a sticky claim that its upstream's health poll fails: with the upstream
// still in rotation, a session leaves it only after a cycle that saw the poll fail (MAG-6881). A poll
// that failed for want of a method definition says nothing about the url, and one refused for rate says
// that the node answers.
func TestProbeCycle_AFailingPollLetsAStickySessionLeave(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	swapRelayHoldoff(t, holdoff.NewRegistryWithClock(func() time.Time { return now }))
	registry := &stickyClaimsTestRegistry{claims: map[string]string{}, active: true}
	csm := stickyClaimsTestCSM(t, "ETH1", registry)
	stickyRequest(t, csm, "s1")
	endpoints := csm.GetAllDirectRPCEndpoints()
	require.Len(t, endpoints, 1)
	for i := 0; i < 3; i++ {
		endpoints[0].Endpoint.MarkUnhealthy(routersession.EndpointDisableUnreachable)
	}
	resolvedOffTheClaim := func(obs endpointstate.EndpointObservation) bool {
		runProbeCycleCore(endpoints, func(string) (endpointstate.EndpointObservation, bool) { return obs, true },
			0, false, provideroptimizer.SyncReference{}, now, probeCfg(), nil, nil)
		_, before := csm.StickyClaimCounts()
		sessions, err := csm.GetSessions(context.Background(), 1, 10, routersession.NewUsedProviders(nil), spectypes.LATEST_BLOCK, "", nil, common.NO_STATE, 0, "s1", "")
		require.NoError(t, err)
		for _, session := range sessions {
			session.Session.Free(nil)
		}
		_, after := csm.StickyClaimCounts()
		// The only primary is down, so there is none to move to and the request is served unclaimed.
		return after["no_candidate"] > before["no_candidate"]
	}

	require.False(t, resolvedOffTheClaim(endpointstate.EndpointObservation{}))
	require.False(t, resolvedOffTheClaim(endpointstate.EndpointObservation{ConsecutivePollFailures: 1, LastPollNoDefinition: true}))
	require.False(t, resolvedOffTheClaim(endpointstate.EndpointObservation{ConsecutivePollFailures: 1, LastPollRateLimited: true}))
	require.True(t, resolvedOffTheClaim(endpointstate.EndpointObservation{ConsecutivePollFailures: 1}))
	require.False(t, resolvedOffTheClaim(endpointstate.EndpointObservation{}), "one answered poll and the session is back")
}

// The probe loop is also what tells a refusal of the consistency gate from one that says the node is
// down: the refusals count once the url's last block is older than the probe's liveness window.
func TestProbeCycle_AStaleBlockMakesGateRefusalsCount(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	swapRelayHoldoff(t, holdoff.NewRegistryWithClock(func() time.Time { return now }))
	window := probeCfg().StalenessWindow
	for name, tc := range map[string]struct {
		age    time.Duration
		leaves bool
	}{
		"within the window": {age: window, leaves: false},
		"past the window":   {age: window + time.Millisecond, leaves: true},
	} {
		t.Run(name, func(t *testing.T) {
			csm := stickyClaimsTestCSM(t, "ETH1", &stickyClaimsTestRegistry{claims: map[string]string{}, active: true})
			stickyRequest(t, csm, "s1")
			endpoints := csm.GetAllDirectRPCEndpoints()
			obs := endpointstate.EndpointObservation{LatestBlock: 50, ObservedAt: now.Add(-tc.age), ConsecutivePollFailures: 1}
			runProbeCycleCore(endpoints, func(string) (endpointstate.EndpointObservation, bool) { return obs, true },
				0, false, provideroptimizer.SyncReference{}, now, probeCfg(), nil, nil)
			for i := 0; i < 3; i++ {
				endpoints[0].Endpoint.NoteStaleRefusal()
			}
			stickyRequest(t, csm, "s1")
			_, counts := csm.StickyClaimCounts()
			require.Equal(t, tc.leaves, counts["no_candidate"] == 1)
		})
	}
}
