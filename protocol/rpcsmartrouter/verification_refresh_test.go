package rpcsmartrouter

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/stretchr/testify/require"
)

// verifyAndUpdateEpochForTest retains the composite fixture of the earlier
// orchestration suites: a completed full pass, followed by session rotation.
func (rpsr *RPCSmartRouter) verifyAndUpdateEpochForTest(ctx context.Context, epoch uint64) {
	rpsr.mu.Lock()
	keys := make([]string, 0, len(rpsr.reverifyInputs))
	for key := range rpsr.reverifyInputs {
		keys = append(keys, key)
	}
	rpsr.mu.Unlock()
	for _, key := range keys {
		rpsr.reverifyChain(ctx, key)
	}
	rpsr.updateEpoch(ctx, epoch)
}

func TestReverificationSchedule(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var delays []time.Duration
	passes := 0
	runReverificationSchedule(ctx, time.Hour, 2*time.Minute, "instance", func(_ context.Context, delay time.Duration) bool {
		delays = append(delays, delay)
		return len(delays) <= 3
	}, func() { passes++ })
	require.Equal(t, 3, passes)
	require.Len(t, delays, 4)
	require.Equal(t, 2*time.Minute+reverificationJitter(time.Hour, "instance", 0), delays[0])
	for i := 1; i < len(delays); i++ {
		require.Equal(t, time.Hour+reverificationJitter(2*time.Minute, "instance", uint64(i)), delays[i])
	}
	require.Equal(t, time.Hour, reverificationDelay(time.Hour, 0, "instance", 0))
	cancel()
	runReverificationSchedule(ctx, time.Hour, 0, "", func(context.Context, time.Duration) bool { return true }, func() { t.Fatal("a cancelled loop must not probe") })
	require.False(t, waitReverification(ctx, time.Hour), "cancellation interrupts the actual timer")
}

// A simultaneous deployment must use the whole interval for its first refresh.
// A narrow window would shift the burst from the epoch to the first refresh.
func TestReverificationFleetStartUsesWholeInterval(t *testing.T) {
	const interval, jitter = 15 * time.Minute, 2 * time.Minute
	firstMinutes := make(map[int]int)
	startsPerSecond := make(map[time.Duration]int)
	peak, total := 0, 0
	for i := 0; i < 160; i++ {
		seed := fmt.Sprintf("replica-%d/chain-%d", i%2, i/2)
		var elapsed time.Duration
		runReverificationSchedule(context.Background(), interval, jitter, seed, func(_ context.Context, delay time.Duration) bool {
			if elapsed == 0 {
				require.GreaterOrEqual(t, delay, jitter)
				require.Less(t, delay, jitter+interval)
				firstMinutes[int((delay-jitter)/time.Minute)]++
			} else {
				require.GreaterOrEqual(t, delay, interval)
				require.Less(t, delay, interval+jitter)
			}
			elapsed += delay
			return elapsed < 2*time.Hour
		}, func() {
			second := elapsed.Truncate(time.Second)
			startsPerSecond[second]++
			peak = max(peak, startsPerSecond[second])
			total++
		})
	}
	require.Len(t, firstMinutes, 15)
	require.GreaterOrEqual(t, total, 160*7, "the fleet still refreshes throughout the two hours")
	require.Less(t, peak, 8, "a synchronized epoch would start all 160 in one second")
	t.Logf("160 simultaneously booted schedules over two simulated hours: %d full passes, peak %d starts in a second", total, peak)
}

func TestReverificationScheduleValidation(t *testing.T) {
	require.NoError(t, validateReverificationSchedule(time.Hour, 2*time.Minute))
	require.NoError(t, validateReverificationSchedule(time.Hour, 0))
	for _, pair := range [][2]time.Duration{{0, 0}, {-1, 0}, {time.Hour, -1}, {time.Duration(math.MaxInt64), time.Second}} {
		require.Error(t, validateReverificationSchedule(pair[0], pair[1]))
	}
}

func TestEpochRotationDoesNotProbeOrReviveDisabledURLs(t *testing.T) {
	rig := newReverifyTestRig(t, "EPOCH_NO_PROBE", "127.0.0.1:3490")
	session, endpoint := disabledReverifySession("provider@A")
	rig.rpsr.providerSessions[rig.chainKey] = map[uint64]*routersession.ConsumerSessionsWithProvider{0: session}
	rig.rpsr.reverifyInputs[rig.chainKey] = &chainReverifyInputs{
		rpcEndpoint: rig.endpoint, configuredStatic: []*routersession.RPCStaticProviderEndpoint{makeReverifyProvider("provider@A", rig.endpoint.ChainID)},
		validateFn: func(context.Context, *routersession.RPCStaticProviderEndpoint) error {
			t.Fatal("epoch rotation must send no verification request")
			return nil
		},
	}
	rig.rpsr.updateEpoch(context.Background(), 2)
	require.False(t, endpoint.IsUsable())
	require.Equal(t, uint64(2), rig.rpsr.providerSessions[rig.chainKey][0].GetPairingEpoch())
}

func TestEpochRotationDoesNotCountOneFailedPassTwice(t *testing.T) {
	rig := newReverifyTestRig(t, "EPOCH_NO_REPEAT", "127.0.0.1:3491")
	provider := makeReverifyProvider("provider@A", rig.endpoint.ChainID)
	session := makeReverifySession(provider.Name, 1)
	rig.rpsr.providerSessions[rig.chainKey] = map[uint64]*routersession.ConsumerSessionsWithProvider{0: session}
	probes := 0
	inputs := &chainReverifyInputs{rpcEndpoint: rig.endpoint, configuredStatic: []*routersession.RPCStaticProviderEndpoint{provider}, convertProvidersToSessions: fakeConvertSessions(2),
		validateFn: func(context.Context, *routersession.RPCStaticProviderEndpoint) error {
			probes++
			return errors.New("unavailable")
		},
	}
	rig.rpsr.reverifyInputs[rig.chainKey] = inputs
	rig.rpsr.reverifyChain(context.Background(), rig.chainKey)
	for epoch := uint64(2); epoch < 6; epoch++ {
		rig.rpsr.updateEpoch(context.Background(), epoch)
	}
	require.Equal(t, 1, probes)
	require.Len(t, rig.rpsr.providerSessions[rig.chainKey], 1, "one failed pass keeps its demotion grace across several epochs")
	require.Equal(t, 1, inputs.demoteFailStreak[retryKey(reverifyTierStatic, provider.Name)])
	rig.rpsr.reverifyChain(context.Background(), rig.chainKey)
	require.Empty(t, rig.rpsr.providerSessions[rig.chainKey], "a second actual failed pass demotes")
}

func TestFullReverificationDoesNotDelayEpochRotation(t *testing.T) {
	rig := newReverifyTestRig(t, "EPOCH_WHILE_PROBING", "127.0.0.1:3492")
	gate := newProbeGate()
	provider := makeReverifyProvider("provider@A", rig.endpoint.ChainID)
	rig.rpsr.providerSessions[rig.chainKey] = map[uint64]*routersession.ConsumerSessionsWithProvider{0: makeReverifySession(provider.Name, 1)}
	rig.rpsr.reverifyInputs[rig.chainKey] = &chainReverifyInputs{rpcEndpoint: rig.endpoint, configuredStatic: []*routersession.RPCStaticProviderEndpoint{provider, makeReverifyProvider("provider@recovered", rig.endpoint.ChainID)}, convertProvidersToSessions: fakeConvertSessions(1),
		validateFn: func(ctx context.Context, _ *routersession.RPCStaticProviderEndpoint) error { return gate.wait(ctx) },
	}
	done := make(chan struct{})
	go func() { defer close(done); rig.rpsr.reverifyChain(context.Background(), rig.chainKey) }()
	t.Cleanup(func() { gate.open(); <-done })
	waitFor(t, gate.entered, "the full pass to start")
	returnsWithin(t, time.Second, "epoch rotation during a hanging probe", func() { rig.rpsr.updateEpoch(context.Background(), 2) })
	require.Equal(t, uint64(2), rig.rpsr.providerSessions[rig.chainKey][0].GetPairingEpoch())
	gate.open()
	waitFor(t, done, "the full pass to end")
	require.Len(t, rig.rpsr.providerSessions[rig.chainKey], 2, "the recovered provider joins the rotated pairing")
	for _, session := range rig.rpsr.providerSessions[rig.chainKey] {
		require.Equal(t, uint64(2), session.GetPairingEpoch())
	}
	require.Len(t, rig.rpsr.sessionManagers[rig.chainKey].ProviderRoutingSnapshot().ValidAddresses, 2)
}

func TestFullReverificationCancellationKeepsHealthAndReleasesRetries(t *testing.T) {
	rig := newReverifyTestRig(t, "FULL_PASS_CANCEL", "127.0.0.1:3493")
	provider := makeReverifyProvider("provider@A", rig.endpoint.ChainID)
	session, endpoint := disabledReverifySession(provider.Name)
	rig.rpsr.providerSessions[rig.chainKey] = map[uint64]*routersession.ConsumerSessionsWithProvider{0: session}
	gate := newProbeGate()
	inputs := &chainReverifyInputs{rpcEndpoint: rig.endpoint, configuredStatic: []*routersession.RPCStaticProviderEndpoint{provider},
		validateFn: func(ctx context.Context, _ *routersession.RPCStaticProviderEndpoint) error { return gate.wait(ctx) },
	}
	rig.rpsr.reverifyInputs[rig.chainKey] = inputs
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); rig.rpsr.reverifyChain(ctx, rig.chainKey) }()
	waitFor(t, gate.entered, "the cancellable probe to start")
	cancel()
	waitFor(t, done, "the cancelled full pass to end")
	require.False(t, endpoint.IsUsable(), "cancelled work cannot prove recovery")
	require.Empty(t, inputs.demoteFailStreak, "cancellation is not a failed capability")
	require.Nil(t, inputs.fullPassDone, "partial retries are unblocked")
}

func TestReverificationBackgroundLoopRunsNativeChecksWithoutEpochTraffic(t *testing.T) {
	up := newFakeUpstreams(t)
	const path = "/periodic/a/node"
	up.become(path, upArchive)
	provider := staticProvider("ETH1", common.NodeUrl{Url: up.httpURL(path)})
	rig := newPairedRetryRig(t, provider)
	before := len(up.methods("http", path))
	for i := uint64(1); i <= 4; i++ {
		rig.rpsr.updateEpoch(context.Background(), rig.rpsr.epochTimer.GetCurrentEpoch()+i)
		require.Len(t, up.methods("http", path), before, "four successive rotations send no native HTTP verification")
	}
	paired := rig.session(t, provider.Name)
	oldInterval, oldJitter := SpecReVerifyInterval, SpecReVerifyJitter
	SpecReVerifyInterval, SpecReVerifyJitter = 20*time.Millisecond, 0
	t.Cleanup(func() { SpecReVerifyInterval, SpecReVerifyJitter = oldInterval, oldJitter })
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	rig.rpsr.startReverification(ctx, "instance")
	require.Eventually(t, func() bool { return len(up.methods("http", path)) > before }, 3*time.Second, time.Millisecond,
		"the real periodic loop performs native HTTP verification")
	cancel()
	require.Eventually(t, func() bool {
		rig.rpsr.mu.Lock()
		defer rig.rpsr.mu.Unlock()
		return rig.inputs.fullPassDone == nil
	}, 3*time.Second, time.Millisecond)
	require.Same(t, paired, rig.session(t, provider.Name), "an unchanged periodic pass does not rotate sessions")
}

// The primary retry succeeds, but its backup is still probing when a full pass
// finds the primary down. The older success must not put it back in rotation.
func TestRecoveryCannotReadmitAfterNewerFullFailure(t *testing.T) {
	rig := newReverifyTestRig(t, "RECOVERY_ORDER", "127.0.0.1:3494")
	r := rig.rpsr
	r.epochTimer = common.NewEpochTimer(15 * time.Minute)
	static := []*routersession.RPCStaticProviderEndpoint{makeReverifyProvider("primary", rig.endpoint.ChainID)}
	backup := []*routersession.RPCStaticProviderEndpoint{makeReverifyProvider("backup", rig.endpoint.ChainID)}
	r.failedStaticProviders = map[string][]*routersession.RPCStaticProviderEndpoint{rig.chainKey: static}
	r.failedBackupProviders = map[string][]*routersession.RPCStaticProviderEndpoint{rig.chainKey: backup}
	inputs := &chainReverifyInputs{rpcEndpoint: rig.endpoint, configuredStatic: static, configuredBackup: backup, convertProvidersToSessions: fakeConvertSessions(1), validateFn: func(context.Context, *routersession.RPCStaticProviderEndpoint) error {
		return errors.New("provider is down")
	}, retries: newRetrySchedule()}
	r.reverifyInputs[rig.chainKey] = inputs
	gate := newProbeGate()
	t.Cleanup(swapBootValidate(func(ctx context.Context, p *routersession.RPCStaticProviderEndpoint) error {
		if p.Name == "backup" {
			return gate.wait(ctx)
		}
		return nil
	}))
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.retryOutOfPairing(t.Context(), rig.chainKey, nil, rig.endpoint, inputs.convertProvidersToSessions, static, backup, nil, true)
	}()
	t.Cleanup(func() { gate.open(); <-done })
	waitFor(t, gate.entered, "backup retry to start after the primary probe")
	r.reverifyChain(t.Context(), rig.chainKey)
	gate.open()
	waitFor(t, done, "recovery to finish")
	require.Empty(t, r.providerSessions[rig.chainKey])
	require.Equal(t, static, r.failedStaticProviders[rig.chainKey])
	require.Empty(t, r.sessionManagers[rig.chainKey].ProviderRoutingSnapshot().ValidAddresses)
}

func TestPeriodicRecoveryUsesServingEpochUntilRotation(t *testing.T) {
	rig := newReverifyTestRig(t, "RECOVERY_EPOCH", "127.0.0.1:3495")
	r := rig.rpsr
	r.epochTimer = common.NewEpochTimer(15 * time.Minute)
	serving := makeReverifyProvider("serving", rig.endpoint.ChainID)
	recovered := makeReverifyProvider("recovered", rig.endpoint.ChainID)
	r.providerSessions[rig.chainKey] = map[uint64]*routersession.ConsumerSessionsWithProvider{0: makeReverifySession(serving.Name, 7)}
	require.NoError(t, r.sessionManagers[rig.chainKey].UpdateAllProviders(7, r.providerSessions[rig.chainKey], nil))
	r.reverifyInputs[rig.chainKey] = &chainReverifyInputs{rpcEndpoint: rig.endpoint, configuredStatic: []*routersession.RPCStaticProviderEndpoint{serving, recovered}, convertProvidersToSessions: fakeConvertSessions(0), validateFn: func(context.Context, *routersession.RPCStaticProviderEndpoint) error { return nil }}
	r.reverifyChain(t.Context(), rig.chainKey)
	require.Len(t, r.providerSessions[rig.chainKey], 2)
	for _, s := range r.providerSessions[rig.chainKey] {
		require.Equal(t, uint64(7), s.GetPairingEpoch(), s.PublicAddress)
	}
	r.updateEpoch(t.Context(), 8)
	for _, s := range r.providerSessions[rig.chainKey] {
		require.Equal(t, uint64(8), s.GetPairingEpoch())
	}
}

func TestFullPassKeepsDisabledURLsItDidNotProbe(t *testing.T) {
	up := newFakeUpstreams(t)
	a, b := common.NodeUrl{Url: up.httpURL("/health/a/" + upArchive)}, common.NodeUrl{Url: up.httpURL("/health/b/" + upArchive)}
	provider := staticProvider("ETH1", a, b)
	rig := newPairedRetryRig(t, provider)
	key := holdoff.ProviderKey("ETH1", "jsonrpc", provider.Name)
	first, second := &routersession.Endpoint{NetworkAddress: a.Url}, &routersession.Endpoint{NetworkAddress: b.Url}
	rig.session(t, provider.Name).Endpoints = []*routersession.Endpoint{first, second}
	rig.inputs.rateLimitHoldoff.RecordRateLimit(key, a.Url, time.Minute)
	rig.rpsr.reverifyChain(t.Context(), rig.chainKey)
	require.False(t, first.IsUsable(), "a successful sibling does not revive a skipped URL")
	require.True(t, second.IsUsable(), "the verified URL recovers")
	rig.inputs.rateLimitHoldoff.RecordRateLimit(key, b.Url, time.Minute)
	rig.rpsr.reverifyChain(t.Context(), rig.chainKey)
	require.False(t, first.IsUsable(), "skipping the whole provider gives no recovery evidence")
}

func TestSlowFullPassCannotUndoANewerDisable(t *testing.T) {
	rig := newReverifyTestRig(t, "DISABLED_DURING_PASS", "127.0.0.1:3496")
	provider := makeReverifyProvider("primary", rig.endpoint.ChainID)
	session := makeReverifySession(provider.Name, 1)
	rig.rpsr.providerSessions[rig.chainKey] = map[uint64]*routersession.ConsumerSessionsWithProvider{0: session}
	gate := newProbeGate()
	rig.rpsr.reverifyInputs[rig.chainKey] = &chainReverifyInputs{rpcEndpoint: rig.endpoint, configuredStatic: []*routersession.RPCStaticProviderEndpoint{provider}, validateFn: func(ctx context.Context, _ *routersession.RPCStaticProviderEndpoint) error { return gate.wait(ctx) }}
	done := make(chan struct{})
	go func() { defer close(done); rig.rpsr.reverifyChain(t.Context(), rig.chainKey) }()
	t.Cleanup(func() { gate.open(); <-done })
	waitFor(t, gate.entered, "verification to start")
	ep := session.Endpoints[0]
	for range routersession.MaxConsecutiveConnectionAttempts {
		ep.MarkUnhealthy(routersession.EndpointDisableUnreachable)
	}
	require.False(t, ep.IsUsable())
	gate.open()
	waitFor(t, done, "verification to finish")
	require.False(t, ep.IsUsable(), "the newer relay failures still apply")
}
