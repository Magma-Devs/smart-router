package rpcsmartrouter

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	commonlib "github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/stretchr/testify/require"
)

// A provider refused only for its configuration is not retried on a backoff (MAG-5730). Its
// standalone-addons url declares no add-on the spec defines, so it serves nothing, and only a
// config or spec change fixes that, which the router reads once, at boot. The full pass still
// re-checks it. A provider out of the pairing for a failure a retry can clear, a node that
// refuses the router, is retried as before. Before, the refused provider was retried as a
// whole pass for the life of the process, from 30 s doubling to 15 min.
func TestVerificationRetries_AProviderRefusedForItsConfigIsNotRetried(t *testing.T) {
	shortenRetryIntervals(t)
	up := newFakeUpstreams(t)
	steady := staticProvider("ETH1", commonlib.NodeUrl{Url: up.httpURL("/co/s/" + upArchive)})
	steady.Name = "steady"
	rig := newPairedRetryRig(t, steady)
	unsupported := staticProvider("ETH1", commonlib.NodeUrl{Url: up.httpURL("/co/u/" + upArchive), Addons: []string{"nosuchaddon"}, StandaloneAddons: true})
	unsupported.Name = "unsupported"
	down := staticProvider("ETH1", commonlib.NodeUrl{Url: up.httpURL("/co/d/" + upDead)})
	down.Name = "down"
	for _, p := range []*routersession.RPCStaticProviderEndpoint{unsupported, down} {
		_, err := validateProviderCollections(t.Context(), p, rig.inputs.chainParser, 20*time.Second)
		require.Error(t, err, "setup: boot refuses %s", p.Name)
		// As boot leaves a provider it refused.
		rig.inputs.configuredStatic = append(rig.inputs.configuredStatic, p)
		rig.rpsr.mu.Lock()
		rig.rpsr.failedStaticProviders[rig.chainKey] = append(rig.rpsr.failedStaticProviders[rig.chainKey], p)
		rig.inputs.noteFailure(reverifyTierStatic, p.Name, err)
		rig.inputs.rescheduleFailed(reverifyTierStatic, p, nil, chainlib.ProviderAdmission{}, err, true)
		rig.rpsr.mu.Unlock()
	}
	require.Equal(t, chainlib.CheckUnsupportedAddon, rig.inputs.lastFailure[retryKey(reverifyTierStatic, unsupported.Name)])
	require.Empty(t, rig.inputs.retries.checksOf(reverifyTierStatic, unsupported.Name), "boot leaves it nothing to retry")
	require.NotEmpty(t, rig.inputs.retries.checksOf(reverifyTierStatic, down.Name))

	var mu sync.Mutex
	retried := map[string]int{}
	retriesOf := func(name string) int {
		mu.Lock()
		defer mu.Unlock()
		return retried[name]
	}
	prev := retryValidateFn
	retryValidateFn = func(ctx context.Context, p *routersession.RPCStaticProviderEndpoint, parser chainlib.ChainParser, previous chainlib.ProviderAdmission, only []chainlib.CheckID) (chainlib.ProviderAdmission, error) {
		mu.Lock()
		retried[p.Name]++
		mu.Unlock()
		return prev(ctx, p, parser, previous, only)
	}
	t.Cleanup(func() { retryValidateFn = prev })

	runRetryLoopWithParser(t, rig.rpsr, rig.chainKey, rig.inputs.chainParser, rig.endpoint, fakeConvertSessions(0))
	require.Eventually(t, func() bool { return retriesOf(down.Name) >= 2 }, 10*time.Second, 10*time.Millisecond, "down is retried on its backoff")
	require.Never(t, func() bool { return retriesOf(unsupported.Name) > 0 }, 4*VerificationRetryDelay, 10*time.Millisecond,
		"unsupported is not: neither from boot's schedule nor put back on it by the loop")
	require.Empty(t, rig.inputs.retries.checksOf(reverifyTierStatic, unsupported.Name))
}

// A provider refused for its configuration that a later pass fails for a reason a retry can
// clear is retried again (MAG-5730): the full pass verifies every configured provider, notes
// the new failure and puts its checks on the schedule, and the loop no longer skips it. The
// router reads its config and specs once, so a real provider refused for its configuration
// stays refused for it; the full pass's validateFn stands in here, failing it on its dial, to
// pin that the schedule follows a provider's latest pass, not the one that first refused it.
func TestVerificationRetries_AConfigRefusalThatTurnsRetryableIsRetried(t *testing.T) {
	shortenRetryIntervals(t)
	up := newFakeUpstreams(t)
	steady := staticProvider("ETH1", commonlib.NodeUrl{Url: up.httpURL("/ct/s/" + upArchive)})
	steady.Name = "steady"
	rig := newPairedRetryRig(t, steady)
	unsupported := staticProvider("ETH1", commonlib.NodeUrl{Url: up.httpURL("/ct/u/" + upArchive), Addons: []string{"nosuchaddon"}, StandaloneAddons: true})
	unsupported.Name = "unsupported"
	_, err := validateProviderCollections(t.Context(), unsupported, rig.inputs.chainParser, 20*time.Second)
	require.Error(t, err)
	key := retryKey(reverifyTierStatic, unsupported.Name)
	rig.inputs.configuredStatic = append(rig.inputs.configuredStatic, unsupported)
	rig.rpsr.mu.Lock()
	rig.rpsr.failedStaticProviders[rig.chainKey] = []*routersession.RPCStaticProviderEndpoint{unsupported}
	rig.inputs.noteFailure(reverifyTierStatic, unsupported.Name, err)
	rig.inputs.rescheduleFailed(reverifyTierStatic, unsupported, nil, chainlib.ProviderAdmission{}, err, true)
	rig.rpsr.mu.Unlock()
	require.Empty(t, rig.inputs.retries.checksOf(reverifyTierStatic, unsupported.Name))

	// The full pass finds it failing for a reason a retry can clear.
	rig.inputs.validateFn = func(_ context.Context, p *routersession.RPCStaticProviderEndpoint) error {
		if p.Name == unsupported.Name {
			return &chainlib.VerificationFailure{Check: chainlib.CheckConnect, Err: errors.New("connection refused")}
		}
		return nil
	}
	rig.rpsr.reverifyChain(t.Context(), rig.chainKey)
	rig.rpsr.mu.Lock()
	require.Equal(t, chainlib.CheckConnect, rig.inputs.lastFailure[key], "the full pass notes the new failure")
	rig.rpsr.mu.Unlock()
	require.NotEmpty(t, rig.inputs.retries.checksOf(reverifyTierStatic, unsupported.Name), "and puts it back on the schedule")

	var retried atomic.Int32
	prev := retryValidateFn
	retryValidateFn = func(ctx context.Context, p *routersession.RPCStaticProviderEndpoint, parser chainlib.ChainParser, previous chainlib.ProviderAdmission, only []chainlib.CheckID) (chainlib.ProviderAdmission, error) {
		if p.Name == unsupported.Name {
			retried.Add(1)
		}
		return chainlib.ProviderAdmission{}, &chainlib.VerificationFailure{Check: chainlib.CheckConnect, Err: errors.New("connection refused")}
	}
	t.Cleanup(func() { retryValidateFn = prev })
	runRetryLoopWithParser(t, rig.rpsr, rig.chainKey, rig.inputs.chainParser, rig.endpoint, fakeConvertSessions(0))
	require.Eventually(t, func() bool { return retried.Load() >= 2 }, 10*time.Second, 10*time.Millisecond, "the loop retries it on its backoff")
}

// A pass that refused a provider only for its configuration leaves nothing to retry: urls
// the router cannot use as configured, or standalone-addons urls whose every add-on name
// the spec does not define. Any other failure keeps its whole-pass retry (MAG-5730).
func TestRetriesOf_AConfigOnlyRefusalLeavesNothingToRetry(t *testing.T) {
	inputs := &chainReverifyInputs{}
	p := bootTestProviders("p")[0]
	refused := func(check string) error {
		return &chainlib.VerificationFailure{Check: check, Err: errors.New("refused")}
	}
	require.Nil(t, inputs.retriesOf(p, chainlib.ProviderAdmission{}, refused(chainlib.CheckConfig)))
	require.Nil(t, inputs.retriesOf(p, chainlib.ProviderAdmission{}, refused(chainlib.CheckUnsupportedAddon)))
	require.Equal(t, []chainlib.CheckID{{}}, inputs.retriesOf(p, chainlib.ProviderAdmission{}, refused("chain-id")))
	require.Equal(t, []chainlib.CheckID{{}}, inputs.retriesOf(p, chainlib.ProviderAdmission{}, errors.New("unreachable")))
}

// The loop puts back on the schedule every provider out of the pairing that a retry can
// readmit, and only those (MAG-5730). A provider refused under unsupported-addon is not
// always refused for its configuration alone: one whose standalone-addons url names an
// add-on the spec does not define, ahead of a base url whose node refuses the router, is
// refused under the first url's check, while its base url's checks are on the schedule. A
// retry can readmit it, so the loop puts it back once its checks leave the schedule, as a
// pass that demotes it between the loop's two reads of the pairing leaves it. The provider
// refused for its configuration alone stays off, in either tier.
func TestNextVerificationRetry_PutsBackEveryProviderARetryCanReadmit(t *testing.T) {
	up := newFakeUpstreams(t)
	steady := staticProvider("ETH1", commonlib.NodeUrl{Url: up.httpURL("/cg/s/" + upArchive)})
	steady.Name = "steady"
	rig := newPairedRetryRig(t, steady)
	typo := commonlib.NodeUrl{Url: up.httpURL("/cg/t/" + upArchive), Addons: []string{"nosuchaddon"}, StandaloneAddons: true}
	unsupported := staticProvider("ETH1", typo)
	unsupported.Name = "unsupported"
	mixed := staticProvider("ETH1", typo, commonlib.NodeUrl{Url: up.httpURL("/cg/d/" + upDead)})
	mixed.Name = "mixed"
	rig.rpsr.mu.Lock()
	for _, tier := range []reverifyTier{reverifyTierStatic, reverifyTierBackup} {
		for _, p := range []*routersession.RPCStaticProviderEndpoint{unsupported, mixed} {
			_, err := validateProviderCollections(t.Context(), p, rig.inputs.chainParser, 20*time.Second)
			require.Error(t, err, "setup: boot refuses %s", p.Name)
			if tier == reverifyTierStatic {
				rig.rpsr.failedStaticProviders[rig.chainKey] = append(rig.rpsr.failedStaticProviders[rig.chainKey], p)
			} else {
				rig.rpsr.failedBackupProviders[rig.chainKey] = append(rig.rpsr.failedBackupProviders[rig.chainKey], p)
			}
			rig.inputs.noteFailure(tier, p.Name, err)
			rig.inputs.rescheduleFailed(tier, p, nil, chainlib.ProviderAdmission{}, err, true)
		}
	}
	rig.rpsr.mu.Unlock()
	for _, tier := range []reverifyTier{reverifyTierStatic, reverifyTierBackup} {
		require.Equal(t, chainlib.CheckUnsupportedAddon, rig.inputs.lastFailure[retryKey(tier, mixed.Name)], "%s: refused under its first url's check", tier)
		require.NotEmpty(t, rig.inputs.retries.checksOf(tier, mixed.Name), "%s: its base url's checks are on the schedule", tier)
		require.Empty(t, rig.inputs.retries.checksOf(tier, unsupported.Name), tier.String())
		rig.inputs.retries.forget(tier, mixed.Name)
	}

	rig.rpsr.nextVerificationRetry(rig.chainKey, rig.inputs.retries)
	for _, tier := range []reverifyTier{reverifyTierStatic, reverifyTierBackup} {
		require.Equal(t, []chainlib.CheckID{{}}, rig.inputs.retries.checksOf(tier, mixed.Name), "%s: a retry can readmit it, so it is put back", tier)
		require.Empty(t, rig.inputs.retries.checksOf(tier, unsupported.Name), "%s: no retry can readmit it", tier)
	}
}

// A pass a rate limit kept from answering does not put a provider refused for its
// configuration alone back on the schedule (MAG-5730): the full pass re-checks it. A
// provider a retry can readmit is pushed back past the hold-off as before, and so is one
// whose config refusal a later failure replaced.
func TestRescheduleFailed_ARateLimitSchedulesNoProviderRefusedForItsConfig(t *testing.T) {
	inputs := &chainReverifyInputs{retries: newRetrySchedule(), rateLimitHoldoff: holdoff.NewRegistry()}
	providers := bootTestProviders("configured", "down")
	configured, down := providers[0], providers[1]
	refused := func(check string) error {
		return &chainlib.VerificationFailure{Check: check, Err: errors.New("refused")}
	}
	inputs.rescheduleFailed(reverifyTierStatic, configured, nil, chainlib.ProviderAdmission{}, refused(chainlib.CheckConfig), true)
	inputs.rescheduleFailed(reverifyTierStatic, down, nil, chainlib.ProviderAdmission{}, refused(chainlib.CheckConnect), true)
	require.True(t, inputs.refusedForConfigOnly(reverifyTierStatic, configured.Name))
	require.False(t, inputs.refusedForConfigOnly(reverifyTierStatic, down.Name))
	require.Empty(t, inputs.retries.checksOf(reverifyTierStatic, configured.Name))

	inputs.rescheduleFailed(reverifyTierStatic, configured, nil, chainlib.ProviderAdmission{}, commonlib.StatusCodeError429, true)
	require.Empty(t, inputs.retries.checksOf(reverifyTierStatic, configured.Name), "a rate limit puts it back on no schedule")
	inputs.rescheduleFailed(reverifyTierStatic, down, nil, chainlib.ProviderAdmission{}, commonlib.StatusCodeError429, true)
	require.Equal(t, []chainlib.CheckID{{}}, inputs.retries.checksOf(reverifyTierStatic, down.Name))

	inputs.rescheduleFailed(reverifyTierStatic, configured, nil, chainlib.ProviderAdmission{}, refused(chainlib.CheckConnect), true)
	require.False(t, inputs.refusedForConfigOnly(reverifyTierStatic, configured.Name), "a failure a retry can clear replaces it")
	require.Equal(t, []chainlib.CheckID{{}}, inputs.retries.checksOf(reverifyTierStatic, configured.Name))
}
