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
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/stretchr/testify/require"
)

// A provider refused only for its configuration is not retried on a backoff (MAG-5730). Its
// standalone-addons url declares no add-on the spec defines, so it serves nothing, and only a
// config or spec change fixes that: the full pass still re-checks it. A provider out of the
// pairing for a failure a retry can clear, a node that refuses the router, is retried as
// before. Before, the refused provider was retried as a whole pass for the life of the
// process, from 30 s doubling to 15 min.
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

// A provider refused for its configuration that later fails for a reason a retry can clear
// is retried again (MAG-5730): the full pass verifies every configured provider, notes the
// new failure and puts its checks on the schedule, and the loop no longer skips it. Here the
// spec has gained the add-on, say, and the node now refuses the connection.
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
