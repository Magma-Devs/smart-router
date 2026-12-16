package rpcsmartrouter

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	commonlib "github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// The epoch pass resets every url's health so a disabled url gets a fresh start. A provider
// the same pass just failed to verify is the exception (MAG-5855): its urls keep the state
// the relay path left them in, or the release pass that follows, which sends a direct-RPC
// provider nothing and only reads that state, puts a blocked provider back in rotation
// while it is still down.

// disabledReverifySession is a provider's session whose one url the relay path has
// disabled, as MaxConsecutiveConnectionAttempts consecutive refusals leave it.
func disabledReverifySession(name string) (*routersession.ConsumerSessionsWithProvider, *routersession.Endpoint) {
	endpoint := &routersession.Endpoint{
		NetworkAddress:     "http://" + name + ":8080",
		Enabled:            false,
		ConnectionRefusals: routersession.MaxConsecutiveConnectionAttempts,
	}
	session := routersession.NewConsumerSessionWithProvider(name, []*routersession.Endpoint{endpoint}, 100, uint64(1), int64(1))
	session.StaticProvider = true
	return session, endpoint
}

func TestUpdateEpoch_HealthResetFollowsReverify(t *testing.T) {
	const providerName = "provider@A"
	cases := []struct {
		name string
		// verdict is what the pass's re-verify returns for the provider.
		verdict error
		// backup puts the provider in the backup tier.
		backup bool
		// wantEnabled is the url's state after the pass.
		wantEnabled bool
	}{
		{name: "primary that passes is reset", verdict: nil, wantEnabled: true},
		{name: "backup that passes is reset", verdict: nil, backup: true, wantEnabled: true},
		{name: "primary that fails keeps its disabled url", verdict: errors.New("dial tcp 192.0.2.1:443: i/o timeout"), wantEnabled: false},
		{name: "backup that fails keeps its disabled url", verdict: errors.New("dial tcp 192.0.2.1:443: connect: connection refused"), backup: true, wantEnabled: false},
		// Busy is not dead: a rate limit is no verdict on the node, so the url is reset as before.
		{name: "primary that is only rate-limited is reset", verdict: commonlib.StatusCodeError429, wantEnabled: true},
		{name: "backup that is only rate-limited is reset", verdict: fmt.Errorf("verify: %w", commonlib.StatusCodeError429), backup: true, wantEnabled: true},
	}
	for index, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := newReverifyTestRig(t, fmt.Sprintf("SMARTROUTER_EPOCH_HEALTH_%d", index), fmt.Sprintf("127.0.0.1:%d", 3460+index))
			rpsr, chainKey := rig.rpsr, rig.chainKey

			session, endpoint := disabledReverifySession(providerName)
			configured := []*routersession.RPCStaticProviderEndpoint{makeReverifyProvider(providerName, rig.endpoint.ChainID)}
			inputs := &chainReverifyInputs{
				rpcEndpoint:                rig.endpoint,
				convertProvidersToSessions: fakeConvertSessions(uint64(2)),
				validateFn: func(context.Context, *routersession.RPCStaticProviderEndpoint) error {
					return tc.verdict
				},
			}
			tier := rpsr.providerSessions
			if tc.backup {
				tier = rpsr.backupProviderSessions
				inputs.configuredBackup = configured
			} else {
				inputs.configuredStatic = configured
			}
			tier[chainKey] = map[uint64]*routersession.ConsumerSessionsWithProvider{0: session}
			rpsr.reverifyInputs[chainKey] = inputs

			rpsr.verifyAndUpdateEpochForTest(context.Background(), uint64(2))

			// The first failure is under the demote threshold, so in every case the provider
			// is still paired, on the same url: the state read here is the state it routes on.
			require.Len(t, tier[chainKey], 1, "one failed pass does not demote the provider")
			require.Same(t, endpoint, tier[chainKey][0].Endpoints[0], "the fresh session is built on the same url")
			require.Equal(t, tc.wantEnabled, endpoint.IsUsable())
			if !tc.wantEnabled {
				require.Equal(t, uint64(routersession.MaxConsecutiveConnectionAttempts), endpoint.ConnectionRefusals,
					"the refusals that disabled the url are kept with it")
			}
		})
	}
}

// A failing provider's healthy url is left as it is: the change disables nothing.
func TestUpdateEpoch_FailedReverifyDisablesNothing(t *testing.T) {
	rig := newReverifyTestRig(t, "SMARTROUTER_EPOCH_HEALTH_ENABLED", "127.0.0.1:3470")
	rpsr, chainKey := rig.rpsr, rig.chainKey

	const providerName = "provider@A"
	session := makeReverifySession(providerName, uint64(1))
	rpsr.providerSessions[chainKey] = map[uint64]*routersession.ConsumerSessionsWithProvider{0: session}
	rpsr.reverifyInputs[chainKey] = &chainReverifyInputs{
		rpcEndpoint:                rig.endpoint,
		configuredStatic:           []*routersession.RPCStaticProviderEndpoint{makeReverifyProvider(providerName, rig.endpoint.ChainID)},
		convertProvidersToSessions: fakeConvertSessions(uint64(2)),
		validateFn: func(context.Context, *routersession.RPCStaticProviderEndpoint) error {
			return errors.New("re-verify failure")
		},
	}

	rpsr.verifyAndUpdateEpochForTest(context.Background(), uint64(2))

	require.True(t, session.Endpoints[0].IsUsable(), "a url the relay path has not disabled stays usable")
}

// Only the provider that failed is held: a sibling that passed in the same pass is reset.
func TestUpdateEpoch_HealthResetIsPerProvider(t *testing.T) {
	rig := newReverifyTestRig(t, "SMARTROUTER_EPOCH_HEALTH_SIBLING", "127.0.0.1:3471")
	rpsr, chainKey := rig.rpsr, rig.chainKey

	const failing, passing = "provider@down", "provider@up"
	failingSession, failingEndpoint := disabledReverifySession(failing)
	passingSession, passingEndpoint := disabledReverifySession(passing)
	rpsr.providerSessions[chainKey] = map[uint64]*routersession.ConsumerSessionsWithProvider{0: failingSession, 1: passingSession}
	rpsr.reverifyInputs[chainKey] = &chainReverifyInputs{
		rpcEndpoint: rig.endpoint,
		configuredStatic: []*routersession.RPCStaticProviderEndpoint{
			makeReverifyProvider(failing, rig.endpoint.ChainID),
			makeReverifyProvider(passing, rig.endpoint.ChainID),
		},
		convertProvidersToSessions: fakeConvertSessions(uint64(2)),
		validateFn: func(_ context.Context, p *routersession.RPCStaticProviderEndpoint) error {
			if p.Name == failing {
				return errors.New("dial tcp 192.0.2.1:443: i/o timeout")
			}
			return nil
		},
	}

	rpsr.verifyAndUpdateEpochForTest(context.Background(), uint64(2))

	require.False(t, failingEndpoint.IsUsable(), "the provider that failed keeps its disabled url")
	require.True(t, passingEndpoint.IsUsable(), "the provider that passed is reset")
}

// The url comes back at the first pass the provider verifies in.
func TestUpdateEpoch_HealthResetReturnsWhenReverifyPasses(t *testing.T) {
	rig := newReverifyTestRig(t, "SMARTROUTER_EPOCH_HEALTH_RETURN", "127.0.0.1:3472")
	rpsr, chainKey := rig.rpsr, rig.chainKey

	const providerName = "provider@A"
	session, endpoint := disabledReverifySession(providerName)
	rpsr.providerSessions[chainKey] = map[uint64]*routersession.ConsumerSessionsWithProvider{0: session}
	verdict := errors.New("dial tcp 192.0.2.1:443: i/o timeout")
	rpsr.reverifyInputs[chainKey] = &chainReverifyInputs{
		rpcEndpoint:                rig.endpoint,
		configuredStatic:           []*routersession.RPCStaticProviderEndpoint{makeReverifyProvider(providerName, rig.endpoint.ChainID)},
		convertProvidersToSessions: fakeConvertSessions(uint64(3)),
		validateFn: func(context.Context, *routersession.RPCStaticProviderEndpoint) error {
			return verdict
		},
	}

	rpsr.verifyAndUpdateEpochForTest(context.Background(), uint64(2))
	require.False(t, endpoint.IsUsable(), "the pass it failed leaves the url disabled")

	verdict = nil
	rpsr.verifyAndUpdateEpochForTest(context.Background(), uint64(3))
	require.True(t, endpoint.IsUsable(), "the pass it verified in resets the url")
}

// failedReverification reads a probe as decideReverification does.
func TestFailedReverification(t *testing.T) {
	started := time.Now()
	provider := func(name string) *routersession.RPCStaticProviderEndpoint {
		return makeReverifyProvider(name, "SMARTROUTER_EPOCH_HEALTH_UNIT")
	}
	inputs := &chainReverifyInputs{}
	// A newer verdict for "overtaken" was applied while its probe ran.
	inputs.appliedVerdict(reverifyTierStatic, "overtaken", started.Add(time.Second), nil)

	failed := failedReverification(inputs, reverifyTierStatic, []reverifyProbe{
		{provider: provider("passed"), started: started},
		{provider: provider("failed"), started: started, err: errors.New("connection refused")},
		{provider: provider("rate-limited"), started: started, err: commonlib.StatusCodeError429},
		{provider: provider("overtaken"), started: started, err: errors.New("connection refused")},
	})

	require.Equal(t, map[string]struct{}{"failed": {}}, failed)
	// The same name in the other tier has its own verdicts.
	require.Contains(t, failedReverification(inputs, reverifyTierBackup, []reverifyProbe{
		{provider: provider("overtaken"), started: started, err: errors.New("connection refused")},
	}), "overtaken")
	require.Nil(t, failedReverification(inputs, reverifyTierStatic, nil))
}

// The same, verified for real, for a provider whose one url serves only its debug add-on
// (review of MAG-5855). At the epoch the node no longer knows the debug check's method, so
// the url is not refused as a url: it loses its last service, and the provider has nothing
// left to serve from. That is a failed re-verify like any other. The url stays disabled, the
// release pass that follows leaves the provider blocked, and the second pass in a row demotes
// it. A debug check that hangs instead decided nothing, and the url would keep debug (Q156,
// MAG-6424).
//
// The sessions are built by hand on direct connections, as the release pass only reads a
// direct-RPC provider's urls. A second, healthy provider is paired too: a request lends
// the last provider it has a disabled url, and would not block it. The provider is blocked
// the way the relay path blocks it: a request picks it and finds every url disabled.
func TestUpdateEpoch_AStandaloneUrlThatLosesItsLastAddonStaysOut(t *testing.T) {
	shortenRetryIntervals(t)
	shortenVerifyDeadlines(t, time.Second)
	up := newFakeUpstreams(t)
	const path, healthyPath = "/sa/a/node", "/sa/b/node"
	up.become(path, upDebug)
	up.become(healthyPath, upDebug)
	nodeURL := commonlib.NodeUrl{Url: up.httpURL(path), Addons: []string{"debug"}, StandaloneAddons: true}
	healthyURL := commonlib.NodeUrl{Url: up.httpURL(healthyPath)}
	provider, healthy := staticProvider("ETH1", nodeURL), staticProvider("ETH1", healthyURL)
	healthy.Name = provider.Name + "-healthy"
	rig := newPairedRetryRig(t, provider, healthy)
	csm := rig.rpsr.sessionManagers[rig.chainKey]

	directSession := func(name string, url commonlib.NodeUrl, enabled bool) (*routersession.ConsumerSessionsWithProvider, *routersession.Endpoint) {
		conn, err := routersession.NewDirectRPCConnection(context.Background(), url, 1, spectypes.APIInterfaceJsonRPC)
		require.NoError(t, err)
		endpoint := &routersession.Endpoint{NetworkAddress: url.Url, Enabled: enabled, DirectConnections: []routersession.DirectRPCConnection{conn}}
		if !enabled {
			endpoint.ConnectionRefusals = routersession.MaxConsecutiveConnectionAttempts
		}
		session := routersession.NewConsumerSessionWithProvider(name, []*routersession.Endpoint{endpoint}, 999999999, uint64(1), StaticProviderDummyStake)
		session.StaticProvider = true
		return session, endpoint
	}
	session, endpoint := directSession(provider.Name, nodeURL, false)
	healthySession, _ := directSession(healthy.Name, healthyURL, true)
	sessions := map[uint64]*routersession.ConsumerSessionsWithProvider{0: session, 1: healthySession}
	rig.rpsr.mu.Lock()
	rig.rpsr.providerSessions[rig.chainKey] = sessions
	rig.rpsr.mu.Unlock()
	require.NoError(t, csm.UpdateAllProviders(1, sessions, nil))

	blocked := func() []string { return csm.ProviderRoutingSnapshot().CurrentlyBlockedProviderAddresses }
	for attempt := 0; attempt < 200 && len(blocked()) == 0; attempt++ {
		picked, err := csm.GetSessions(context.Background(), 1, 10, routersession.NewUsedProviders(nil), spectypes.LATEST_BLOCK, "", nil, commonlib.NO_STATE, 0, "", "")
		require.NoError(t, err, "the healthy provider serves")
		for _, one := range picked {
			require.NoError(t, csm.OnSessionDone(one.Session, spectypes.LATEST_BLOCK, 10, time.Millisecond, time.Millisecond, 1, 1, 1, false, nil))
		}
	}
	require.Equal(t, []string{provider.Name}, blocked(), "a request that picked the provider found its only url disabled, and blocked it")

	up.become(path, upArchive)
	rig.rpsr.verifyAndUpdateEpochForTest(context.Background(), uint64(2))

	require.False(t, endpoint.IsUsable(), "the pass that took the url's last add-on leaves it disabled")
	require.NotNil(t, rig.session(t, provider.Name), "one failed pass does not demote the provider")
	// The release pass runs up to 500ms after the pairing is committed.
	require.Never(t, func() bool { return len(blocked()) == 0 }, 1500*time.Millisecond, 50*time.Millisecond,
		"the release pass finds no usable url and leaves the provider blocked")

	rig.rpsr.verifyAndUpdateEpochForTest(context.Background(), uint64(3))
	require.Nil(t, rig.session(t, provider.Name), "the second failed pass in a row demotes it")
	require.NotNil(t, rig.session(t, healthy.Name), "the healthy provider keeps its place")
}
