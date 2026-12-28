package rpcsmartrouter

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/endpointstate"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// The setting reaches the monitor of a booted endpoint (MAG-6866). At divisor 0.25 an ETH1 poll
// interval is four block times.
func TestGateFullInterval_ReachesTheMonitor(t *testing.T) {
	prevDivisor, prevFull := viper.Get(endpointstate.PollDivisorFlagName), viper.Get(endpointstate.GateFullIntervalFlagName)
	t.Cleanup(func() {
		viper.Set(endpointstate.PollDivisorFlagName, prevDivisor)
		viper.Set(endpointstate.GateFullIntervalFlagName, prevFull)
	})
	viper.Set(endpointstate.PollDivisorFlagName, endpointstate.MinPollDivisor)
	for _, full := range []bool{false, true} {
		viper.Set(endpointstate.GateFullIntervalFlagName, full)
		rpsr, err := bootFleetTestEndpoint(t,
			fleetTestPrimary("sim-1", "group-a", fleetTestUpstream(t).URL),
			fleetTestPrimary("sim-2", "group-b", fleetTestUpstream(t).URL))
		require.NoError(t, err)
		require.Len(t, rpsr.rpcServers, 1)
		for _, server := range rpsr.rpcServers {
			monitor := server.endpointChainTrackerManager
			want := monitor.PollInterval() / 4
			if full {
				want = monitor.PollInterval()
			}
			require.Equal(t, want, monitor.GateWindow(), "full=%v", full)
		}
	}
}

// The probe cycle tells the monitor which urls are out of rotation, on the rotation its head-stall
// step leaves. Cycle 1: a url held head-stalled is out, the url ahead is not. Cycle 2: its block
// moved on, the step releases it, and the monitor reads it back in rotation after that same cycle.
// Deleting the call from runProbeCycle fails cycle 1; moving it before runHeadStall fails cycle 2.
func TestGateFullInterval_ProbeCycleReportsTheRotationTheHeadStallStepLeft(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var headA, headB atomic.Int64
	headA.Store(1100)
	headB.Store(1000)
	nodeA, nodeB := blockNode(&headA), blockNode(&headB)
	defer nodeA.Close()
	defer nodeB.Close()

	f := newReconcileFixtureWith(t, ctx, func(cfg *endpointstate.EndpointChainTrackerConfig) {
		cfg.PollIntervalDivisor = endpointstate.MinPollDivisor
		cfg.GateFullInterval = true
	})
	require.Greater(t, f.monitor.GateWindow(), 30*time.Second, "the window is wider than the fixture's block time")
	startTrackers(t, ctx, f, nodeA.URL, nodeB.URL)
	for url, want := range map[string]int64{nodeA.URL: 1100, nodeB.URL: 1000} {
		require.Eventually(t, func() bool {
			_, _, _ = f.monitor.PollNow(ctx, url)
			obs, _ := f.monitor.GetObservation(url)
			return obs.HighestBlockSeen == want
		}, 10*time.Second, 20*time.Millisecond)
	}
	var b *routersession.Endpoint
	for _, e := range f.csm.GetAllDirectRPCEndpoints() {
		if e.Endpoint.NetworkAddress == nodeB.URL {
			b = e.Endpoint
		}
	}
	require.NotNil(t, b)
	require.True(t, b.AddStateReason(routersession.EndpointDisableHeadStalled, time.Now(), 1000))
	cfg := probeVerdictConfigFor(30*time.Second, nil)

	f.server.runProbeCycle(nil, cfg)
	require.True(t, f.monitor.IsOutOfRotation(nodeB.URL), "cycle 1: the url is out")
	require.False(t, f.monitor.IsOutOfRotation(nodeA.URL), "the url ahead stays in rotation")

	headB.Store(1100)
	require.Eventually(t, func() bool {
		_, _, _ = f.monitor.PollNow(ctx, nodeB.URL)
		obs, _ := f.monitor.GetObservation(nodeB.URL)
		return obs.HighestBlockSeen == 1100
	}, 10*time.Second, 20*time.Millisecond)
	f.server.runProbeCycle(nil, cfg)
	_, held := b.StateReason(routersession.EndpointDisableHeadStalled)
	require.False(t, held, "cycle 2: the head-stall step released the url")
	require.False(t, f.monitor.IsOutOfRotation(nodeB.URL), "cycle 2: the monitor reads the release")
}
