package rpcsmartrouter

import (
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/endpointstate"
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
