package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/endpointstate"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
	rand "github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// levelsWrittenAt runs fn at --log-level level and returns, for each message written, its level.
func levelsWrittenAt(t *testing.T, level string, fn func()) map[string]string {
	t.Helper()
	utils.SetGlobalLoggingLevel(level)
	defer utils.SetGlobalLoggingLevel("debug") // utils' package default
	utils.EnableDebugLogBuffer(200000)
	defer utils.DisableDebugLogBuffer()
	utils.ClearDebugLogBuffer()
	fn()
	written := map[string]string{}
	for _, raw := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 200000) {
		var record struct{ Level, Message string }
		if json.Unmarshal(raw, &record) == nil {
			written[record.Message] = record.Level
		}
	}
	return written
}

// An epoch writes what it changed (`pairing updated`, `removing stale ChainTracker on epoch
// update`), not that it ran: the per-epoch and per-tracker progress lines are gone at info.
func TestEpoch_WritesNoProgressLinesAtInfo(t *testing.T) {
	t.Run("updateEpoch", func(t *testing.T) {
		rig := newReverifyTestRig(t, "SMARTROUTER_EPOCH_CHATTER", "127.0.0.1:3480")
		rig.rpsr.providerSessions[rig.chainKey] = map[uint64]*routersession.ConsumerSessionsWithProvider{0: makeReverifySession("provider@A", 1)}

		written := levelsWrittenAt(t, "info", func() { rig.rpsr.updateEpoch(context.Background(), 2) })

		require.Equal(t, "info", written["pairing updated"], "the epoch ran and re-paired the chain")
		require.NotContains(t, written, "ConsumerSessionManager: Epoch update triggered")
	})

	t.Run("cleanupStaleTrackers", func(t *testing.T) {
		if !rand.Initialized() {
			rand.InitRandomSeed()
		}
		const kept, dropped = "http://kept.mag6046:8545", "http://dropped.mag6046:8545"
		for _, level := range []string{"info", "debug"} {
			ctx, cancel := context.WithCancel(context.Background())
			monitor := endpointstate.NewEndpointMonitor(ctx, endpointstate.EndpointChainTrackerConfig{
				ChainParser:      newRealChainParserForHarvest(t, "ETH1"),
				ChainID:          "ETH1",
				ApiInterface:     "jsonrpc",
				AverageBlockTime: 200 * time.Millisecond,
				BlocksToSave:     1,
			})
			keptEndpoint := &routersession.Endpoint{NetworkAddress: kept, Enabled: true}
			server := &RPCSmartRouterServer{
				listenEndpoint:              &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: "jsonrpc"},
				endpointChainTrackerManager: monitor,
			}
			sessions := map[uint64]*routersession.ConsumerSessionsWithProvider{
				0: {PublicAddress: "provider@A", Endpoints: []*routersession.Endpoint{keptEndpoint}},
			}

			written := levelsWrittenAt(t, level, func() {
				for _, endpoint := range []*routersession.Endpoint{keptEndpoint, {NetworkAddress: dropped, Enabled: true}} {
					_, err := monitor.GetOrCreateTracker("", endpoint, nil)
					require.NoError(t, err)
				}
				(&RPCSmartRouter{}).cleanupStaleTrackers("ETH1-jsonrpc", server, sessions, nil)
			})
			remaining := monitor.GetAllEndpoints()
			monitor.Stop()
			cancel()

			require.Equal(t, []string{kept}, remaining, "the dropped url's tracker is gone")
			require.Equal(t, "info", written["removing stale ChainTracker on epoch update"], "the removal is written at %s", level)
			require.NotContains(t, written, "epoch update: cleaned up stale ChainTrackers")
			perTracker := map[string]string{"info": "", "debug": "debug"}[level]
			for _, message := range []string{"created ChainTracker for endpoint", "stopped and removed ChainTracker for endpoint"} {
				require.Equal(t, perTracker, written[message], "%q at --log-level %s", message, level)
			}
		}
	})
}
