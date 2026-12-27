package rpcsmartrouter

import (
	"context"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointstate"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/stretchr/testify/require"
)

// One Avalanche provider entry lists its C-Chain's EVM url (/C/rpc) and its atomic url (/C/avax).
// The atomic collection serves avax.* methods and declares no head; only /C/rpc does (lava-specs'
// AVAX, testdata/specs/avalanche.json). The reconcile pass gives the atomic url no tracker, and
// the probe judges the provider by its EVM url alone (issue #1038).
func TestReconcileAndProbe_AvalancheAtomicURLIsNeitherPolledNorScored_MAG6533(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := newReconcileFixtureWith(t, ctx, func(cfg *endpointstate.EndpointChainTrackerConfig) {
		cfg.ChainParser = realSpecParser(t, "AVAX", "jsonrpc")
		cfg.ChainID = "AVAX"
	})

	const provider = "avax-provider"
	const evmURL, atomicURL = "http://127.0.0.1:1/ext/bc/C/rpc", "http://127.0.0.1:1/ext/bc/C/avax"
	endpoints := make([]*routersession.Endpoint, 0, 2)
	for _, url := range []struct{ url, internalPath string }{{evmURL, "/C/rpc"}, {atomicURL, "/C/avax"}} {
		conn, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: url.url, InternalPath: url.internalPath}, 5, "jsonrpc")
		require.NoError(t, err)
		endpoints = append(endpoints, &routersession.Endpoint{
			NetworkAddress:    url.url,
			InternalPath:      url.internalPath,
			Enabled:           true,
			DirectConnections: []routersession.DirectRPCConnection{conn},
		})
	}
	pairing := map[uint64]*routersession.ConsumerSessionsWithProvider{
		0: routersession.NewConsumerSessionWithProvider(provider, endpoints, 999999, f.epoch, int64(1)),
	}
	require.NoError(t, f.csm.UpdateAllProviders(f.epoch, pairing, nil))

	for pass := 0; pass < 2; pass++ {
		created, alreadyPresent, failed := f.server.reconcileChainTrackers(ctx, pass == 0)
		require.Equal(t, 1-pass, created, "pass %d: the EVM url gets its tracker once", pass)
		require.Equal(t, 1+pass, alreadyPresent, "pass %d: the atomic url is settled", pass)
		require.Zero(t, failed, "pass %d", pass)
	}
	require.True(t, f.hasTracker(evmURL), "the EVM head is still measured on /C/rpc")
	require.False(t, f.hasTracker(atomicURL))
	require.True(t, f.monitor.IsUntrackedByDesign(atomicURL))

	// The EVM url is healthy; the atomic url has no observation, as it never has a poll.
	now := time.Unix(1_700_000_000, 0)
	getObs := func(url string) (endpointstate.EndpointObservation, bool) {
		if url == evmURL {
			return freshObs(1000, now.Add(-time.Second), now.Add(-time.Second), 20*time.Millisecond), true
		}
		return endpointstate.EndpointObservation{}, false
	}
	appender := &recordingAppender{}
	runProbeCycleCore(probeScoredEndpoints(f.csm.GetAllDirectRPCEndpoints(), f.monitor.IsUntrackedByDesign),
		getObs, 1000, true, provideroptimizer.SyncReference{}, now, probeCfg(), appender, nil)
	availability := map[string]float64{}
	for _, call := range appender.calls {
		availability[call.provider] = call.availability
	}
	require.Equal(t, map[string]float64{provider: 1}, availability, "the provider is judged by its EVM url alone")
}
