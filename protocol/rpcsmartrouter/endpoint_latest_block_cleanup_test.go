package rpcsmartrouter

import (
	"context"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/endpointstate"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	rand "github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// MAG-4204: a url dropped on an epoch update must lose its rpc_endpoint_url_latest_block series,
// or the series is leaked for the life of the pod, naming a url the router no longer uses.
func TestCleanupStaleTrackers_DeletesTheRemovedURLsSeries(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	m := endpointstate.NewEndpointMonitor(ctx, endpointstate.EndpointChainTrackerConfig{
		ChainParser:      newRealChainParserForHarvest(t, "ETH1"),
		ChainID:          "ETH1",
		ApiInterface:     "jsonrpc",
		AverageBlockTime: 200 * time.Millisecond,
		BlocksToSave:     1,
	})
	t.Cleanup(m.Stop)

	// Unique to this test: the metrics manager registers on the process-global registry.
	const provider = "provider@mag4204CleanupProvider"
	const kept, dropped = "http://kept.mag4204:8545", "http://dropped.mag4204:8545"
	mm := metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{})
	require.NotNil(t, mm)
	mm.RegisterEndpoint("ETH1", "jsonrpc", kept, provider)
	mm.RegisterEndpoint("ETH1", "jsonrpc", dropped, provider)

	keptEp := &routersession.Endpoint{NetworkAddress: kept, Enabled: true}
	for _, ep := range []*routersession.Endpoint{keptEp, {NetworkAddress: dropped, Enabled: true}} {
		_, err := m.GetOrCreateTracker("", ep, nil)
		require.NoError(t, err)
	}
	mm.SetEndpointURLLatestBlock("ETH1", "jsonrpc", dropped, 1000, metrics.DefaultURLAnswerTimeout)
	mm.SetEndpointURLLatestBlock("ETH1", "jsonrpc", kept, 1200, metrics.DefaultURLAnswerTimeout)
	require.Len(t, urlBlocks(t, provider), 2)

	rpcss := &RPCSmartRouterServer{
		listenEndpoint:              &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: "jsonrpc"},
		endpointChainTrackerManager: m,
		smartRouterEndpointMetrics:  mm,
	}
	sessions := map[uint64]*routersession.ConsumerSessionsWithProvider{
		0: {PublicAddress: provider, Endpoints: []*routersession.Endpoint{keptEp}},
	}
	(&RPCSmartRouter{}).cleanupStaleTrackers("ETH1-jsonrpc", rpcss, sessions, nil)

	require.ElementsMatch(t, []string{kept}, m.GetAllEndpoints(), "the dropped url's tracker is gone")
	require.Equal(t, map[string]float64{metrics.URLFingerprint(kept): 1200}, urlBlocks(t, provider), "and so is its series")
	require.NotContains(t, answeredUntil(t, provider), metrics.URLFingerprint(dropped))
}

// An epoch and a recovery can finish their post-commit work in the opposite
// order. The older snapshot must never tear down a newly serving URL's tracker.
func TestOlderPairingCleanupKeepsRecoveredTracker(t *testing.T) {
	rand.InitRandomSeed()
	r := createTestRPCSmartRouter()
	const key = "ETH1-jsonrpc"
	m := endpointstate.NewEndpointMonitor(t.Context(), endpointstate.EndpointChainTrackerConfig{
		ChainParser: newRealChainParserForHarvest(t, "ETH1"), ChainID: "ETH1", ApiInterface: "jsonrpc",
		AverageBlockTime: time.Second, BlocksToSave: 1,
	})
	t.Cleanup(m.Stop)
	r.rpcServers[key] = &RPCSmartRouterServer{endpointChainTrackerManager: m}
	session := makeReverifySession("recovered", 1)
	r.mu.Lock()
	older, e1 := r.commitPairingLocked(key, 1, nil, nil, nil)
	newer, e2 := r.commitPairingLocked(key, 1, map[uint64]*routersession.ConsumerSessionsWithProvider{0: session}, nil, nil)
	r.mu.Unlock()
	require.NoError(t, e1)
	require.NoError(t, e2)
	_, err := m.GetOrCreateTracker("recovered", session.Endpoints[0], nil)
	require.NoError(t, err)
	newer()
	older()
	require.Contains(t, m.GetAllEndpoints(), session.Endpoints[0].NetworkAddress)
}
