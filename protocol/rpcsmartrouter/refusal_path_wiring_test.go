package rpcsmartrouter

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointstate"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// MAG-6269: the refusal path's production wiring. The state machine's own tests call observePoll and
// expire by hand; these hold the calls that reach them in a running router: the probe cycle ends an
// episode that is over, and a served listener reads its trackers' polls.

// The probe cycle ends an episode that is over: runProbeCycle calls expire, once per cycle. Without
// that call no episode ever ends in production and every refusal alert stays on.
func TestRefusalPath_TheProbeCycleEndsAnEpisodeThatIsOver_MAG6269(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var head atomic.Int64
	head.Store(1000)
	node := blockNode(&head)
	defer node.Close()

	f := newReconcileFixtureWith(t, ctx, nil)
	f.server.smartRouterEndpointMetrics = metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{})
	f.admit(t, ctx, node.URL)
	paired := f.csm.GetAllDirectRPCEndpoints()
	require.Len(t, paired, 1)
	provider := paired[0].ProviderAddress

	m := newFakeRefusalMetrics()
	rp, clock := newTestRefusalPath(m, nil, f.server.directRPCEndpoints)
	f.server.refusals = rp
	rp.observe(refusal{
		provider: provider, keyOwner: routersession.KeyOwnerMagma, endpoint: paired[0].Endpoint,
		source: refusalSourcePoll, status: http.StatusForbidden,
	})
	rp.observePoll(node.URL, nil) // the url answers its next poll
	cfg := probeVerdictConfigFor(30*time.Second, nil)

	f.server.runProbeCycle(nil, cfg)
	open, _ := episodeOf(rp, provider)
	require.True(t, open, "within the quiet window the episode stays open")

	clock.Advance(common.DefaultRefusalEpisodeQuietWindow)
	f.server.runProbeCycle(nil, cfg)
	open, _ = episodeOf(rp, provider)
	require.False(t, open, "the probe cycle ends the episode once its url answered and the quiet window passed")
	require.Empty(t, m.series(), "the alert resolves")
}

// A served listener reads its trackers' polls, through the real CreateSmartRouterEndpoint and
// ServeRPCRequests: a poll the url refuses is a refusal under source poll, and once the url answers
// its polls again the listener's own probe loop ends the episode. This holds the OnPollOutcome wiring
// in ServeRPCRequests, the monitor's call to it on every poll, and the probe loop's expire.
func TestRefusalPath_AServedListenerReadsItsPollsAndEndsTheEpisode_MAG6269(t *testing.T) {
	// The listener's probe loop reads the cadence once, when ServeRPCRequests starts it.
	prevCadence := routersession.ProbeLoopInterval
	routersession.ProbeLoopInterval = 50 * time.Millisecond
	t.Cleanup(func() { routersession.ProbeLoopInterval = prevCadence })

	captured := captureLogs(t)
	keyGood := &atomic.Bool{}
	keyGood.Store(true)
	keyed := keyedUpstream(t, keyGood)
	provider := &routersession.RPCStaticProviderEndpoint{
		Name: "A", ChainID: "ETH1", ApiInterface: "jsonrpc", KeyOwner: routersession.KeyOwnerCustomer,
		NodeUrls: []common.NodeUrl{{Url: keyed, SkipVerifications: []string{"chain-id", "pruning"}}},
	}
	rpsr, key := bootRefusalTestEndpoint(t, provider)
	server := rpsr.rpcServers[key]
	require.NotNil(t, server)
	require.Equal(t, []string{keyed}, pairedURLsOf(server, "A"))
	monitor := server.endpointChainTrackerManager
	require.Eventually(t, func() bool {
		state, _, _ := monitor.GetTrackerState(keyed)
		return state == endpointstate.EndpointChainTrackerPolling
	}, 10*time.Second, 20*time.Millisecond, "the listener tracks the url")
	require.Empty(t, accessRefusedLines(t, captured), "the key was good at boot")

	// The vendor disables the key: the url's next poll is refused.
	keyGood.Store(false)
	ctx := context.Background()
	_, polled, err := monitor.PollNow(ctx, keyed)
	require.True(t, polled)
	require.Error(t, err)
	require.Eventually(t, func() bool {
		for _, line := range accessRefusedLines(t, captured) {
			if line["source"] == refusalSourcePoll && line["status"] == "401" && line["provider"] == "A" {
				return true
			}
		}
		return false
	}, 5*time.Second, 20*time.Millisecond, "a refused poll is a refusal under source poll")
	open, _ := episodeOf(server.refusals, "A")
	require.True(t, open, "the alert fires on the poll's refusal")
	// The probe the refusal sent has finished before the key comes back.
	require.Eventually(t, func() bool {
		server.refusals.mu.Lock()
		defer server.refusals.mu.Unlock()
		return len(server.refusals.probing) == 0
	}, 5*time.Second, 20*time.Millisecond)

	// The key is restored: a clean poll answers the refusal, and the probe loop ends the episode once
	// the quiet window has passed (shortened here; the default is 10 min).
	server.refusals.mu.Lock()
	server.refusals.quietWindow = time.Millisecond
	server.refusals.mu.Unlock()
	keyGood.Store(true)
	require.Eventually(t, func() bool {
		_, _, _ = monitor.PollNow(ctx, keyed)
		open, _ := episodeOf(server.refusals, "A")
		return !open
	}, 10*time.Second, 50*time.Millisecond, "the clean poll answers the url's refusal and the probe loop ends the episode")
}
