package rpcsmartrouter

// Tests for the router-side half of parked backups (parked_backups.go), through the real listener
// with real trackers: one primary, and two or three backups of which the first by name stays polled.

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainstate"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointstate"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/probing"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// parkNode is an upstream whose block polls (eth_blockNumber) and relays are steered and counted
// apart.
type parkNode struct {
	url                  string
	block                atomic.Int64
	pollDelay            atomic.Int64 // nanoseconds
	pollFails, relayFail atomic.Bool
	polls, relays        atomic.Int64
}

func newParkNode(t *testing.T, block int64) *parkNode {
	t.Helper()
	n := &parkNode{}
	n.block.Store(block)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		if req.Method == "eth_blockNumber" {
			n.polls.Add(1)
			select {
			case <-time.After(time.Duration(n.pollDelay.Load())):
			case <-r.Context().Done():
				return
			}
			if n.pollFails.Load() {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":"0x%x"}`, req.ID, n.block.Load())
			return
		}
		n.relays.Add(1)
		if n.relayFail.Load() {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":"0x%064x"}`, req.ID, 1)
	}))
	t.Cleanup(srv.Close)
	n.url = srv.URL
	return n
}

const (
	parkTestWindow = time.Hour
	parkRead       = `{"jsonrpc":"2.0","id":77,"method":"eth_getBalance","params":["0x0000000000000000000000000000000000000001","latest"]}`
	parkWrite      = `{"jsonrpc":"2.0","id":77,"method":"eth_sendRawTransaction","params":["0xf86c0185046110360082520894000000000000000000000000000000000000000187038d7ea4c680008025a00000000000000000000000000000000000000000000000000000000000000001a00000000000000000000000000000000000000000000000000000000000000001"]}`
)

// syncSpy is an optimizer that keeps the block each served relay was scored by.
type syncSpy struct {
	routersession.ProviderOptimizer
	served chan servedSync
}

type servedSync struct {
	provider string
	block    uint64
}

func (s *syncSpy) AppendRelayDataConsensus(provider string, latency time.Duration, cu, syncBlock uint64, syncRef provideroptimizer.SyncReference) {
	s.served <- servedSync{provider, syncBlock}
	s.ProviderOptimizer.AppendRelayDataConsensus(provider, latency, cu, syncBlock, syncRef)
}

// parkFixture is a running router: upstream-1 is the primary, and the backups are upstream-2, which a
// plan keeps polled, and upstream-3 on.
type parkFixture struct {
	server    *RPCSmartRouterServer
	monitor   *endpointstate.EndpointMonitor
	nodes     []*parkNode
	endpoints []*routersession.Endpoint
	registry  *prometheus.Registry
	primaries int
	sync      *syncSpy
	send      func() failedReplyClientRead
}

func startParkFixture(t *testing.T, body string, headers map[string]string, parkAfter time.Duration, backups int) *parkFixture {
	t.Helper()
	return startParkFixtureTiers(t, body, headers, parkAfter, 1, backups)
}

// startParkFixtureTiers is startParkFixture with several primaries. The backups are numbered after
// them, and with two or more primaries a plan keeps none polled.
func startParkFixtureTiers(t *testing.T, body string, headers map[string]string, parkAfter time.Duration, primaries, backups int) *parkFixture {
	t.Helper()
	rand.InitRandomSeed()
	const blockTime = 100 * time.Millisecond
	f := &parkFixture{registry: prometheus.NewRegistry(), primaries: primaries}
	urls := make([]string, 0, primaries+backups)
	for range primaries + backups {
		node := newParkNode(t, 1000)
		f.nodes = append(f.nodes, node)
		urls = append(urls, node.url)
	}
	iface := jsonRPCReadInterface()
	iface.body, iface.headers = body, headers
	f.sync = &syncSpy{
		ProviderOptimizer: provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, 1, nil, iface.chainID),
		served:            make(chan servedSync, 64),
	}
	iface.optimizer = f.sync
	iface.configure = func(server *RPCSmartRouterServer) {
		server.smartRouterEndpointMetrics = metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{Registry: f.registry})
		server.chainState = chainstate.New(iface.chainID, chainstate.DefaultConfig(blockTime))
		f.monitor = endpointstate.NewEndpointMonitor(t.Context(), endpointstate.EndpointChainTrackerConfig{
			ChainParser: server.chainParser, ChainID: iface.chainID, ApiInterface: spectypes.APIInterfaceJsonRPC,
			AverageBlockTime: blockTime, BlocksToSave: 1, ParkBackupsAfter: parkAfter,
			OnTipObservation: server.onTipObservation, OnAnswer: server.onEndpointAnswer,
		})
		t.Cleanup(f.monitor.Stop)
		server.endpointChainTrackerManager = f.monitor
		if f.monitor.ParkingEnabled() {
			server.sessionManager.SetTipNotCurrent(f.monitor.ReadingPredatesPark)
		}
		for _, ep := range server.sessionManager.GetAllDirectRPCEndpoints() {
			_, err := f.monitor.GetOrCreateTracker(ep.ProviderAddress, ep.Endpoint, ep.DirectConnection)
			require.NoError(t, err)
		}
	}
	f.send, f.endpoints, f.server = startFailedReplyRouterWithServer(t, iface, urls[:primaries], urls[primaries:])
	require.Eventually(t, func() bool {
		for _, node := range f.nodes {
			if state, _, _ := f.monitor.GetTrackerState(node.url); state != endpointstate.EndpointChainTrackerPolling {
				return false
			}
		}
		return true
	}, 10*time.Second, 5*time.Millisecond)
	return f
}

// park leaves every backup unused for longer than the window, plans, and moves the chain on to block
// 1200 once upstream-3 on have stopped being polled.
func (f *parkFixture) park(t *testing.T) {
	t.Helper()
	now := time.Now()
	for i := f.primaries; i < len(f.nodes); i++ {
		f.monitor.NoteProviderUse(fmt.Sprintf("upstream-%d", i+1), now.Add(-2*parkTestWindow))
	}
	f.server.runProbeCycle(nil, probing.DefaultVerdictConfig(100*time.Millisecond)) // plans parking
	require.Eventually(t, func() bool {
		for _, node := range f.nodes[2:] {
			if !f.monitor.ReadingPredatesPark(node.url) {
				return false
			}
		}
		return true
	}, 5*time.Second, time.Millisecond)
	for _, node := range f.nodes {
		node.block.Store(1200)
	}
	f.awaitTip(t, 1200)
	require.Eventually(t, func() bool { return f.latest(f.nodes[0]) == 1200 && f.latest(f.nodes[1]) == 1200 },
		5*time.Second, time.Millisecond, "the primary and the backup kept beside it are still polled")
	for _, node := range f.nodes[2:] {
		require.Equal(t, int64(1000), f.latest(node), "a parked backup still holds the block from before")
	}
}

func (f *parkFixture) awaitTip(t *testing.T, want int64) {
	t.Helper()
	require.Eventually(t, func() bool {
		f.server.recomputeChainStateConsensus()
		tip, ok := f.server.chainState.GetLatestBlock()
		return ok && tip == want
	}, 5*time.Second, time.Millisecond)
}

// sessionOnUpstream3 is a pick of upstream-3, the first parked backup.
func (f *parkFixture) sessionOnUpstream3() routersession.ConsumerSessionsMap {
	return routersession.ConsumerSessionsMap{"upstream-3": {Session: &routersession.SingleConsumerSession{
		Connection: &routersession.DirectRPCSessionConnection{Endpoint: f.endpoints[2]},
	}}}
}

func (f *parkFixture) latest(node *parkNode) int64 {
	obs, _ := f.monitor.GetObservation(node.url)
	return obs.LatestBlock
}

// metric sums a family's series whose labels include want.
func (f *parkFixture) metric(t *testing.T, name string, want map[string]string) (sum float64) {
	t.Helper()
	families, err := f.registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
	series:
		for _, series := range family.GetMetric() {
			labels := map[string]string{}
			for _, l := range series.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			for k, v := range want {
				if labels[k] != v {
					continue series
				}
			}
			sum += series.GetGauge().GetValue() + series.GetCounter().GetValue()
		}
	}
	return sum
}

func (f *parkFixture) checks(t *testing.T, result string) float64 {
	return f.metric(t, "rpc_endpoint_parked_checks_total", map[string]string{"endpoint_id": "upstream-3", "result": result})
}

// requireServedWith asserts which block the reply upstream-3 served was scored by and told the client,
// 0 for neither. A write is not scored: its api is a hanging one.
func (f *parkFixture) requireServedWith(t *testing.T, read failedReplyClientRead, scored bool, block int64) {
	t.Helper()
	if scored {
		select {
		case got := <-f.sync.served:
			require.Equal(t, servedSync{"upstream-3", uint64(block)}, got)
		case <-time.After(5 * time.Second):
			t.Fatal("the relay was not scored")
		}
	}
	header := ""
	if block > 0 {
		header = strconv.FormatInt(block, 10)
	}
	require.Equal(t, header, read.header.Get(common.PROVIDER_LATEST_BLOCK_HEADER_NAME))
}

// failAllBut makes every node fail its relays except one. Their polls keep answering.
func (f *parkFixture) failAllBut(healthy int) {
	for i, node := range f.nodes {
		node.relayFail.Store(i != healthy)
	}
}

// TestParkedBackup_ServesTheFirstRequest: the primary and the polled backup fail, and the parked one
// is asked for the first time in hours. Its stored block is 200 behind the tip, so without the check
// the lag check would pass it over and the client would get an error. The reply carries no block of
// its own: it is scored by the block the check read, and by none when the check read none.
func TestParkedBackup_ServesTheFirstRequest(t *testing.T) {
	for _, tc := range []struct {
		name      string
		body      string
		pollDelay time.Duration
		pollFails bool
		result    string
		latest    int64 // the parked backup's block once the request is answered; 0 = not asserted
		min, max  time.Duration
	}{
		{name: "a read waits for the poll", body: parkRead, pollDelay: 50 * time.Millisecond, result: metrics.ParkedCheckAnswered, latest: 1200, min: 50 * time.Millisecond, max: time.Second},
		{name: "a read stops waiting at the cap", body: parkRead, pollDelay: 5 * time.Second, result: metrics.ParkedCheckTimeout, latest: 1000, min: time.Second, max: 3 * time.Second},
		{name: "a read whose poll fails is still sent", body: parkRead, pollFails: true, result: metrics.ParkedCheckFailed, max: time.Second},
		{name: "a write does not wait", body: parkWrite, pollDelay: 5 * time.Second, result: metrics.ParkedCheckNotAwaited, latest: 1000, max: time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := startParkFixture(t, tc.body, nil, parkTestWindow, 2)
			f.park(t)
			f.failAllBut(2)
			if tc.body == parkWrite {
				// A write is not sent again after an upstream may have taken it, so it reaches the
				// parked backup only when the others are out of rotation.
				for _, endpoint := range f.endpoints[:2] {
					endpoint.Enabled = false
				}
			}
			parked := f.nodes[2]
			parked.pollDelay.Store(int64(tc.pollDelay))
			parked.pollFails.Store(tc.pollFails)

			started := time.Now()
			read := f.send()
			elapsed := time.Since(started)

			require.Equal(t, http.StatusOK, read.status, read.body)
			require.Contains(t, read.body, `"result"`)
			require.Equal(t, int64(1), parked.relays.Load(), "the parked backup answered")
			require.GreaterOrEqual(t, elapsed, tc.min)
			require.Less(t, elapsed, tc.max)
			require.Equal(t, 1.0, f.checks(t, tc.result))
			scoredBy := int64(0)
			if tc.result == metrics.ParkedCheckAnswered {
				scoredBy = tc.latest
			}
			f.requireServedWith(t, read, tc.body == parkRead, scoredBy)
			if tc.latest > 0 {
				require.Equal(t, tc.latest, f.latest(parked))
			}
			require.False(t, f.monitor.IsParked(parked.url, time.Now()), "the use unparked it")
		})
	}
}

// TestParkedBackup_TheLagCheckReadsTheAnswer: what the lag check decides about a parked backup is
// what the backup answered. Behind is passed over, as if it had been polled all along; the block from
// before it was parked decides nothing.
func TestParkedBackup_TheLagCheckReadsTheAnswer(t *testing.T) {
	for _, tc := range []struct {
		name       string
		block      int64
		pollFails  bool
		passedOver bool
	}{
		{"in sync", 1200, false, false},
		{"behind", 1100, false, true},
		{"no answer", 1100, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := startParkFixture(t, parkRead, nil, parkTestWindow, 2)
			f.park(t)
			f.nodes[2].block.Store(tc.block)
			f.nodes[2].pollFails.Store(tc.pollFails)
			sessions := f.sessionOnUpstream3()
			message := ethProtocolMessage(t, f.server.chainParser, parkRead, 0)
			f.server.checkParkedBackups(t.Context(), sessions, message, false)
			_, failed, _ := f.server.filterEndpointsByConsistency(t.Context(), sessions, message)
			require.Equal(t, tc.passedOver, len(failed) == 1)
		})
	}
}

// TestParkedBackup_RoutersOwnRequestsDoNotUnpark: a serving probe is answered, and neither polls the
// backup it reaches nor counts as using it.
func TestParkedBackup_RoutersOwnRequestsDoNotUnpark(t *testing.T) {
	f := startParkFixture(t, parkRead, map[string]string{common.INTERNAL_PROBE_HEADER_NAME: "1"}, parkTestWindow, 2)
	f.park(t)
	f.failAllBut(2)
	polls := f.nodes[2].polls.Load()
	read := f.send()
	require.Equal(t, http.StatusOK, read.status, read.body)
	require.Equal(t, int64(1), f.nodes[2].relays.Load())
	f.requireServedWith(t, read, true, 0)
	require.Equal(t, polls, f.nodes[2].polls.Load())
	require.True(t, f.monitor.IsParked(f.nodes[2].url, time.Now()))
	require.Zero(t, f.metric(t, "rpc_endpoint_parked_checks_total", nil))

	// The health relay, which the router marks rather than sends with a header.
	f.server.checkParkedBackups(t.Context(), f.sessionOnUpstream3(), ethProtocolMessage(t, f.server.chainParser, parkRead, 0), true)
	require.Equal(t, polls, f.nodes[2].polls.Load())
	require.True(t, f.monitor.IsParked(f.nodes[2].url, time.Now()))
}

// TestParking_Off: with the flag unset no backup is parked, a request makes no poll, and the lag check
// judges a block by its distance from the tip alone.
func TestParking_Off(t *testing.T) {
	f := startParkFixture(t, parkRead, nil, 0, 2)
	f.server.updateParking(f.server.sessionManager.GetAllDirectRPCEndpoints(), time.Now().Add(24*time.Hour))
	for _, node := range f.nodes[:2] {
		node.block.Store(1200)
	}
	f.awaitTip(t, 1200)
	sessions := f.sessionOnUpstream3()
	message := ethProtocolMessage(t, f.server.chainParser, parkRead, 0)
	f.server.checkParkedBackups(t.Context(), sessions, message, false)
	_, failed, _ := f.server.filterEndpointsByConsistency(t.Context(), sessions, message)
	require.Len(t, failed, 1, "200 blocks behind")
	families, err := f.registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		require.NotContains(t, family.GetName(), "rpc_endpoint_parked")
	}
}

// TestParking_FrozenPrimaryIsStillFound: the only primary freezes while a backup is parked. The
// backup that stays polled is what shows it, and the primary leaves rotation.
func TestParking_FrozenPrimaryIsStillFound(t *testing.T) {
	f := startParkFixture(t, parkRead, nil, parkTestWindow, 2)
	f.park(t)
	f.nodes[1].block.Store(1300) // the chain moves on; the primary stays at 1200
	f.awaitTip(t, 1300)
	read := f.send()
	require.Equal(t, http.StatusOK, read.status, read.body)
	require.Zero(t, f.nodes[0].relays.Load(), "the frozen primary is passed over")
}

// TestParking_BothPolledProvidersFreeze: the two polled providers freeze together while every other
// backup is parked, so no polled url shows that the chain moved. Once their heads have stood still for
// the head-stall grace the parked backups are polled again, well before their heartbeat: the tip moves
// on and a read goes to a backup. With one backup left to bring back, the frozen pair is a majority.
func TestParking_BothPolledProvidersFreeze(t *testing.T) {
	const frozen, head = 1201, 1501
	for _, tiers := range []struct{ primaries, backups int }{{2, 2}, {1, 3}, {2, 1}, {1, 2}} {
		t.Run(fmt.Sprintf("%d primaries, %d backups", tiers.primaries, tiers.backups), func(t *testing.T) {
			t.Parallel()
			f := startParkFixtureTiers(t, parkRead, nil, parkTestWindow, tiers.primaries, tiers.backups)
			f.park(t)
			for _, node := range f.nodes[2:] {
				node.block.Store(head)
			}
			// The pair's head last went up longer ago than the grace.
			for _, node := range f.nodes[:2] {
				gen, ok := f.monitor.ObservationGeneration(node.url)
				require.True(t, ok)
				node.block.Store(frozen)
				f.monitor.RecordRelayObservation(node.url, gen, frozen, time.Now().Add(-f.monitor.StallGrace()-time.Second))
			}
			f.awaitTip(t, frozen)
			cycle := func() {
				f.server.runProbeCycle(nil, probing.DefaultVerdictConfig(100*time.Millisecond))
				f.server.recomputeChainStateConsensus()
			}
			require.Eventually(t, func() bool {
				cycle()
				tip, ok := f.server.chainState.GetLatestBlock()
				return ok && tip == head
			}, 30*time.Second, 50*time.Millisecond, "the parked backups show that the chain moved")

			read := f.send()
			require.Equal(t, http.StatusOK, read.status, read.body)
			require.Zero(t, f.nodes[0].relays.Load()+f.nodes[1].relays.Load(), "the frozen pair is passed over")
			require.Eventually(t, func() bool {
				cycle()
				return !f.endpoints[0].IsUsable() && !f.endpoints[1].IsUsable()
			}, 30*time.Second, 50*time.Millisecond, "and taken out by the head-stall rule")
		})
	}
}

// TestParking_FrozenPairIsFoundInsideTheOutlierLimit: when a parked backup is polled again beside a
// frozen pair, the chain has to be no further ahead than the outlier guard lets one answer move the
// tip, or a pair that outvotes a single backup holds the tip. One heartbeat would be too late on a fast
// chain. The margin is for the default probe interval and a block time as the spec declares it.
func TestParking_FrozenPairIsFoundInsideTheOutlierLimit(t *testing.T) {
	for _, blockTime := range []time.Duration{
		100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, time.Second, 2 * time.Second,
		12 * time.Second, time.Minute, 10 * time.Minute,
	} {
		monitor := endpointstate.NewEndpointMonitor(t.Context(), endpointstate.EndpointChainTrackerConfig{
			ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC, AverageBlockTime: blockTime, BlocksToSave: 1,
			ParkBackupsAfter: parkTestWindow,
		})
		t.Cleanup(monitor.Stop)
		// The pair's last own poll can be a run of skipped polls old, and the backup answers one poll later.
		found := monitor.StallGrace() + monitor.WorstCaseGapBetweenPolls() + defaultProbeCadence + monitor.PollInterval()
		require.Less(t, int64(found/blockTime), chainstate.DefaultConfig(blockTime).OutlierThreshold, "%s blocks", blockTime)
	}
}

// TestParking_StuckParkedBackupLeavesAtItsHeartbeat: a parked backup whose node is stuck is in
// rotation until a heartbeat answers with the block from before. That brings it back to the normal
// cadence, where the head-stall rule takes it out.
func TestParking_StuckParkedBackupLeavesAtItsHeartbeat(t *testing.T) {
	t.Parallel()
	f := startParkFixture(t, parkRead, nil, parkTestWindow, 2)
	f.park(t)
	stuck, endpoint := f.nodes[2], f.endpoints[2]
	stuck.block.Store(1001)
	gen, ok := f.monitor.ObservationGeneration(stuck.url)
	require.True(t, ok)
	// Its head last went up just under the grace before its last poll: the heartbeat is past it.
	obs, _ := f.monitor.GetObservation(stuck.url)
	f.monitor.RecordRelayObservation(stuck.url, gen, 1001, obs.LastSuccessfulPoll.Add(-f.monitor.StallGrace()+time.Millisecond))
	cycle := func() { f.server.runProbeCycle(nil, probing.DefaultVerdictConfig(100*time.Millisecond)) }
	cycle()
	require.True(t, f.monitor.IsParked(stuck.url, time.Now()), "nothing says that its node is stuck")
	require.True(t, endpoint.IsUsable())

	_, _, err := f.monitor.PollNow(t.Context(), stuck.url) // the heartbeat
	require.NoError(t, err)
	require.Eventually(t, func() bool { cycle(); return !endpoint.IsUsable() }, 30*time.Second, 50*time.Millisecond)
	require.False(t, f.monitor.IsParked(stuck.url, time.Now()))
}

// TestParking_ProbeLeavesParkedBackupsAlone: the probe neither scores a parked backup down nor marks
// it stuck for a block that stands still because nobody asked.
func TestParking_ProbeLeavesParkedBackupsAlone(t *testing.T) {
	f := startParkFixture(t, parkRead, nil, parkTestWindow, 3)
	// Every url repeats block 1000 often enough to look stuck, then the chain moves on without the
	// parked ones being asked.
	require.Eventually(t, func() bool {
		for _, node := range f.nodes {
			if obs, _ := f.monitor.GetObservation(node.url); obs.SameBlockCycles < f.monitor.StallCycleThreshold() {
				return false
			}
		}
		return true
	}, 10*time.Second, 5*time.Millisecond)
	f.park(t)

	all := f.server.sessionManager.GetAllDirectRPCEndpoints()
	scored := map[string]bool{}
	for _, ep := range probeScoredEndpoints(all, f.server.notJudgedByProbe) {
		scored[ep.ProviderAddress] = true
	}
	require.Equal(t, map[string]bool{"upstream-1": true, "upstream-2": true}, scored)

	require.False(t, f.server.runHeadStall(all, time.Now().Add(time.Hour)))
	for i, endpoint := range f.endpoints {
		require.True(t, endpoint.IsUsable(), "upstream-%d", i+1)
	}
	// The same evidence on a url that was asked is a stall: the guard is what kept them in.
	obs, _ := f.monitor.GetObservation(f.nodes[2].url)
	require.GreaterOrEqual(t, obs.SameBlockCycles, f.monitor.StallCycleThreshold())
	require.False(t, obs.HighestBlockSince.IsZero())

	require.Zero(t, f.server.endpointSyncGap(f.nodes[2].url, "upstream-3", t.Context()))
	require.Equal(t, 1.0, f.metric(t, "rpc_endpoint_parked", map[string]string{"endpoint_id": "upstream-3"}))
	require.Equal(t, 1.0, f.metric(t, "rpc_endpoint_parked", map[string]string{"endpoint_id": "upstream-4"}))
	require.Equal(t, 2.0, f.metric(t, "rpc_endpoint_parked", nil), "upstream-2 reads 0")
	require.Greater(t, f.server.answerTimeout(f.nodes[2].url), endpointstate.DefaultParkPollInterval,
		"a parked backup must not read as down between two heartbeats")
	require.Equal(t, 2*time.Minute, f.server.answerTimeout(f.nodes[0].url))
}

// TestUpdateParking_SubscriptionIsUse: a provider with a client subscription live on it is in use,
// over gRPC and over WebSocket. A subscription no client holds is not a use.
func TestUpdateParking_SubscriptionIsUse(t *testing.T) {
	type clients = map[string]*common.SafeChannelSender[*pairingtypes.RelayReply]
	for name, subscribe := range map[string]func(f *parkFixture, live, abandoned string){
		"gRPC": func(f *parkFixture, live, abandoned string) {
			f.server.grpcSubscriptionManager = &DirectGRPCSubscriptionManager{activeSubscriptions: map[string]*grpcActiveSubscription{
				"live":      {endpointURL: live, connectedClients: clients{"client": nil}},
				"abandoned": {endpointURL: abandoned},
			}}
		},
		"WebSocket": func(f *parkFixture, live, abandoned string) {
			f.server.wsSubscriptionManager = &DirectWSSubscriptionManager{activeSubscriptions: map[string]*directActiveSubscription{
				"live":      {upstreamPool: &UpstreamWSPool{nodeUrl: &common.NodeUrl{Url: live}}, connectedClients: clients{"client": nil}},
				"abandoned": {upstreamPool: &UpstreamWSPool{nodeUrl: &common.NodeUrl{Url: abandoned}}},
			}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := startParkFixture(t, parkRead, nil, parkTestWindow, 3)
			subscribe(f, f.nodes[2].url, f.nodes[3].url)
			now := time.Now()
			for _, provider := range []string{"upstream-2", "upstream-3", "upstream-4"} {
				f.monitor.NoteProviderUse(provider, now.Add(-2*parkTestWindow))
			}
			f.server.updateParking(f.server.sessionManager.GetAllDirectRPCEndpoints(), now)
			require.False(t, f.monitor.IsParked(f.nodes[2].url, now), "it carries a subscription")
			require.True(t, f.monitor.IsParked(f.nodes[3].url, now))
			require.True(t, f.monitor.IsParked(f.nodes[1].url, now), "upstream-3 is polled beside the primary, so upstream-2 need not be")
		})
	}
}
