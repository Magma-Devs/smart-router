package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainstate"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointstate"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/stretchr/testify/require"
)

// MAG-3986 — the head-stall step. These tests drive runHeadStallStep with constructed endpoints and
// a fake observation table, the same way probe_loop_test.go drives runProbeCycleCore.

const stallN = 20

// stallGrace is the grace the harness runs with unless a test sets its own: the 30 s floor.
const stallGrace = 30 * time.Second

type stallObs map[string]endpointstate.EndpointObservation

func (o stallObs) get(url string) (endpointstate.EndpointObservation, bool) {
	v, ok := o[url]
	return v, ok
}

// stuckAt is a url that reached block an hour before stallNow and has answered cycles times since
// without going above it: far past any grace these tests use, so the cycle count alone decides.
func stuckAt(block int64, cycles int) endpointstate.EndpointObservation {
	return stuckSince(block, cycles, stallNow.Add(-time.Hour))
}

// stuckSince is a url that reached block at since and has answered cycles times without going above it.
func stuckSince(block int64, cycles int, since time.Time) endpointstate.EndpointObservation {
	return endpointstate.EndpointObservation{HighestBlockSeen: block, LastAnsweredBlock: block, SameBlockCycles: cycles, HighestBlockSince: since}
}

type stallHarness struct {
	obs stallObs
	// tip is the chain tip the step is given. Left at 0, the harness gives the highest block in obs:
	// what the tip is when every url is honest. A test of a wrong or missing tip sets tip or noTip.
	tip       int64
	noTip     bool
	state     headStallState
	recovered []string
	grace     time.Duration
}

func newStallHarness() *stallHarness {
	return &stallHarness{obs: stallObs{}, grace: stallGrace}
}

func (h *stallHarness) step(t *testing.T, now time.Time, endpoints ...*routersession.EndpointWithDirectConnection) headStallResult {
	t.Helper()
	return h.run(t, now, false, endpoints...)
}

// stepIdle runs the step the way the probe loop does while the chain is idle or waking: remove only.
func (h *stallHarness) stepIdle(t *testing.T, now time.Time, endpoints ...*routersession.EndpointWithDirectConnection) headStallResult {
	t.Helper()
	return h.run(t, now, true, endpoints...)
}

func (h *stallHarness) run(t *testing.T, now time.Time, addPaused bool, endpoints ...*routersession.EndpointWithDirectConnection) headStallResult {
	t.Helper()
	tip := h.tip
	if tip == 0 && !h.noTip {
		for _, o := range h.obs {
			tip = max(tip, o.HighestBlockSeen)
		}
	}
	return runHeadStallStep(endpoints, h.obs.get, tip, stallN, h.grace, now, addPaused,
		func(p string) { h.recovered = append(h.recovered, p) },
		&h.state, nil)
}

func backupEp(url, provider string) *routersession.EndpointWithDirectConnection {
	e := ep(url, provider, true)
	e.Backup = true
	return e
}

func stalled(t *testing.T, e *routersession.EndpointWithDirectConnection) bool {
	t.Helper()
	_, held := e.Endpoint.StateReason(routersession.EndpointDisableHeadStalled)
	return held
}

var stallNow = time.Unix(1_900_000_000, 0)

// The Polygon shape: one primary frozen, one fresh backup. The primary goes out at exactly N cycles,
// not N-1, and its repeat votes are now refused.
func TestHeadStall_PrimaryOutAtN_BackupTakesOver(t *testing.T) {
	h := newStallHarness()
	primary := ep("https://primary", "customer-node", true)
	backup := backupEp("https://chainstack", "chainstack")
	h.obs["https://chainstack"] = stuckAt(5000, 0)

	h.obs["https://primary"] = stuckAt(1000, stallN-1)
	require.Equal(t, headStallResult{}, h.step(t, stallNow, primary, backup))
	require.False(t, stalled(t, primary), "N-1 cycles is not stuck")

	h.obs["https://primary"] = stuckAt(1000, stallN)
	require.Equal(t, headStallResult{added: 1}, h.step(t, stallNow, primary, backup))
	require.True(t, stalled(t, primary))
	require.False(t, primary.Endpoint.IsUsable())
	require.True(t, primary.Endpoint.IsEnabled(), "the event slot is untouched")
	require.True(t, h.state.isStalled("https://primary"))
	rec, _ := primary.Endpoint.StateReason(routersession.EndpointDisableHeadStalled)
	require.Equal(t, int64(1000), rec.Block)
	require.Equal(t, stallNow, rec.Since)

	// Later cycles with the same evidence change nothing.
	require.Equal(t, headStallResult{}, h.step(t, stallNow.Add(5*time.Second), primary, backup))
}

// It comes back only when it answers ABOVE the stuck block — not when the counter restarts, which
// also happens when its tracker is recreated (H2). Coming back returns the provider to the valid
// list (H1).
func TestHeadStall_RemovedOnlyAboveStuckBlock(t *testing.T) {
	h := newStallHarness()
	primary := ep("https://primary", "customer-node", true)
	backup := backupEp("https://chainstack", "chainstack")
	h.obs["https://chainstack"] = stuckAt(5000, 0)
	h.obs["https://primary"] = stuckAt(1000, stallN)
	h.step(t, stallNow, primary, backup)
	require.True(t, stalled(t, primary))

	h.obs["https://primary"] = stuckAt(1000, 0) // tracker recreated: counter 0, same block
	require.Equal(t, headStallResult{}, h.step(t, stallNow.Add(5*time.Second), primary, backup))
	require.True(t, stalled(t, primary), "a counter reset is not proof of movement")

	h.obs["https://primary"] = stuckAt(1001, 0)
	require.Equal(t, headStallResult{removed: 1}, h.step(t, stallNow.Add(10*time.Second), primary, backup))
	require.False(t, stalled(t, primary))
	require.True(t, primary.Endpoint.IsUsable())
	require.Equal(t, []string{"customer-node"}, h.recovered)
	require.False(t, h.state.isStalled("https://primary"))
}

// Never-empty counts usable endpoints across BOTH tiers (D13): with every other endpoint already out,
// the stuck one is kept and logged once, not every cycle. A single endpoint with nothing ahead of it
// is not judged at all — see TestHeadStall_QuietChainMarksNothing.
func TestHeadStall_NeverEmptyKeepsTheLastUsable(t *testing.T) {
	h := newStallHarness()
	only := ep("https://only", "solo", true)
	h.obs["https://only"] = stuckAt(1000, stallN)
	require.Equal(t, headStallResult{}, h.step(t, stallNow, only), "nothing is ahead, so there is no stall to keep")
	require.False(t, stalled(t, only))

	// Primary stuck, and the backup — which shows the chain moved — already disabled for node errors:
	// the primary is the last usable endpoint, so it stays.
	h2 := newStallHarness()
	primary := ep("https://primary", "p", true)
	deadBackup := backupEp("https://backup", "b")
	deadBackup.Endpoint.Enabled = false
	h2.obs["https://primary"] = stuckAt(1000, stallN)
	h2.obs["https://backup"] = stuckAt(5000, 0)
	require.Equal(t, headStallResult{kept: 1}, h2.step(t, stallNow, primary, deadBackup))
	require.False(t, stalled(t, primary))
	require.Equal(t, headStallResult{}, h2.step(t, stallNow.Add(5*time.Second), primary, deadBackup), "kept is logged once per episode")
}

// A quiet chain (a testnet with no traffic, a halt) makes no block for N cycles, so every url answers
// the same block. None of them is behind, so none is marked: marking them would take every url out
// of rotation for nothing.
func TestHeadStall_QuietChainMarksNothing(t *testing.T) {
	h := newStallHarness()
	a := ep("https://a", "vendor-a", true)
	b := ep("https://b", "vendor-b", true)
	c := backupEp("https://c", "vendor-c")
	for _, u := range []string{"https://a", "https://b", "https://c"} {
		h.obs[u] = stuckAt(1000, stallN*3)
	}
	require.Equal(t, headStallResult{}, h.step(t, stallNow, a, b, c))
	require.False(t, stalled(t, a))
	require.False(t, stalled(t, b))
	require.False(t, stalled(t, c))

	// The chain moves again and only b follows: a and c are now behind and go out.
	h.obs["https://b"] = stuckAt(1001, 0)
	require.Equal(t, headStallResult{added: 2}, h.step(t, stallNow.Add(5*time.Second), a, b, c))
	require.True(t, stalled(t, a))
	require.False(t, stalled(t, b))
	require.True(t, stalled(t, c))
}

// An endpoint already out for an event reason does not count as usable, so marking it stuck never
// trips never-empty — and it stays held after the event reason clears.
func TestHeadStall_EventDisabledEndpointCanAlsoStall(t *testing.T) {
	h := newStallHarness()
	primary := ep("https://primary", "p", false) // disabled for node-error
	backup := backupEp("https://backup", "b")
	h.obs["https://primary"] = stuckAt(1000, stallN)
	h.obs["https://backup"] = stuckAt(5000, 0)
	require.Equal(t, headStallResult{added: 1}, h.step(t, stallNow, primary, backup))

	primary.Endpoint.ResetHealth() // the event reason clears (relay success / epoch)
	require.True(t, primary.Endpoint.IsEnabled())
	require.False(t, primary.Endpoint.IsUsable(), "head-stalled still holds")
}

// Never-empty after the fact (D22): something else emptied the pool after the stall was added. The
// step brings back the stuck endpoint on the HIGHEST block, the most recent on a tie (D26), and then
// keeps it rather than re-adding the reason.
func TestHeadStall_ReleasesHighestStuckBlockWhenPoolEmpties(t *testing.T) {
	h := newStallHarness()
	a := ep("https://a", "pa", true)
	b := ep("https://b", "pb", true)
	c := backupEp("https://c", "pc")
	h.obs["https://a"] = stuckAt(1000, stallN)
	h.obs["https://b"] = stuckAt(1200, stallN)
	h.obs["https://c"] = stuckAt(9000, 0)
	require.Equal(t, headStallResult{added: 2}, h.step(t, stallNow, a, b, c))

	c.Endpoint.Enabled = false // the backup gets disabled for node errors
	res := h.step(t, stallNow.Add(5*time.Second), a, b, c)
	require.Equal(t, headStallResult{released: 1}, res)
	require.False(t, stalled(t, b), "b was stuck on the higher block, so it serves the least stale data")
	require.True(t, b.Endpoint.IsUsable())
	require.True(t, stalled(t, a))

	// Next cycle: b is still stuck but is the only usable endpoint — kept, not re-added.
	require.Equal(t, headStallResult{}, h.step(t, stallNow.Add(10*time.Second), a, b, c))
	require.True(t, b.Endpoint.IsUsable())

	// The backup recovers: b is no longer the last usable endpoint, so it goes back out.
	c.Endpoint.ResetHealth()
	require.Equal(t, headStallResult{added: 1}, h.step(t, stallNow.Add(15*time.Second), a, b, c))
	require.True(t, stalled(t, b))
}

func TestHeadStall_ReleaseTieGoesToMostRecent(t *testing.T) {
	h := newStallHarness()
	a := ep("https://a", "pa", true)
	b := ep("https://b", "pb", true)
	keep := ep("https://keep", "pk", true)
	h.obs["https://a"] = stuckAt(1000, stallN)
	h.obs["https://keep"] = stuckAt(9000, 0)
	h.step(t, stallNow, a, b, keep)
	h.obs["https://b"] = stuckAt(1000, stallN)
	h.step(t, stallNow.Add(5*time.Second), a, b, keep)
	require.True(t, stalled(t, a) && stalled(t, b))

	keep.Endpoint.Enabled = false
	h.step(t, stallNow.Add(10*time.Second), a, b, keep)
	require.True(t, stalled(t, a))
	require.False(t, stalled(t, b), "equal blocks: the most recently stuck comes back")
}

// A provider in both pools is listed twice by GetAllDirectRPCEndpoints. It must count as one usable
// endpoint, or never-empty would let the last real endpoint go.
func TestHeadStall_DuplicatePointerCountedOnce(t *testing.T) {
	h := newStallHarness()
	both := ep("https://both", "dual", true)
	dupe := &routersession.EndpointWithDirectConnection{Endpoint: both.Endpoint, ProviderAddress: "dual", Backup: true}
	dead := ep("https://ahead", "other", false) // shows the chain moved, but cannot serve
	h.obs["https://both"] = stuckAt(1000, stallN)
	h.obs["https://ahead"] = stuckAt(5000, 0)
	require.Equal(t, headStallResult{kept: 1}, h.step(t, stallNow, both, dupe, dead))
	require.False(t, stalled(t, both))
}

// The chart writes an `archive` node-url twice (archive entry + plain entry): two *Endpoints, one
// url, one node. Never-empty counts urls, so a single-node archive router keeps BOTH entries; counting
// endpoints took the archive entry out and left archive/trace requests with nowhere to go.
func TestHeadStall_ArchiveURLListedTwiceIsOneNode(t *testing.T) {
	h := newStallHarness()
	archive := ep("https://node", "solo", true)
	plain := ep("https://node", "solo", true)
	dead := backupEp("https://backup", "backup") // shows the chain moved, but is disabled
	dead.Endpoint.Enabled = false
	h.obs["https://node"] = stuckAt(1000, stallN)
	h.obs["https://backup"] = stuckAt(5000, 0)

	require.Equal(t, headStallResult{kept: 1}, h.step(t, stallNow, archive, plain, dead))
	require.False(t, stalled(t, archive), "the archive entry of the only usable node must stay in rotation")
	require.False(t, stalled(t, plain))
	require.Equal(t, headStallResult{}, h.step(t, stallNow.Add(5*time.Second), archive, plain, dead), "kept is logged once per episode")
}

// With a second node, the stuck url goes out whole — both of its entries — and comes back whole.
func TestHeadStall_ArchiveURLListedTwiceGoesOutAndBackTogether(t *testing.T) {
	h := newStallHarness()
	stuckArchive := ep("https://a", "vendor", true)
	stuckPlain := ep("https://a", "vendor", true)
	freshArchive := ep("https://b", "vendor", true)
	freshPlain := ep("https://b", "vendor", true)
	h.obs["https://a"] = stuckAt(1000, stallN)
	h.obs["https://b"] = stuckAt(5000, 0)
	all := []*routersession.EndpointWithDirectConnection{stuckArchive, stuckPlain, freshArchive, freshPlain}

	require.Equal(t, headStallResult{added: 1}, h.step(t, stallNow, all...))
	require.True(t, stalled(t, stuckArchive))
	require.True(t, stalled(t, stuckPlain))
	require.False(t, stalled(t, freshArchive))
	require.False(t, stalled(t, freshPlain))

	// b freezes too, but nothing is ahead of it, so it is not judged: both of its entries stay.
	h.obs["https://b"] = stuckAt(5000, stallN)
	require.Equal(t, headStallResult{}, h.step(t, stallNow.Add(5*time.Second), all...))
	require.False(t, stalled(t, freshArchive), "the archive entry of the last usable url must stay")
	require.False(t, stalled(t, freshPlain))

	h.obs["https://a"] = stuckAt(5001, 0)
	require.Equal(t, headStallResult{removed: 1, added: 1}, h.step(t, stallNow.Add(10*time.Second), all...))
	require.False(t, stalled(t, stuckArchive))
	require.False(t, stalled(t, stuckPlain))
	require.True(t, stalled(t, freshArchive), "once a moves again, the frozen b goes out whole")
	require.True(t, stalled(t, freshPlain))
}

// A head-stalled endpoint's REPEAT vote no longer refreshes the chain tip, while the same repeat
// from an endpoint that is not stalled still does, and a higher block from the stalled one still
// counts.
func TestOnTipObservation_DropsRepeatFromStalledEndpoint(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_758_784_000, 0)}
	newServer := func() *RPCSmartRouterServer {
		return &RPCSmartRouterServer{chainState: chainstate.NewWithClock("ETH1", chainstate.Config{
			BucketWidth: 5, OutlierThreshold: 512, StalenessWindow: 10 * time.Second, TTL: 10 * time.Second,
		}, clk.now)}
	}
	stalledSrv, healthySrv := newServer(), newServer()
	stalledSrv.headStall.sync(map[string]struct{}{"https://node": {}}, nil)
	for _, s := range []*RPCSmartRouterServer{stalledSrv, healthySrv} {
		s.onTipObservation("https://node", 1000, false)
	}
	for i := 0; i < 15; i++ { // 15 s of repeats: past the 10 s TTL
		clk.t = clk.t.Add(time.Second)
		stalledSrv.onTipObservation("https://node", 1000, true)
		healthySrv.onTipObservation("https://node", 1000, true)
	}
	_, fresh := healthySrv.chainState.GetLatestBlock()
	require.True(t, fresh, "an ordinary repeat keeps the tip fresh")
	_, fresh = stalledSrv.chainState.GetLatestBlock()
	require.False(t, fresh, "a stalled endpoint's repeat no longer does")

	stalledSrv.onTipObservation("https://node", 1001, false)
	tip, fresh := stalledSrv.chainState.GetLatestBlock()
	require.True(t, fresh)
	require.Equal(t, int64(1001), tip, "a higher block from the stalled endpoint still counts")
}

// A provider listing an https url and a wss url (the shape of smartrouter_eth.yml): the wss url
// can never answer a relay, so it must not count as "usable" for never-empty. With no other
// relay-capable url the stuck https url is KEPT (stale answers beat no answers), not taken out
// behind a websocket url that cannot serve.
func TestHeadStall_WebsocketURLDoesNotSatisfyNeverEmpty(t *testing.T) {
	ctx := context.Background()
	conn := func(url string) routersession.DirectRPCConnection {
		c, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: url}, 5, "")
		require.NoError(t, err)
		return c
	}
	https := &routersession.EndpointWithDirectConnection{
		Endpoint:        &routersession.Endpoint{NetworkAddress: "https://node", Enabled: true, DirectConnections: []routersession.DirectRPCConnection{conn("https://node")}},
		ProviderAddress: "vendor",
	}
	wss := &routersession.EndpointWithDirectConnection{
		Endpoint:        &routersession.Endpoint{NetworkAddress: "wss://node", Enabled: true, DirectConnections: []routersession.DirectRPCConnection{conn("wss://node")}},
		ProviderAddress: "vendor",
	}
	require.False(t, wss.Endpoint.ServesDirectRelays())

	h := newStallHarness()
	h.obs["https://node"] = stuckAt(1000, stallN)
	h.obs["wss://node"] = stuckAt(1005, 0) // a moving wss url still shows the chain moved
	require.Equal(t, headStallResult{kept: 1}, h.step(t, stallNow, https, wss))
	require.True(t, https.Endpoint.IsUsable(), "the only relay-capable url stays in")
	require.False(t, stalled(t, wss), "a wss url takes no part in the head-stall step")
}

// Stalled urls do not vote in the consensus baseline: with two frozen urls out of three, the frozen
// pair would otherwise be the majority and pin the tip.
func TestConsensusObservations_ExcludesStalledURLs(t *testing.T) {
	at := time.Unix(1_758_784_000, 0)
	snap := map[string]endpointstate.EndpointObservation{
		"https://frozen-a": {LatestBlock: 1000, ObservedAt: at},
		"https://frozen-b": {LatestBlock: 1000, ObservedAt: at},
		"https://healthy":  {LatestBlock: 1660, ObservedAt: at},
		"https://unknown":  {LatestBlock: 0, ObservedAt: at},
	}
	stalled := map[string]bool{"https://frozen-a": true, "https://frozen-b": true}
	got := consensusObservations(snap, func(u string) bool { return stalled[u] })
	require.Len(t, got, 1)
	require.Equal(t, "https://healthy", got[0].URL)
	require.Len(t, consensusObservations(snap, nil), 3, "with nothing stalled every known block votes")
}

// The Plasma lock, replayed against a real ChainState (PLASMAT, 2026-09-25). Tatum froze at N
// and kept repeating it; Chainstack climbed but its blocks were more than OutlierThreshold above the
// fresh tip, so they were rejected as lies while Tatum's repeats kept the tip fresh — for 70 minutes.
// Once Tatum is head-stalled its repeats stop voting, the tip goes stale after TTL, and the stale tip
// adopts Chainstack's real block.
func TestOnTipObservation_StalledRepeatsNoLongerPinTheTip(t *testing.T) {
	const n = int64(34489455)
	clk := &manualClock{t: time.Unix(1_758_784_000, 0)}
	cs := chainstate.NewWithClock("PLASMAT", chainstate.Config{
		BucketWidth:      5,
		OutlierThreshold: 512,
		StalenessWindow:  10 * time.Second,
		TTL:              10 * time.Second,
	}, clk.now)
	rpcss := &RPCSmartRouterServer{chainState: cs}
	const tatum, chainstack = "https://tatum", "https://chainstack"

	rpcss.onTipObservation(tatum, n, false)
	chainstackHead := n + 718
	tick := func() {
		clk.t = clk.t.Add(time.Second)
		chainstackHead++
		rpcss.onTipObservation(tatum, n, true) // Tatum repeats N
		rpcss.onTipObservation(chainstack, chainstackHead, false)
	}

	// Before: the lock. 30 s of ticks and the tip never leaves N.
	for i := 0; i < 30; i++ {
		tick()
	}
	tip, ok := cs.GetLatestBlock()
	require.True(t, ok)
	require.Equal(t, n, tip, "the lock: Chainstack's real head is rejected, Tatum keeps N fresh")

	// After: Tatum is head-stalled. Within one TTL the tip goes stale and adopts Chainstack's head.
	rpcss.headStall.sync(map[string]struct{}{tatum: {}}, nil)
	for i := 0; i < 12; i++ {
		tick()
	}
	tip, ok = cs.GetLatestBlock()
	require.True(t, ok)
	require.Equal(t, chainstackHead, tip, "with Tatum's repeat votes dropped the tip follows Chainstack")
}

// The operator reset is the one route that clears state reasons (D8), and it zeroes the stall
// counters with them so the next probe cycle does not re-add head-stalled from the evidence the
// operator just discarded (H11).
func TestResetEndpointHealth_ClearsHeadStalled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// A node frozen at block 1000, so real polls build real stall evidence.
	frozen := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		result := `"0x3e8"`
		if req.Method != "eth_blockNumber" {
			result = `{"number":"0x3e8","hash":"0x00000000000000000000000000000000000000000000000000000000000003e8"}`
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":%s}`, req.ID, result)
	}))
	defer frozen.Close()

	f := newReconcileFixture(t, ctx)
	f.admit(t, ctx, frozen.URL)
	go f.server.initializeChainTrackers(ctx)
	require.Eventually(t, func() bool { return f.hasTracker(frozen.URL) }, 5*time.Second, 20*time.Millisecond)
	require.Eventually(t, func() bool {
		_, _, _ = f.monitor.PollNow(ctx, frozen.URL)
		obs, _ := f.monitor.GetObservation(frozen.URL)
		return obs.SameBlockCycles >= 2
	}, 10*time.Second, 50*time.Millisecond, "polls of the frozen node must build stall evidence")

	eps := f.csm.GetAllDirectRPCEndpoints()
	require.Len(t, eps, 1)
	stuck := eps[0].Endpoint
	require.True(t, stuck.AddStateReason(routersession.EndpointDisableHeadStalled, stallNow, 1000))
	f.server.headStall.sync(map[string]struct{}{stuck.NetworkAddress: {}}, nil)

	router := &RPCSmartRouter{
		sessionManagers: map[string]*routersession.ConsumerSessionManager{"k": f.csm},
		rpcServers:      map[string]*RPCSmartRouterServer{"k": f.server},
	}
	resetEndpointHealth(debugMuxDeps{router: router})

	require.True(t, stuck.IsUsable())
	require.False(t, f.server.headStall.isStalled(stuck.NetworkAddress))
	// The evidence goes with the reason (H11), or the next probe cycle re-adds head-stalled from
	// the very cycles the operator just discarded.
	obs, _ := f.monitor.GetObservation(frozen.URL)
	require.Zero(t, obs.SameBlockCycles, "the operator reset must zero the stall counter")
	require.Equal(t, int64(1000), obs.HighestBlockSeen, "the blocks seen are kept")
}

// A pairing rebuild replaces Endpoint objects; the new ones hold no state reason. The stalled url
// set must follow the endpoints, or the rebuilt url's repeat tip votes would be refused for ever.
func TestHeadStall_StalledSetFollowsRebuiltEndpoints(t *testing.T) {
	h := newStallHarness()
	old := ep("https://primary", "p", true)
	other := ep("https://other", "o", true)
	h.obs["https://primary"] = stuckAt(1000, stallN)
	h.obs["https://other"] = stuckAt(9000, 0)
	h.step(t, stallNow, old, other)
	require.True(t, h.state.isStalled("https://primary"))

	rebuilt := ep("https://primary", "p", true) // fresh object, no reason
	h.obs["https://primary"] = stuckAt(1000, 0) // and its counter happens to be low
	h.step(t, stallNow.Add(5*time.Second), rebuilt, other)
	require.False(t, h.state.isStalled("https://primary"), "the set follows the live endpoints")
}

// MAG-5243 — the time half of the rule. N cycles prove a url kept answering; they do not say for how
// long, because the tracker tick is capped at 60 s and cycles are skipped. The grace is the clock.

// btcGrace is the grace of a 10-minute chain: 6 block times.
const btcGrace = 60 * time.Minute

// The Bitcoin shape that marked healthy providers many times an hour: every url sits on one block
// for about 10 minutes, so every url is always far past N cycles. The first url to report the next
// block is ahead of the others for a few seconds. Nobody is stuck, and nobody is marked.
func TestHeadStall_SlowChain_NewBlockMarksNobody(t *testing.T) {
	h := newStallHarness()
	h.grace = btcGrace
	a := ep("https://a", "vendor-a", true)
	b := ep("https://b", "vendor-b", true)
	c := backupEp("https://c", "vendor-c")
	reached := stallNow.Add(-9 * time.Minute)
	for _, u := range []string{"https://a", "https://b", "https://c"} {
		h.obs[u] = stuckSince(975561, stallN*3, reached)
	}
	h.obs["https://c"] = stuckSince(975562, 0, stallNow)

	require.Equal(t, headStallResult{}, h.step(t, stallNow, a, b, c))
	require.False(t, stalled(t, a), "one block behind for a few seconds is the normal state of a slow chain")
	require.False(t, stalled(t, b))
}

// A slow chain's real stall is still caught, at the grace and not before.
func TestHeadStall_SlowChain_RealStallMarkedAtTheGrace(t *testing.T) {
	h := newStallHarness()
	h.grace = btcGrace
	stuck := ep("https://stuck", "vendor-a", true)
	moving := ep("https://moving", "vendor-b", true)
	reached := stallNow
	h.obs["https://stuck"] = stuckSince(975561, stallN*10, reached)
	h.obs["https://moving"] = stuckSince(975571, 0, reached.Add(btcGrace-time.Minute))

	require.Equal(t, headStallResult{}, h.step(t, reached.Add(btcGrace-time.Second), stuck, moving))
	require.False(t, stalled(t, stuck), "one second short of the grace")

	require.Equal(t, headStallResult{added: 1}, h.step(t, reached.Add(btcGrace), stuck, moving))
	require.True(t, stalled(t, stuck))
	require.False(t, stalled(t, moving))
}

// Bitcoin testnet4: 20 minutes with no block, then a burst of blocks a few seconds apart. Every url
// is past N cycles when the burst lands, and the url that is first on both blocks is two ahead of
// the others. Nobody is marked, at either block.
func TestHeadStall_SlowChain_BurstAfterALongGapMarksNobody(t *testing.T) {
	h := newStallHarness()
	h.grace = btcGrace
	a := ep("https://a", "vendor-a", true)
	b := ep("https://b", "vendor-b", true)
	c := ep("https://c", "vendor-c", true)
	reached := stallNow.Add(-20 * time.Minute)
	for _, u := range []string{"https://a", "https://b", "https://c"} {
		h.obs[u] = stuckSince(161822, stallN, reached)
	}

	h.obs["https://a"] = stuckSince(161823, 0, stallNow)
	require.Equal(t, headStallResult{}, h.step(t, stallNow, a, b, c))

	h.obs["https://a"] = stuckSince(161824, 0, stallNow.Add(10*time.Second))
	require.Equal(t, headStallResult{}, h.step(t, stallNow.Add(10*time.Second), a, b, c))
	require.False(t, stalled(t, b))
	require.False(t, stalled(t, c))
}

// A sub-second chain: N cycles is 4 seconds, and a healthy node's head answer holds still for up to
// 19 seconds before it jumps forward. Past N cycles and behind, but inside the 30 s floor: not marked.
func TestHeadStall_FastChain_ShortFreezeNotMarked(t *testing.T) {
	h := newStallHarness()
	frozen := backupEp("https://frozen", "backup")
	moving := ep("https://moving", "primary", true)
	h.obs["https://frozen"] = stuckSince(5000, stallN*2, stallNow)
	h.obs["https://moving"] = stuckSince(5045, 0, stallNow.Add(19*time.Second))

	require.Equal(t, headStallResult{}, h.step(t, stallNow.Add(19*time.Second), frozen, moving))
	require.False(t, stalled(t, frozen))
}

// The same node frozen for the whole 30 seconds is marked.
func TestHeadStall_FastChain_RealStallMarkedAtThirtySeconds(t *testing.T) {
	h := newStallHarness()
	frozen := backupEp("https://frozen", "backup")
	moving := ep("https://moving", "primary", true)
	h.obs["https://frozen"] = stuckSince(5000, stallN*2, stallNow)
	h.obs["https://moving"] = stuckSince(5075, 0, stallNow.Add(30*time.Second))

	require.Equal(t, headStallResult{added: 1}, h.step(t, stallNow.Add(30*time.Second), frozen, moving))
	require.True(t, stalled(t, frozen))
}

// Time alone is not enough. Time also passes when the router does not poll (idle mode, failed polls,
// cycles another pod covered), so a url whose block is old but which answered fewer than N times is
// not judged.
func TestHeadStall_TimeWithoutNCyclesNotMarked(t *testing.T) {
	h := newStallHarness()
	quiet := ep("https://quiet", "vendor-a", true)
	moving := ep("https://moving", "vendor-b", true)
	h.obs["https://quiet"] = stuckSince(1000, stallN-1, stallNow.Add(-24*time.Hour))
	h.obs["https://moving"] = stuckSince(5000, 0, stallNow)

	require.Equal(t, headStallResult{}, h.step(t, stallNow, quiet, moving))
	require.False(t, stalled(t, quiet))
}

// A url with no time for its highest block is not judged, whatever its counter says.
func TestHeadStall_NoTimeForTheHighestBlockNotMarked(t *testing.T) {
	h := newStallHarness()
	unknown := ep("https://unknown", "vendor-a", true)
	moving := ep("https://moving", "vendor-b", true)
	h.obs["https://unknown"] = stuckSince(1000, stallN, time.Time{})
	h.obs["https://moving"] = stuckSince(5000, 0, stallNow)

	require.Equal(t, headStallResult{}, h.step(t, stallNow, unknown, moving))
	require.False(t, stalled(t, unknown))
}

// A url that never-empty kept in rotation while it was inside the grace is not "kept": it was never
// a candidate. The kept log and counter are for a url that would have gone out.
func TestHeadStall_InsideTheGraceIsNotKeptByNeverEmpty(t *testing.T) {
	h := newStallHarness()
	primary := ep("https://primary", "p", true)
	deadBackup := backupEp("https://backup", "b")
	deadBackup.Endpoint.Enabled = false
	h.obs["https://primary"] = stuckSince(1000, stallN, stallNow.Add(-10*time.Second))
	h.obs["https://backup"] = stuckSince(5000, 0, stallNow)

	require.Equal(t, headStallResult{}, h.step(t, stallNow, primary, deadBackup))
	require.Equal(t, headStallResult{kept: 1}, h.step(t, stallNow.Add(20*time.Second), primary, deadBackup), "kept once the grace has passed")
}

// MAG-5742: a url went head-stalled, the chain went idle, the url recovered
// during idle and the idle heartbeat recorded it above its stuck block. It comes back on that cycle,
// and its provider returns to the valid list, instead of waiting for the next client request.
func TestHeadStall_Idle_RecoveredURLComesBackWithoutAWake(t *testing.T) {
	h := newStallHarness()
	primary := ep("https://primary", "vendor-primary", true)
	backup := backupEp("https://backup", "vendor-backup")
	h.obs["https://backup"] = stuckAt(5060, 0)
	h.obs["https://primary"] = stuckAt(5037, stallN)
	require.Equal(t, headStallResult{added: 1}, h.step(t, stallNow, primary, backup))
	require.True(t, stalled(t, primary))

	// Idle, and the heartbeat has not reached the url yet: nothing to release on.
	require.Equal(t, headStallResult{}, h.stepIdle(t, stallNow.Add(5*time.Second), primary, backup))
	require.True(t, stalled(t, primary))

	// The heartbeat polls it: it answers above the block it was stuck on.
	h.obs["https://primary"] = stuckAt(5090, 0)
	require.Equal(t, headStallResult{removed: 1}, h.stepIdle(t, stallNow.Add(5*time.Minute), primary, backup))
	require.False(t, stalled(t, primary))
	require.True(t, primary.Endpoint.IsUsable())
	require.Equal(t, []string{"vendor-primary"}, h.recovered)
	require.False(t, h.state.isStalled("https://primary"), "the tip-vote filter forgets it too")
}

// A url that moved one block and froze again behind the tip stays out while idle: add would mark it
// again on the same evidence, but only after the wake, and the relays of the wake would reach it
// first. A url that moved and is not behind comes back.
func TestHeadStall_Idle_AURLThatFrozeAgainBehindTheTipStaysOut(t *testing.T) {
	h := newStallHarness()
	a := ep("https://a", "vendor-a", true)
	b := backupEp("https://b", "vendor-b")
	h.obs["https://a"] = stuckAt(1000, stallN)
	h.obs["https://b"] = stuckAt(1100, 0)
	require.Equal(t, headStallResult{added: 1}, h.step(t, stallNow, a, b))

	// It moved to 1001 and has answered 1001 for N cycles since: still behind 1100.
	h.obs["https://a"] = stuckAt(1001, stallN)
	require.Equal(t, headStallResult{}, h.stepIdle(t, stallNow.Add(5*time.Minute), a, b))
	require.True(t, stalled(t, a))
	require.Empty(t, h.recovered)

	// It caught up with the tip: nothing is ahead of it, so it comes back while idle.
	h.obs["https://a"] = stuckAt(1100, stallN)
	require.Equal(t, headStallResult{removed: 1}, h.stepIdle(t, stallNow.Add(10*time.Minute), a, b))
	require.False(t, stalled(t, a))
}

// While idle the step never adds: a url that only looks behind because the heartbeat has not polled
// it yet keeps its place. The same evidence marks it on the first cycle after the wake.
func TestHeadStall_Idle_AddsNothing(t *testing.T) {
	h := newStallHarness()
	a := ep("https://a", "vendor-a", true)
	b := backupEp("https://b", "vendor-b")
	h.obs["https://a"] = stuckAt(1000, stallN)
	h.obs["https://b"] = stuckAt(1100, 0)
	require.Equal(t, headStallResult{}, h.stepIdle(t, stallNow, a, b))
	require.False(t, stalled(t, a))
	require.False(t, h.state.isStalled("https://a"))

	require.Equal(t, headStallResult{added: 1}, h.step(t, stallNow.Add(5*time.Second), a, b))
	require.True(t, stalled(t, a))
}

// While idle never-empty does not act either: it judges the current pool, which is only as fresh as
// each url's last heartbeat. It resumes with add on the first cycle after the wake.
func TestHeadStall_Idle_NeverEmptyWaitsForTheWake(t *testing.T) {
	h := newStallHarness()
	a := ep("https://a", "pa", true)
	c := backupEp("https://c", "pc")
	h.obs["https://a"] = stuckAt(1000, stallN)
	h.obs["https://c"] = stuckAt(9000, 0)
	require.Equal(t, headStallResult{added: 1}, h.step(t, stallNow, a, c))

	c.Endpoint.Enabled = false // the pool empties during idle
	require.Equal(t, headStallResult{}, h.stepIdle(t, stallNow.Add(5*time.Second), a, c))
	require.True(t, stalled(t, a))

	require.Equal(t, headStallResult{released: 1}, h.step(t, stallNow.Add(10*time.Second), a, c))
	require.True(t, a.Endpoint.IsUsable())
}

// A url verification holds out of rotation is no evidence the chain moved (MAG-5134), as its block
// is no vote on the chain tip: on a quiet chain, a held url answering a higher block takes no
// admitted url out. An admitted url ahead does, and so does a url one entry of which is admitted.
//
// The step reads the chain tip (MAG-4632), and the tip is where a held url's block is left out
// (unverifiedVoter), so each case gives the step the tip that rule leaves: the admitted urls' block
// when only a held url is ahead, the block ahead when an admitted entry answered it.
func TestHeadStall_AHeldURLsBlockIsNoEvidenceTheChainMoved(t *testing.T) {
	run := func(tip int64, ahead ...*routersession.EndpointWithDirectConnection) (aOut, bOut bool) {
		h := newStallHarness()
		h.tip = tip
		a := ep("grpc://a:9090", "provider-a", true)
		b := ep("grpc://b:9090", "provider-b", true)
		h.obs["grpc://a:9090"] = stuckAt(1000, stallN)
		h.obs["grpc://b:9090"] = stuckAt(1000, stallN)
		for _, e := range ahead {
			h.obs[e.Endpoint.NetworkAddress] = stuckAt(5000, 0)
		}
		h.step(t, stallNow, append([]*routersession.EndpointWithDirectConnection{a, b}, ahead...)...)
		return stalled(t, a), stalled(t, b)
	}
	held := func(url string) *routersession.EndpointWithDirectConnection {
		e := ep(url, "provider-c", true)
		e.Endpoint.AddStateReason(routersession.EndpointDisableVerificationInconclusive, stallNow, 0)
		return e
	}

	aOut, bOut := run(1000, held("grpc://c:9090"))
	require.False(t, aOut || bOut, "a held url ahead takes no admitted url out")

	aOut, bOut = run(5000, ep("grpc://c:9090", "provider-c", true))
	require.True(t, aOut && bOut, "control: an admitted url ahead does")

	aOut, bOut = run(5000, held("grpc://c:9090"), ep("grpc://c:9090", "provider-c", true))
	require.True(t, aOut && bOut, "a url with an admitted entry is admitted")
}

// MAG-4632 — the bar is the chain tip, not the highest block a url has ever answered.

// One url answered a block far above the chain once. The tip refused it (ChainState's outlier guard)
// and stays on the real chain, so on a quiet chain the honest urls are level with the tip and none is
// marked. Before, that one answer was the bar until the chain passed it, and every honest url went
// out each time the chain was quiet for the grace.
//
// This covers an answer the tip refuses. An answer close enough for the tip to take it (inside the
// outlier limit) moves the tip itself, and the honest urls below it are still marked until the chain
// passes it: this step trusts the tip.
func TestHeadStall_OneTooHighAnswerMarksNoHonestURL(t *testing.T) {
	h := newStallHarness()
	h.tip = 1000
	a := ep("https://a", "vendor-a", true)
	b := ep("https://b", "vendor-b", true)
	liar := ep("https://liar", "vendor-liar", true)
	h.obs["https://a"] = stuckAt(1000, stallN)
	h.obs["https://b"] = stuckAt(1000, stallN)
	h.obs["https://liar"] = stuckAt(6_200_000_000, stallN)

	require.Equal(t, headStallResult{}, h.step(t, stallNow, a, b, liar))
	require.False(t, stalled(t, a))
	require.False(t, stalled(t, b))
	require.False(t, stalled(t, liar))
}

// The too-high answer does not hide a real stall either: a url the tip has moved past is still marked.
func TestHeadStall_RealStallStillMarkedBesideATooHighAnswer(t *testing.T) {
	h := newStallHarness()
	h.tip = 1100
	a := ep("https://a", "vendor-a", true)
	b := ep("https://b", "vendor-b", true)
	liar := ep("https://liar", "vendor-liar", true)
	h.obs["https://a"] = stuckAt(1000, stallN)
	h.obs["https://b"] = stuckAt(1100, 0)
	h.obs["https://liar"] = stuckAt(6_200_000_000, stallN)

	require.Equal(t, headStallResult{added: 1}, h.step(t, stallNow, a, b, liar))
	require.True(t, stalled(t, a))
	require.False(t, stalled(t, b))
	require.False(t, stalled(t, liar), "a url above the tip is not behind it")
}

// With no fresh tip there is no proof the chain is ahead of anyone, so nothing is marked, however far
// apart the urls are. A url already out is still released by its own block going up.
func TestHeadStall_NoFreshTipMarksNothing(t *testing.T) {
	h := newStallHarness()
	a := ep("https://a", "vendor-a", true)
	b := backupEp("https://b", "vendor-b")
	h.obs["https://a"] = stuckAt(1000, stallN)
	h.obs["https://b"] = stuckAt(1100, 0)
	require.Equal(t, headStallResult{added: 1}, h.step(t, stallNow, a, b))

	h.noTip = true
	c := ep("https://c", "vendor-c", true)
	h.obs["https://c"] = stuckAt(900, stallN)
	require.Equal(t, headStallResult{}, h.step(t, stallNow.Add(5*time.Second), a, b, c))
	require.True(t, stalled(t, a), "a missing tip releases nothing")
	require.False(t, stalled(t, c))

	h.obs["https://a"] = stuckAt(1001, 1)
	require.Equal(t, headStallResult{removed: 1}, h.step(t, stallNow.Add(10*time.Second), a, b, c))
	require.False(t, stalled(t, a))
}

// The step that adds reads the fresh tip only. The step that only removes (idle or waking) reads the
// last accepted tip even when it is no longer fresh: idle heartbeats can be further apart than the
// freshness window, and without a tip a url that moved once and froze again behind it would come back.
func TestHeadStallChainTip_FreshWhileAdding_LastAcceptedWhilePaused(t *testing.T) {
	cs := chainstate.New("ETH1", chainstate.DefaultConfig(12*time.Second))
	rpcss := &RPCSmartRouterServer{chainState: cs}
	require.Zero(t, rpcss.headStallChainTip(false), "no tip yet")
	require.Zero(t, rpcss.headStallChainTip(true), "no tip yet")

	cs.SetLatestBlock(1100)
	require.Equal(t, int64(1100), rpcss.headStallChainTip(false))
	require.Equal(t, int64(1100), rpcss.headStallChainTip(true))

	// An hour with nothing confirming it: far past the 120 s freshness window.
	cs.SetDebugClockOffset(time.Hour)
	require.Zero(t, rpcss.headStallChainTip(false), "a tip that is not fresh marks nothing")
	require.Equal(t, int64(1100), rpcss.headStallChainTip(true), "the idle step still knows where the chain was")

	require.Zero(t, (&RPCSmartRouterServer{}).headStallChainTip(true), "no ChainState wired")
}
