package rpcsmartrouter

import (
	"sync"
	"time"

	"github.com/magma-Devs/smart-router/protocol/endpointstate"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
)

// MAG-3986 — head-stalled endpoints.
//
// An endpoint that keeps answering but whose block stopped moving is invisible to every error-based
// rule: each answer is a 200, so the relay path scores it a success while it serves stale data. The
// endpoint monitor counts, per url, the consecutive tracker cycles in which the endpoint answered with
// the same block (EndpointObservation.SameBlockCycles). This file is the decision half: once per probe
// cycle it reads that evidence and adds or removes the head-stalled STATE reason on the endpoint.
//
// A head-stalled endpoint is out of rotation for everything (selection skips it; a provider whose
// endpoints are all out is blocked, and its traffic moves to the next primary, then the backup tier).
// Its repeated block also stops voting on the chain tip (onTipObservation), which is what kept a wrong
// tip alive in the Plasma incident.
//
// Rules, from the MAG-3986 plan:
//   - add at the first cycle that sees all three (MAG-5243, which revises D3):
//     the url answered SameBlockCycles >= N times without moving (D11), N = StallCycleThreshold (D20);
//     its highest block has stood still for the grace, StallGrace = 6 block times, at least 30 s;
//     and the chain tip is above its highest block (MAG-4632) — a quiet chain marks nothing.
//     The tip is the one ChainState keeps, under its outlier guard and its freshness window.
//     Before, the bar was the highest block any url had ever answered: it only goes up and nothing
//     checks it, so one answer far above the chain stayed the bar until the chain passed it, and
//     every honest url was marked each time the chain was quiet for the grace. A tip that is not
//     fresh, or that nothing has checked yet, marks nothing (headStallChainTip). A frozen url cannot
//     hold the tip down by standing on it (ChainState's climbing-voter pull-up).
//     The cycles prove the url kept answering, so it is never judged on silence. The grace is the
//     clock: cycles alone are 5 minutes on Bitcoin, where every healthy url sits on one block for
//     10, so the first url to report a new block had all the others marked;
//   - remove only when the endpoint answers ABOVE the block it was stuck on (D9, H2) — never because
//     the counter restarted, which also happens when a tracker is recreated;
//   - judge a url by blocks the chain could have reached (MAG-6848). The highest block only goes up,
//     so one answer far above the chain used to put a url above the tip for good, and it was never
//     marked again. Such an answer no longer raises it (EndpointObservation.NoteAnsweredBlock); it
//     is the url's last answer only. A url whose last answer is above its highest block is not
//     standing on that block: it is not marked, and if it is out it comes back. That is what lets in
//     a url that recovers further ahead of a lagging tip than the guard allows. When the answer was
//     a wrong one, the url is judged on its highest block again from its next answer;
//   - never take out the last usable endpoint of this chain and interface, across both tiers (D13);
//     re-checked every cycle, releasing the stuck endpoint on the highest block when nothing else is
//     usable (D22, D26).
//   - while the chain is idle (or its wake burst is still re-polling), only remove (MAG-5742). Idle
//     heartbeats poll one url at a time, so a url can look behind only because it has not been polled
//     yet: adding then would mark it for silence. Removing has no such risk: a highest block above the
//     stuck one proves the url moved, whenever it was polled. A url that moved and froze again behind
//     the tip, past the add rule, stays out, since add would take it out again after the wake.

// headStallState is the router-side state of the head-stall step. The stalled url set is read on the
// hot path (every tip observation) and written by the probe loop; kept is touched only by the probe
// loop, but shares the lock for simplicity.
type headStallState struct {
	mu      sync.RWMutex
	stalled map[string]struct{} // urls holding head-stalled, for the tip-vote filter
	kept    map[string]struct{} // stuck urls never-empty is holding in rotation (logged once)
}

func (s *headStallState) isStalled(url string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, held := s.stalled[url]
	return held
}

// markKept reports whether this is the first cycle never-empty holds the url (so the caller logs once
// per episode, not every 5 s).
func (s *headStallState) markKept(url string) (first bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, kept := s.kept[url]; kept {
		return false
	}
	if s.kept == nil {
		s.kept = make(map[string]struct{})
	}
	s.kept[url] = struct{}{}
	return true
}

func (s *headStallState) clearKept(url string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.kept, url)
}

// sync makes the stalled url set and the kept set describe exactly the urls of this cycle. It is the
// only writer of the stalled set: the endpoints themselves are the source of truth, rebuilt from once
// per probe cycle. That also covers a pairing rebuild, which replaces Endpoint objects (the new ones
// hold no state reason) — the old url drops out instead of having its repeat tip votes refused for
// ever. A kept url no longer in this cycle's endpoints is forgotten too.
func (s *headStallState) sync(stalledURLs map[string]struct{}, liveURLs map[string]struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stalled = stalledURLs
	for url := range s.kept {
		if _, ok := liveURLs[url]; !ok {
			delete(s.kept, url)
		}
	}
}

// reset forgets every stalled url and kept endpoint — the operator reset.
func (s *headStallState) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stalled = nil
	s.kept = nil
}

// headStallResult is what one head-stall step did, for /debug/probe-loop.
type headStallResult struct {
	added, removed, kept, released int
}

// runHeadStallStep is the pure per-cycle body (no rpcss fields), testable with constructed endpoints
// and a fake observation getter. endpoints is the same slice the probe cycle scored: both tiers,
// possibly listing one *Endpoint twice when a provider sits in both pools.
//
// chainTip is the chain tip, 0 when it is not known, not fresh or not checked yet (headStallChainTip).
// A url is only marked when the tip is above its highest block, so with no tip nothing is marked.
//
// addPaused runs the remove half only (MAG-5742): step 1 releases every url that moved above its
// stuck block, and steps 2 (add) and 3 (never-empty) are skipped. Never-empty stays paused only to
// keep this change to the release the bug needed: while the chain is idle no client relay depends on
// it. It resumes with add on the first probe cycle after the wake burst. A relay routed before that
// cycle (the one that woke the chain waits at most wakeWaitCap) and finding no usable url is served
// by the last-chance path. A url the add rule would mark again on this cycle's evidence is not
// released while add is paused.
func runHeadStallStep(
	endpoints []*routersession.EndpointWithDirectConnection,
	getObservation func(url string) (endpointstate.EndpointObservation, bool),
	chainTip int64,
	n int,
	grace time.Duration,
	now time.Time,
	addPaused bool,
	onRecover func(provider string),
	state *headStallState,
	logAttrs []utils.Attribute,
) (res headStallResult) {
	// One entry per *Endpoint.
	unique := make([]*routersession.EndpointWithDirectConnection, 0, len(endpoints))
	seen := make(map[*routersession.Endpoint]struct{}, len(endpoints))
	for _, ep := range endpoints {
		if ep == nil || ep.Endpoint == nil {
			continue
		}
		if _, dup := seen[ep.Endpoint]; dup {
			continue
		}
		seen[ep.Endpoint] = struct{}{}
		// Only endpoints that can answer a relay take part: a ws/wss url is never selected for a
		// relay (Endpoint.ServesDirectRelays), so counting it as "usable" would let never-empty
		// keep a websocket url while taking out the provider's only https url — leaving nothing
		// that can serve. So a wss url is never marked here. New subscriptions judge it by its
		// provider's relay urls instead (SessionManager.URLLendRank, MAG-4161), which
		// leaves out a wss url that is stuck while its https sibling still moves.
		if ep.Endpoint.ServesDirectRelays() {
			unique = append(unique, ep)
		}
	}

	// The decision is per url, not per endpoint. The chart writes an `archive` node-url twice (once
	// with the extension, once without), so one url can back several endpoints. They share one
	// observation, and they are one node: counting them apart let never-empty take out the archive
	// entry of a single-node router and keep only the plain one, leaving archive/trace requests with
	// nothing to go to (MAG-4025 shape).
	type urlGroup struct {
		url string
		eps []*routersession.EndpointWithDirectConnection
	}
	var groups []*urlGroup
	groupOf := make(map[string]*urlGroup)
	for _, ep := range unique {
		g := groupOf[ep.Endpoint.NetworkAddress]
		if g == nil {
			g = &urlGroup{url: ep.Endpoint.NetworkAddress}
			groupOf[g.url] = g
			groups = append(groups, g)
		}
		g.eps = append(g.eps, ep)
	}
	// groupAny reports whether any endpoint of the url satisfies pred.
	groupAny := func(g *urlGroup, pred func(*routersession.Endpoint) bool) bool {
		for _, ep := range g.eps {
			if pred(ep.Endpoint) {
				return true
			}
		}
		return false
	}
	isUsable := func(e *routersession.Endpoint) bool { return e.IsUsable() }
	isEnabled := func(e *routersession.Endpoint) bool { return e.IsEnabled() }
	groupUsable := func(g *urlGroup) bool { return groupAny(g, isUsable) }
	countUsableURLs := func() int {
		n := 0
		for _, g := range groups {
			if groupUsable(g) {
				n++
			}
		}
		return n
	}

	// stuckRecord returns the head-stalled record of the url, if any of its endpoints holds one.
	stuckRecord := func(g *urlGroup) (routersession.StateReasonRecord, bool) {
		for _, ep := range g.eps {
			if rec, held := ep.Endpoint.StateReason(routersession.EndpointDisableHeadStalled); held {
				return rec, true
			}
		}
		return routersession.StateReasonRecord{}, false
	}

	// holdsStall reports whether one endpoint holds head-stalled.
	holdsStall := func(e *routersession.Endpoint) bool {
		_, held := e.StateReason(routersession.EndpointDisableHeadStalled)
		return held
	}

	// publish makes this cycle's stalled set the one the tip-vote filter reads.
	publish := func() {
		stalledURLs := make(map[string]struct{})
		liveURLs := make(map[string]struct{}, len(groups))
		for _, g := range groups {
			liveURLs[g.url] = struct{}{}
			for _, ep := range g.eps {
				if holdsStall(ep.Endpoint) {
					stalledURLs[g.url] = struct{}{}
				}
			}
		}
		state.sync(stalledURLs, liveURLs)
	}

	// release takes head-stalled off every endpoint of the url and, for each that becomes usable,
	// returns its provider to the valid list (H1). It reports whether anything was released.
	release := func(g *urlGroup, why string) bool {
		rec, held := stuckRecord(g)
		if !held {
			return false
		}
		var released []*routersession.EndpointWithDirectConnection
		for _, ep := range g.eps {
			if ep.Endpoint.RemoveStateReason(routersession.EndpointDisableHeadStalled) {
				released = append(released, ep)
			}
		}
		if len(released) == 0 {
			return false
		}
		state.clearKept(g.url)
		first := released[0]
		utils.FormatInfo("head-stalled "+why, append([]utils.Attribute{
			utils.LogAttr("endpoint", metrics.NodeLogName(first.ProviderAddress, g.url)),
			utils.LogAttr("provider", first.ProviderAddress),
			utils.LogAttr("backup", first.Backup),
			utils.LogAttr("entries", len(released)),
			utils.LogAttr("stuck_block", rec.Block),
			utils.LogAttr("stuck_for", now.Sub(rec.Since).String()),
		}, logAttrs...)...)
		for _, ep := range released {
			if !ep.Endpoint.IsUsable() {
				continue
			}
			if onRecover != nil {
				onRecover(ep.ProviderAddress)
			}
		}
		return true
	}

	// movedAbove reports whether the url has answered above block: its highest block, or its last
	// answer when that is too far above the tip to be taken as its highest block (MAG-6848).
	movedAbove := func(obs endpointstate.EndpointObservation, block int64) bool {
		return max(obs.HighestBlockSeen, obs.LastAnsweredBlock) > block
	}

	// wouldMark is the add rule of step 2: N cycles in a row without moving, for at least the
	// grace, while the chain tip is above the url's highest block. A url with no stamp has not
	// answered yet, and is not judged. Nor is one whose last answer is above its highest block.
	//
	// If the tip is not above the url, the chain itself is quiet (a testnet with no traffic, a halt),
	// every url answers the same block, and none of them is at fault. Why the tip is the bar is in
	// the rules at the top of this file, and which tip the step is given is at headStallChainTip. A
	// url verification holds out of rotation is not in the bar at all, as it never votes on the tip
	// (unverifiedVoter, MAG-5134).
	wouldMark := func(obs endpointstate.EndpointObservation) bool {
		if obs.HighestBlockSince.IsZero() || movedAbove(obs, obs.HighestBlockSeen) {
			return false
		}
		return obs.SameBlockCycles >= n && now.Sub(obs.HighestBlockSince) >= grace &&
			obs.HighestBlockSeen > 0 && obs.HighestBlockSeen < chainTip
	}

	// 1. Remove: the url answered above the block it was stuck on, which is its highest block when it
	// was marked, not its last answer: a frozen Solana node alternates between its confirmed and
	// finalized slot, and the higher of the two is what it was stuck on.
	for _, g := range groups {
		rec, held := stuckRecord(g)
		if !held {
			continue
		}
		obs, _ := getObservation(g.url)
		if !movedAbove(obs, rec.Block) {
			continue
		}
		// While add is paused, a url that moved once and froze again behind the tip stays out:
		// step 2 would mark it again on the same evidence, but not until the first cycle after the
		// wake, and the relays of the wake would reach it before then.
		if addPaused && wouldMark(obs) {
			continue
		}
		if release(g, "removed") {
			res.removed++
		}
	}

	if addPaused {
		publish()
		return res
	}

	usable := countUsableURLs()

	// 2. Add: N cycles in a row without moving, for at least the grace, while the chain tip is ahead,
	// unless it is the last usable url. Every endpoint of the url goes out together, or none does.
	for _, g := range groups {
		var pending []*routersession.EndpointWithDirectConnection
		for _, ep := range g.eps {
			if !holdsStall(ep.Endpoint) {
				pending = append(pending, ep)
			}
		}
		if len(pending) == 0 {
			continue
		}
		obs, _ := getObservation(g.url)
		// How long the highest block has stood still. A url with no stamp has not answered yet, and
		// is not judged.
		var sameBlockFor time.Duration
		if !obs.HighestBlockSince.IsZero() {
			sameBlockFor = now.Sub(obs.HighestBlockSince)
		}
		if !wouldMark(obs) {
			state.clearKept(g.url)
			continue
		}
		wasUsable := groupUsable(g)
		if wasUsable && usable <= 1 {
			if state.markKept(g.url) {
				res.kept++
				utils.FormatInfo("head-stalled kept by never-empty", append([]utils.Attribute{
					utils.LogAttr("endpoint", metrics.NodeLogName(pending[0].ProviderAddress, g.url)),
					utils.LogAttr("provider", pending[0].ProviderAddress),
					utils.LogAttr("backup", pending[0].Backup),
					utils.LogAttr("block", obs.HighestBlockSeen),
					utils.LogAttr("same_block_cycles", obs.SameBlockCycles),
					utils.LogAttr("same_block_for", sameBlockFor.String()),
				}, logAttrs...)...)
			}
			continue
		}
		added := false
		for _, ep := range pending {
			if ep.Endpoint.AddStateReason(routersession.EndpointDisableHeadStalled, now, obs.HighestBlockSeen) {
				added = true
			}
		}
		if !added {
			continue
		}
		state.clearKept(g.url)
		if wasUsable {
			usable--
		}
		res.added++
		utils.FormatInfo("head-stalled added", append([]utils.Attribute{
			utils.LogAttr("endpoint", metrics.NodeLogName(pending[0].ProviderAddress, g.url)),
			utils.LogAttr("provider", pending[0].ProviderAddress),
			utils.LogAttr("backup", pending[0].Backup),
			utils.LogAttr("entries", len(pending)),
			utils.LogAttr("block", obs.HighestBlockSeen),
			utils.LogAttr("chain_tip", chainTip),
			utils.LogAttr("same_block_cycles", obs.SameBlockCycles),
			utils.LogAttr("threshold", n),
			utils.LogAttr("same_block_for", sameBlockFor.String()),
			utils.LogAttr("grace", grace.String()),
		}, logAttrs...)...)
	}

	// 3. Never-empty after the fact: something else (50 node errors on the backup) may have emptied
	// the pool since this url was taken out. Stale answers beat no answers: bring back the stuck url
	// on the highest block, the most recently stuck on a tie. Only a url with an endpoint whose event
	// slot is on can actually serve, so only those are candidates.
	if countUsableURLs() == 0 {
		var pick *urlGroup
		var pickRec routersession.StateReasonRecord
		for _, g := range groups {
			rec, held := stuckRecord(g)
			if !held {
				continue
			}
			if !groupAny(g, isEnabled) {
				continue
			}
			if pick == nil || rec.Block > pickRec.Block || (rec.Block == pickRec.Block && rec.Since.After(pickRec.Since)) {
				pick, pickRec = g, rec
			}
		}
		if pick != nil && release(pick, "released by never-empty") {
			state.markKept(pick.url) // it is still stuck: step 2 must keep it, not re-add it
			res.released++
		}
	}

	publish()
	return res
}

// runHeadStall wires runHeadStallStep to this server's live dependencies. While the chain is idle or
// its wake burst is still re-polling (headStallAddPaused at now) it runs only the remove half, and
// it returns whether it did, for /debug/probe-loop.
func (rpcss *RPCSmartRouterServer) runHeadStall(endpoints []*routersession.EndpointWithDirectConnection, now time.Time) bool {
	if rpcss.endpointChainTrackerManager == nil {
		return false
	}
	addPaused := rpcss.headStallAddPaused(now)
	var chainID, apiInterface string
	if rpcss.listenEndpoint != nil {
		chainID, apiInterface = rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface
	}
	var onRecover func(string)
	if rpcss.sessionManager != nil {
		onRecover = rpcss.sessionManager.RestoreRecoveredProvider
	}
	chainTip := rpcss.headStallChainTip(addPaused)
	res := runHeadStallStep(
		endpoints,
		rpcss.headStallObservation,
		chainTip,
		rpcss.endpointChainTrackerManager.StallCycleThreshold(),
		rpcss.endpointChainTrackerManager.StallGrace(),
		now, addPaused, onRecover, &rpcss.headStall,
		[]utils.Attribute{utils.LogAttr("chainID", chainID), utils.LogAttr("apiInterface", apiInterface)},
	)
	rpcss.probeStats.recordHeadStall(res)
	return addPaused
}

// headStallChainTip is the chain tip the head-stall step compares urls with (MAG-4632).
//
// While the step adds, it is the fresh and checked tip only, 0 otherwise
// (ChainState.GetCheckedLatestBlock). A tip nothing confirmed inside its freshness window is not
// evidence that the chain is ahead of a url. Neither is a provisional tip: the first answer of a pod,
// or one over a stale tip with no baseline, is taken with no guard to check it against, so a url
// that answers a wrong block first puts its block there, and its repeats keep it fresh. Marking on it
// would take out the honest urls below. Nothing is marked until a majority, or an advance under the
// guard, has checked the tip.
//
// While add is paused (the chain is idle or waking) the step marks nothing, and the tip has one use
// left: keeping out a url that moved once and froze again behind it (MAG-5742). Idle heartbeats can
// be further apart than the freshness window, so the fresh tip would read 0 there and that url would
// come back for the relays of the wake. The last accepted tip is used instead, fresh or not, checked
// or not: on a pod that forms no majority the first heartbeat after the tip went stale makes it
// provisional, and that is most of an idle period. The limit of this: a wrong block taken unchecked
// can hold out, until the wake, a url that is already out and has recovered. It cannot take a url
// out, and the first cycle after the wake burst releases that url and judges it on the checked tip.
func (rpcss *RPCSmartRouterServer) headStallChainTip(addPaused bool) int64 {
	if rpcss.chainState == nil {
		return 0
	}
	if addPaused {
		return rpcss.chainState.GetLatestBlockAllowStale()
	}
	tip, _ := rpcss.chainState.GetCheckedLatestBlock()
	return tip
}
