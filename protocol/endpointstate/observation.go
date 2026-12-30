package endpointstate

import (
	"errors"
	"math"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointtip"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// ObservationSource identifies where a block observation came from. It is a type ALIAS for the leaf
// store's endpointtip.Source (an identical enum) so the two can never drift — the enum, its String(),
// and the constants below all resolve to that single definition. (The duplicate enum + String() +
// converter that used to live here are gone; endpointstate already imports endpointtip.)
type ObservationSource = endpointtip.Source

const (
	// ObservationSourceUnknown is the zero value: no block has been observed yet — a freshly-created
	// record, or one that has only ever seen failed polls, reports Unknown rather than masquerading
	// as a poll-sourced block.
	ObservationSourceUnknown = endpointtip.SourceUnknown
	// ObservationSourcePoll is a block observed by the dedicated ChainTracker poll.
	ObservationSourcePoll = endpointtip.SourcePoll
	// ObservationSourceRelay is a block harvested from a served relay response.
	ObservationSourceRelay = endpointtip.SourceRelay
	// ObservationSourcePeer is a block adopted from another pod's poll through the cache backend
	// (the fleet tracker gate, MAG-2981 — see peer_observations.go).
	ObservationSourcePeer = endpointtip.SourcePeer
)

// EndpointObservation is the per-endpoint observation contract (Topic A / MAG-2158).
//
// It is the side-effect-free telemetry that the per-chain ChainState (Topic C) and the
// probing layer (Topic D) read. It explicitly distinguishes poll observations from
// relay-harvest observations:
//
//   - The block triple (LatestBlock / ObservedAt / Source) is the single-source-of-truth
//     tip owned by the endpointtip store, NOT stored on this record. GetObservation and
//     SnapshotObservations populate the triple from that store at read time, so callers
//     see a consistent value while the tip lives in exactly one place. ObservedAt only
//     advances (a write never carries it backward), but the store's guard is
//     block-monotonic (T4), not time-monotonic: a higher-or-equal block always applies,
//     while a lower block is dropped as a late straggler while the stored tip is fresh and
//     accepted only once it goes stale (a real reorg down) — enforced in endpointtip.Store.Set.
//   - The poll-health fields (LastPollAttempt, LastSuccessfulPoll, LastPollLatency,
//     LastPollError, ConsecutivePollFailures) are written *only* by the poll path and
//     are the only fields physically stored in the monitor's observation map.
//
// A zero EndpointObservation is the valid "nothing observed yet" state.
type EndpointObservation struct {
	// Block observation (delegated to the endpointtip store; filled on read, never stored here):
	LatestBlock int64             // most recent observed block for this endpoint
	ObservedAt  time.Time         // freshness stamp of the latest block observation; only advances
	Source      ObservationSource // origin of the latest block observation

	// Poll-health fields (written only by the poll path):
	LastPollAttempt         time.Time     // last poll attempt (success or failure)
	LastSuccessfulPoll      time.Time     // last poll that reached upstream AND parsed a block
	LastPollLatency         time.Duration // transport round-trip of the last successful poll
	LastPollError           string        // last poll error (empty if the last poll succeeded)
	ConsecutivePollFailures int           // reset to 0 on a successful poll
	// LastPollNoDefinition says the last poll failed only because no provider of the chain has
	// given a definition of the gRPC method it calls (routersession.ErrNoMethodDescriptor). The
	// endpoint's height is unknown, not the endpoint down, so the probe leaves it out of its
	// provider's availability sample (MAG-5134). Cleared by any other poll outcome.
	LastPollNoDefinition bool
	// LastPollRateLimited says the endpoint refused the last poll for rate (common.RefusedForRate).
	// Cleared by any other poll outcome.
	LastPollRateLimited bool

	// Stall evidence (MAG-3986), written by the poll path, the relay path and the traffic gate,
	// from THIS pod's own polls and relays only — never a peer pod's:
	//   - LastAnsweredBlock is the block the endpoint answered with most recently.
	//   - HighestBlockSeen is the highest block it has answered with that the chain could have
	//     reached (NoteAnsweredBlock): an answer far above the chain is not one.
	//   - SameBlockCycles counts consecutive tracker cycles in which the endpoint answered without
	//     going above HighestBlockSeen: a successful poll, or a cycle the traffic gate skipped
	//     because a fresh relay answer already covered it. Only a NEW highest block resets it to 0:
	//     one above HighestBlockSeen, or the answer a HighestBlockSeen above the chain gives way to
	//     (NoteAnsweredBlock).
	//     A lower answer counts like a repeat: a load balancer failing over to a backend frozen
	//     below what the url already reported is not moving either. Comparing against the previous
	//     answer instead would reset on every alternation between two frozen values — which is
	//     what a frozen Solana node does, because relays report context.slot at the client's
	//     commitment (confirmed/processed) while the poll reports the finalized slot. A failed
	//     poll, a peer-gate skip or an idle skip leave it unchanged.
	LastAnsweredBlock int64
	// It counts evidence, not time, so a router that stops polling (idle mode) never judges a
	// URL on the silence. The probe loop reads it and decides head-stalled.
	SameBlockCycles  int
	HighestBlockSeen int64
	// HighestBlockSince is when HighestBlockSeen last changed, up or giving way (NoteAnsweredBlock):
	// the time of the answer (poll or relay) that carried the new highest block. It is the clock of
	// the head-stall grace (MAG-5243): a url is judged stuck only once its highest block has stood
	// still for StallGrace, on top of the cycle count. The counter says the url kept answering; this
	// says for how long. Zero until the first answer.
	HighestBlockSince time.Time
	// lastCountedRelayAt is the relay stamp the last relay-covered cycle counted, so one relay
	// answer that spans two poll cycles is counted once.
	lastCountedRelayAt time.Time
}

// TipObservationFunc receives every block an endpoint observation fed to the per-endpoint tip
// store: the endpoint url, the block, and whether the block REPEATS the url's stored tip (equal to
// it) rather than advancing or re-adopting it.
type TipObservationFunc func(endpointURL string, block int64, repeat bool)

// NoteAnsweredBlock folds one answered block into the stall evidence. A block above the highest one
// seen resets the same-block counter; any other block adds one cycle only when countRepeat is set (a
// poll is one tracker cycle; a relay is not — relay-covered cycles are counted once per cycle by
// countRelayCoveredCycle). The first answer only records the block: nothing is counted before an
// endpoint has answered once. at is the time of the answer: a new highest block stamps it as the
// start of the stretch the head-stall grace measures.
//
// ceiling is the highest block that can be a head of the chain now, 0 when nothing says
// (EndpointChainTrackerConfig.AnswerCeiling). HighestBlockSeen only goes up, so one answer the chain
// could never have reached would stay above the chain tip for good, and the head-stall rule, which
// needs the tip above it, would never judge the url again (MAG-6848). So a block above the ceiling
// is only the last answer: it neither raises the highest block nor counts as a cycle without
// moving. And a highest block that is itself above the ceiling, taken while there was none, gives
// way to the first answer that is not: the evidence starts over from it.
//
// The monitor calls it with obsMu held.
func (o *EndpointObservation) NoteAnsweredBlock(block, ceiling int64, at time.Time, countRepeat bool) {
	o.LastAnsweredBlock = block
	if ceiling > 0 && block > ceiling {
		return
	}
	if block > o.HighestBlockSeen || (ceiling > 0 && o.HighestBlockSeen > ceiling) {
		o.HighestBlockSeen = block
		o.HighestBlockSince = at
		o.SameBlockCycles = 0
		return
	}
	if countRepeat {
		o.SameBlockCycles++
	}
}

// answerCeilingNow is the ceiling NoteAnsweredBlock takes, 0 when nothing gives one. The callers
// read it before they take obsMu: it takes the ChainState lock, and the two never nest.
func (m *EndpointMonitor) answerCeilingNow() int64 {
	if m.answerCeiling == nil {
		return 0
	}
	ceiling, _ := m.answerCeiling()
	return ceiling
}

// tipRepeats reports whether block equals the url's currently stored tip — a repeat vote rather
// than an advance. Called under obsMu, before the Set it describes.
func (m *EndpointMonitor) tipRepeats(endpointURL string, block int64) bool {
	prior, ok := endpointtip.Default().Get(m.tipKey(endpointURL))
	return ok && prior.Block == block
}

// recordPollObservation records the outcome of a single dedicated poll. It fires on
// every poll — success or failure, block-changed or not — and is side-effect-free
// (it only updates the observation record, never QoS or endpoint.Enabled).
//
// "Success" = the poll reached upstream and parsed a block (err == nil && block > 0).
// On success it advances the poll-health fields and, if the observation is not stale,
// the block triple (Source = Poll). On failure it stamps the attempt, records the
// error, and increments the consecutive-failure counter, leaving LastSuccessfulPoll
// and the block triple untouched.
//
// gen is the observation generation captured when the calling tracker was created (see
// GetOrCreateTracker). A poll callback from a removed or replaced tracker carries a
// stale generation and is ignored, so a late in-flight poll can neither recreate a
// deleted record nor overwrite a freshly-created tracker's record for the same URL.
// After Stop, all writes are dropped (no resurrection).
//
// Poll-health is monotonic in the attempt timestamp: a poll older than the last attempt
// already recorded (at.Before(LastPollAttempt)) is dropped wholesale — it moves no
// field (attempt, latency, error, success stamp, or failure counter) backward. Equal
// timestamps apply (last-writer-wins), the documented deterministic tie-break.
//
// This is unexported: the only production caller is the poll-observation callback wired
// in GetOrCreateTracker, which owns the generation. Tests in this package drive it
// directly after registering a generation.
func (m *EndpointMonitor) recordPollObservation(endpointURL string, gen uint64, block int64, latency time.Duration, err error, at time.Time) {
	// Feed the per-chain tip AFTER releasing obsMu (registered before the unlock defer, so LIFO
	// runs it last) — SetLatestBlock takes the ChainState lock, which must never nest inside
	// obsMu. tipBlock stays 0 unless this poll recorded a positive block, and publishBlock unless
	// the tip store ACCEPTED it — a block behind our own fresh tip is a straggler the fleet store
	// would reject too, and publishing it would burn a throttle window for nothing.
	var tipBlock, publishBlock int64
	// answeredBlock is what the url answered this poll with, whatever the tip store then did
	// with it. See the onPollBlock call below.
	var answeredBlock int64
	var tipRepeat bool
	defer func() {
		if tipBlock > 0 && m.onTipObservation != nil {
			m.onTipObservation(endpointURL, tipBlock, tipRepeat)
		}
		// Every answer, after the tip feed above has judged it (MAG-5080).
		if answeredBlock > 0 && m.onAnswer != nil {
			m.onAnswer(endpointURL, answeredBlock)
		}
		if publishBlock > 0 {
			m.publishLocalObservation(endpointURL, publishBlock)
		}
		// The block the url answered with, for rpc_endpoint_url_latest_block — on every
		// answered poll, including one the tip store rejected.
		//
		// This used to report only a block the store accepted, which made the url's series,
		// and with it the answered-until time the stuck alerts read, depend on what the rest
		// of the router already knew. A block below a still-fresh stored tip is a straggler
		// the store drops, and the fleet gate makes that the steady state rather than an
		// occasional event: each peer skip re-adopts the peer's block, so every forced poll
		// that answers lower than the peer is a straggler. Solana reaches it by design — the
		// tracker polls at finalized commitment while relays harvest the slot at the client's,
		// which is newer — and so does the non-relayed provider of a url two providers share.
		// Those urls answered every poll and still went silent on their own series two minutes
		// after init (MAG-4347).
		//
		// The block reported is the one the url actually answered, not the stored tip, so a
		// url stuck on an old block still reads as stuck: its series stands still while its
		// answered-until time keeps moving, which is the shape the stuck alerts look for. A
		// failed poll reports nothing, so a url that stops answering stops both.
		if answeredBlock > 0 && m.onPollBlock != nil {
			m.onPollBlock(endpointURL, answeredBlock)
		}
	}()

	ceiling := m.answerCeilingNow()
	m.obsMu.Lock()
	defer m.obsMu.Unlock()

	if !m.acceptsLocked(endpointURL, gen) {
		return
	}

	o := m.observations[endpointURL] // zero value if absent

	// Monotonic poll-health: drop a stale poll wholesale so no field regresses. The
	// attempt stamp is the high-water mark every poll advances, so it gates them all.
	if at.Before(o.LastPollAttempt) {
		return
	}
	o.LastPollAttempt = at

	o.LastPollNoDefinition = err != nil && errors.Is(err, routersession.ErrNoMethodDescriptor)
	o.LastPollRateLimited = common.RefusedForRate(err)
	if err == nil && block > 0 {
		o.LastSuccessfulPoll = at
		o.LastPollLatency = latency
		o.LastPollError = ""
		o.ConsecutivePollFailures = 0
		answeredBlock = block // the url answered; the tip store's verdict below is a separate question
		// Stall evidence: an answer that does not go above the highest block seen is one more
		// cycle without moving; a new highest block resets the count.
		o.NoteAnsweredBlock(block, ceiling, at, true)
		repeat := m.tipRepeats(endpointURL, block)
		// The block triple lives in the single-source-of-truth endpointtip store, not on
		// this record. Set applies the block-monotonic guard (T4) and reports whether it
		// advanced the tip — only then do we feed the per-chain consensus tip. Called under
		// obsMu: lock order is obsMu → store lock everywhere (the store has no callbacks, so
		// this cannot deadlock).
		if endpointtip.Default().Set(m.tipKey(endpointURL), endpointtip.Tip{
			Block:      block,
			ObservedAt: at,
			Source:     endpointtip.SourcePoll,
		}, m.tipStaleAfter) {
			tipBlock = block // feed the per-chain tip after unlock
			tipRepeat = repeat
			if m.shouldPublishLocked(endpointURL, at) {
				publishBlock = block
			}
		}
		m.noteReading(endpointURL)
	} else {
		if err != nil {
			o.LastPollError = err.Error()
		} else {
			o.LastPollError = "poll did not parse a block"
		}
		o.ConsecutivePollFailures++
		if o.ConsecutivePollFailures >= parkFailedPollsToJudge {
			m.noteReading(endpointURL)
		}
	}

	m.observations[endpointURL] = o
}

// RecordRelayObservation records a block harvested from a served relay response. It
// updates only the block triple (Source = Relay) — never the poll-health fields — and
// goes through the store's block-monotonic guard (T4): the harvested block is kept only
// when it is higher than or equal to the stored tip; a lower one is treated as a late
// straggler and dropped until the stored tip goes stale.
//
// gen is the observation generation the caller captured for this endpoint (see
// ObservationGeneration / GetOrCreateTracker). Like recordPollObservation, the write is
// accepted only if gen still matches the URL's live generation under the lock and the
// monitor is not stopped — so a relay completing after RemoveTracker cannot recreate a
// deleted record, an old relay from a replaced same-URL endpoint cannot overwrite the new
// tracker's record, and a relay after Stop cannot resurrect anything (MAG-2159 finding 5).
// A removed/unknown URL has no live generation (0), which no captured gen matches.
//
// The production call site is the relay-response chokepoint (rpcsmartrouter), which
// harvests only reliable current-tip observations (MAG-2159 findings 1 & 2).
//
// Returns true iff the write was accepted (passed the generation + monotonic guards and
// advanced the stored tip). The caller uses this to gate the remaining ungated tip-state
// writes (the router-wide and per-endpoint latest-block metrics) so a stale/replaced-tracker
// relay that this method correctly drops cannot still poison them. The router bootstrap atomic
// used to be gated here too; it is retired (T3) and the router-wide value is now the guarded
// ChainState tip.
func (m *EndpointMonitor) RecordRelayObservation(endpointURL string, gen uint64, block int64, at time.Time) bool {
	if block <= 0 {
		return false
	}

	// Feed the per-chain tip after releasing obsMu (see recordPollObservation). Both tipBlock and
	// publishBlock stay 0 unless the write is accepted (generation + monotonic guards pass);
	// answeredBlock is set once the generation gate passes, whatever the tip store then does.
	var tipBlock, publishBlock, answeredBlock int64
	var tipRepeat bool
	defer func() {
		if tipBlock > 0 && m.onTipObservation != nil {
			m.onTipObservation(endpointURL, tipBlock, tipRepeat)
		}
		// Every answer, after the tip feed above has judged it (MAG-5080).
		if answeredBlock > 0 && m.onAnswer != nil {
			m.onAnswer(endpointURL, answeredBlock)
		}
		if publishBlock > 0 {
			m.publishLocalObservation(endpointURL, publishBlock)
		}
	}()

	ceiling := m.answerCeilingNow()
	m.obsMu.Lock()
	defer m.obsMu.Unlock()

	if !m.acceptsLocked(endpointURL, gen) {
		return false
	}
	answeredBlock = block
	defer m.noteReading(endpointURL) // once the store below has the block

	// Register the endpoint in the observation map (if a relay is the first thing we ever
	// see for it) so SnapshotObservations — which iterates the map — includes a relay-only
	// endpoint in the per-chain consensus. The block triple itself lives in the endpointtip
	// store; the map entry carries only poll-health, which a relay never touches.
	o := m.observations[endpointURL] // zero value if absent
	// Stall evidence: a relay with a new highest block resets the counter. Any other relay is
	// counted once per tracker cycle by the traffic gate (countRelayCoveredCycle), not per relay,
	// so a busy endpoint's request rate never inflates it.
	o.NoteAnsweredBlock(block, ceiling, at, false)
	m.observations[endpointURL] = o
	repeat := m.tipRepeats(endpointURL, block)

	// Set applies the block-monotonic guard (T4) and reports whether it advanced the tip.
	// Lock order obsMu → store lock.
	if endpointtip.Default().Set(m.tipKey(endpointURL), endpointtip.Tip{
		Block:      block,
		ObservedAt: at,
		Source:     endpointtip.SourceRelay,
	}, m.tipStaleAfter) {
		tipBlock = block // feed the per-chain tip after unlock
		tipRepeat = repeat
		// A served relay is first-hand contact with the node, so it feeds the fleet store on the
		// same terms as a poll — otherwise the pods that know an endpoint best publish least,
		// because the traffic that gives them that knowledge is what suppresses their poll.
		if m.shouldPublishLocked(endpointURL, at) {
			publishBlock = block
		}
		return true
	}
	return false
}

// PollUnanswered reports whether the last poll failed in a way that says the endpoint may be down. A
// poll refused for rate was answered, and one that failed for want of a method definition says nothing
// about the endpoint.
func (o EndpointObservation) PollUnanswered() bool {
	return o.ConsecutivePollFailures > 0 && !o.LastPollNoDefinition && !o.LastPollRateLimited
}

// GetObservation returns a consistent snapshot of an endpoint's observation record and
// whether any observation exists for it. The returned value is a copy, so callers
// (the probe, ChainState) never see a half-updated record.
func (m *EndpointMonitor) GetObservation(endpointURL string) (EndpointObservation, bool) {
	m.obsMu.RLock()
	defer m.obsMu.RUnlock()
	o, ok := m.observations[endpointURL]
	// Compose the block triple from the single-source-of-truth tip store (lock order
	// obsMu → store lock). An endpoint can exist in the store (a relay-only tip) without a
	// poll-health entry, or vice versa — either presence makes the observation "exist".
	tip, tipOK := endpointtip.Default().Get(m.tipKey(endpointURL))
	if tipOK {
		o.LatestBlock = tip.Block
		o.ObservedAt = tip.ObservedAt
		o.Source = tip.Source
	}
	return o, ok || tipOK
}

// SnapshotObservations returns a copy of every endpoint's observation record under a single
// read lock. The per-chain ChainState (Topic C) pulls this on its recompute tick to compute
// consensus, so it acquires the monitor lock ONCE per cycle (not once per endpoint) and
// releases it before touching ChainState — keeping the two locks un-nested.
func (m *EndpointMonitor) SnapshotObservations() map[string]EndpointObservation {
	m.obsMu.RLock()
	defer m.obsMu.RUnlock()
	out := make(map[string]EndpointObservation, len(m.observations))
	for url, o := range m.observations {
		// Fill the block triple from the tip store (every relay-observed endpoint is also
		// registered in the map, so iterating the map covers both poll and relay tips).
		if tip, ok := endpointtip.Default().Get(m.tipKey(url)); ok {
			o.LatestBlock = tip.Block
			o.ObservedAt = tip.ObservedAt
			o.Source = tip.Source
		}
		out[url] = o
	}
	return out
}

// freshRelayTip reports the relay-harvested tip for an endpoint when it is fresh enough to
// suppress a dedicated poll (MAG-2159 Topic B / Pass 2 traffic gate). It returns
// (block, true) only when the latest observation is RELAY-sourced and younger than
// relayGateFreshness.
//
// The Source == Relay requirement is the gate's load-bearing invariant: a poll-sourced
// (or unknown) observation must NEVER suppress the next poll, or a single successful poll
// would throttle every subsequent poll until the window lapses — the tracker would
// self-throttle instead of being relay-driven. Only served traffic earns a skipped poll.
//
// The tracker forces a real poll after chaintracker.DefaultMaxRelaySkipsBeforePoll skips in a row, so
// the poll-health fields of a busy endpoint (LastSuccessfulPoll, ConsecutivePollFailures) are at most
// that many cycles old. The probe loop reads them.
//
// It returns the whole tip, not only the block, so the traffic gate can tell one relay answer from
// the next by its ObservedAt stamp when it counts relay-covered cycles (MAG-3986).
func (m *EndpointMonitor) freshRelayTip(endpointURL string, now time.Time) (endpointtip.Tip, bool) {
	// A relay reaches a url that is out of rotation through another provider that lists it, or as
	// the last chance. It replaces no poll there (ReviewRotation).
	if m.IsOutOfRotation(endpointURL) {
		return endpointtip.Tip{}, false
	}
	// Read the tip straight from the single-source-of-truth store (no obsMu needed — the
	// triple no longer lives in the observation map).
	tip, ok := endpointtip.Default().Get(m.tipKey(endpointURL))
	if !ok || tip.Source != endpointtip.SourceRelay || tip.Block <= 0 {
		return endpointtip.Tip{}, false
	}
	if now.Sub(tip.ObservedAt) > m.relayGateFreshness {
		return endpointtip.Tip{}, false // tip too stale: fall through to a real poll (the liveness floor)
	}
	return tip, true
}

// countRelayCoveredCycle records stall evidence for a tracker cycle the traffic gate skipped
// because a fresh relay answer from THIS pod already covered it (MAG-3986). It counts the cycle
// only when the relay did not go above the endpoint's highest block and is a NEWER answer than the
// last one counted — one relay answer that spans two poll cycles is one piece of evidence, not two.
func (m *EndpointMonitor) countRelayCoveredCycle(endpointURL string, gen uint64, tip endpointtip.Tip) {
	ceiling := m.answerCeilingNow()
	m.obsMu.Lock()
	defer m.obsMu.Unlock()
	if !m.acceptsLocked(endpointURL, gen) {
		return
	}
	o, exists := m.observations[endpointURL]
	if !exists || o.HighestBlockSeen <= 0 || !tip.ObservedAt.After(o.lastCountedRelayAt) {
		return
	}
	o.NoteAnsweredBlock(tip.Block, ceiling, tip.ObservedAt, true) // the same counting rule as a poll
	o.lastCountedRelayAt = tip.ObservedAt
	m.observations[endpointURL] = o
}

// acceptsLocked is the write gate every observation path shares: the monitor is not stopped, and
// the caller's generation is the url's live one. A callback from a removed or replaced tracker
// carries a stale generation and is dropped, so a late in-flight poll or relay can neither recreate
// a deleted record nor overwrite a fresh tracker's record for the same url. The generation must
// EXIST as well as match: a removed url has no entry, and requiring it rejects a stray gen==0
// instead of matching the absent-map default. Caller must hold obsMu.
func (m *EndpointMonitor) acceptsLocked(endpointURL string, gen uint64) bool {
	if m.stopped {
		return false
	}
	liveGen, ok := m.generations[endpointURL]
	return ok && liveGen == gen
}

// ResetStallCounters zeroes every endpoint's same-block counter, keeping the blocks seen and the
// time the highest one was reached: after a reset a url needs N fresh answers before it can be
// marked again, and the time its block has stood still is still true.
// The operator reset (/debug/reset-endpoint-health) calls it together with clearing head-stalled,
// so the next probe check does not re-add the reason from the evidence that was just discarded.
func (m *EndpointMonitor) ResetStallCounters() {
	m.obsMu.Lock()
	defer m.obsMu.Unlock()
	for url, o := range m.observations {
		o.SameBlockCycles = 0
		m.observations[url] = o
	}
}

// minStallCycles floors StallCycleThreshold so one or two odd answers never decide, even at the
// slowest poll divisor (MAG-3986, H10).
const minStallCycles = 3

// StallCycleThreshold is how many consecutive same-block cycles an endpoint must have answered
// before it can be marked head-stalled: 10 × the polls the tracker sends per block time, rounded
// up, floored at minStallCycles (MAG-3986, D20; stallCyclesFor).
//
// It is evidence that the url kept answering, not a measure of time. The tracker ticks every
// averageBlockTime / divisor, but never faster than MinPollInterval (400 ms) nor slower than
// chaintracker.BACKOFF_MAX_TIME (60 s), and with skipped cycles in between, so N cycles is about 10
// block times on some chains and half a block time on Bitcoin. The time half of the rule is
// StallGrace (MAG-5243).
func (m *EndpointMonitor) StallCycleThreshold() int {
	return m.stallCycles
}

// stallCyclesFor turns an already validated poll divisor (resolvePollDivisor) into the stall
// threshold: 10 × divisor cycles, rounded up, floored at minStallCycles. Where MinPollInterval holds
// the polls back, the divisor asks for more polls per block time than are sent, and the threshold
// follows the polls sent: counting the ones asked for would take longer than 10 block times.
func stallCyclesFor(averageBlockTime time.Duration, divisor float64) int {
	pollsPerBlockTime := min(divisor, float64(averageBlockTime)/float64(MinPollInterval))
	n := int(math.Ceil(10 * pollsPerBlockTime))
	if n < minStallCycles {
		return minStallCycles
	}
	return n
}

// The head-stall grace (MAG-5243): how long a url's highest block must stand still before the url
// can be marked. 6 block times: a trade between catching a stuck node soon and marking healthy ones.
// Block gaps are uneven, and when a gap runs past the grace every healthy url is past it together,
// so the first one to report the next block gets the others marked. Measured over 61 days of
// Bitcoin mainnet blocks, a gap over 5 block times came once a day, over 6 once in 3 days, over 7.5
// once, over 10 never. Never under 30 seconds, because 6 block times of a sub-second chain is
// shorter than the pauses a healthy node's head answer makes (up to 19 s seen on Solana).
const (
	stallGraceBlockTimes = 6
	minStallGrace        = 30 * time.Second
)

// StallGrace is how long an endpoint's highest block must have stood still before it can be marked
// head-stalled: stallGraceBlockTimes × the chain's average block time, floored at minStallGrace.
// One rule for every chain; it does not depend on the poll divisor or on the tracker tick.
func (m *EndpointMonitor) StallGrace() time.Duration {
	return stallGraceFor(m.averageBlockTime)
}

func stallGraceFor(averageBlockTime time.Duration) time.Duration {
	if grace := stallGraceBlockTimes * averageBlockTime; grace > minStallGrace {
		return grace
	}
	return minStallGrace
}

// tipKey builds this monitor's composite key into the shared endpointtip store. Keying
// by chain AND apiInterface AND url keeps a process-global store from colliding when two
// chains (or interfaces) reuse a url string.
func (m *EndpointMonitor) tipKey(endpointURL string) string {
	return endpointtip.Key(m.chainID, m.apiInterface, endpointURL)
}
