// Package chainstate provides the per-chain "current chain head" (tip) for the smart
// router (MAG-2160 / Topic C). It is built in-tree and replaces the three unreconciled
// "latest block" sources — the global ChainTracker, the relay-fed estimator, and the
// monotonic atomic.
//
// ChainState is a data-plane component: it observes (cheap monotonic + outlier-guarded
// writes from the relay-harvest and poll paths) and aggregates (a strict-majority consensus
// baseline it computes INTERNALLY by pulling per-endpoint observation snapshots). It never
// touches QoS or endpoint.Enabled, and nothing external writes its consensus — there is no
// SetMajorityBaseline API (T2, inverted: ChainState owns consensus; the probe is read-only).
//
// It exposes the read API for "what block is the chain at" (Topic C governing decision, D1/D4):
//   - GetLatestBlock / GetLatestBlockWithTime — the tip when TTL-fresh, else not-found (never a
//     stale value). Cache finalization, sync scoring, consistency, and the request seenBlock read this.
//   - GetLatestBlockAllowStale — the same tip but TTL-ignored (0 only if never observed), for archive
//     routing, which prefers a slightly-stale head to "unknown". Both self-heal via SetLatestBlock /
//     Recompute (grow under the outlier guard, re-adopt a lower block once stale), so neither can stay
//     stuck on a lie the way the retired bootstrap atomic could.
//
// Consensus is NOT a readable value — it is background machinery that corrects the tip at the
// band edges only (see Recompute): snap DOWN when the tip leads consensus by more than
// OutlierThreshold (an outlier/liar), pull UP when the tip trails consensus, otherwise leave the
// optimistic lead alone. The baseline therefore stays internal (consensusBaseline*); it was
// previously exported and read directly by sync scoring and cache finalization, which produced
// five disagreeing "latest block" ladders (Topic C F5).
package chainstate

import (
	"math"
	"math/bits"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultBucketWidth is the consensus clustering tolerance: observations whose blocks are
	// within this many blocks of each other are treated as agreeing on the tip. Compile-time
	// default (no per-chain runtime plumbing yet), not locked.
	DefaultBucketWidth int64 = 5
	// DefaultOutlierThreshold is the FALLBACK anti-lie / realignment distance, in blocks, used
	// only when a chain's average block time is unknown (avgBlockTime <= 0, e.g. a spec without
	// average_block_time) or a caller supplies a non-positive OutlierThreshold. With a known
	// block time, DefaultConfig derives a block-time-aware threshold instead — see
	// outlierThresholdForBlockTime. Kept at 100 so an unknown-cadence chain degrades to the
	// historical behavior, not to zero. Compile-time default, not locked.
	DefaultOutlierThreshold int64 = 100
	// OutlierTimeBudget is the wall-clock "poison tolerance" the outlier threshold targets in the
	// unclamped midrange: how far (in TIME) the optimistic tip may lead consensus before a write
	// is treated as a lie. The threshold is this budget expressed in BLOCKS (budget /
	// avgBlockTime), so the guard means the same thing in time across chains instead of the same
	// count of blocks — a fixed block count is ~100min of tolerance on a 60s chain but ~40s on a
	// 0.4s chain. 1200s keeps a 12s chain (Ethereum) at the historical 100 blocks. Not locked.
	OutlierTimeBudget = 1200 * time.Second
	// outlierFloorBlocks / outlierCeilBlocks clamp the derived threshold:
	//   - floor keeps slow chains above the ~10-20-block legitimate lead (staleness window in
	//     blocks ≈ DefaultStalenessMultiplier, plus a few blocks of propagation), so the guard
	//     never false-rejects an honest advance;
	//   - ceiling keeps fast chains from deriving an enormous threshold (e.g. ~3000 Solana slots)
	//     that would make the anti-lie guard meaningless. The ceiling is the primary fast-chain
	//     safety knob.
	outlierFloorBlocks int64 = 32
	outlierCeilBlocks  int64 = 512
	// DefaultStalenessMultiplier × avgBlockTime is the default staleness window / TTL when
	// derived from a chain's block time (D6). A multiplier on the block time, NOT a fixed
	// constant — compile-time default, not locked. This is the ONE source of truth for the
	// "fresh/alive horizon" concept: the probing package's per-endpoint liveness window
	// (probing.DefaultVerdictConfig) reuses it, so tuning the consensus freshness window here
	// moves the per-endpoint liveness horizon in lockstep (the two must not diverge).
	DefaultStalenessMultiplier = 10
	// minStalenessWindow floors the derived window so very fast chains still allow a usefully
	// wide consensus/freshness horizon, and is also the fallback when a caller supplies a
	// zero StalenessWindow (we never disable expiry — Finding 8).
	minStalenessWindow = 2 * time.Second
)

// The bound on Recompute's sole-voter pull-up (MAG-5080). A sole voter's head more than
// OutlierThreshold over the fresh tip is followed only if it is within the most blocks the chain
// could have made since the tip block was taken: OutlierThreshold plus the chain's margin, in blocks
// for each average block time from the spec since then (jumpBoundLocked). A head past that is an
// outlier. NoteAnswer drops such an answer, so it neither extends nor ends its url's run, and the
// pull-up never takes it, however often the url answers it. Under the bound the rule is MAG-4964's
// repeat: the url must have answered above the guard soleVoterJumpAnswers times in a row, with no
// answer at or below the guard between them, and the next consensus tick takes the tip up.
//
// The margin is per chain (soleVoterJumpMarginFor). A mainnet never runs anywhere near its spec's
// block rate times soleVoterJumpMargin, so a looser margin there would only let more wrong blocks in.
// The proof-of-work testnets in stormChains do: their difficulty rules let a miner make blocks far
// faster than the spec says, for hours. A bitcoin testnet storm made about 11,500 blocks in its first
// 3 h 20 min on a 600 s spec, close to 600 blocks per block time, and its block headers put about
// 1,650 blocks in its busiest ten minutes. Each pull-up starts the bound over from a tip up to one
// poll behind the head, so a storm is followed at every tick while it makes fewer than about the
// margin per block time, and a one-off burst of up to about 1.5 × the margin is taken within three
// block times: stormChainJumpMargin covers those storms, and soleVoterJumpMargin would leave the
// busiest stretch to the TTL. A load balancer's bad backend that answers an absurd block is far past
// either bound for as long as the chain lives.
//
// The bound stops protecting against a bad block within it. A backend on a sibling network about
// 1,400 blocks ahead of a 600 s mainnet fits once the tip block is about 1.4 block times old, which a
// quarter of a proof-of-work chain's block gaps outlast. Then only the repeat is left: behind a
// balancer that spreads requests, the good backend's answers at the tip end the run, so the bad
// backend must win two answers in a row; behind one that keeps the router's one HTTP/2 connection
// (MAG-4211) on that backend, nothing tells it from a storm. A longer run would make the first rarer
// on a slow chain, but it would also hold a storm back behind a balancer whose other backend is stuck
// at the tip: the freeze the pull-up exists to end.
//
// The pull-up never goes past the run's own answers: the voter's block can be a peer pod's
// observation (the fleet gate), which is not this url's answer. A run with an answer more than
// OutlierThreshold below an earlier one in the run is mixed: two backends answer the url, far
// apart, both above the guard, as in a block storm behind a balancer whose bad backend's block is
// within the bound. A mixed run takes the tip only to its lowest block: every answer of the run is
// at or above it, so one honest answer keeps the tip at or below the chain. The pull-up ends a
// mixed run, so the next one needs a run of its own. A run that is not mixed is one source
// climbing, and it takes the tip to its highest block, as a storm needs.
const (
	soleVoterJumpMargin  = 1000
	stormChainJumpMargin = 2000
	soleVoterJumpAnswers = 2
)

// stormChains are the chains, by spec index, whose block storms set stormChainJumpMargin: the
// proof-of-work testnets whose rules let a block that comes 20 minutes after the last be mined at the
// minimum difficulty, so a miner can make thousands of blocks in the time the spec gives a few. Every
// other chain takes soleVoterJumpMargin.
var stormChains = map[string]struct{}{
	"BTCT":  {}, // bitcoin testnet3: about 11,500 blocks in its first 3 h 20 min on 2026-11-04
	"BTCT4": {}, // bitcoin testnet4: the same 20-minute rule
	"BCHT":  {}, // bitcoin-cash testnet: about 80 blocks in five minutes on 2026-11-05
}

// soleVoterJumpMarginFor is the margin of chainID's sole-voter bound, in blocks per average block
// time: stormChainJumpMargin for a chain in stormChains, soleVoterJumpMargin for any other.
func soleVoterJumpMarginFor(chainID string) int64 {
	if _, ok := stormChains[chainID]; ok {
		return stormChainJumpMargin
	}
	return soleVoterJumpMargin
}

// BlockObservation is the minimal per-endpoint observation ChainState needs to compute
// consensus: which endpoint, what block, observed when. It is the decoupled subset of
// endpointstate.EndpointObservation — ChainState pulls these as snapshots (Recompute) and
// never imports the monitor, keeping the dependency arrow one-way and the consensus logic
// a pure, independently-testable function.
type BlockObservation struct {
	URL        string
	Block      int64
	ObservedAt time.Time
}

// Config holds the tunable consensus + freshness knobs. The consensus RULES (strict majority
// > 50%, minimum 2 agreeing, dedup by URL, fresh-only) are locked; these VALUES are
// compile-time defaults (MAG-2160 decisions log §2).
type Config struct {
	// BucketWidth: the consensus clustering tolerance — observations within this many blocks of
	// each other are treated as agreeing. Default DefaultBucketWidth.
	BucketWidth int64
	// OutlierThreshold: the anti-lie write guard and downward-realignment distance.
	// Default DefaultOutlierThreshold.
	OutlierThreshold int64
	// StalenessWindow: an observation participates in consensus only if now-ObservedAt <= this.
	// A zero value is replaced with minStalenessWindow at construction (expiry is never disabled).
	StalenessWindow time.Duration
	// TTL: GetLatestBlock (and the internal consensus baseline) report not-found once the value
	// is older than this (freshness, T4). Defaults to StalenessWindow when zero.
	TTL time.Duration
	// AverageBlockTime: the chain's average block time from its spec, which bounds how far a sole
	// voter can move the tip (jumpBoundLocked, MAG-5080). DefaultConfig sets it; a zero value is
	// replaced with StalenessWindow/DefaultStalenessMultiplier at construction, the block time that
	// StalenessWindow derives from.
	AverageBlockTime time.Duration
	// OnRegression, if set, is called once each time the tip moves DOWN — the chain's block
	// number went backwards (MAG-4153). reason is one of the Regression* constants. It runs
	// AFTER the ChainState lock is released, so it may read this ChainState back; it must not
	// block, because it runs on the observation and recompute paths. Reset() does not report:
	// that is an operator clearing state, not the chain moving.
	OnRegression func(from, to int64, reason string)
}

// Regression reasons passed to Config.OnRegression: the only three ways the tip moves down.
const (
	// RegressionReasonConsensus — Recompute snapped the tip down to the majority baseline
	// because it led it by more than OutlierThreshold: a poisoned tip, or a chain revert the
	// majority of endpoints already agree on.
	RegressionReasonConsensus = "consensus"
	// RegressionReasonStaleTip — nothing re-confirmed the tip for a TTL, and a fresh lower
	// observation was re-adopted: every endpoint now reports below what this chain last saw.
	RegressionReasonStaleTip = "stale_tip"
	// RegressionReasonUnconfirmedStart — the tip was taken with no guard to check it against (the
	// first observation, or one over a stale tip) and had not advanced since, and a url answered far
	// below it with a head that moved forward: a load balancer's bad backend answered first
	// (MAG-5450).
	RegressionReasonUnconfirmedStart = "unconfirmed_start"
)

// outlierThresholdForBlockTime derives the anti-lie / realignment threshold (in blocks) from a
// chain's average block time: clamp(round(OutlierTimeBudget / avgBlockTime), floor, ceiling).
// The threshold is denominated in blocks but the quantity it must bound (how long the optimistic
// tip may lead consensus) is denominated in time, so a fixed block count means inconsistent time
// semantics per chain; dividing a wall-clock budget by the block time fixes that. A non-positive
// block time falls back to the fixed DefaultOutlierThreshold (historical behavior, never zero).
//
// Note: OutlierTimeBudget / avgBlockTime is a ratio of two time.Durations (both int64 ns), i.e.
// a dimensionless block count; the round-half-up is done on the underlying nanoseconds.
func outlierThresholdForBlockTime(averageBlockTime time.Duration) int64 {
	if averageBlockTime <= 0 {
		return DefaultOutlierThreshold
	}
	bt := int64(averageBlockTime)
	blocks := (int64(OutlierTimeBudget) + bt/2) / bt // round to nearest block
	if blocks < outlierFloorBlocks {
		return outlierFloorBlocks
	}
	if blocks > outlierCeilBlocks {
		return outlierCeilBlocks
	}
	return blocks
}

// StalenessWindow is the ONE derivation of the "fresh/alive horizon" from a chain's average block
// time: max(DefaultStalenessMultiplier × avgBlockTime, minStalenessWindow). Every consumer of the
// concept reads it — the consensus window / tip TTL (DefaultConfig) and the per-endpoint tip's
// staleness backstop (endpointtip, fed via the monitor) use it directly, and the probe's liveness
// horizon (probing.DefaultVerdictConfig) composes it with its own wider floor (max(StalenessWindow,
// minProbeStaleness)) — so tuning the derivation here moves all of them in lockstep. A non-positive
// block time falls back to the floor.
func StalenessWindow(averageBlockTime time.Duration) time.Duration {
	return max(time.Duration(DefaultStalenessMultiplier)*averageBlockTime, minStalenessWindow)
}

// DefaultConfig derives the freshness/consensus window AND the outlier threshold from a chain's
// average block time (D6): StalenessWindow = TTL = StalenessWindow(avgBlockTime); OutlierThreshold
// = clamp(OutlierTimeBudget / avgBlockTime, floor, ceiling). BucketWidth stays a block-count
// constant (clustering tolerance is intrinsically in blocks, not time).
func DefaultConfig(averageBlockTime time.Duration) Config {
	window := StalenessWindow(averageBlockTime)
	return Config{
		BucketWidth:      DefaultBucketWidth,
		OutlierThreshold: outlierThresholdForBlockTime(averageBlockTime),
		StalenessWindow:  window,
		TTL:              window,
		AverageBlockTime: averageBlockTime,
	}
}

// ChainState is the per-chain tip. One instance per RPCSmartRouterServer (per chain interface).
type ChainState struct {
	chainID string
	cfg     Config
	// jumpMargin is this chain's sole-voter bound margin, in blocks per average block time
	// (soleVoterJumpMarginFor). Set once at construction and never reassigned.
	jumpMargin int64
	// now is the BASE clock; time.Now in production, overridable in tests for deterministic TTL /
	// staleness. Set once at construction and never reassigned, so it is read without the lock.
	now func() time.Time
	// warpOffset is a debug-only forward shift added on top of `now` (see effectiveNow). It exists
	// so the /debug/time-warp HTTP hook can age this chain's TTL/staleness/consensus windows the
	// same way it ages the provider-optimizer clock (MAG-2307) — without it the warp never reached
	// ChainState and per-chain expiry could only be exercised by waiting real time. Atomic, so it is
	// read lock-free in effectiveNow and written lock-free by SetDebugClockOffset. Zero in production
	// (only the debug handler ever stores a non-zero value), so it is a no-op on the relay hot path.
	warpOffset atomic.Int64 // nanoseconds

	mu          sync.RWMutex
	latestBlock int64 // observed tip; raised by SetLatestBlock, lowered only by Recompute's realign or SetLatestBlock's stale-tip re-adoption
	// lastObservedAt is the wall-clock of the last ACCEPTED observation of the current tip,
	// refreshed even when the block is unchanged (an equal-block confirmation re-proves the tip
	// is live). TTL freshness is measured from this, so a stable-but-confirmed tip does not
	// expire while endpoints keep reporting it (Finding 4).
	lastObservedAt time.Time
	// latestSince is the ESTABLISHMENT timestamp for the tip, mirroring baselineSince for the
	// baseline: when the current tip BLOCK first became the tip. It is preserved across
	// equal-block confirmations and reset whenever the block VALUE changes (advance, stale-tip
	// downward re-adoption, or either direction of Recompute's edge correction). Sync scoring
	// measures "how long ago did this become the tip" from here — using lastObservedAt instead
	// would report ~0 lag forever, since every confirming observation refreshes it.
	latestSince time.Time
	// rejectedSince is when SetLatestBlock's no-baseline guard first rejected a block more than
	// OutlierThreshold above the CURRENT tip (MAG-4964). Read it through rejectedSinceLocked, which
	// drops a stamp older than latestSince (that rejection was against a tip that has since moved)
	// or older than StalenessWindow (that rejection has aged out, as the answer it rejected has).
	// Recompute compares it with a sole voter's endpointtip stamp to tell a head the endpoint keeps
	// answering (a block storm) from one it answered once (a glitch).
	rejectedSince time.Time
	// jumpRuns holds, per url, the run of answers that url has given above the fresh-tip guard
	// (more than OutlierThreshold over the tip) and within the bound (jumpBoundLocked), fed by
	// NoteAnswer (MAG-5080). Recompute follows a sole voter's jump only once its url's run is
	// soleVoterJumpAnswers long, and a voter's that has peers only once such a run has also risen after
	// the tip lost its voucher (MAG-4632). An answer at or below the guard deletes the url's entry and Recompute
	// drops an entry with no answer for a StalenessWindow, so the map holds only urls that answered
	// above the guard lately, however many urls come and go.
	jumpRuns map[string]jumpRun
	// provisional is true while the tip is a block SetLatestBlock took with no guard to check it
	// against — the first observation, or one over a stale tip with no baseline — and the tip has not
	// advanced since (MAG-5450). A load balancer's bad backend may have given it, and its repeats would
	// keep it fresh for ever while the url's tip store drops the good backend's lower answers. While it
	// holds, NoteAnswer replaces the tip with a url's head far below it once that head moves forward and
	// the tip has gone provisionalFallBlockTimes block times without advancing (fallRuns). Any guarded
	// advance, every tip Recompute sets, and a fresh majority baseline clear it.
	provisional bool
	// fallRuns holds, per url, the run of answers that url has given more than OutlierThreshold below
	// a provisional tip, fed by NoteAnswer (MAG-5450). Empty whenever the tip is not provisional.
	fallRuns map[string]fallRun
	// initialized is a STICKY flag: true once any positive observation has ever been accepted.
	// SetLatestBlock reads it to know whether a REFERENCE exists to guard the next observation
	// against — the very first observation has none, which is why no anti-lie check can fire on it.
	// It also separates a genuine cold start from a tip that has merely gone stale by TTL (Finding
	// 1): both report (0, false) to readers, but only the latter has a value worth healing. Ordinary
	// staleness never reverts it; only Reset() clears it back to false.
	initialized bool
	baseline    int64 // last computed strict-majority consensus baseline (valid iff hasBaseline)
	hasBaseline bool  // whether a fresh majority existed at the last Recompute
	// baselineAt is the TTL-freshness timestamp: refreshed on EVERY Recompute that confirms a
	// majority (even at an unchanged block), exactly like lastObservedAt refreshes the tip. It
	// answers "is consensus still being actively computed" and gates consensusBaseline's TTL.
	baselineAt time.Time
	// baselineSince is the ESTABLISHMENT timestamp: when the current baseline BLOCK first became
	// the consensus, preserved across confirming Recomputes while the block is unchanged and reset
	// only when the block changes (forward advance OR downward reorg). It is what sync-lag is
	// measured from ("how long ago did this become the tip"), so a baseline stuck at N accrues real
	// first-block lag instead of looking forever-fresh. Distinct from baselineAt (Finding 3).
	baselineSince time.Time
}

// jumpRun is one url's run of answers above the fresh-tip guard (see ChainState.jumpRuns). lastAt is
// on the real base clock, like every stored ChainState timestamp.
type jumpRun struct {
	answers int       // answers in the run
	low     int64     // the lowest block answered in the run
	high    int64     // the highest block answered in the run
	mixed   bool      // an answer came more than OutlierThreshold below the run's highest before it
	lastAt  time.Time // when its latest answer came
	// lastRiseAt is when the run last answered a block above every earlier answer of it: the url's
	// head went up. Zero for a run that never rose, such as a url repeating one block. Recompute
	// follows a voter that has peers only on a rise that came after the tip lost its voucher
	// (climbingVoterLocked, MAG-4632).
	lastRiseAt time.Time
}

// provisionalFallBlockTimes is how many block times a provisional tip must go without advancing before
// a url's head far below it can take its place (noteFallLocked, MAG-5450). The block time is the one
// StalenessWindow derives from: StalenessWindow / DefaultStalenessMultiplier. An honest first answer
// advances under the guard within about one block time, so three leave room for the chain's own gaps;
// an absurd block never advances, so it gives way about three block times after it was taken, inside
// the one StalenessWindow the ticket allows.
const provisionalFallBlockTimes = 3

// fallRun is one url's run of answers far below a provisional tip (see ChainState.fallRuns).
// lastAt is on the real base clock, like every stored ChainState timestamp.
type fallRun struct {
	firstBlock int64     // the run's first answer, which a later answer must move past
	lastAt     time.Time // when its latest answer came
}

// New builds a ChainState with the production clock. Zero-valued Config fields fall back to
// defaults; a zero StalenessWindow becomes minStalenessWindow (expiry is never disabled).
func New(chainID string, cfg Config) *ChainState {
	return NewWithClock(chainID, cfg, time.Now)
}

// NewWithClock is New with an injectable clock, for deterministic TTL/staleness tests.
func NewWithClock(chainID string, cfg Config, clock func() time.Time) *ChainState {
	if cfg.BucketWidth <= 0 {
		cfg.BucketWidth = DefaultBucketWidth
	}
	if cfg.OutlierThreshold <= 0 {
		cfg.OutlierThreshold = DefaultOutlierThreshold
	}
	if cfg.StalenessWindow <= 0 {
		cfg.StalenessWindow = minStalenessWindow
	}
	if cfg.TTL <= 0 {
		cfg.TTL = cfg.StalenessWindow
	}
	if cfg.AverageBlockTime <= 0 {
		cfg.AverageBlockTime = cfg.StalenessWindow / DefaultStalenessMultiplier
	}
	if clock == nil {
		clock = time.Now
	}
	return &ChainState{chainID: chainID, cfg: cfg, now: clock, jumpMargin: soleVoterJumpMarginFor(chainID)}
}

// warpOffsetDuration is the current debug warp offset as a Duration (0 in production). Split out so
// effectiveNow and the "store real / compare warped" split in SetLatestBlock and Recompute read the
// same lock-free value.
func (cs *ChainState) warpOffsetDuration() time.Duration {
	return time.Duration(cs.warpOffset.Load())
}

// effectiveNow is the clock every TTL/staleness/consensus COMPARISON uses: the base clock plus the
// debug warp offset. In production the offset is always zero, so this is exactly the base clock;
// under the debug ChainState time-warp it shifts forward so a warp ages this chain's windows without
// waiting real time (MAG-2307). It is used ONLY to EVALUATE freshness — stored timestamps
// (lastObservedAt / baselineAt / baselineSince) always use the real base clock cs.now(), so clearing
// the warp can never leave a future-dated timestamp that reads as artificially fresh (MAG-2307
// review). The atomic load is lock-free, matching the base clock's no-lock read contract.
func (cs *ChainState) effectiveNow() time.Time {
	return cs.now().Add(cs.warpOffsetDuration())
}

// SetDebugClockOffset shifts this chain's effective clock forward by d, aging its TTL/staleness/
// consensus windows without waiting real time. Debug-only: driven by the dedicated
// /debug/chain-state-time-warp endpoint, which is INDEPENDENT of /debug/time-warp (the optimizer/QoS
// clock) so a routine QoS warp-then-reset never disturbs ChainState. It changes only freshness
// EVALUATION (effectiveNow), never a stored timestamp. Not reachable from any relay path. The write
// is atomic and takes no lock, so it is safe to call concurrently with live reads.
func (cs *ChainState) SetDebugClockOffset(d time.Duration) {
	cs.warpOffset.Store(int64(d))
}

// Reset clears all observed state — the tip, the consensus baseline, the sticky initialized flag,
// and every establishment/freshness timestamp — returning the ChainState to its genuine cold-start
// condition (as if freshly constructed). The config, base clock, and debug warp offset are left
// untouched (the warp is cleared separately via SetDebugClockOffset(0)).
//
// This is the operator big-hammer for a poisoned tip. The tip self-heals on its own — Recompute
// snaps an out-of-band tip down and stale-tip re-adoption pulls a frozen one down within one TTL —
// but a WITHIN-BAND lie (a reporter walking the tip up in sub-OutlierThreshold steps, kept fresh by
// its own traffic) has no automatic downward path, and neither does a cold-start lie that no url
// answers below (MAG-5450) before any peer forms a baseline. Reset is the only way to drop such a
// value immediately rather than waiting for the liar to stop and a TTL to expire. Debug-only: reached from /debug/reset-all and
// /debug/reset-scores, never from a relay path.
//
// Know one consequence before pulling it: clearing the tip also blanks GetLatestBlockAllowStale, so
// archive routing loses its last-known head and force-archives EVERY concrete-block request (the
// conservative answer to an unknown head, archive_parser_rule.go) until the next observation lands —
// roughly half a block time on a polling pod. Correct, but briefly expensive on the archive pool.
func (cs *ChainState) Reset() {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	cs.latestBlock = 0
	cs.lastObservedAt = time.Time{}
	cs.latestSince = time.Time{}
	cs.rejectedSince = time.Time{}
	cs.jumpRuns = nil
	cs.provisional = false
	cs.fallRuns = nil
	cs.initialized = false
	cs.baseline = 0
	cs.hasBaseline = false
	cs.baselineAt = time.Time{}
	cs.baselineSince = time.Time{}
}

// SetLatestBlock is the cheap per-observation write the relay-harvest and poll paths call. It
// raises the tip monotonically and guards against an anti-lie outlier:
//   - a block below a FRESH tip is ignored (monotonic; a live tip only goes DOWN via Recompute's
//     downward realignment). Once the tip has gone STALE by TTL, a fresh lower observation
//     re-adopts the tip downward: a stale tip already reports (0, false) to every consumer, so
//     adopting a live lower value strictly improves information — without this, a no-baseline
//     pod poisoned by one bogus high block could never recover (every honest block sits below
//     the lie forever),
//   - a block EQUAL to the current tip is not an advance but DOES refresh freshness — it re-proves
//     the tip is live, so TTL is measured from the latest confirmation, not the first sighting
//     (Finding 4),
//   - when a consensus baseline exists, a block more than OutlierThreshold above it is rejected
//     as implausible (a single lying/buggy endpoint cannot poison the tip on a 3+-endpoint pod),
//   - without a baseline (1-2 endpoint pods never form one — min-2 rule), the same guard anchors
//     on the FRESH tip instead: within one TTL (≈ DefaultStalenessMultiplier block times) the
//     chain cannot plausibly advance more than OutlierThreshold (≥ outlierFloorBlocks) blocks,
//     so a bigger jump over a live tip is a lie/glitch. A STALE tip does not anchor the guard —
//     after an idle gap the real head may legitimately be far ahead. A PERSISTENT liar walking
//     the tip up in sub-threshold steps remains undetectable without peers; the guard defends
//     against transient lies/glitches, and the stale-tip re-adoption above bounds a successful
//     poisoning of THIS tip to ~one TTL instead of the process lifetime. The plausibility premise
//     fails in a block storm (a bitcoin testnet made 80 blocks in five minutes), so on an interface
//     with ONE voter Recompute pulls the tip up to a rejected head once that endpoint has kept
//     answering above the guard, if the head is within the most blocks the chain could have made
//     since the tip was taken (MAG-4964, MAG-5080); with two or more voters the head waits for a
//     majority, for the tip to go a TTL unconfirmed, or for a TTL (at least 30 s) in which nothing
//     vouched for the tip while the voter went on climbing (the climbing-voter case of Recompute,
//     MAG-4632).
//
// Caveat: the guard cannot fire on the VERY FIRST observation (no reference exists yet), nor on one
// over a stale tip with no baseline, so a lie there is accepted, and the tip is provisional
// (MAG-5450). The stale-tip re-adoption above drops it within one TTL only if nothing confirms it,
// and a load balancer's bad backend keeps confirming its own block while the url's tip store drops
// the good backend's lower answers. So while the tip is provisional, NoteAnswer makes a url's head
// more than OutlierThreshold below it the tip once that head moves forward and the tip has gone
// provisionalFallBlockTimes block times without advancing — about three block times after the lie
// was taken — and on a pod that forms a baseline Recompute snaps the lie back. What remains: a lie
// that advances like a chain, or one no url answers below, holds until the tip goes a TTL
// unconfirmed or an operator resets it. No consumer keeps a separate monotonic-max copy of this
// value: the rpcsmartrouter bootstrap atomic, which turned a cold-start lie into a process-lifetime
// one, is retired (T3), and every reader goes through this tip. Do not reintroduce a ratcheting
// mirror of it without its own downward path.
//
// Returns the resulting tip, the time it was last confirmed, and whether this call moved the tip
// UP. advanced is not an accept/reject signal: equal-block confirmations, downward re-adoptions,
// and rejected observations all return false. The OnTipObservation hook discards it;
// adoptSharedStateTip logs it as `tip_advanced` and separately compares the resulting tip with the
// positive peer input to determine whether that value was taken; package tests assert guard
// behaviour through it.
func (cs *ChainState) SetLatestBlock(block int64) (latest int64, at time.Time, advanced bool) {
	// Registered BEFORE the unlock defer, so it runs AFTER it (defers are LIFO): the regression
	// hook is never called under the lock.
	var regressedFrom int64
	defer func() {
		if regressedFrom > 0 {
			cs.reportRegression(regressedFrom, latest, RegressionReasonStaleTip)
		}
	}()
	cs.mu.Lock()
	defer cs.mu.Unlock()
	latest, at, advanced, regressedFrom = cs.setLatestBlockLocked(block, cs.now())
	return latest, at, advanced
}

// setLatestBlockLocked is SetLatestBlock's body, for a caller that already holds cs.mu (NoteAnswer
// too). nowReal is the real base clock. Besides SetLatestBlock's results it returns the tip a
// stale-tip re-adoption moved down from (0 if none), which the caller must report through
// reportRegression after releasing the lock.
func (cs *ChainState) setLatestBlockLocked(block int64, nowReal time.Time) (latest int64, at time.Time, advanced bool, regressedFrom int64) {
	if block <= 0 {
		return cs.latestBlock, cs.lastObservedAt, false, 0
	}
	// Freshness is EVALUATED against the warped clock, but the stored lastObservedAt uses the real
	// base clock — a debug warp must never write a future-dated timestamp that reads as artificially
	// fresh once the warp is cleared (real - future = negative age; MAG-2307 review).
	_, tipFresh := cs.freshLatestLocked(nowReal.Add(cs.warpOffsetDuration()))
	if cs.initialized {
		if block < cs.latestBlock {
			if tipFresh {
				return cs.latestBlock, cs.lastObservedAt, false, 0
			}
			// Stale-tip downward re-adoption (self-heal from a poisoned/frozen tip).
			regressedFrom = cs.latestBlock
			cs.latestBlock = block
			cs.lastObservedAt = nowReal
			cs.latestSince = nowReal // the tip block CHANGED — re-establish its age
			cs.setProvisionalLocked(false)
			return cs.latestBlock, cs.lastObservedAt, false, regressedFrom
		}
		if block == cs.latestBlock {
			cs.lastObservedAt = nowReal // equal-block confirmation refreshes freshness (Finding 4)
			return cs.latestBlock, cs.lastObservedAt, false, 0
		}
	}
	// block > latestBlock, or the very first observation.
	if cs.hasBaseline {
		if block > cs.baseline+cs.cfg.OutlierThreshold {
			return cs.latestBlock, cs.lastObservedAt, false, 0
		}
	} else if cs.initialized && tipFresh && block > cs.latestBlock+cs.cfg.OutlierThreshold {
		// No-baseline anti-lie guard, anchored on the fresh tip (see doc block above). Stamp the first
		// rejection against this tip: Recompute follows a sole endpoint that answers past it (MAG-4964).
		if cs.rejectedSinceLocked(nowReal.Add(cs.warpOffsetDuration())).IsZero() {
			cs.rejectedSince = nowReal
		}
		return cs.latestBlock, cs.lastObservedAt, false, 0
	}
	// With no baseline and no fresh tip (the first observation, or one over a stale tip) nothing
	// checked this block, so it is provisional until the tip advances under a guard (MAG-5450).
	cs.setProvisionalLocked(!cs.hasBaseline && !(cs.initialized && tipFresh))
	cs.latestBlock = block
	cs.lastObservedAt = nowReal
	cs.latestSince = nowReal // advance (or first observation) — the tip block CHANGED
	cs.initialized = true
	return cs.latestBlock, cs.lastObservedAt, true, 0
}

// setProvisionalLocked records whether the tip that is being set is provisional (see
// ChainState.provisional). Every caller is changing the tip, so the fall runs, counted against the
// tip being replaced, are dropped either way. The caller holds cs.mu.
func (cs *ChainState) setProvisionalLocked(provisional bool) {
	cs.provisional = provisional
	cs.fallRuns = nil
}

// NoteAnswer takes one block a url answered this router with first-hand: a poll it answered, or a
// relay whose reply carried its head, whatever the url's own tip store then did with the block
// (MAG-5080). The router calls it after the OnTipObservation feed for the same answer, and never
// for a peer pod's observation or a copy of the tip, which are not answers. It does two things:
//   - an answer at or above the tip and at most OutlierThreshold over it is taken as SetLatestBlock
//     takes it. The tip store keeps a url's highest block and drops lower answers as stragglers, so
//     once a load balancer's bad backend has put an absurd block there, the good backend's answers
//     never reach SetLatestBlock. Without this the tip goes stale, the fresh-tip guard switches off,
//     and the next absurd answer becomes the tip directly;
//   - it keeps the url's run of answers above the guard (jumpRuns), which Recompute's sole-voter
//     pull-up requires, with the run's lowest and highest block and whether it is mixed, which set
//     how far that pull-up goes. An answer above the guard and within the bound (jumpBoundLocked)
//     extends the run; an answer above the bound is an outlier and is dropped, leaving the run as it
//     was; any other answer ends it;
//   - while the tip is provisional (MAG-5450), it keeps the url's run of answers more than
//     OutlierThreshold below the tip (fallRuns), and makes the url's head the tip once it has moved
//     forward and the tip has gone provisionalFallBlockTimes block times without advancing
//     (noteFallLocked). That is the good backend answering, when the bad one answered first.
//
// Returns whether the tip moved up.
func (cs *ChainState) NoteAnswer(url string, block int64) (advanced bool) {
	if block <= 0 {
		return false
	}
	// Same ordering as SetLatestBlock: registered before the unlock defer, so the hook runs after it.
	var regressedFrom, regressedTo int64
	defer func() {
		if regressedFrom > 0 {
			cs.reportRegression(regressedFrom, regressedTo, RegressionReasonUnconfirmedStart)
		}
	}()
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if !cs.initialized {
		return false // no tip yet, so no guard to answer above
	}
	nowReal := cs.now()
	if block > cs.latestBlock+cs.cfg.OutlierThreshold {
		evalNow := nowReal.Add(cs.warpOffsetDuration())
		if block > cs.jumpBoundLocked(evalNow) {
			return false // more blocks than the chain could have made since the tip was taken
		}
		run := cs.jumpRuns[url]
		// A run with no answer for a StalenessWindow has ended, as the url's vote has aged out.
		if run.answers == 0 || evalNow.Sub(run.lastAt) > cs.cfg.StalenessWindow {
			run = jumpRun{}
		}
		if run.answers > 0 && block < run.high-cs.cfg.OutlierThreshold {
			run.mixed = true // far below an answer the run already had: a second backend
		}
		if run.answers > 0 && block > run.high {
			run.lastRiseAt = nowReal // above every earlier answer of the run: the url's head went up
		}
		run.answers++
		run.lastAt = nowReal
		if run.low == 0 || block < run.low {
			run.low = block
		}
		run.high = max(run.high, block)
		if cs.jumpRuns == nil {
			cs.jumpRuns = make(map[string]jumpRun)
		}
		cs.jumpRuns[url] = run
		return false
	}
	delete(cs.jumpRuns, url)
	if block < cs.latestBlock {
		if cs.provisional && block < cs.latestBlock-cs.cfg.OutlierThreshold {
			if replaced := cs.noteFallLocked(url, block, nowReal); replaced > 0 {
				regressedFrom, regressedTo = replaced, block
			}
		}
		return false
	}
	// block is in [tip, tip+OutlierThreshold], so this never moves the tip down: no regression to report.
	_, _, advanced, _ = cs.setLatestBlockLocked(block, nowReal)
	return advanced
}

// noteFallLocked takes one of url's answers more than OutlierThreshold below a provisional tip
// (MAG-5450). It keeps url's run of such answers and, once an answer is above the run's first and the
// tip has gone provisionalFallBlockTimes block times without advancing, makes that answer the tip and
// returns the tip it replaced; otherwise it returns 0.
//
// Moving forward is what tells the good backend from a stuck one: a chain's head advances, and
// neither a stuck backend nor the absurd block the tip came from does. Without that a backend stuck
// far behind would take the tip from an honest first answer. A run with no answer for a
// StalenessWindow has ended, as the url's vote has aged out, and an answer more than OutlierThreshold
// past the run's first starts it over: the guard's own premise is that the chain cannot move that far
// between two looks, and a node catching up from far behind does. A lower answer keeps the run alive
// but never moves its first.
//
// Moving forward does not tell the good backend from a url that lags far behind and still advances, as
// a node syncing at about chain speed does. What does is the tip itself: an honest first answer
// advances under the guard about one block time after it was taken, which ends provisional, and an
// absurd block never advances. So the answer takes the tip only once the tip is
// provisionalFallBlockTimes block times old. The caller holds cs.mu.
func (cs *ChainState) noteFallLocked(url string, block int64, nowReal time.Time) (replaced int64) {
	run, ok := cs.fallRuns[url]
	if !ok || nowReal.Add(cs.warpOffsetDuration()).Sub(run.lastAt) > cs.cfg.StalenessWindow ||
		block > run.firstBlock+cs.cfg.OutlierThreshold {
		run = fallRun{firstBlock: block}
	}
	run.lastAt = nowReal
	tipAge := nowReal.Add(cs.warpOffsetDuration()).Sub(cs.latestSince)
	if block > run.firstBlock && tipAge >= cs.cfg.StalenessWindow*provisionalFallBlockTimes/DefaultStalenessMultiplier {
		replaced = cs.latestBlock
		cs.latestBlock = block
		cs.lastObservedAt = nowReal
		cs.latestSince = nowReal
		cs.setProvisionalLocked(false)
		return replaced
	}
	if cs.fallRuns == nil {
		cs.fallRuns = make(map[string]fallRun)
	}
	cs.fallRuns[url] = run
	return 0
}

// GetLatestBlock returns THE tip — the one answer to "what block is the chain at" — and whether
// it is known AND fresh (TTL). A stale tip (no accepted observation within TTL) reports (0, false)
// rather than freezing a dead value (T4). It grows optimistically from accepted observations and
// is corrected at the band edges by Recompute, so it is anti-lie-guarded on both sides: a liar
// cannot push it more than OutlierThreshold above consensus, and it cannot lag consensus.
func (cs *ChainState) GetLatestBlock() (int64, bool) {
	cs.mu.RLock()
	defer cs.mu.RUnlock()
	return cs.freshLatestLocked(cs.effectiveNow())
}

// GetLatestBlockAllowStale returns the current tip value IGNORING TTL freshness — the last accepted,
// self-healing observation (0 if none yet). It is for lenient readers (archive routing) that
// prefer a slightly-stale head over an "unknown" that would force every request to the archive
// pool. The tip still self-heals: SetLatestBlock grows it under the outlier guard and re-adopts a
// lower block once stale, so this can lag but cannot stay stuck on a lie (unlike the retired
// bootstrap atomic). Freshness-sensitive readers (cache finalization) use GetLatestBlock instead.
func (cs *ChainState) GetLatestBlockAllowStale() int64 {
	cs.mu.RLock()
	defer cs.mu.RUnlock()
	return cs.latestBlock
}

// GetCheckedLatestBlock is GetLatestBlock for a reader that takes the tip as proof against a url:
// it also reports (0, false) while the tip is provisional (MAG-4632). A provisional tip is a block
// taken with no guard to check it against, the first answer of a pod or one over a stale tip with no
// baseline, and it has not advanced since: a url that answered a wrong block first gave it. The
// head-stall step marks a url behind the tip, so on such a tip it would mark the honest urls below a
// wrong one. Readers that only need the best head known keep GetLatestBlock.
func (cs *ChainState) GetCheckedLatestBlock() (int64, bool) {
	cs.mu.RLock()
	defer cs.mu.RUnlock()
	if cs.provisional {
		return 0, false
	}
	return cs.freshLatestLocked(cs.effectiveNow())
}

// GetLatestBlockWithTime is GetLatestBlock plus the wall-clock at which the current tip BLOCK was
// ESTABLISHED (latestSince), returned atomically under one lock. Consumers that compute a
// time-based sync lag (the provider optimizer's sync dimension, the probe cycle) measure "how long
// ago did this become the tip" from this timestamp, so it must reflect the tip's true age rather
// than the last confirming observation. Freshness (TTL) is still measured from lastObservedAt,
// which every confirmation refreshes; the two are deliberately distinct (mirrors Finding 3's
// baselineAt/baselineSince split, which this replaces for sync scoring).
func (cs *ChainState) GetLatestBlockWithTime() (block int64, at time.Time, ok bool) {
	cs.mu.RLock()
	defer cs.mu.RUnlock()
	// effectiveNow (not now) so a /debug/time-warp ages this getter's freshness like every other
	// TTL read (MAG-2307); production offset is 0, so this is the base clock on the hot path.
	block, ok = cs.freshLatestLocked(cs.effectiveNow())
	if !ok {
		return 0, time.Time{}, false
	}
	return block, cs.latestSince, true
}

// consensusBaseline returns the strict-majority CONSENSUS baseline and whether it is known AND
// fresh (TTL). It reports (0, false) when no fresh majority existed at the last Recompute, or when
// that baseline has since aged past TTL.
//
// INTERNAL (D4): the baseline is machinery for correcting the tip, not a value consumers read.
// It was exported until Topic C T1; every former reader (sync scoring, cache finalization, the
// probe cycle) now reads the tip, which Recompute keeps inside the consensus band.
func (cs *ChainState) consensusBaseline() (int64, bool) {
	block, _, ok := cs.consensusBaselineWithTime()
	return block, ok
}

// consensusBaselineWithTime is consensusBaseline plus the wall-clock at which the current
// baseline BLOCK was ESTABLISHED (baselineSince), returned atomically under one lock. Freshness
// (TTL) is measured from baselineAt, which every confirming Recompute refreshes; the two are
// deliberately distinct (Finding 3).
func (cs *ChainState) consensusBaselineWithTime() (block int64, at time.Time, ok bool) {
	cs.mu.RLock()
	defer cs.mu.RUnlock()
	return cs.freshBaselineLocked(cs.effectiveNow())
}

// freshBaselineLocked returns the consensus baseline, its establishment time (baselineSince), and
// whether a fresh (TTL) strict-majority baseline currently exists, evaluated against the supplied
// clock. It mirrors freshLatestLocked for the consensus baseline; the caller holds cs.mu. Sharing
// it keeps consensusBaselineWithTime and DebugSnapshot's BaselineFresh from drifting apart.
func (cs *ChainState) freshBaselineLocked(now time.Time) (int64, time.Time, bool) {
	if !cs.hasBaseline || cs.baseline <= 0 {
		return 0, time.Time{}, false
	}
	if cs.cfg.TTL > 0 && now.Sub(cs.baselineAt) > cs.cfg.TTL {
		return 0, time.Time{}, false
	}
	return cs.baseline, cs.baselineSince, true
}

// ConsensusBucketWidth returns the clustering tolerance (in blocks) used to form the consensus
// baseline. The winning cluster spans at most this many blocks, so an endpoint within
// BucketWidth of the baseline is by definition inside the agreeing cluster — sync-gap consumers
// use this to avoid charging an in-consensus endpoint a (bounded) gap when the baseline is the
// cluster's most-advanced block (PR #143). It is an immutable config value, so no lock is taken.
func (cs *ChainState) ConsensusBucketWidth() int64 {
	return cs.cfg.BucketWidth
}

// Initialized reports whether ChainState has ever accepted a positive observation. It is sticky
// within a lifetime — ordinary staleness never reverts it, only Reset() clears it — so a caller can
// distinguish a genuine cold start (no value has ever existed) from a tip that has merely gone stale
// by TTL (a real value exists but must not be served frozen, Finding 1).
//
// NOTE: no production reader consults this any more. It existed so getLatestBlock could allow a
// bootstrap fallback on cold start while refusing to revive a frozen value once stale; that fallback
// (the bootstrap atomic) is retired (T3) and every reader now takes the tip or 0. Retained for tests
// and diagnostics — delete it if no future consumer appears.
func (cs *ChainState) Initialized() bool {
	cs.mu.RLock()
	defer cs.mu.RUnlock()
	return cs.initialized
}

func (cs *ChainState) freshLatestLocked(now time.Time) (int64, bool) {
	if cs.latestBlock <= 0 {
		return 0, false
	}
	if cs.cfg.TTL > 0 && now.Sub(cs.lastObservedAt) > cs.cfg.TTL {
		return 0, false
	}
	return cs.latestBlock, true
}

// rejectedSinceLocked returns when the no-baseline guard first rejected an over-threshold block
// against the CURRENT tip, or the zero time if it has not. A stamp older than latestSince was taken
// against an earlier tip, so it says nothing about this one. Comparing with latestSince, rather than
// clearing the stamp at each site that moves the tip, covers every such site, including future ones,
// because each of them re-establishes latestSince.
//
// A stamp older than StalenessWindow at now (the warped evaluation clock) is dropped too. A tip that
// never moves keeps latestSince, so without an age limit one glitch on a still chain would make any
// later single answer, hours on, read as its repeat. The answer the stamp rejected leaves the vote
// after StalenessWindow as well, so the next rejection starts a new count. The caller holds cs.mu.
func (cs *ChainState) rejectedSinceLocked(now time.Time) time.Time {
	if cs.rejectedSince.Before(cs.latestSince) {
		return time.Time{}
	}
	if cs.cfg.StalenessWindow > 0 && now.Sub(cs.rejectedSince) > cs.cfg.StalenessWindow {
		return time.Time{}
	}
	return cs.rejectedSince
}

// jumpHeldLocked reports whether url's run of answers above the fresh-tip guard is long enough for
// Recompute to follow its jump (MAG-5080): soleVoterJumpAnswers answers in a row, within the bound.
// The caller holds cs.mu and has pruned the runs that ended.
func (cs *ChainState) jumpHeldLocked(url string) bool {
	run, ok := cs.jumpRuns[url]
	return ok && run.answers >= soleVoterJumpAnswers
}

// jumpBoundLocked is the highest block a pull-up may move the tip to at now (the warped
// evaluation clock), MAG-5080: the most blocks the chain could have made since the tip block was
// taken (latestSince), at the chain's margin (jumpMargin) in blocks per average block time, over the
// fresh-tip guard. That is tip + OutlierThreshold + floor(jumpMargin × elapsed / AverageBlockTime),
// exact, and saturated at math.MaxInt64 instead of overflowing. The caller holds cs.mu.
func (cs *ChainState) jumpBoundLocked(now time.Time) int64 {
	elapsed := max(now.Sub(cs.latestSince), 0)
	blockTime := cs.cfg.AverageBlockTime
	whole, rest := int64(elapsed/blockTime), elapsed%blockTime
	if whole > math.MaxInt64/2/cs.jumpMargin {
		return math.MaxInt64
	}
	hi, lo := bits.Mul64(uint64(cs.jumpMargin), uint64(rest))
	part, _ := bits.Div64(hi, lo, uint64(blockTime)) // < jumpMargin, as rest < blockTime
	headroom := cs.cfg.OutlierThreshold + cs.jumpMargin*whole + int64(part)
	if cs.latestBlock > math.MaxInt64-headroom {
		return math.MaxInt64
	}
	return cs.latestBlock + headroom
}

// Recompute pulls a snapshot of per-endpoint observations, recomputes the strict-majority
// consensus baseline, and applies the EDGE CORRECTION to the tip (D3): snap it down when it leads
// the majority by more than OutlierThreshold (a poisoned tip, or a chain revert), pull it up when
// it trails the majority, and otherwise leave the optimistic lead untouched. A single fresh voter
// never forms a majority; for it, Recompute pulls the tip up to a head the outlier guard rejected
// once that voter has kept answering above the guard (MAG-4964, the sole-voter case below). Two or
// more voters that form no majority leave the tip where it is, unless nothing has vouched for it for
// a TTL, at least 30 s, and one of them is climbing above the guard (MAG-4632, the climbing-voter
// case below). This
// is the windowed, off-hot-path consensus step (T2): the caller (Topic B/C wiring) provides the
// snapshots by pulling EndpointMonitor.SnapshotObservations; ChainState computes consensus itself
// — nothing external sets the baseline.
//
// An EMPTY (or sub-majority) snapshot clears the baseline rather than leaving a stale one
// active (Finding 5): computeMajorityBaseline returns (0, false), which resets hasBaseline.
//
// Lock discipline: computeMajorityBaseline is a pure function over the already-pulled
// snapshots (no lock), and only the final tip/baseline update takes the ChainState lock — so
// the monitor lock (released before this call) and the ChainState lock never nest.
func (cs *ChainState) Recompute(snapshots []BlockObservation) {
	// Staleness is EVALUATED against the warped clock (so a debug warp ages observations out of the
	// consensus window), but the stored baseline/tip timestamps use the real base clock — never a
	// warped, possibly-future value that would distort freshness / sync-lag once the warp is cleared
	// (MAG-2307 review).
	nowReal := cs.now()
	evalNow := nowReal.Add(cs.warpOffsetDuration())
	baseline, ok := computeMajorityBaseline(snapshots, evalNow, cs.cfg)
	// A sole voter never forms a baseline (min-2), so only the sole-voter case below can act on it.
	// Two or more voters that form none are left to the climbing-voter case below.
	var sole BlockObservation
	var votes map[string]BlockObservation
	if !ok {
		votes = freshVotes(snapshots, evalNow, cs.cfg)
		if len(votes) == 1 {
			for _, v := range votes {
				sole = v
			}
		}
	}

	// Same ordering as SetLatestBlock: registered before the unlock defer, so the hook runs after it.
	var regressedFrom int64
	defer func() {
		if regressedFrom > 0 {
			cs.reportRegression(regressedFrom, baseline, RegressionReasonConsensus)
		}
	}()
	cs.mu.Lock()
	defer cs.mu.Unlock()
	// A run with no answer for a StalenessWindow has ended (NoteAnswer would start it over). Dropping
	// it here keeps jumpRuns to the urls that answered above the guard lately.
	for url, run := range cs.jumpRuns {
		if evalNow.Sub(run.lastAt) > cs.cfg.StalenessWindow {
			delete(cs.jumpRuns, url)
		}
	}
	for url, run := range cs.fallRuns {
		if evalNow.Sub(run.lastAt) > cs.cfg.StalenessWindow {
			delete(cs.fallRuns, url)
		}
	}
	prevBaseline := cs.baseline
	prevHasBaseline := cs.hasBaseline
	cs.hasBaseline = ok
	cs.baseline = baseline
	if ok {
		// TTL freshness: every confirming Recompute re-proves consensus is live (mirrors
		// lastObservedAt for the optimistic tip), so a stable-but-reconfirmed baseline never expires.
		cs.baselineAt = nowReal
		// Establishment time: reset ONLY when the baseline block changes — a forward advance, a
		// downward reorg/realign, or re-establishment after a consensus gap (prevHasBaseline false).
		// When the block is unchanged we PRESERVE baselineSince so sync-lag reflects the baseline's
		// true age (Finding 3); resetting it here is the bug that made an old baseline look new.
		if !prevHasBaseline || prevBaseline != baseline {
			cs.baselineSince = nowReal
		}
		// Edge correction (D3). Consensus does NOT set the tip every recompute — that would
		// destroy read-your-writes for a legitimate lead (a fresh reporter genuinely ahead of a
		// lagging majority). It corrects only at the two band edges, leaving the tip free to lead
		// optimistically anywhere inside [baseline, baseline+OutlierThreshold]:
		switch {
		case cs.latestBlock > baseline+cs.cfg.OutlierThreshold:
			// Snap DOWN: the tip leads consensus implausibly far — an outlier or a liar that got
			// in before a baseline existed (SetLatestBlock's guard cannot fire on the very first
			// observation). This is the tip's self-heal from poisoning.
			regressedFrom = cs.latestBlock
			cs.latestBlock = baseline
			cs.lastObservedAt = nowReal
			cs.latestSince = nowReal
			cs.initialized = true
		case cs.latestBlock < baseline:
			// Pull UP: the majority is ahead of the tip. Without this the tip could sit below
			// consensus indefinitely — every consumer now reads the tip (D1/D4), so a trailing
			// tip would under-report the head to archive routing, cache finalization, sync
			// scoring, and consistency alike. Consistency is the sharp case: a tip stuck below
			// the real head is what let a poisoned reference outlive its cause (F14).
			cs.latestBlock = baseline
			cs.lastObservedAt = nowReal
			cs.latestSince = nowReal
			// A consensus-established tip counts as initialized: it preserves the invariant
			// "latestBlock > 0 ⟹ initialized", so SetLatestBlock's guards and the cold-start
			// fallbacks cannot mistake a consensus-seeded tip for "never observed anything".
			cs.initialized = true
		}
		// The majority has checked the tip, whether it moved it or left it inside the band, so the tip
		// is not provisional (MAG-5450). A url's head far below a tip the majority confirmed is a url
		// that lags, not the good backend of a balancer whose bad backend answered first.
		cs.setProvisionalLocked(false)
	} else if since := cs.rejectedSinceLocked(evalNow); !since.IsZero() && sole.ObservedAt.After(since) && sole.Block > cs.latestBlock &&
		cs.jumpHeldLocked(sole.URL) {
		// Sole-voter pull-up (MAG-4964). With one fresh voter there is no majority to lift the tip past
		// a head SetLatestBlock's no-baseline guard rejected, and the guard's premise (the chain cannot
		// outrun OutlierThreshold within a TTL) fails in a block storm: such a tip froze for 28 hours.
		// The guard is there for transient lies and glitches, and a glitch is ONE answer. The voter's
		// endpointtip entry keeps that answer's stamp, since later, lower answers are stragglers that
		// refresh nothing, so a stamp newer than the guard's first rejection means the endpoint has
		// answered its head again since: the min-2 rule applied across time instead of across
		// endpoints. One repeat does not separate a storm from a load balancer with one bad backend,
		// which repeats its block every few answers while the good backend's answers never reach this
		// record (MAG-5080). So the head must be no higher than the chain could have climbed since the
		// tip was taken (jumpBoundLocked): an absurd block is an outlier however often it is answered.
		// Under that bound, the voter's url must have answered above the guard twice in a row, with no
		// answer at or below the guard between (jumpHeldLocked; the numbers are argued at
		// soleVoterJumpMargin and stormChains). A url that answers nothing but a block within the
		// bound is still followed then: no count tells such a liar from a sole honest endpoint in a
		// storm. The repeat is read from the endpoint's own record and its first-hand answers, so a
		// copy of a tip (a peer pod's, or a cache echo) never counts as one. Dropping the guard for a
		// sole voter, or making its block a one-endpoint baseline, would follow that same stored glitch
		// and hold the tip there for a TTL. Following a voter that has a peer on the same evidence would
		// let one endpoint's repeated block drag a multi-endpoint tip (MAG-4632), so two or more voters
		// need a majority, or the stricter climbing-voter case below.
		cs.followJumpLocked(sole, evalNow, nowReal)
	} else if voter, found := cs.climbingVoterLocked(votes, evalNow, nowReal); found {
		// Climbing-voter pull-up (MAG-4632). Two or more urls vote and no majority forms, and one of
		// them holds the tip at its own block: a frozen url answers the tip's block at every poll,
		// which keeps the tip fresh, and the fresh-tip guard refuses a healthy url more than
		// OutlierThreshold ahead for as long as it does. Nothing then moved the tip but the head-stall
		// step taking the frozen url's votes away, and that step now reads this tip to decide who is
		// behind, so a url at the tip is never behind it. So the tip has to give way by itself.
		//
		// It does when nothing has vouched for it for a TTL, and never less than 30 s (unvouchedWait),
		// and a voter above the guard is climbing.
		// A voucher is a majority that confirmed the baseline, or the tip block changing
		// (tipVouchedAtLocked): a quiet chain whose urls agree keeps the first, a chain that moves keeps
		// the second, and a tip a frozen url holds against a url far ahead has neither. Climbing is the
		// sole voter's evidence, a run of answers above the guard and within the bound, and one thing
		// more: the run's head went up after the tip lost its voucher. A url that repeats one block is
		// standing still however far ahead it is, and so is one that climbed and then stopped or went
		// silent; of two urls that stand still nothing says which is right, and the tip stays. A block
		// past the bound never starts a run, so one absurd answer, or many, moves nothing here either.
		//
		// What this follows wrongly is a url that answers a block within the bound, wrong, and goes on
		// climbing for that wait while every other url stands still: the same picture as a healthy url
		// beside frozen ones. A majority is not overruled: two frozen urls that agree out of three keep
		// the baseline, and with it the tip.
		cs.followJumpLocked(voter, evalNow, nowReal)
	}
}

// followJumpLocked moves the tip up to the head voter's url has been answering above the fresh-tip
// guard, for the sole-voter and climbing-voter cases of Recompute. The caller holds cs.mu and has
// checked that the voter's run qualifies.
//
// The tip goes no higher than the run's own answers: to its highest block, or to its lowest when the
// run is mixed, which is a storm behind a balancer with a bad backend, where the voter's block is the
// bad backend's (see soleVoterJumpMargin). A mixed run ends here, so the next pull-up after it needs
// a run of its own. The bound is read again here, because the tip may have moved since the run's
// answers came, and a target past it waits for a later tick: the tip is never set to a block that no
// answer gave.
func (cs *ChainState) followJumpLocked(voter BlockObservation, evalNow, nowReal time.Time) {
	run := cs.jumpRuns[voter.URL]
	target := jumpTarget(voter, run)
	if target > cs.jumpBoundLocked(evalNow) {
		return
	}
	if run.mixed {
		delete(cs.jumpRuns, voter.URL)
	}
	if target > cs.latestBlock {
		cs.latestBlock = target
		cs.lastObservedAt = nowReal
		cs.latestSince = nowReal
		cs.initialized = true
		cs.setProvisionalLocked(false)
	}
}

// jumpTarget is the block a pull-up takes the tip to for voter, whose url's run above the guard is
// run: the run's highest answer, or its lowest when the run is mixed, and never above the voter's
// own block (followJumpLocked).
func jumpTarget(voter BlockObservation, run jumpRun) int64 {
	if run.mixed {
		return min(voter.Block, run.low)
	}
	return min(voter.Block, run.high)
}

// minUnvouchedWait floors how long nothing must have vouched for the tip before a climbing voter may
// take it (unvouchedWait, MAG-4632). The wait is the TTL, 10 block times, and on a sub-second chain
// that is shorter than the pauses a healthy node's head answer makes (up to 19 s seen on Solana, where
// the TTL is 4 s): a wrong url that climbs would take the tip of a two-url pod each time the honest
// url paused. 30 s is the floor the head-stall grace has, for the same reason (minStallGrace in
// endpointstate).
const minUnvouchedWait = 30 * time.Second

// unvouchedWait is how long nothing must have vouched for the tip before a climbing voter may take
// it: the TTL, and never less than minUnvouchedWait. One rule for every chain: 100 minutes on
// Bitcoin, 2 minutes on Ethereum, 30 seconds on a chain of 3-second blocks or faster. The config is
// set once at construction, so it is read without the lock.
func (cs *ChainState) unvouchedWait() time.Duration {
	return max(cs.cfg.TTL, minUnvouchedWait)
}

// tipVouchedAtLocked is when something last vouched for the tip: a majority confirmed the consensus
// baseline (baselineAt), or the tip block changed (latestSince), whichever came later. Zero when
// neither has happened. An equal answer is not a voucher: it keeps the tip fresh for its readers
// (lastObservedAt), and it is what a frozen url gives. The caller holds cs.mu.
func (cs *ChainState) tipVouchedAtLocked() time.Time {
	if cs.baselineAt.After(cs.latestSince) {
		return cs.baselineAt
	}
	return cs.latestSince
}

// climbingVoterLocked returns the voter Recompute follows past the fresh-tip guard when two or more
// urls vote and form no majority (MAG-4632), if there is one. All of these must hold:
//   - nothing has vouched for the tip for unvouchedWait, a TTL and at least 30 s (tipVouchedAtLocked);
//   - the voter's url has answered above the guard soleVoterJumpAnswers times in a row, as a sole
//     voter must (jumpHeldLocked);
//   - one of those answers was above every earlier one of the run, and came after the tip lost its
//     voucher: the url is climbing now, not standing still above the tip;
//   - the block the pull-up would take (jumpTarget) is above the tip and within the bound
//     (jumpBoundLocked).
//
// With several such voters it is the one with the lowest target, so that every climbing voter is at
// or above the tip afterwards; equal targets go to the lower url, to keep the choice out of the map's
// iteration order. evalNow is the warped evaluation clock and nowReal the real one; the run's stamps
// are on the real clock, so the warp is added before they are compared. The caller holds cs.mu and
// has pruned the runs that ended.
func (cs *ChainState) climbingVoterLocked(votes map[string]BlockObservation, evalNow, nowReal time.Time) (BlockObservation, bool) {
	if len(votes) < 2 || !cs.initialized {
		return BlockObservation{}, false
	}
	vouchedAt := cs.tipVouchedAtLocked()
	if vouchedAt.IsZero() {
		return BlockObservation{}, false
	}
	unvouchedAt := vouchedAt.Add(cs.unvouchedWait())
	if !evalNow.After(unvouchedAt) {
		return BlockObservation{}, false
	}
	warp := evalNow.Sub(nowReal)
	bound := cs.jumpBoundLocked(evalNow)
	var best BlockObservation
	var bestTarget int64
	for url, vote := range votes {
		if !cs.jumpHeldLocked(url) {
			continue
		}
		run := cs.jumpRuns[url]
		if run.lastRiseAt.IsZero() || !run.lastRiseAt.Add(warp).After(unvouchedAt) {
			continue
		}
		target := jumpTarget(vote, run)
		if target <= cs.latestBlock || target > bound {
			continue
		}
		if bestTarget == 0 || target < bestTarget || (target == bestTarget && url < best.URL) {
			best, bestTarget = vote, target
		}
	}
	return best, bestTarget > 0
}

// reportRegression calls Config.OnRegression, if set. Callers must NOT hold cs.mu.
func (cs *ChainState) reportRegression(from, to int64, reason string) {
	if cs.cfg.OnRegression != nil {
		cs.cfg.OnRegression(from, to, reason)
	}
}

// ChainStateSnapshot is the RAW, NON-TTL-gated view of ChainState for read-only debug introspection
// (MAG-2202 /debug/chain-state). Unlike GetLatestBlock it never applies the
// TTL freshness gate: black-box tests assert TTL expiry, downward realignment, and empty-snapshot
// baseline clearing from the raw (block, timestamp) pairs — a gated getter would hide exactly those
// transitions by collapsing to (0, false). BaselineSince is the establishment time (distinct from
// the TTL-freshness baselineAt that consensusBaselineWithTime exposes).
//
// TipFresh / BaselineFresh are the ONE computed exception: the TTL-gated verdicts (what
// GetLatestBlock / consensusBaseline would report) evaluated against the effective clock. They
// exist so a debug ChainState warp is observable IMMEDIATELY — the raw ObservedTip / HasBaseline
// fields only change on the next Recompute tick, and never at all in a fixture with no recompute loop
// running (MAG-2307). Assert on these, not the raw fields, to see warp-driven expiry.
type ChainStateSnapshot struct {
	ObservedTip       int64
	LastObservedAt    time.Time
	ConsensusBaseline int64
	HasBaseline       bool
	BaselineSince     time.Time
	Initialized       bool
	TipFresh          bool // GetLatestBlock would return (ObservedTip, true) right now
	BaselineFresh     bool // consensusBaseline would return (ConsensusBaseline, true) right now
	// Provisional is true while the tip is a block nothing checked (ChainState.provisional). The
	// head-stall step marks no url on such a tip (GetCheckedLatestBlock, MAG-4632), so this is what
	// tells "no url is behind" from "the tip cannot be used to say so".
	Provisional bool
}

// DebugSnapshot returns the raw ChainState fields under one read lock, without the TTL gate the
// production getters apply. For telemetry / black-box introspection only — not a sync-scoring path.
func (cs *ChainState) DebugSnapshot() ChainStateSnapshot {
	cs.mu.RLock()
	defer cs.mu.RUnlock()
	now := cs.effectiveNow()
	_, tipFresh := cs.freshLatestLocked(now)
	_, _, baselineFresh := cs.freshBaselineLocked(now)
	return ChainStateSnapshot{
		ObservedTip:       cs.latestBlock,
		LastObservedAt:    cs.lastObservedAt,
		ConsensusBaseline: cs.baseline,
		HasBaseline:       cs.hasBaseline,
		BaselineSince:     cs.baselineSince,
		Initialized:       cs.initialized,
		TipFresh:          tipFresh,
		BaselineFresh:     baselineFresh,
		Provisional:       cs.provisional,
	}
}

// computeMajorityBaseline implements the locked consensus rules over a snapshot:
//   - fresh-only: drop observations older than StalenessWindow and non-positive blocks (freshVotes);
//   - dedup by URL: each endpoint votes once, with its most recent observation (freshVotes);
//   - min-2: fewer than 2 distinct fresh endpoints → no consensus (a sole endpoint cannot
//     self-certify; its tip is still trusted monotonically + TTL, with only the weaker
//     fresh-tip-anchored anti-lie guard in SetLatestBlock instead of a consensus-anchored one, and
//     Recompute's sole-voter pull-up for a head the guard rejected but the endpoint kept answering);
//   - strict majority > 50%: find the widest cluster of votes that all lie within BucketWidth of
//     each other (distance-aware sliding window over sorted blocks, NOT fixed bucket boundaries —
//     so two endpoints one block apart still agree, Finding 3). A cluster wins only if it holds
//     more than half the votes AND at least 2; its most-advanced block is the baseline. Equal-size
//     majority windows CAN coexist when they overlap (e.g. a staircase [1000,1002,1004] with
//     BucketWidth 2 has two 2-of-3 windows sharing 1002) — they are not disjoint, so the
//     ">50% clusters are unique" property only rules out DISJOINT rivals. Ties are broken toward
//     the most-advanced window so the baseline is never understated; combined with the block sort
//     this makes the result deterministic regardless of map-iteration order.
//
// Returns (baseline, true) only when a cluster wins; otherwise (0, false).
func computeMajorityBaseline(obs []BlockObservation, now time.Time, cfg Config) (int64, bool) {
	latestByURL := freshVotes(obs, now, cfg)
	total := len(latestByURL)
	if total < 2 {
		return 0, false
	}

	blocks := make([]int64, 0, total)
	for _, o := range latestByURL {
		blocks = append(blocks, o.Block)
	}
	sort.Slice(blocks, func(i, j int) bool { return blocks[i] < blocks[j] })

	// Distance-aware clustering: slide a window [i..j] over the sorted blocks, keeping it no
	// wider than BucketWidth. The widest such window is the largest set of endpoints that agree
	// on the tip within tolerance. blocks[j] is the window max (sorted), so it is the candidate
	// baseline for that window. On a TIE in window size, prefer the most-advanced window (higher
	// blocks[j]) so an overlapping equal-size cluster never understates the baseline.
	bestCount, bestMax := 0, int64(0)
	i := 0
	for j := 0; j < len(blocks); j++ {
		for blocks[j]-blocks[i] > cfg.BucketWidth {
			i++
		}
		if count := j - i + 1; count > bestCount || (count == bestCount && blocks[j] > bestMax) {
			bestCount = count
			bestMax = blocks[j]
		}
	}

	if bestCount >= 2 && bestCount*2 > total {
		return bestMax, true
	}
	return 0, false
}

// freshVotes is the voter filter of the consensus rules, keyed by URL: fresh-only (observations
// older than StalenessWindow and non-positive blocks are dropped) and dedup by URL (each endpoint
// votes once, with its most recent observation). computeMajorityBaseline counts these votes and
// Recompute reads a sole voter from them, so the two cannot disagree about who voted.
func freshVotes(obs []BlockObservation, now time.Time, cfg Config) map[string]BlockObservation {
	latestByURL := make(map[string]BlockObservation, len(obs))
	for _, o := range obs {
		if o.Block <= 0 {
			continue
		}
		if cfg.StalenessWindow > 0 && now.Sub(o.ObservedAt) > cfg.StalenessWindow {
			continue
		}
		if prev, ok := latestByURL[o.URL]; !ok || o.ObservedAt.After(prev.ObservedAt) {
			latestByURL[o.URL] = o
		}
	}
	return latestByURL
}
