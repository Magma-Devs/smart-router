package endpointstate

import (
	"math"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainstate"
	"github.com/magma-Devs/smart-router/protocol/chaintracker"

	"github.com/magma-Devs/smart-router/utils"
)

// PollDivisorFlagName is the operator knob for the per-endpoint dedicated-poll cadence.
//
// Each per-endpoint ChainTracker polls its upstream for the latest block on a FIXED
// interval of avgBlockTime/divisor (chaintracker.ChainTrackerConfig.FlatPollInterval), capped
// at one minute (chaintracker.HealthyPollInterval): past the cap a lower divisor relieves nothing.
// It is never shorter than MinPollInterval, whatever the block time and the divisor give.
// The built-in divisor is DefaultPollDivisor — two polls per block time. Lowering it to 1
// halves the tracker's request volume against every upstream, which is the point: on a
// metered customer node the dedicated poll is pure overhead the moment served traffic is
// already keeping the tip current.
//
// It is a RATIO, not an absolute interval, on purpose. One process can serve several
// chains (config/smartrouter_examples/smartrouter_multichain.yml) and each resolves its own
// average_block_time from its spec, so a single ratio stays chain-relative — 12s/D on
// Ethereum and 2s/D on Optimism from the same flag. An absolute "--poll-every=6s" would be
// right for one chain and wrong for every other one the process serves.
const PollDivisorFlagName = "chain-tracker-poll-divisor"

// GateFullIntervalFlagName lets a reading replace a poll for a full poll interval.
//
// The traffic gate skips a poll while a client relay or another pod has read the endpoint inside its
// window (resolveGateWindow). The built-in window is one block time. At a divisor under 1 a poll goes
// out only every few block times, so most readings are past the window when the next poll is due and
// save nothing.
//
// It is an operator's choice, not a default, because the router knows only the block time the spec
// declares. A reading can be two poll intervals old before the next poll. Where the blocks the chain
// really makes in that time exceed its lag limit (relaycore.EndpointLagThreshold), a healthy provider
// can read as too far behind. At MinPollDivisor two intervals are 8 declared blocks, and the lag limit
// is never under 10, so a chain has to run at least a quarter faster than its spec to get there. Where
// MinPollInterval sets the interval, on a chain whose declared blocks are under 100ms, two intervals
// are more declared blocks than 8.
//
// The window is wider than a block time wherever the interval is: at a divisor under 1, and at any
// divisor where MinPollInterval is longer than the block time.
const GateFullIntervalFlagName = "chain-tracker-gate-full-interval"

const (
	// DefaultPollDivisor is the built-in cadence: avgBlockTime/2, two polls per block time.
	// Used when the operator supplies nothing (0) or an out-of-range value.
	DefaultPollDivisor = 2.0

	// MinPollDivisor allows polling as slowly as one poll per FOUR block times
	// (avgBlockTime/0.25). It is fractional on purpose: the knob is a ratio to block time, and
	// the useful relief on a fast chain lies below one poll per block, not above it.
	//
	// What actually bounds it is chainstate.StalenessWindow (max(10 x avgBlockTime, 2s)) — the
	// horizon past which an observation stops counting for consensus, the tip reads "unknown",
	// and the probe's alive check (which reuses the same constant by design) scores a healthy
	// endpoint not-alive. The window does NOT move with this knob; the knob moves how long the
	// tip can go unrefreshed, which is the other side of that comparison:
	//
	//   idle endpoint  — nothing but the poll refreshes the tip, so the gap IS the interval.
	//                    At 0.25 that is 4 x avgBlockTime, comfortably inside the 10x window.
	//   served endpoint — relay harvest refreshes the same tip, so the gap is bounded by traffic,
	//                    not by this knob.
	//
	// The exposure is the seam between them: an endpoint that trips the traffic gate and then
	// goes quiet is refreshed by neither, and the worst-case gap becomes
	// (chaintracker.DefaultMaxRelaySkipsBeforePoll + 1) x interval — 20 x avgBlockTime at 0.25,
	// which is past the window. That coupling is a property of the PRODUCT of this knob and the
	// skip budget, not of either alone, so warnIfCadenceOutrunsStaleness reports it at startup
	// rather than this constant pretending to prevent it.
	MinPollDivisor = 0.25

	// MaxPollDivisor caps how much FASTER than the built-in cadence an operator can poll.
	// The cap is relative to the chain's own block time: divisor 8 is 8 requests per 12s on
	// Ethereum. On a fast chain MinPollInterval is reached first.
	MaxPollDivisor = 8.0

	// MinPollInterval is the shortest interval a tracker polls at. Without it the interval follows
	// a chain's block time all the way down: a spec that declares 40ms blocks has every url asked
	// for its head up to 50 times a second at the default divisor.
	//
	// The value comes from the staleness window, which never goes below 2s
	// (chainstate.StalenessWindow). The longest the traffic gate can hold a real poll off is
	// worstCaseGapBetweenPolls, five intervals, and at 400ms that is exactly 2s: the longest
	// interval at which a floored cadence never outruns the window
	// (warnIfCadenceOutrunsStaleness).
	MinPollInterval = 400 * time.Millisecond
)

// resolvePollDivisor validates an operator-supplied divisor, reverting to the built-in
// default on 0 (nothing supplied) or an out-of-range value. Out-of-range warns rather than
// silently clamping — an operator who asked for 20 polls per block should learn the request
// was refused, not quietly receive 8 and read the metric as confirmation.
//
// Validation lives here, not in the command's RunE, so every construction path is covered
// identically: the CLI flag, a config.yml key resolved through viper, and an embedded server
// that sets the field directly.
func resolvePollDivisor(divisor float64, chainID, apiInterface string) float64 {
	if divisor == 0 {
		return DefaultPollDivisor
	}
	// NaN fails every comparison below, so it would slip through an ordinary range check and
	// then make the interval NaN — which time.Duration turns into a huge negative, i.e. a timer
	// that fires immediately and hot-loops the upstream. Reject it explicitly.
	if math.IsNaN(divisor) {
		utils.FormatWarning("--"+PollDivisorFlagName+" is not a number; reverting to default", nil,
			utils.LogAttr("default", DefaultPollDivisor),
			utils.LogAttr("chainID", chainID),
			utils.LogAttr("apiInterface", apiInterface),
		)
		return DefaultPollDivisor
	}
	if divisor < MinPollDivisor || divisor > MaxPollDivisor {
		utils.FormatWarning("--"+PollDivisorFlagName+" out of allowed range; reverting to default", nil,
			utils.LogAttr("provided", divisor),
			utils.LogAttr("allowed", []float64{MinPollDivisor, MaxPollDivisor}),
			utils.LogAttr("default", DefaultPollDivisor),
			utils.LogAttr("chainID", chainID),
			utils.LogAttr("apiInterface", apiInterface),
		)
		return DefaultPollDivisor
	}
	return divisor
}

// resolveFlatPollInterval turns a (already floored) average block time and a validated
// divisor into the tracker's flat poll interval, never shorter than MinPollInterval.
// averageBlockTime is guaranteed positive by the caller (NewEndpointMonitor floors a zero spec
// value to DefaultAverageBlockTime), and divisor is guaranteed within
// [MinPollDivisor, MaxPollDivisor]. A zero used to switch the tracker to a second, adaptive scheduler (removed in
// MAG-4398); NewChainTracker now floors it to the average block time instead.
//
// The division is done in float64 and only then converted: time.Duration(divisor) would
// truncate every fractional divisor to an integer, turning 0.25 into 0 and the whole
// expression into a divide-by-zero panic.
func resolveFlatPollInterval(averageBlockTime time.Duration, divisor float64) time.Duration {
	return max(time.Duration(float64(averageBlockTime)/divisor), MinPollInterval)
}

// resolveGateWindow is how old a relay's or another pod's reading may be and still replace a poll:
// one block time, or with fullInterval the longer of that and the interval the trackers wait. A
// reading borrowed at the end of the window is two intervals old when the next cycle runs. While that
// cycle's poll answers, this is inside chainstate.StalenessWindow: 8 of its 10 block times at
// MinPollDivisor, and 800ms of its 2s where MinPollInterval sets the interval. A poll that fails
// there waits its backoff first, so the tip can pass the window before the retry, as it can with the
// window at one block time.
func resolveGateWindow(averageBlockTime, interval time.Duration, fullInterval bool) time.Duration {
	if !fullInterval {
		return averageBlockTime
	}
	return max(averageBlockTime, interval)
}

// worstCaseGapBetweenPolls is the longest the traffic gate can hold off a real poll at this poll
// interval: it may skip chaintracker.DefaultMaxRelaySkipsBeforePoll cycles in a row, and the cycle
// after them polls.
func worstCaseGapBetweenPolls(interval time.Duration) time.Duration {
	return time.Duration(chaintracker.DefaultMaxRelaySkipsBeforePoll+1) * interval
}

// warnIfCadenceOutrunsStaleness reports, once per chain at startup, a cadence whose worst-case
// gap between real polls exceeds chainstate.StalenessWindow — the horizon past which an
// observation stops counting for consensus, the tip reads "unknown", and the probe's alive check
// (which reuses the same constant) scores a healthy endpoint not-alive.
//
// The hazard is a PRODUCT, not a single setting: the traffic gate may skip up to
// chaintracker.DefaultMaxRelaySkipsBeforePoll consecutive cycles, so the longest a tip can go
// unrefreshed by a poll is (skips+1) x interval. Neither the divisor nor the skip budget is
// unsafe alone, which is exactly why a range check on either one cannot catch this.
//
// It warns rather than rejects. The gap is only reachable in one seam — an endpoint that trips
// the gate and then goes quiet, so neither relays nor polls refresh it — and an idle endpoint
// (gap == interval) stays well inside the window at every allowed divisor. Refusing a
// configuration that is safe for both of the common cases would cost more than it protects.
func warnIfCadenceOutrunsStaleness(interval, averageBlockTime time.Duration, chainID, apiInterface string) {
	window := chainstate.StalenessWindow(averageBlockTime)
	worstCaseGap := worstCaseGapBetweenPolls(interval)
	if worstCaseGap <= window {
		return
	}
	utils.FormatWarning("poll cadence can outrun the staleness window when the traffic gate skips", nil,
		utils.LogAttr("chainID", chainID),
		utils.LogAttr("apiInterface", apiInterface),
		utils.LogAttr("pollInterval", interval),
		utils.LogAttr("maxRelaySkips", chaintracker.DefaultMaxRelaySkipsBeforePoll),
		utils.LogAttr("worstCaseGapBetweenPolls", worstCaseGap),
		utils.LogAttr("stalenessWindow", window),
		utils.LogAttr("impact", "an endpoint that stops serving relays right after the gate skips can read stale: no consensus vote, sync scoring off, probe scores it not-alive"),
		utils.LogAttr("note", "an idle endpoint is unaffected (its gap is one interval); a served endpoint is refreshed by relay harvest"),
	)
}
