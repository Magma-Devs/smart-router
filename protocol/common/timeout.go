package common

import (
	"context"
	"math"
	"sync/atomic"
	"time"

	"github.com/magma-Devs/smart-router/utils"
)

const (
	TimePerCU             = uint64(100 * time.Millisecond)
	CacheWriteTimeout     = 5 * time.Second
	AverageWorldLatency   = 300 * time.Millisecond
	DefaultTimeoutSeconds = 30 // default timeout in seconds, can be overridden by flag
	DefaultCacheTimeout   = 50 * time.Millisecond
)

// DefaultTimeout is the configurable default timeout for relay processing.
// It can be overridden via the --default-processing-timeout flag on consumer and smart router commands.
// Raising it does not give a copy of a write more time past its own budget, max(its window, 60s):
// see WriteCopyBudget.
var DefaultTimeout = time.Duration(DefaultTimeoutSeconds) * time.Second

// CacheTimeout is the per-relay cache LOOKUP budget (reads only; writes are
// asynchronous under CacheWriteTimeout). The default is sized for a same-zone
// backend; it can be overridden via the --cache-timeout flag on the smart
// router command for backends a network away — a RESP backend such as
// ElastiCache in another region needs at least one round trip per lookup, so
// a budget below the RTT turns every read into a timeout while writes still
// land. Raising it trades added miss latency (a miss now waits up to this
// budget before falling through to the upstream) for the ability to hit at
// all; the secondary tier's --secondary-cache-timeout exists for the same
// reason.
//
// What this budget no longer decides is how a failure is REPORTED. It is
// shorter than the RESP backend's first dial retry, so a read of an unreachable
// cache always ran out of budget before the refusal could be returned, and
// every outage was recorded as saturation on
// smartrouter_resp_cache_failed_total while writes — whose budget outlasts the
// retries — recorded the same outage correctly. The store now records what it
// observed about the endpoint rather than inferring it from whose clock ran out
// (redisstore.ErrEndpointUnreachable, MAG-3653).
//
// One case is never read as an outage, at any budget: a black-holed endpoint,
// which swallows the handshake rather than refusing it, fails a dial exactly
// the way a healthy backend too far away to answer in time does, and the store
// does not guess between them. That one reads as a timeout by design; a refused
// or unroutable endpoint reads as an outage at any budget.
var CacheTimeout = DefaultCacheTimeout

// MinimumTimePerRelayDelay is the minimum relay timeout floor used by GetTimePerCu.
// It can be overridden via the --min-relay-timeout flag on consumer and smart router commands.
var MinimumTimePerRelayDelay = time.Second

// MaxCallerRelayTimeout is the longest a caller's router-relay-timeout header may make the router
// hold one request. It can be overridden via the --max-caller-relay-timeout flag on the smart
// router command.
//
// The header sets the attempt window, and a request's processing budget is never shorter than its
// window (GetTimeoutForProcessing), so an unbounded header was an unbounded hold (MAG-3600). The
// bound is max(the request's own budget, MaxCallerRelayTimeout), where the own budget is the one
// the request gets with no header: the header can reshape the window anywhere inside that budget,
// and can stretch it only as far as this setting. The default, 0, means it cannot stretch it at
// all. A value below --default-processing-timeout has the same effect, because this setting never
// shortens a budget.
var MaxCallerRelayTimeout time.Duration

// MinCallerRelayTimeout is the shortest attempt window a caller's router-relay-timeout header can ask
// for. The window is the hedge interval, so a value far below one round trip makes the state
// machine dispatch every attempt the retry limits allow before any endpoint could have answered:
// a per-request fan-out, whatever the endpoints' health. It sits well under --min-relay-timeout on
// purpose. That flag floors only the CU-derived window, and callers do use the header to hedge
// sooner than it (deployments run it at several seconds; the automation suite sends 300ms).
const MinCallerRelayTimeout = AverageWorldLatency

// ValidateAndCapMinRelayTimeout ensures both DefaultTimeout and MinimumTimePerRelayDelay
// are positive and that MinimumTimePerRelayDelay < DefaultTimeout. It also resets a
// non-positive CacheTimeout and a negative MaxCallerRelayTimeout. Called once at startup
// after flags are parsed.
func ValidateAndCapMinRelayTimeout() {
	// Guard DefaultTimeout < 1s: GetTimeoutForProcessing feeds into
	// CapContextTimeout — values below 1s cause immediate DeadlineExceeded on every relay.
	reset := time.Duration(DefaultTimeoutSeconds) * time.Second
	if DefaultTimeout < time.Second {
		utils.FormatWarning("default-processing-timeout is unreasonably small, resetting to default",
			nil,
			utils.LogAttr("invalid_value", DefaultTimeout),
			utils.LogAttr("reset_to", reset),
		)
		DefaultTimeout = reset
	}

	if MinimumTimePerRelayDelay >= DefaultTimeout {
		capped := DefaultTimeout / 2
		// Integer division of a very small DefaultTimeout (< 2ns) rounds to 0.
		// Clamp to at least 1ms so the floor never becomes zero.
		if capped <= 0 {
			capped = time.Millisecond
		}
		utils.FormatWarning("min-relay-timeout >= default-processing-timeout, capping to 50% of processing timeout",
			nil,
			utils.LogAttr("min_relay_timeout", MinimumTimePerRelayDelay),
			utils.LogAttr("default_processing_timeout", DefaultTimeout),
			utils.LogAttr("capped_to", capped),
		)
		MinimumTimePerRelayDelay = capped
	}

	// Guard MinimumTimePerRelayDelay <= 0: GetTimePerCu returns 0 for low-CU methods,
	// which feeds into CapContextTimeout and causes immediate timeouts.
	if MinimumTimePerRelayDelay <= 0 {
		utils.FormatWarning("min-relay-timeout is zero or negative, resetting to 1s",
			nil,
			utils.LogAttr("invalid_value", MinimumTimePerRelayDelay),
		)
		MinimumTimePerRelayDelay = time.Second
	}

	// Guard CacheTimeout <= 0: the lookup context would be born expired and
	// every cache read would fail immediately — a silently disabled cache.
	if CacheTimeout <= 0 {
		utils.FormatWarning("cache-timeout is zero or negative, resetting to default",
			nil,
			utils.LogAttr("invalid_value", CacheTimeout),
			utils.LogAttr("reset_to", DefaultCacheTimeout),
		)
		CacheTimeout = DefaultCacheTimeout
	}

	// Guard MaxCallerRelayTimeout < 0: a negative ceiling has no meaning. 0 is the default, and
	// means a caller cannot extend a request's budget.
	if MaxCallerRelayTimeout < 0 {
		utils.FormatWarning("max-caller-relay-timeout is negative, resetting to 0 (a caller's router-relay-timeout cannot extend a request's budget)",
			nil,
			utils.LogAttr("invalid_value", MaxCallerRelayTimeout),
		)
		MaxCallerRelayTimeout = 0
	}

	// Kept as set, but said out loud: this can read like a cap on every request, and it is not one.
	// Below the default budget it cannot extend anything, and it never shortens anything, so an
	// operator who set it to cut requests short would otherwise see no effect and no reason.
	if MaxCallerRelayTimeout > 0 && MaxCallerRelayTimeout <= DefaultTimeout {
		utils.FormatWarning("max-caller-relay-timeout is not above default-processing-timeout, so it has no effect: it only lets a caller's router-relay-timeout extend a request's budget, it never shortens one",
			nil,
			utils.LogAttr("max_caller_relay_timeout", MaxCallerRelayTimeout),
			utils.LogAttr("default_processing_timeout", DefaultTimeout),
		)
	}
}

func LocalNodeTimePerCu(cu uint64) time.Duration {
	return BaseTimePerCU(cu)
}

func BaseTimePerCU(cu uint64) time.Duration {
	return time.Duration(cu * TimePerCU)
}

func GetTimePerCu(cu uint64) time.Duration {
	base := LocalNodeTimePerCu(cu)
	if base < MinimumTimePerRelayDelay {
		return MinimumTimePerRelayDelay
	}
	return base
}

func GetRemainingTimeoutFromContext(ctx context.Context) (timeRemaining time.Duration) {
	deadline, ok := ctx.Deadline()
	if ok {
		return time.Until(deadline)
	}
	return time.Duration(math.MaxInt64)
}

func CapContextTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if GetRemainingTimeoutFromContext(ctx) > timeout {
		return context.WithTimeout(ctx, timeout)
	}
	return context.WithCancel(ctx)
}

type TimeoutInfo struct {
	CU       uint64
	Hanging  bool
	Stateful uint32
}

// minWriteCopyBudget is the floor of a write copy's budget (WriteCopyBudget, MAG-4067), the same on
// every chain. A copy gets at least min(this floor, the processing budget). The processing budget
// is the shorter only when --default-processing-timeout is under 10s, since a write's processing
// budget is 6 times the flag.
const minWriteCopyBudget = 60 * time.Second

// writeCopyFloorOverride, when positive, replaces minWriteCopyBudget (writeCopyFloor). Only tests
// set it, through SwapWriteCopyFloorForTest. A test shortens the floor while relay goroutines an
// earlier test left running may still read it, so the override is an atomic, as the relay hold-off
// registry's is (MAG-5383).
var writeCopyFloorOverride atomic.Int64

// writeCopyFloor returns the floor in force: minWriteCopyBudget, or a test's override.
func writeCopyFloor() time.Duration {
	if floor := time.Duration(writeCopyFloorOverride.Load()); floor > 0 {
		return floor
	}
	return minWriteCopyBudget
}

// SwapWriteCopyFloorForTest makes floor the least time one copy of a write gets until the returned
// restore runs. For tests only: a router's floor is fixed. Zero clears the override.
func SwapWriteCopyFloorForTest(floor time.Duration) (restore func()) {
	previous := writeCopyFloorOverride.Swap(int64(floor))
	return func() { writeCopyFloorOverride.Store(previous) }
}

// WriteCopyBudget is how long one copy of a write may wait for its node: the write's attempt
// window, never less than the floor (minWriteCopyBudget), and never past the request's processing
// budget.
//
// A write goes to every provider at once and is never sent again, so its copies have no reason to
// outlive their window by much. They used to live the whole processing budget (180s): when every
// node that answered refused the write and one stayed silent, the caller waited all of it for
// "transaction status unclear", and a wallet that resubmits until validated stalled that long on
// every resubmit (MAG-4067). The verdict does not change: a copy cut off here is a timeout, so the
// write is still reported unclear, never refused, while that node may hold the transaction. And
// it ends on the router's own deadline, so the endpoint is blamed as for any hang, where cancelling
// the copy would read as the client's doing and leave a hung node in rotation.
//
// The floor keeps a window shorter than a node's ordinary submit time from cutting a write that
// would have succeeded: a non-hanging submit's window is the relay-timeout floor, and Stellar's
// Horizon answers POST /transactions only once a ledger closes. At 60s it also keeps the late
// acceptance the product tests require (a node accepting 40s in wins, MAG-3915). A copy that
// answers after its budget is reported unclear instead of with its answer, and is blamed as a
// hang. That is the cost, and unclear is the recoverable direction.
//
// The floor is fixed: --default-processing-timeout does not move it. The flag sets the processing
// budget (6 times the flag for a write), and that budget only caps a copy. Raising the flag no
// longer gives a copy more time than max(window, 60s), as it did while copies lived the whole
// processing budget. A node that accepts a write after that is reported unclear and blamed as a
// hang, however long the processing budget. A chain whose write needs more than 60s gets it from
// its window: the method's timeout_ms in the spec, plus twice the block time for a hanging call.
func WriteCopyBudget(window, budget time.Duration) time.Duration {
	return min(budget, max(window, writeCopyFloor()))
}

func GetTimeoutForProcessing(relayTimeout time.Duration, timeoutInfo TimeoutInfo) time.Duration {
	ctxTimeout := DefaultTimeout
	if timeoutInfo.CU >= 50 {
		ctxTimeout = DefaultTimeout * 2
	}
	if timeoutInfo.Hanging || timeoutInfo.CU >= 100 || timeoutInfo.Stateful == CONSISTENCY_SELECT_ALL_PROVIDERS {
		ctxTimeout = DefaultTimeout * 6
	}
	if relayTimeout > ctxTimeout {
		ctxTimeout = relayTimeout
	}
	return ctxTimeout
}

// BoundCallerRelayTimeout turns the value of a caller's router-relay-timeout header into the attempt
// window the router will use, and reports false when the value must be ignored in favour of
// ownWindow, the window the router computes for the request by itself.
//
// A value that is not positive is ignored. It means nothing as a window, and the window reaches
// time.NewTicker in the relay state machine's goroutine, which panics on it; a panic there ends the
// process, for every request on it (MAG-3600). A positive value is held inside
// [MinCallerRelayTimeout, max(the request's own budget, MaxCallerRelayTimeout)], where the request's
// own budget is the one it gets with no header: GetTimeoutForProcessing(ownWindow). It has to be
// measured from ownWindow, not from the call's category alone. A hanging call on a slow-block chain
// waits twice the block time, so Bitcoin's sendrawtransaction gets ~20 minutes with no header, and
// a bound built from its category (180s) would leave a caller who asked for more with less. Were
// the floor and the bound ever to cross (a budget under 300ms, which ValidateAndCapMinRelayTimeout
// rules out), the floor wins, so the result is always positive.
func BoundCallerRelayTimeout(requested, ownWindow time.Duration, timeoutInfo TimeoutInfo) (window time.Duration, ok bool) {
	if requested <= 0 {
		return 0, false
	}
	ceiling := max(GetTimeoutForProcessing(ownWindow, timeoutInfo), MaxCallerRelayTimeout)
	return max(min(requested, ceiling), MinCallerRelayTimeout), true
}
