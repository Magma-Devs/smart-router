package rpcsmartrouter

import (
	"context"
	"time"

	"github.com/magma-Devs/smart-router/protocol/relaycore"
)

// requestClock is what one dispatch's context carries of the state machine's clock: when the
// request's budget ends and when the attempt window of the attempts it sends starts
// (relaycore.RelayStateSendInstructions.BudgetEnds and WindowStarts). Either is zero when unknown.
type requestClock struct {
	budgetEnds   time.Time
	windowStarts time.Time
}

type requestClockKey struct{}

// withRequestClock carries task's clock on one dispatch's context. A task that knows neither time
// carries nothing.
func withRequestClock(ctx context.Context, task relaycore.RelayStateSendInstructions) context.Context {
	if task.BudgetEnds.IsZero() && task.WindowStarts.IsZero() {
		return ctx
	}
	return context.WithValue(ctx, requestClockKey{}, requestClock{budgetEnds: task.BudgetEnds, windowStarts: task.WindowStarts})
}

// requestClockOf is the clock a dispatch's context carries; zero when it carries none, as for the
// router's own init relays and probes (sendRelayWithRetries).
func requestClockOf(ctx context.Context) requestClock {
	clock, _ := ctx.Value(requestClockKey{}).(requestClock)
	return clock
}

// windowOutlastsBudget reports whether an attempt window of the given length, started when clock
// says, runs past the end of the request's budget. If the budget's end then cuts the attempt short,
// it cuts it before the attempt was silent through its whole window. Read on the state machine's
// clock, so it is fixed when the attempt is sent and every reader gets the same answer; measured on
// the attempt's own stopwatch, a window as long as the budget would race the router's dispatch time
// against the cut's delivery. False when the window, the budget's end or the window's start is not
// known, so a cut is read as it always was.
func windowOutlastsBudget(clock requestClock, window time.Duration) bool {
	if window <= 0 || clock.budgetEnds.IsZero() || clock.windowStarts.IsZero() {
		return false
	}
	return clock.windowStarts.Add(window).After(clock.budgetEnds)
}

// attemptCutClock is the clock windowOutlastsBudget reads for one attempt: the request's, with its
// budget's end moved to when that end cuts the attempt (relayContext). A read's attempt runs on the
// request's context, so the budget's end cuts it there. A write's delivery runs on, detached, and is
// cut statefulDeliveryLinger after the request ends. A cross-validation straggler and a detached
// deciding attempt (decidingAttemptContext) run to their own bound, so the budget's end cuts neither:
// no clock is read for them, and a cut reads as it always did (MAG-6470).
func attemptCutClock(clock requestClock, selection relaycore.Selection, detached bool) requestClock {
	switch {
	case detached, selection == relaycore.CrossValidation:
		return requestClock{}
	case selection == relaycore.Stateful && !clock.budgetEnds.IsZero():
		clock.budgetEnds = clock.budgetEnds.Add(statefulDeliveryLinger)
	}
	return clock
}

// windowOutlastsCut is the reading the dispatcher fixes for one attempt as it sends it: whether the
// cut the request's budget ending gives the attempt (attemptCutClock) comes before the attempt was
// silent through its whole window. A read's attempt is cut when the request ends, so one sent once
// the budget has ended is cut as it goes out. It was never out within the budget, wherever its
// window starts: the state machine can ask for an attempt a whole window before the budget's end,
// and its dispatch can then take longer than that. Such an attempt counts against its endpoint in no
// way (MAG-6428). A write's delivery sent that late still gets its linger, so its window alone
// decides. An attempt the budget's end does not cut has no reading, so a cut reads as it always did.
func windowOutlastsCut(clock requestClock, selection relaycore.Selection, detached bool, window time.Duration, now time.Time) bool {
	cut := attemptCutClock(clock, selection, detached)
	// The budget's end itself cuts this attempt: attemptCutClock leaves a read's clock as it is.
	if cut == clock && relaycore.BudgetSpent(clock.budgetEnds, now) {
		return true
	}
	return windowOutlastsBudget(cut, window)
}

// budgetCutCounts is the one reading of an attempt the request's budget may have cut short: it
// counts against the attempt, lifting the cancellation exemption, only when the request stopped on
// its budget (ranOutOfRoad, requestRanOutOfRoad) and the attempt's whole window lay within that
// budget (windowOutlasts false). Endpoint health, the session's release, the per-endpoint metric,
// the protocol-error count and relay_end's attempts all read a cut through it (MAG-6470).
func budgetCutCounts(ranOutOfRoad, windowOutlasts bool) bool {
	return ranOutOfRoad && !windowOutlasts
}
