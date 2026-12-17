package relaycore

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// lateTimerContext is a request context whose deadline has passed while its timer has not closed it
// yet: Done closes, and Err turns DeadlineExceeded, only when the test says so. A real context's timer
// can run a moment after its deadline, after a ticker due at the same time has already fired; this
// holds that gap open.
type lateTimerContext struct {
	context.Context
	deadline time.Time
	done     chan struct{}
}

func (c *lateTimerContext) Deadline() (time.Time, bool) { return c.deadline, true }
func (c *lateTimerContext) Done() <-chan struct{}       { return c.done }
func (c *lateTimerContext) Err() error {
	select {
	case <-c.done:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

// shortWindowSender is a RelaySenderInf with a 5 s processing budget and a 20 ms attempt window.
type shortWindowSender struct{ stubRelaySender }

func (shortWindowSender) GetProcessingTimeout(chainlib.ChainMessage) (time.Duration, time.Duration) {
	return 5 * time.Second, 20 * time.Millisecond
}

// TestStateMachine_AsksForNoFurtherAttemptOnceTheRequestBudgetHasEnded drives the state machine's loop
// with a request whose deadline has passed while its context still reads as live. The attempt window
// comes round many times in that gap, and the policy would hedge each time; the state machine asks for
// no further attempt after the first, and stops the request on its budget at once, without waiting for
// the context to close (MAG-6428).
func TestStateMachine_AsksForNoFurtherAttemptOnceTheRequestBudgetHasEnded(t *testing.T) {
	requestCtx := &lateTimerContext{Context: context.Background(), deadline: time.Now().Add(-time.Millisecond), done: make(chan struct{})}
	sm, err := NewUnifiedRelayStateMachine(requestCtx, routersession.NewUsedProviders(nil),
		&shortWindowSender{stubRelaySender{t: t}}, newRetryTestProtocolMessage(t, nil, nil), nil, false,
		StateMachineConfig{MaxRetries: 10, SendRelayAttempts: 3, EnableTimeoutPriority: true}, &limitPolicy{}, nil, false)
	require.NoError(t, err)
	sm.SetResultsChecker(blockingChecker{results: make(chan struct{})})

	tasks, err := sm.GetRelayTaskChannel()
	require.NoError(t, err)
	first := <-tasks
	require.False(t, first.IsDone(), "the first attempt")

	const gap = 2 * time.Second // a hundred attempt windows
	closed := time.AfterFunc(gap, func() { close(requestCtx.done) })
	defer closed.Stop()
	select {
	case next := <-tasks:
		require.True(t, next.IsDone(), "no further attempt is asked for after the budget ended, got a send to %d provider(s)", next.NumOfProviders)
		require.ErrorIs(t, next.Err, context.DeadlineExceeded, "the request stops on its budget")
		require.Equal(t, StopReasonProcessingTimeout, next.StopReason)
		require.NoError(t, requestCtx.Err(), "it stops on the clock, before the context's timer has run")
	case <-time.After(10 * time.Second):
		t.Fatal("the request never stopped")
	}
}

// TestStateMachine_EverySendCarriesWhenTheRequestBudgetEnds: the first attempt and a hedge both carry
// the request's processing deadline, which the relay path reads to send no copy after it. A hedge also
// carries the last moment a hedge's whole attempt window fits in the budget on the window ticker's
// schedule (SendBy): the end of the last whole window inside the budget. The first attempt carries
// none, as it always goes out (MAG-6428).
func TestStateMachine_EverySendCarriesWhenTheRequestBudgetEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	before := time.Now()
	sm, err := NewUnifiedRelayStateMachine(ctx, routersession.NewUsedProviders(nil),
		&shortWindowSender{stubRelaySender{t: t}}, newRetryTestProtocolMessage(t, nil, nil), nil, false,
		StateMachineConfig{MaxRetries: 10, SendRelayAttempts: 3, EnableTimeoutPriority: true}, &limitPolicy{}, nil, false)
	require.NoError(t, err)
	sm.SetResultsChecker(blockingChecker{results: make(chan struct{})})

	tasks, err := sm.GetRelayTaskChannel()
	require.NoError(t, err)
	first := <-tasks
	require.False(t, first.IsDone())
	require.False(t, first.BudgetEnds.IsZero(), "the first attempt carries the budget's end")
	require.WithinDuration(t, before.Add(5*time.Second), first.BudgetEnds, time.Second, "the end is the 5 s processing budget's")
	require.True(t, first.SendBy.IsZero(), "the first attempt always goes out")
	sm.UpdateBatch(nil) // the first attempt went out

	hedge := <-tasks
	require.False(t, hedge.IsDone(), "the window passed: a hedge")
	require.Equal(t, first.BudgetEnds, hedge.BudgetEnds, "a hedge carries the same end")
	require.False(t, BudgetSpent(hedge.BudgetEnds, time.Now()))
	require.True(t, BudgetSpent(hedge.BudgetEnds, hedge.BudgetEnds))
	require.Equal(t, first.BudgetEnds, hedge.SendBy, "5 s is 250 whole windows of 20 ms, so the last one ends as the budget ends")
}

// quietWindowSender is a RelaySenderInf with a 2 min processing budget and a 1 min attempt window, so
// the window asks for no hedge while a test runs and a retry's whole window fits in the budget for
// its first minute.
type quietWindowSender struct{ stubRelaySender }

func (quietWindowSender) GetProcessingTimeout(chainlib.ChainMessage) (time.Duration, time.Duration) {
	return 2 * time.Minute, time.Minute
}

// TestStateMachine_EveryRetryCarriesItsSendBy: the sends the state machine asks for after the first,
// other than a hedge, carry the same budget end as the first and the last moment their whole attempt
// window fits in the budget: a send repeated after a dispatch that reached no provider, a retry after
// an attempt came back, and the deciding attempt (MAG-6428).
func TestStateMachine_EveryRetryCarriesItsSendBy(t *testing.T) {
	start := func(t *testing.T, policy RelayPolicyInf) (RelayStateMachine, chan RelayStateSendInstructions, blockingChecker, RelayStateSendInstructions) {
		t.Helper()
		ctx, cancel := context.WithCancel(WithDecidingAttemptGate(context.Background(), &countingGate{open: true}))
		t.Cleanup(cancel) // the state machine stops with the test
		sm, err := NewUnifiedRelayStateMachine(ctx, routersession.NewUsedProviders(nil),
			&quietWindowSender{stubRelaySender{t: t}}, newRetryTestProtocolMessage(t, nil, nil), nil, false,
			StateMachineConfig{MaxRetries: 10, SendRelayAttempts: 3}, policy, nil, false)
		require.NoError(t, err)
		checker := blockingChecker{summary: ResultsSummary{NodeErrors: 4}, results: make(chan struct{}, 1)}
		sm.SetResultsChecker(checker)
		tasks, err := sm.GetRelayTaskChannel()
		require.NoError(t, err)
		first := <-tasks
		require.False(t, first.IsDone())
		require.False(t, first.BudgetEnds.IsZero())
		require.True(t, first.SendBy.IsZero(), "the first attempt always goes out")
		return sm, tasks, checker, first
	}
	requireSendBy := func(t *testing.T, first, next RelayStateSendInstructions) {
		t.Helper()
		require.False(t, next.IsDone(), "a send, not the request's end")
		require.Equal(t, first.BudgetEnds, next.BudgetEnds, "it carries the request's budget end")
		require.Equal(t, first.BudgetEnds.Add(-time.Minute), next.SendBy, "one attempt window before the budget's end")
	}

	t.Run("a send repeated after a dispatch that reached no provider", func(t *testing.T) {
		sm, tasks, _, first := start(t, &retrySendPolicy{})
		sm.UpdateBatch(errors.New("no session"))
		requireSendBy(t, first, <-tasks)
	})

	t.Run("a retry after an attempt came back", func(t *testing.T) {
		sm, tasks, checker, first := start(t, &limitPolicy{})
		sm.UpdateBatch(nil)
		checker.results <- struct{}{}
		retry := <-tasks
		requireSendBy(t, first, retry)
		require.False(t, retry.DecidingAttempt)
	})

	t.Run("the deciding attempt", func(t *testing.T) {
		sm, tasks, checker, first := start(t, &limitPolicy{atLimit: true})
		sm.UpdateBatch(nil)
		checker.results <- struct{}{}
		deciding := <-tasks
		requireSendBy(t, first, deciding)
		require.True(t, deciding.DecidingAttempt)
	})
}

// testClock is a clock a test sets: the state machine's windowFits reads it. Until the test sets it,
// it reads far in the future, so no copy after the first fits.
type testClock struct{ at atomic.Pointer[time.Time] }

func newTestClock() *testClock {
	c := &testClock{}
	c.set(time.Now().Add(time.Hour))
	return c
}

func (c *testClock) set(at time.Time) { c.at.Store(&at) }
func (c *testClock) now() time.Time   { return *c.at.Load() }

// startOnClock starts a state machine whose window check reads clock, and returns its first
// instruction.
func startOnClock(t *testing.T, sender RelaySenderInf, policy RelayPolicyInf, gate DecidingAttemptGate, clock *testClock) (RelayStateMachine, chan RelayStateSendInstructions, blockingChecker, RelayStateSendInstructions) {
	t.Helper()
	ctx, cancel := context.WithCancel(WithDecidingAttemptGate(context.Background(), gate))
	t.Cleanup(cancel) // the state machine stops with the test
	sm, err := NewUnifiedRelayStateMachine(ctx, routersession.NewUsedProviders(nil),
		sender, newRetryTestProtocolMessage(t, nil, nil), nil, false,
		StateMachineConfig{MaxRetries: 10, SendRelayAttempts: 3}, policy, nil, false)
	require.NoError(t, err)
	machine, ok := sm.(*UnifiedRelayStateMachine)
	require.True(t, ok)
	machine.now = clock.now
	checker := blockingChecker{summary: ResultsSummary{NodeErrors: 4}, results: make(chan struct{}, 1)}
	sm.SetResultsChecker(checker)
	tasks, err := sm.GetRelayTaskChannel()
	require.NoError(t, err)
	first := <-tasks
	require.False(t, first.IsDone(), "the first attempt goes out, whatever the clock")
	return sm, tasks, checker, first
}

// nextWithin is the next instruction, or false if none comes within wait.
func nextWithin(tasks chan RelayStateSendInstructions, wait time.Duration) (RelayStateSendInstructions, bool) {
	select {
	case next := <-tasks:
		return next, true
	case <-time.After(wait):
		return RelayStateSendInstructions{}, false
	}
}

// TestStateMachine_SendsNoCopyWhoseWindowDoesNotFitInTheBudget: no copy after the first goes out unless
// its whole attempt window fits in what is left of the request's budget (MAG-6428). For each send after
// the first other than a hedge, the state machine asks for it when the clock reads exactly its last
// moment (a window that ends as the budget ends fits), and not one nanosecond later. A retry it does not
// ask for ends the request at once, as nothing is in flight, with NoWindowLeft, and carries the failed
// dispatch's error when there was one; the deciding attempt's gate is not aimed for an attempt that is
// not sent. A hedge is decided on the window ticker's schedule, to the nanosecond at the end of the last
// whole window inside the budget.
func TestStateMachine_SendsNoCopyWhoseWindowDoesNotFitInTheBudget(t *testing.T) {
	errNoSession := errors.New("no session")
	for _, tc := range []struct {
		name     string
		policy   func() RelayPolicyInf
		trigger  func(sm RelayStateMachine, checker blockingChecker)
		deciding bool
		wantErr  error
	}{
		{
			name:    "a send repeated after a dispatch that reached no provider",
			policy:  func() RelayPolicyInf { return &retrySendPolicy{} },
			trigger: func(sm RelayStateMachine, _ blockingChecker) { sm.UpdateBatch(errNoSession) },
			wantErr: errNoSession,
		},
		{
			name:   "a retry after an attempt came back",
			policy: func() RelayPolicyInf { return &limitPolicy{} },
			trigger: func(sm RelayStateMachine, checker blockingChecker) {
				sm.UpdateBatch(nil)
				checker.results <- struct{}{}
			},
		},
		{
			name:   "the deciding attempt",
			policy: func() RelayPolicyInf { return &limitPolicy{atLimit: true} },
			trigger: func(sm RelayStateMachine, checker blockingChecker) {
				sm.UpdateBatch(nil)
				checker.results <- struct{}{}
			},
			deciding: true,
		},
	} {
		t.Run(tc.name+": its window ends as the budget ends, so it goes out", func(t *testing.T) {
			clock, gate := newTestClock(), &countingGate{open: true}
			sm, tasks, checker, first := startOnClock(t, &quietWindowSender{stubRelaySender{t: t}}, tc.policy(), gate, clock)
			clock.set(first.BudgetEnds.Add(-time.Minute))
			tc.trigger(sm, checker)
			next, ok := nextWithin(tasks, 10*time.Second)
			require.True(t, ok)
			require.False(t, next.IsDone(), "the copy is asked for")
			require.Equal(t, tc.deciding, next.DecidingAttempt)
			if tc.deciding {
				require.EqualValues(t, 1, gate.aims.Load(), "the gate is aimed for the deciding attempt it sends")
			}
		})
		t.Run(tc.name+": its window ends a nanosecond after the budget, so it does not go out", func(t *testing.T) {
			clock, gate := newTestClock(), &countingGate{open: true}
			sm, tasks, checker, first := startOnClock(t, &quietWindowSender{stubRelaySender{t: t}}, tc.policy(), gate, clock)
			clock.set(first.BudgetEnds.Add(-time.Minute).Add(time.Nanosecond))
			tc.trigger(sm, checker)
			next, ok := nextWithin(tasks, 10*time.Second)
			require.True(t, ok, "the request ends, not waits out its budget")
			require.True(t, next.IsDone(), "no copy is asked for, got a send to %d provider(s)", next.NumOfProviders)
			require.Equal(t, StopReasonNoWindowLeft, next.StopReason)
			if tc.wantErr != nil {
				require.ErrorIs(t, next.Err, tc.wantErr, "the failed dispatch's error is the request's")
			} else {
				require.NoError(t, next.Err, "the results decide the reply")
			}
			require.Zero(t, gate.aims.Load(), "no deciding attempt is aimed")
		})
	}

	// A hedge is decided on the window ticker's schedule: the tick due as a window opens asks for a
	// copy whose window is that one, and the copy fits when that window ends inside the budget. The
	// clock reads when the tick arrived, which is always a moment after it was due, so a tick read
	// anywhere inside a window is that window's.
	t.Run("a hedge goes out while the window its tick opened ends inside the budget", func(t *testing.T) {
		clock := newTestClock()
		sm, tasks, _, first := startOnClock(t, &shortWindowSender{stubRelaySender{t: t}}, &limitPolicy{}, &countingGate{}, clock)
		// 5 s is 250 whole windows of 20 ms. The tick that opens the last one arrives after the
		// budget's end less one window, the last moment a retry's window fits on the clock.
		clock.set(first.BudgetEnds.Add(-time.Nanosecond))
		sm.UpdateBatch(nil) // the first attempt went out
		hedge, ok := nextWithin(tasks, 10*time.Second)
		require.True(t, ok)
		require.False(t, hedge.IsDone(), "the copy of the budget's last whole window goes out, though its tick arrived after the budget's end less one window")
		require.Equal(t, first.BudgetEnds, hedge.SendBy, "the relay path holds it to the end of that window")
	})

	t.Run("a hedge does not go out once no whole window is left", func(t *testing.T) {
		clock := newTestClock()
		sm, tasks, _, first := startOnClock(t, &partWindowSender{stubRelaySender{t: t}}, &limitPolicy{}, &countingGate{}, clock)
		// 5010 ms is 250 whole windows of 20 ms and 10 ms more: the last whole window ends 10 ms
		// before the budget does.
		lastWholeWindowEnds := first.BudgetEnds.Add(-10 * time.Millisecond)
		clock.set(lastWholeWindowEnds.Add(time.Nanosecond))
		sm.UpdateBatch(nil) // the first attempt went out
		_, asked := nextWithin(tasks, 300*time.Millisecond)
		require.False(t, asked, "fifteen 20 ms windows pass in the budget's last 10 ms and no hedge is asked for: a window that opens there does not fit")
		clock.set(lastWholeWindowEnds)
		hedge, ok := nextWithin(tasks, 10*time.Second)
		require.True(t, ok)
		require.False(t, hedge.IsDone(), "a tick read as the last whole window ends is that window's, and its copy goes out")
		require.Equal(t, lastWholeWindowEnds, hedge.SendBy)
	})
}

// partWindowSender is a RelaySenderInf with a 5010 ms processing budget and a 20 ms attempt window: 250
// whole windows and 10 ms more.
type partWindowSender struct{ stubRelaySender }

func (partWindowSender) GetProcessingTimeout(chainlib.ChainMessage) (time.Duration, time.Duration) {
	return 5*time.Second + 10*time.Millisecond, 20 * time.Millisecond
}

// threeWindowSender is a RelaySenderInf with a 300 ms processing budget and a 100 ms attempt window:
// the chart's default 30 s budget and 10 s window, scaled down.
type threeWindowSender struct{ stubRelaySender }

func (threeWindowSender) GetProcessingTimeout(chainlib.ChainMessage) (time.Duration, time.Duration) {
	return 300 * time.Millisecond, 100 * time.Millisecond
}

// TestStateMachine_HedgesOnTheTickerSchedule: on the real window ticker, a budget of three whole windows
// sends three copies when every copy stays silent: the first attempt and a hedge at each of the two
// ticks inside the budget (MAG-6428). The second hedge's window ends as the budget ends, so it fits.
// Its tick always arrives a moment after the budget's end less one window, and read on the clock that
// moment declined it in every run. Ten runs, so that no run's scheduling can decline it.
func TestStateMachine_HedgesOnTheTickerSchedule(t *testing.T) {
	for run := 1; run <= 10; run++ {
		ctx, cancel := context.WithCancel(context.Background())
		sm, err := NewUnifiedRelayStateMachine(ctx, routersession.NewUsedProviders(nil),
			&threeWindowSender{stubRelaySender{t: t}}, newRetryTestProtocolMessage(t, nil, nil), nil, false,
			StateMachineConfig{MaxRetries: 10, SendRelayAttempts: 3, EnableTimeoutPriority: true}, &limitPolicy{}, nil, false)
		require.NoError(t, err)
		sm.SetResultsChecker(blockingChecker{results: make(chan struct{})}) // no copy ever answers
		tasks, err := sm.GetRelayTaskChannel()
		require.NoError(t, err)

		copies := 0
		var end RelayStateSendInstructions
		for end.StopReason == "" {
			next, ok := nextWithin(tasks, 10*time.Second)
			require.True(t, ok, "run %d: the request ends", run)
			if next.IsDone() {
				end = next
				continue
			}
			copies++
			require.Less(t, copies, 10, "run %d: the request ends", run)
			sm.UpdateBatch(nil) // the copy went out
		}
		cancel()
		require.Equal(t, 3, copies, "run %d: the first attempt, and a hedge at each tick inside the budget", run)
		require.Equal(t, StopReasonProcessingTimeout, end.StopReason, "run %d: every copy stayed silent", run)
	}
}

// threeWindowsOf400msSender is a RelaySenderInf with a 1200 ms processing budget and a 400 ms attempt
// window: three whole windows.
type threeWindowsOf400msSender struct{ stubRelaySender }

func (threeWindowsOf400msSender) GetProcessingTimeout(chainlib.ChainMessage) (time.Duration, time.Duration) {
	return 1200 * time.Millisecond, 400 * time.Millisecond
}

// TestStateMachine_ACallerDeadlineLeavesTheHedgesTheirSchedule: the window ticker's schedule is
// measured on the router's own budget too, not on a caller's earlier deadline (MAG-6428). With a 1200 ms
// budget, a 400 ms window and a caller that allows 1000 ms, each of the two ticks inside the router's
// budget sends a hedge, as on main. The second goes out before the caller's deadline, which ends the
// request; a copy that deadline cuts counts against no one (common.CallerDeadlinePassed). Measured on
// the caller's deadline, the second hedge's window did not fit.
func TestStateMachine_ACallerDeadlineLeavesTheHedgesTheirSchedule(t *testing.T) {
	// Built before the caller's clock starts: it loads the specs, which takes a while under -race, and
	// the second tick must come well before the caller's deadline.
	protocolMessage := newRetryTestProtocolMessage(t, nil, nil)
	callerCtx, cancelCaller := context.WithTimeout(context.Background(), 1000*time.Millisecond)
	defer cancelCaller()
	callerDeadline, _ := callerCtx.Deadline()
	ctx, cancel := context.WithCancel(common.WithCallerDeadline(callerCtx)) // as the gRPC listener records it
	defer cancel()
	sm, err := NewUnifiedRelayStateMachine(ctx, routersession.NewUsedProviders(nil),
		&threeWindowsOf400msSender{stubRelaySender{t: t}}, protocolMessage, nil, false,
		StateMachineConfig{MaxRetries: 10, SendRelayAttempts: 3, EnableTimeoutPriority: true}, &limitPolicy{}, nil, false)
	require.NoError(t, err)
	sm.SetResultsChecker(blockingChecker{results: make(chan struct{})}) // no copy ever answers
	tasks, err := sm.GetRelayTaskChannel()
	require.NoError(t, err)

	var hedges []RelayStateSendInstructions
	var end RelayStateSendInstructions
	for copies := 0; end.StopReason == ""; copies++ {
		next, ok := nextWithin(tasks, 10*time.Second)
		require.True(t, ok, "the request ends")
		require.Less(t, copies, 10, "the request ends")
		if next.IsDone() {
			end = next
			continue
		}
		if copies > 0 {
			hedges = append(hedges, next)
		}
		sm.UpdateBatch(nil) // the copy went out
	}
	require.Len(t, hedges, 2, "a hedge at each tick inside the router's budget")
	for _, hedge := range hedges {
		require.Equal(t, callerDeadline, hedge.BudgetEnds, "no copy goes out after the caller's deadline")
		require.True(t, hedge.SendBy.After(hedge.BudgetEnds), "its schedule is the router's 1200 ms, not the caller's 1000 ms")
	}
	require.Equal(t, StopReasonCallerGone, end.StopReason, "the caller's deadline ended the request")
}

// chartBudgetSender is a RelaySenderInf with the chart's default 30 s processing budget and a 10 s
// attempt window.
type chartBudgetSender struct{ stubRelaySender }

func (chartBudgetSender) GetProcessingTimeout(chainlib.ChainMessage) (time.Duration, time.Duration) {
	return 30 * time.Second, 10 * time.Second
}

// TestStateMachine_ACallerDeadlineLeavesTheRetryItsWindow: a gRPC caller's own deadline ends the
// request, and no copy goes out after it, but a copy's window is measured on the router's own budget
// (MAG-6428). With a 30 s budget and a 10 s window, a caller that allows 5 s or 10 s, half a window or
// one, still gets its retry after a first attempt that fails at once, as on main. The retry carries the
// caller's deadline as the end of its budget and the router's budget less one window as its SendBy, so
// the relay path sends it. Measured on the caller's deadline, no retry's window fitted. A copy the
// caller's deadline cuts counts against no one (common.CallerDeadlinePassed).
func TestStateMachine_ACallerDeadlineLeavesTheRetryItsWindow(t *testing.T) {
	for _, callerTimeout := range []time.Duration{5 * time.Second, 10 * time.Second} {
		for _, tc := range []struct {
			name       string
			policy     func() RelayPolicyInf
			failAtOnce func(sm RelayStateMachine, checker blockingChecker)
		}{
			{
				name:       "its first dispatch reached no provider",
				policy:     func() RelayPolicyInf { return &retrySendPolicy{} },
				failAtOnce: func(sm RelayStateMachine, _ blockingChecker) { sm.UpdateBatch(errors.New("no session")) },
			},
			{
				name:   "its first attempt came back without an answer",
				policy: func() RelayPolicyInf { return &limitPolicy{} },
				failAtOnce: func(sm RelayStateMachine, checker blockingChecker) {
					sm.UpdateBatch(nil)
					checker.results <- struct{}{}
				},
			},
		} {
			t.Run(fmt.Sprintf("a caller deadline of %s, %s", callerTimeout, tc.name), func(t *testing.T) {
				callerCtx, cancelCaller := context.WithTimeout(context.Background(), callerTimeout)
				t.Cleanup(cancelCaller)
				callerDeadline, _ := callerCtx.Deadline()
				ctx, cancel := context.WithCancel(common.WithCallerDeadline(callerCtx)) // as the gRPC listener records it
				t.Cleanup(cancel)
				before := time.Now()
				sm, err := NewUnifiedRelayStateMachine(ctx, routersession.NewUsedProviders(nil),
					&chartBudgetSender{stubRelaySender{t: t}}, newRetryTestProtocolMessage(t, nil, nil), nil, false,
					StateMachineConfig{MaxRetries: 10, SendRelayAttempts: 3}, tc.policy(), nil, false)
				require.NoError(t, err)
				checker := blockingChecker{summary: ResultsSummary{NodeErrors: 1}, results: make(chan struct{}, 1)}
				sm.SetResultsChecker(checker)
				tasks, err := sm.GetRelayTaskChannel()
				require.NoError(t, err)
				first := <-tasks
				after := time.Now()
				require.False(t, first.IsDone())
				require.Equal(t, callerDeadline, first.BudgetEnds, "setup: the caller's deadline comes before the router's 30 s")

				tc.failAtOnce(sm, checker)
				retry, ok := nextWithin(tasks, 10*time.Second)
				require.True(t, ok)
				require.False(t, retry.IsDone(), "the request is retried, got its end with %q", retry.StopReason)
				require.Equal(t, callerDeadline, retry.BudgetEnds, "no copy goes out after the caller's deadline")
				require.False(t, retry.SendBy.Before(before.Add(20*time.Second)), "the router's 30 s budget less one 10 s window, got %s", retry.SendBy.Sub(before))
				require.False(t, retry.SendBy.After(after.Add(20*time.Second)), "the router's 30 s budget less one 10 s window, got %s", retry.SendBy.Sub(before))
				now := time.Now()
				require.False(t, BudgetSpent(retry.BudgetEnds, now), "the relay path sends it: the caller's deadline has not passed")
				require.True(t, WindowFits(retry.SendBy, now), "the relay path sends it: its window fits in the router's budget")
			})
		}
	}
}

// shortBudgetSender is a RelaySenderInf with a 1 s processing budget and a 1 min attempt window: no
// window fits in the budget, and none comes round while a test runs.
type shortBudgetSender struct{ stubRelaySender }

func (shortBudgetSender) GetProcessingTimeout(chainlib.ChainMessage) (time.Duration, time.Duration) {
	return time.Second, time.Minute
}

// halfSecondWindowSender is a RelaySenderInf with a 10 s processing budget and a 500 ms attempt window,
// long enough that a test answers an instruction well inside it.
type halfSecondWindowSender struct{ stubRelaySender }

func (halfSecondWindowSender) GetProcessingTimeout(chainlib.ChainMessage) (time.Duration, time.Duration) {
	return 10 * time.Second, 500 * time.Millisecond
}

// startForDeclines starts a state machine on usedProviders and analytics, and returns its first
// instruction, which has gone out.
func startForDeclines(t *testing.T, sender RelaySenderInf, policy RelayPolicyInf, usedProviders *routersession.UsedProviders, analytics *metrics.RelayMetrics) (RelayStateMachine, chan RelayStateSendInstructions, blockingChecker) {
	t.Helper()
	ctx, cancel := context.WithCancel(WithDecidingAttemptGate(context.Background(), &countingGate{open: true}))
	t.Cleanup(cancel) // the state machine stops with the test
	sm, err := NewUnifiedRelayStateMachine(ctx, usedProviders, sender, newRetryTestProtocolMessage(t, nil, nil), analytics, false,
		StateMachineConfig{MaxRetries: 10, SendRelayAttempts: 3, EnableTimeoutPriority: true}, policy, nil, false)
	require.NoError(t, err)
	checker := blockingChecker{summary: ResultsSummary{NodeErrors: 1}, results: make(chan struct{}, 1)}
	sm.SetResultsChecker(checker)
	tasks, err := sm.GetRelayTaskChannel()
	require.NoError(t, err)
	first := <-tasks
	require.False(t, first.IsDone(), "the first attempt")
	return sm, tasks, checker
}

// TestStateMachine_SendsNoFurtherCopyWhenTheRelayPathSentNone: the relay path reports ErrNoWindowLeft
// for an instruction it sent no copy of, because by the time the copy could leave, less than one
// attempt window of the budget was left (MAG-6428). The state machine then asks for no further copy,
// without asking the policy, as when it finds no window left itself. With nothing in flight the request
// ends at once with NoWindowLeft, and with the error of the failed dispatch the declined send would
// have repeated, when there was one. A hedge or a deciding attempt that was not sent is neither
// counted as sent nor waited for. A copy still out keeps the request waiting, and the budget's end
// then makes it ProcessingTimeout.
func TestStateMachine_SendsNoFurtherCopyWhenTheRelayPathSentNone(t *testing.T) {
	t.Run("a retry after an attempt came back, nothing in flight", func(t *testing.T) {
		sm, tasks, checker := startForDeclines(t, &quietWindowSender{stubRelaySender{t: t}}, &retrySendPolicy{}, routersession.NewUsedProviders(nil), nil)
		sm.UpdateBatch(nil)           // the first attempt went out
		checker.results <- struct{}{} // it came back without an answer, and the policy retries
		retry := <-tasks
		require.False(t, retry.IsDone(), "the retry is asked for: its window fits")
		sm.UpdateBatch(ErrNoWindowLeft) // its copy would have left too late
		end, ok := nextWithin(tasks, 10*time.Second)
		require.True(t, ok)
		require.True(t, end.IsDone(), "no further copy is asked for, got a send to %d provider(s)", end.NumOfProviders)
		require.Equal(t, StopReasonNoWindowLeft, end.StopReason)
		require.NoError(t, end.Err, "the results decide the reply")
	})

	t.Run("a send repeated after a dispatch that reached no provider", func(t *testing.T) {
		errNoSession := errors.New("no session")
		sm, tasks, _ := startForDeclines(t, &quietWindowSender{stubRelaySender{t: t}}, &retrySendPolicy{}, routersession.NewUsedProviders(nil), nil)
		sm.UpdateBatch(errNoSession) // the dispatch reached no provider, and the policy sends it again
		repeated := <-tasks
		require.False(t, repeated.IsDone(), "the send is repeated: its window fits")
		sm.UpdateBatch(ErrNoWindowLeft)
		end, ok := nextWithin(tasks, 10*time.Second)
		require.True(t, ok)
		require.True(t, end.IsDone(), "the send is not repeated again, got a send to %d provider(s)", end.NumOfProviders)
		require.Equal(t, StopReasonNoWindowLeft, end.StopReason)
		require.ErrorIs(t, end.Err, errNoSession, "the failed dispatch's error is the request's")
	})

	t.Run("hedges that were not sent are not counted", func(t *testing.T) {
		analytics := &metrics.RelayMetrics{}
		sm, tasks, _ := startForDeclines(t, &shortWindowSender{stubRelaySender{t: t}}, &limitPolicy{}, routersession.NewUsedProviders(nil), analytics)
		sm.UpdateBatch(nil) // the first attempt went out
		hedges := 0
		for {
			next, ok := nextWithin(tasks, 10*time.Second)
			require.True(t, ok, "the request ends")
			if next.IsDone() {
				require.Equal(t, StopReasonNoWindowLeft, next.StopReason)
				break
			}
			hedges++
			require.Less(t, hedges, 100, "the request ends once a hedge is not sent")
			sm.UpdateBatch(ErrNoWindowLeft)
		}
		require.Positive(t, hedges, "setup: the window asked for a hedge")
		require.Zero(t, analytics.HedgeCount, "no hedge went out")
	})

	t.Run("a deciding attempt that was not sent is not waited for", func(t *testing.T) {
		usedProviders := routersession.NewUsedProviders(nil)
		sm, tasks, checker := startForDeclines(t, &halfSecondWindowSender{stubRelaySender{t: t}}, &limitPolicy{atLimit: true}, usedProviders, nil)
		usedProviders.AddUsed(routersession.ConsumerSessionsMap{"provider@still-out": &routersession.SessionInfo{}}, nil)
		sm.UpdateBatch(nil)           // the first attempt went out, and is still out
		checker.results <- struct{}{} // another came back at the limits: the deciding attempt
		deciding := <-tasks
		require.True(t, deciding.DecidingAttempt, "setup: the deciding attempt is asked for")
		sm.UpdateBatch(ErrNoWindowLeft)
		next, asked := nextWithin(tasks, 1200*time.Millisecond)
		require.False(t, asked, "two attempt windows pass: the request waits for the attempt still out, not for the deciding attempt, got %+v", next)
	})

	t.Run("a copy still out keeps the request waiting until the budget ends", func(t *testing.T) {
		usedProviders := routersession.NewUsedProviders(nil)
		sm, tasks, _ := startForDeclines(t, &shortBudgetSender{stubRelaySender{t: t}}, &limitPolicy{}, usedProviders, nil)
		usedProviders.AddUsed(routersession.ConsumerSessionsMap{"provider@still-out": &routersession.SessionInfo{}}, nil)
		sm.UpdateBatch(nil)             // the first attempt went out, and is still out
		sm.UpdateBatch(ErrNoWindowLeft) // a later copy was not sent
		_, asked := nextWithin(tasks, 300*time.Millisecond)
		require.False(t, asked, "the request waits for the attempt still out")
		end, ok := nextWithin(tasks, 10*time.Second)
		require.True(t, ok)
		require.True(t, end.IsDone())
		require.Equal(t, StopReasonProcessingTimeout, end.StopReason, "the budget ran out with an attempt out")
		require.ErrorIs(t, end.Err, context.DeadlineExceeded)
	})
}

// TestStateMachine_EveryRetryCarriesWhenTheRequestBudgetEnds: a send repeated after a dispatch that
// reached no provider, and a retry after the attempts came back without an answer, carry the
// request's processing deadline too, as the first attempt and a hedge do. The relay path reads it to
// send no copy once the budget has ended, and to keep an attempt sent after then from counting
// against its endpoint (MAG-6428). stubRelaySender's window is 1 s, so no hedge comes in between.
func TestStateMachine_EveryRetryCarriesWhenTheRequestBudgetEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sm, err := NewUnifiedRelayStateMachine(ctx, routersession.NewUsedProviders(nil),
		&stubRelaySender{t: t}, newRetryTestProtocolMessage(t, nil, nil), nil, false,
		StateMachineConfig{MaxRetries: 10, SendRelayAttempts: 3}, &retrySendPolicy{}, nil, false)
	require.NoError(t, err)
	checker := blockingChecker{summary: ResultsSummary{NodeErrors: 1}, results: make(chan struct{}, 1)}
	sm.SetResultsChecker(checker)

	tasks, err := sm.GetRelayTaskChannel()
	require.NoError(t, err)
	first := <-tasks
	require.False(t, first.IsDone(), "the first attempt")
	require.False(t, first.BudgetEnds.IsZero(), "the first attempt carries the budget's end")

	sm.UpdateBatch(errors.New("no session")) // the dispatch reached no provider, and the policy sends it again
	repeated := <-tasks
	require.False(t, repeated.IsDone(), "the send is repeated")
	require.Equal(t, first.BudgetEnds, repeated.BudgetEnds, "a send repeated after a failed dispatch carries the same end")
	sm.UpdateBatch(nil) // it went out

	checker.results <- struct{}{} // the attempts came back without an answer, and the policy retries
	retry := <-tasks
	require.False(t, retry.IsDone(), "a retry after the results")
	require.Equal(t, first.BudgetEnds, retry.BudgetEnds, "a retry after the results carries the same end")
}

// TestWindowFits: a copy's whole attempt window fits in what is left of the budget up to and including
// the moment it would end exactly as the budget ends, and not one nanosecond later. With no end or no
// window known, any moment fits (MAG-6428).
func TestWindowFits(t *testing.T) {
	ends := time.Now()
	sendBy := LastSendWithAWindow(ends, time.Second)
	require.Equal(t, ends.Add(-time.Second), sendBy)
	require.True(t, WindowFits(sendBy, sendBy.Add(-time.Hour)), "well inside the budget")
	require.True(t, WindowFits(sendBy, sendBy), "the window ends as the budget ends")
	require.False(t, WindowFits(sendBy, sendBy.Add(time.Nanosecond)), "the window ends a nanosecond after the budget")
	require.True(t, LastSendWithAWindow(time.Time{}, time.Second).IsZero(), "no end known")
	require.True(t, LastSendWithAWindow(ends, 0).IsZero(), "no window known")
	require.True(t, WindowFits(time.Time{}, ends.Add(time.Hour)), "no last moment: always fits")
}

// TestLastHedgeOnTheSchedule: the k-th tick of the window ticker, due k windows after the budget's
// start and arriving a moment later, has its copy fit exactly when (k+1) windows fit in the budget
// (MAG-6428). Its last moment is the end of the last whole window inside the budget.
func TestLastHedgeOnTheSchedule(t *testing.T) {
	start := time.Now()
	const window = 10 * time.Second
	for _, tc := range []struct {
		name   string
		budget time.Duration
		// fits[k-1] is whether the k-th tick's copy fits: (k+1)·window ≤ budget.
		fits []bool
	}{
		{name: "three whole windows, the chart's 30 s and 10 s", budget: 30 * time.Second, fits: []bool{true, true, false}},
		{name: "two and a half windows", budget: 25 * time.Second, fits: []bool{true, false, false}},
		{name: "one window", budget: window, fits: []bool{false, false}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			last := LastHedgeOnTheSchedule(start, tc.budget, window)
			for k, fits := range tc.fits {
				due := start.Add(time.Duration(k+1) * window)
				require.Equal(t, fits, WindowFits(last, due.Add(time.Nanosecond)), "tick %d, a nanosecond late", k+1)
				require.Equal(t, fits, WindowFits(last, due.Add(window-time.Nanosecond)), "tick %d, a nanosecond less than one window late", k+1)
			}
		})
	}
	require.True(t, LastHedgeOnTheSchedule(time.Time{}, time.Minute, window).IsZero(), "no start known")
	require.True(t, LastHedgeOnTheSchedule(start, time.Minute, 0).IsZero(), "no window known")
}

func TestBudgetSpent(t *testing.T) {
	ends := time.Now()
	require.False(t, BudgetSpent(time.Time{}, ends.Add(time.Hour)), "no end known: never spent")
	require.False(t, BudgetSpent(ends, ends.Add(-time.Nanosecond)), "before the end")
	require.True(t, BudgetSpent(ends, ends), "at the end")
	require.True(t, BudgetSpent(ends, ends.Add(time.Millisecond)), "after the end")
}
