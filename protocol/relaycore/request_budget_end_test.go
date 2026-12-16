package relaycore

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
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

// TestStateMachine_AsksForNoAttemptOnceTheRequestBudgetHasEnded drives the state machine's loop with a
// request whose deadline has passed while its context still reads as live. The attempt window comes
// round many times in that gap, and the policy would hedge each time; the state machine asks for no
// attempt, and stops the request on its budget at once, without waiting for the context to close
// (MAG-6428).
func TestStateMachine_AsksForNoAttemptOnceTheRequestBudgetHasEnded(t *testing.T) {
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
		require.True(t, next.IsDone(), "no attempt is asked for after the budget ended, got a send to %d provider(s)", next.NumOfProviders)
		require.ErrorIs(t, next.Err, context.DeadlineExceeded, "the request stops on its budget")
		require.Equal(t, StopReasonProcessingTimeout, next.StopReason)
		require.NoError(t, requestCtx.Err(), "it stops on the clock, before the context's timer has run")
	case <-time.After(10 * time.Second):
		t.Fatal("the request never stopped")
	}
}

// TestStateMachine_EverySendCarriesWhenTheRequestBudgetEnds: the first attempt and a hedge both carry
// the request's processing deadline, which the relay path reads to send no copy after it (MAG-6428).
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
	sm.UpdateBatch(nil) // the first attempt went out

	hedge := <-tasks
	require.False(t, hedge.IsDone(), "the window passed: a hedge")
	require.Equal(t, first.BudgetEnds, hedge.BudgetEnds, "a hedge carries the same end")
	require.False(t, hedge.BudgetSpentAt(time.Now()))
	require.True(t, hedge.BudgetSpentAt(hedge.BudgetEnds))
}

func TestBudgetSpent(t *testing.T) {
	ends := time.Now()
	require.False(t, BudgetSpent(time.Time{}, ends.Add(time.Hour)), "no end known: never spent")
	require.False(t, BudgetSpent(ends, ends.Add(-time.Nanosecond)), "before the end")
	require.True(t, BudgetSpent(ends, ends), "at the end")
	require.True(t, BudgetSpent(ends, ends.Add(time.Millisecond)), "after the end")
}
