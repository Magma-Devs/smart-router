package rpcsmartrouter

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/relaycore"
)

// recordingTaskSink is a relayTaskSink that records what runRelayTasks tells it.
type recordingTaskSink struct {
	stopReason string
	updates    []error
}

func (s *recordingTaskSink) SetStopReason(reason string) { s.stopReason = reason }
func (s *recordingTaskSink) UpdateBatch(err error)       { s.updates = append(s.updates, err) }

// runTasks runs runRelayTasks over the given instructions, recording each dispatch's context.
func runTasks(t *testing.T, instructions ...relaycore.RelayStateSendInstructions) (*recordingTaskSink, []context.Context, error, bool) {
	t.Helper()
	tasks := make(chan relaycore.RelayStateSendInstructions, len(instructions))
	for _, instruction := range instructions {
		tasks <- instruction
	}
	close(tasks)
	sink := &recordingTaskSink{}
	var dispatched []context.Context
	err, done := runRelayTasks(context.Background(), tasks, sink, func(taskCtx context.Context, _ relaycore.RelayStateSendInstructions) error {
		dispatched = append(dispatched, taskCtx)
		return errDispatchForTest
	})
	return sink, dispatched, err, done
}

var errDispatchForTest = errors.New("dispatch result")

// TestRunRelayTasks_SendsNoCopyOnceTheRequestBudgetHasEnded: an instruction that reaches the loop after
// the request's budget ended sends nothing, and the loop reports relaycore.ErrNoWindowLeft for it, so
// the state machine asks for no further copy (rulebook Part I R-Q, MAG-6428). One that arrives within
// the budget is sent on a context that carries the request's budget, and its result goes back to the
// batch.
func TestRunRelayTasks_SendsNoCopyOnceTheRequestBudgetHasEnded(t *testing.T) {
	ended := time.Now().Add(-time.Millisecond)
	stop := relaycore.RelayStateSendInstructions{Done: true, Err: context.DeadlineExceeded, StopReason: relaycore.StopReasonProcessingTimeout}

	t.Run("after the budget ended nothing is sent", func(t *testing.T) {
		sink, dispatched, err, done := runTasks(t,
			relaycore.RelayStateSendInstructions{NumOfProviders: 1, BudgetEnds: ended},
			relaycore.RelayStateSendInstructions{NumOfProviders: 1, BudgetEnds: ended, DecidingAttempt: true},
			stop)
		require.True(t, done)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Empty(t, dispatched, "no copy is sent")
		require.Equal(t, []error{relaycore.ErrNoWindowLeft, relaycore.ErrNoWindowLeft}, sink.updates,
			"each instruction not sent is reported as no copy sent")
		require.Equal(t, relaycore.StopReasonProcessingTimeout, sink.stopReason)
	})

	t.Run("within the budget the copy is sent, carrying the request's budget", func(t *testing.T) {
		ends := time.Now().Add(time.Hour)
		sendBy := ends.Add(-time.Minute)
		sink, dispatched, err, done := runTasks(t,
			relaycore.RelayStateSendInstructions{NumOfProviders: 1, BudgetEnds: ends},
			relaycore.RelayStateSendInstructions{NumOfProviders: 1, BudgetEnds: ends, SendBy: sendBy, DecidingAttempt: true},
			relaycore.RelayStateSendInstructions{Done: true, StopReason: "Success"})
		require.True(t, done)
		require.NoError(t, err)
		require.Len(t, dispatched, 2)
		require.Equal(t, requestBudget{ends: ends}, requestBudgetOf(dispatched[0]), "the first instruction carries no SendBy")
		require.False(t, isDecidingDispatch(dispatched[0]))
		require.Equal(t, requestBudget{ends: ends, sendBy: sendBy}, requestBudgetOf(dispatched[1]))
		require.True(t, isDecidingDispatch(dispatched[1]), "the deciding attempt keeps its mark beside the budget")
		require.Equal(t, []error{errDispatchForTest, errDispatchForTest}, sink.updates)
		require.Equal(t, "Success", sink.stopReason)
	})

	t.Run("an instruction that knows no budget is sent", func(t *testing.T) {
		_, dispatched, _, done := runTasks(t, relaycore.RelayStateSendInstructions{NumOfProviders: 1}, stop)
		require.True(t, done)
		require.Len(t, dispatched, 1)
		require.Equal(t, requestBudget{}, requestBudgetOf(dispatched[0]))
	})

	t.Run("a closed channel is not done", func(t *testing.T) {
		_, _, err, done := runTasks(t)
		require.False(t, done)
		require.NoError(t, err)
	})
}

// TestRunRelayTasks_SendsNoCopyWhoseWindowNoLongerFits: a copy goes out only with its whole attempt
// window inside what is left of the request's budget. An instruction that reaches the loop after its
// SendBy, while the budget itself remains, sends nothing and is reported as no copy sent, as one after
// the budget's end is; one whose window still fits is sent (MAG-6428). The state machine asks for no
// copy after SendBy, so this catches an instruction that waited in the channel while an earlier
// dispatch ran.
func TestRunRelayTasks_SendsNoCopyWhoseWindowNoLongerFits(t *testing.T) {
	ends := time.Now().Add(time.Hour)
	passed := time.Now().Add(-time.Millisecond)
	sink, dispatched, err, done := runTasks(t,
		relaycore.RelayStateSendInstructions{NumOfProviders: 1, BudgetEnds: ends, SendBy: passed},
		relaycore.RelayStateSendInstructions{NumOfProviders: 1, BudgetEnds: ends, SendBy: passed, DecidingAttempt: true},
		relaycore.RelayStateSendInstructions{NumOfProviders: 1, BudgetEnds: ends, SendBy: ends.Add(-time.Minute)},
		relaycore.RelayStateSendInstructions{Done: true, StopReason: relaycore.StopReasonNoWindowLeft})
	require.True(t, done)
	require.NoError(t, err)
	require.Len(t, dispatched, 1, "only the copy whose window still fits is sent")
	require.False(t, isDecidingDispatch(dispatched[0]))
	require.Equal(t, []error{relaycore.ErrNoWindowLeft, relaycore.ErrNoWindowLeft, errDispatchForTest}, sink.updates,
		"a copy not sent is reported as such, a copy sent as its dispatch returned")
	require.Equal(t, relaycore.StopReasonNoWindowLeft, sink.stopReason)
}

func TestRequestBudgetOnTheDispatchContext(t *testing.T) {
	ctx := context.Background()
	require.Equal(t, requestBudget{}, requestBudgetOf(ctx))
	require.Equal(t, ctx, withRequestBudget(ctx, requestBudget{}), "a budget that knows nothing is not carried")
	ends := time.Now()
	for _, budget := range []requestBudget{{ends: ends}, {sendBy: ends}, {ends: ends, sendBy: ends.Add(-time.Second)}} {
		require.Equal(t, budget, requestBudgetOf(withRequestBudget(ctx, budget)))
	}
}

// TestRequestBudget_NoCopyLeavesAt: a copy leaves too late from the moment the budget ends, or from the
// first moment after its SendBy, whose window ends exactly as the budget does and so still fits
// (MAG-6428). A budget that knows neither limits nothing.
func TestRequestBudget_NoCopyLeavesAt(t *testing.T) {
	ends := time.Now()
	sendBy := ends.Add(-time.Second)
	for _, tc := range []struct {
		name   string
		budget requestBudget
		now    time.Time
		want   bool
	}{
		{"no budget known", requestBudget{}, ends.Add(time.Hour), false},
		{"a nanosecond before the end, no SendBy", requestBudget{ends: ends}, ends.Add(-time.Nanosecond), false},
		{"as the budget ends", requestBudget{ends: ends}, ends, true},
		{"after the budget ended", requestBudget{ends: ends, sendBy: sendBy}, ends.Add(time.Millisecond), true},
		{"at SendBy, the window ending with the budget", requestBudget{ends: ends, sendBy: sendBy}, sendBy, false},
		{"a nanosecond after SendBy", requestBudget{ends: ends, sendBy: sendBy}, sendBy.Add(time.Nanosecond), true},
		{"SendBy passed, no end known", requestBudget{sendBy: sendBy}, sendBy.Add(time.Nanosecond), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, tc.budget.noCopyLeavesAt(tc.now))
		})
	}
}
