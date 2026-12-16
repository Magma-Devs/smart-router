package rpcsmartrouter

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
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
// the request's budget ended sends nothing and reports nothing to the batch; the loop waits for the
// state machine's stop (rulebook Part I R-Q, MAG-6428). One that arrives within the budget is sent on a
// context that carries the budget's end, and its result goes back to the batch.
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
		require.Empty(t, sink.updates, "nothing went out, so nothing is reported to the batch")
		require.Equal(t, relaycore.StopReasonProcessingTimeout, sink.stopReason)
	})

	t.Run("within the budget the copy is sent, carrying the budget's end", func(t *testing.T) {
		ends := time.Now().Add(time.Hour)
		sink, dispatched, err, done := runTasks(t,
			relaycore.RelayStateSendInstructions{NumOfProviders: 1, BudgetEnds: ends},
			relaycore.RelayStateSendInstructions{NumOfProviders: 1, BudgetEnds: ends, DecidingAttempt: true},
			relaycore.RelayStateSendInstructions{Done: true, StopReason: "Success"})
		require.True(t, done)
		require.NoError(t, err)
		require.Len(t, dispatched, 2)
		require.Equal(t, ends, requestBudgetEndsOf(dispatched[0]))
		require.False(t, isDecidingDispatch(dispatched[0]))
		require.Equal(t, ends, requestBudgetEndsOf(dispatched[1]))
		require.True(t, isDecidingDispatch(dispatched[1]), "the deciding attempt keeps its mark beside the budget's end")
		require.Equal(t, []error{errDispatchForTest, errDispatchForTest}, sink.updates)
		require.Equal(t, "Success", sink.stopReason)
	})

	t.Run("an instruction with no end known is sent", func(t *testing.T) {
		_, dispatched, _, done := runTasks(t, relaycore.RelayStateSendInstructions{NumOfProviders: 1}, stop)
		require.True(t, done)
		require.Len(t, dispatched, 1)
		require.True(t, requestBudgetEndsOf(dispatched[0]).IsZero())
	})

	t.Run("a closed channel is not done", func(t *testing.T) {
		_, _, err, done := runTasks(t)
		require.False(t, done)
		require.NoError(t, err)
	})
}

// TestBudgetSpentWhileOut: an attempt counts as cut off by the request's budget, which lifts its
// cancellation exemption, only when it was sent before the budget ended and the request then stopped
// on it. An attempt sent after the budget ended keeps the exemption, and is no protocol failure
// either (MAG-6428).
func TestBudgetSpentWhileOut(t *testing.T) {
	cancelled := classifyAndWrap(context.Canceled, common.ChainFamilyEVM, common.TransportJsonRPC)
	for _, tc := range []struct {
		name            string
		sentAfterBudget bool
		stopReason      string
		wantExempt      bool
	}{
		{"sent within the budget, still silent when it ended", false, relaycore.StopReasonProcessingTimeout, false},
		{"sent after the budget ended", true, relaycore.StopReasonProcessingTimeout, true},
		{"a race loser", false, "Success", true},
		{"a race loser sent after the budget ended", true, "Success", true},
		{"a caller that hung up", false, relaycore.StopReasonCallerGone, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			budgetExpired := budgetSpentWhileOut(tc.sentAfterBudget, func() string { return tc.stopReason })
			require.Equal(t, tc.wantExempt, endpointCancellationIsExempt(true, budgetExpired))
			require.Equal(t, !tc.wantExempt, isProtocolFailure(common.TransportJsonRPC, cancelled, true, budgetExpired, false),
				"the protocol-error count reads the attempt the same way")
		})
	}
}

func TestRequestBudgetEndsOnTheDispatchContext(t *testing.T) {
	ctx := context.Background()
	require.True(t, requestBudgetEndsOf(ctx).IsZero())
	require.Equal(t, ctx, withRequestBudgetEnds(ctx, time.Time{}), "a zero end is not carried")
	ends := time.Now()
	require.Equal(t, ends, requestBudgetEndsOf(withRequestBudgetEnds(ctx, ends)))
}
