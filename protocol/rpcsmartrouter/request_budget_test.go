package rpcsmartrouter

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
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
// context that carries its clock, the budget's end and its window's start, and its result goes back to
// the batch.
func TestRunRelayTasks_SendsNoCopyOnceTheRequestBudgetHasEnded(t *testing.T) {
	ended := time.Now().Add(-time.Millisecond)
	stop := relaycore.RelayStateSendInstructions{Done: true, Err: context.DeadlineExceeded, StopReason: relaycore.StopReasonProcessingTimeout}

	t.Run("after the budget ended nothing is sent", func(t *testing.T) {
		sink, dispatched, err, done := runTasks(t,
			relaycore.RelayStateSendInstructions{NumOfProviders: 1, BudgetEnds: ended, WindowStarts: ended.Add(-time.Second)},
			relaycore.RelayStateSendInstructions{NumOfProviders: 1, BudgetEnds: ended, WindowStarts: ended.Add(-time.Second), DecidingAttempt: true},
			stop)
		require.True(t, done)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Empty(t, dispatched, "no copy is sent")
		require.Empty(t, sink.updates, "nothing went out, so nothing is reported to the batch")
		require.Equal(t, relaycore.StopReasonProcessingTimeout, sink.stopReason)
	})

	t.Run("within the budget the copy is sent, carrying its clock", func(t *testing.T) {
		ends, starts := time.Now().Add(time.Hour), time.Now()
		sink, dispatched, err, done := runTasks(t,
			relaycore.RelayStateSendInstructions{NumOfProviders: 1, BudgetEnds: ends, WindowStarts: starts},
			relaycore.RelayStateSendInstructions{NumOfProviders: 1, BudgetEnds: ends, WindowStarts: starts.Add(time.Second), DecidingAttempt: true},
			relaycore.RelayStateSendInstructions{Done: true, StopReason: "Success"})
		require.True(t, done)
		require.NoError(t, err)
		require.Len(t, dispatched, 2)
		require.Equal(t, requestClock{budgetEnds: ends, windowStarts: starts}, requestClockOf(dispatched[0]))
		require.False(t, isDecidingDispatch(dispatched[0]))
		require.Equal(t, requestClock{budgetEnds: ends, windowStarts: starts.Add(time.Second)}, requestClockOf(dispatched[1]))
		require.True(t, isDecidingDispatch(dispatched[1]), "the deciding attempt keeps its mark beside its clock")
		require.Equal(t, []error{errDispatchForTest, errDispatchForTest}, sink.updates)
		require.Equal(t, "Success", sink.stopReason)
	})

	t.Run("an instruction with no clock is sent", func(t *testing.T) {
		_, dispatched, _, done := runTasks(t, relaycore.RelayStateSendInstructions{NumOfProviders: 1}, stop)
		require.True(t, done)
		require.Len(t, dispatched, 1)
		require.Equal(t, requestClock{}, requestClockOf(dispatched[0]))
	})

	t.Run("a closed channel is not done", func(t *testing.T) {
		_, _, err, done := runTasks(t)
		require.False(t, done)
		require.NoError(t, err)
	})
}

func TestRequestClockOnTheDispatchContext(t *testing.T) {
	ctx := context.Background()
	require.Equal(t, requestClock{}, requestClockOf(ctx))
	require.Equal(t, ctx, withRequestClock(ctx, relaycore.RelayStateSendInstructions{}), "no time known: nothing is carried")
	ends, starts := time.Now().Add(time.Minute), time.Now()
	require.Equal(t, requestClock{budgetEnds: ends, windowStarts: starts},
		requestClockOf(withRequestClock(ctx, relaycore.RelayStateSendInstructions{BudgetEnds: ends, WindowStarts: starts})))
}

// TestWindowOutlastsBudget: an attempt window runs past the budget only when it ends after the budget
// does. One that ends with the budget lies within it, as the first attempt's does when its window is
// the whole budget. Nothing known, nothing outlasts: a cut is read as it always was.
func TestWindowOutlastsBudget(t *testing.T) {
	starts := time.Now()
	const window = 300 * time.Millisecond
	for _, tc := range []struct {
		name   string
		clock  requestClock
		window time.Duration
		want   bool
	}{
		{"the window ends before the budget", requestClock{budgetEnds: starts.Add(time.Second), windowStarts: starts}, window, false},
		{"the window ends with the budget", requestClock{budgetEnds: starts.Add(window), windowStarts: starts}, window, false},
		{"the window ends a moment after the budget", requestClock{budgetEnds: starts.Add(window - time.Nanosecond), windowStarts: starts}, window, true},
		{"the window starts after the budget ended", requestClock{budgetEnds: starts.Add(-time.Millisecond), windowStarts: starts}, window, true},
		{"no window", requestClock{budgetEnds: starts.Add(time.Millisecond), windowStarts: starts}, 0, false},
		{"a negative window", requestClock{budgetEnds: starts.Add(time.Millisecond), windowStarts: starts}, -window, false},
		{"no budget end known", requestClock{windowStarts: starts}, window, false},
		{"no window start known", requestClock{budgetEnds: starts}, window, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, windowOutlastsBudget(tc.clock, tc.window))
		})
	}
}

// TestWindowOutlastsCut: the reading the dispatcher fixes for an attempt as it sends it. A read's
// attempt sent once the budget has ended outlasts it however early the state machine asked for it:
// its dispatch took longer than its window, and it was never out within the budget (MAG-6428). A
// write's delivery that late still gets its linger, so its window decides, and an attempt the
// budget's end does not cut has no reading.
func TestWindowOutlastsCut(t *testing.T) {
	now := time.Now()
	const window = 300 * time.Millisecond
	asked := now.Add(-time.Hour) // far more than a window before the budget's end
	for _, tc := range []struct {
		name      string
		clock     requestClock
		selection relaycore.Selection
		detached  bool
		want      bool
	}{
		{"a read's attempt sent before the budget's end, its window inside the budget", requestClock{windowStarts: asked, budgetEnds: now.Add(time.Millisecond)}, relaycore.Stateless, false, false},
		{"a read's attempt sent before the budget's end, its window past it", requestClock{windowStarts: now, budgetEnds: now.Add(time.Millisecond)}, relaycore.Stateless, false, true},
		{"a read's attempt sent once the budget had ended, asked for a whole window before", requestClock{windowStarts: asked, budgetEnds: now.Add(-time.Millisecond)}, relaycore.Stateless, false, true},
		{"a read's attempt sent as the budget ends", requestClock{windowStarts: asked, budgetEnds: now}, relaycore.Stateless, false, true},
		{"a write's delivery sent after the budget's end: its linger still runs, so its window decides", requestClock{windowStarts: asked, budgetEnds: now.Add(-time.Millisecond)}, relaycore.Stateful, false, false},
		{"a write's delivery whose window runs past its cut", requestClock{windowStarts: now, budgetEnds: now.Add(-statefulDeliveryLinger + 100*time.Millisecond)}, relaycore.Stateful, false, true},
		{"a detached deciding attempt, which the budget's end does not cut", requestClock{windowStarts: asked, budgetEnds: now.Add(-time.Millisecond)}, relaycore.Stateless, true, false},
		{"a cross-validation straggler, which the budget's end does not cut", requestClock{windowStarts: asked, budgetEnds: now.Add(-time.Millisecond)}, relaycore.CrossValidation, false, false},
		{"no clock on the dispatch", requestClock{}, relaycore.Stateless, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, windowOutlastsCut(tc.clock, tc.selection, tc.detached, window, now))
		})
	}
}

// TestAttemptCutClock: an attempt's window is read against the moment the request's budget ending
// cuts that attempt. A read's attempt is cut at the budget's end. A write's delivery is cut
// statefulDeliveryLinger later. A cross-validation straggler and a detached deciding attempt run to
// their own bound, so they carry no clock and a cut reads as it always did (MAG-6428).
func TestAttemptCutClock(t *testing.T) {
	starts := time.Unix(1_000, 0)
	clock := requestClock{windowStarts: starts, budgetEnds: starts.Add(10 * time.Second)}
	for _, tc := range []struct {
		name      string
		clock     requestClock
		selection relaycore.Selection
		detached  bool
		want      requestClock
	}{
		{"a read's attempt is cut at the budget's end", clock, relaycore.Stateless, false, clock},
		{
			"a write's delivery is cut the linger after it", clock, relaycore.Stateful, false,
			requestClock{windowStarts: starts, budgetEnds: clock.budgetEnds.Add(statefulDeliveryLinger)},
		},
		{"a write with no budget end known keeps none", requestClock{windowStarts: starts}, relaycore.Stateful, false, requestClock{windowStarts: starts}},
		{"a cross-validation straggler runs to its own bound", clock, relaycore.CrossValidation, false, requestClock{}},
		{"a detached deciding attempt runs to its own bound", clock, relaycore.Stateless, true, requestClock{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, attemptCutClock(tc.clock, tc.selection, tc.detached))
		})
	}

	// A window that ends inside the linger after the budget's end: a read's attempt is cut before it
	// ran out, a write's delivery after.
	window := 10*time.Second + statefulDeliveryLinger/2
	require.True(t, windowOutlastsBudget(attemptCutClock(clock, relaycore.Stateless, false), window))
	require.False(t, windowOutlastsBudget(attemptCutClock(clock, relaycore.Stateful, false), window))
}

// TestBudgetCut_EveryReaderTakesTheSameReading: an attempt cancelled when the request stopped counts as
// a hang only when the request stopped on its budget and the attempt's whole window lay within that
// budget (budgetCutCounts). Endpoint health, the protocol-error count, relay_end's attempt (recorded,
// or still out when the relay ended) and a write's unclear reason all read it the same way
// (MAG-6428). An attempt still silent when its own window ran out stays a protocol error however it
// ended (MAG-4718).
func TestBudgetCut_EveryReaderTakesTheSameReading(t *testing.T) {
	logged := func(text string) string { return text }
	cancelled := classifyAndWrap(context.Canceled, common.ChainFamilyEVM, common.TransportJsonRPC)
	for _, tc := range []struct {
		name           string
		ranOutOfRoad   bool
		windowOutlasts bool
		want           bool
	}{
		{"the budget ran out with the attempt's whole window inside it", true, false, true},
		{"the budget ran out before the attempt's window did", true, true, false},
		{"another attempt answered first", false, false, false},
		{"another attempt answered first, the window outlasting the budget", false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, budgetCutCounts(tc.ranOutOfRoad, tc.windowOutlasts))
			budgetExpired := func() bool { return budgetCutCounts(tc.ranOutOfRoad, tc.windowOutlasts) }
			wantOutcome := attemptOutcomeCancelled
			if tc.want {
				wantOutcome = attemptOutcomeTimeout
			}

			require.Equal(t, !tc.want, endpointCancellationIsExempt(true, budgetExpired), "endpoint health")
			require.Equal(t, tc.want, isProtocolFailure(common.TransportJsonRPC, cancelled, true, budgetExpired, false), "the protocol-error count")
			require.True(t, isProtocolFailure(common.TransportJsonRPC, cancelled, true, budgetExpired, true),
				"silent through its own window, the attempt is a protocol error however it ended")

			protocolError := relaycore.RelayError{
				Err: cancelled, ProviderInfo: common.ProviderInfo{ProviderAddress: "provider@out"}, RouterError: common.RouterErrorContextCanceled,
				Response: &relaycore.RelayResponse{Err: cancelled, RelayResult: common.RelayResult{WindowOutlastsBudget: tc.windowOutlasts}},
			}
			require.Equal(t, wantOutcome, protocolErrorOutcome(protocolError, tc.ranOutOfRoad), "the recorded attempt's outcome")
			var cutOffs writeCutOffs
			cutOffs.add(protocolError, tc.ranOutOfRoad)
			require.Equal(t, tc.want, cutOffs.timedOut == 1, "a write's unclear reason")

			dispatch := routersession.Dispatch{Provider: "provider@out", At: time.Now(), WindowOutlastsBudget: tc.windowOutlasts}
			recorded := relayEndAttemptsOf([]routersession.Dispatch{dispatch}, dispatch.At, nil, nil, []relaycore.RelayError{protocolError}, tc.ranOutOfRoad, logged)
			require.Len(t, recorded, 1)
			require.Equal(t, wantOutcome, recorded[0].outcome, "relay_end's attempt once it came back")
			stillOut := relayEndAttemptsOf([]routersession.Dispatch{dispatch}, dispatch.At, nil, nil, nil, tc.ranOutOfRoad, logged)
			require.Len(t, stillOut, 1)
			require.Equal(t, wantOutcome, stillOut[0].outcome, "relay_end's attempt still out when the relay ended")
		})
	}
}
