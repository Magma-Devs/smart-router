package relaycore

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// countingGate is a DecidingAttemptGate that answers open and counts how often each method is
// called.
type countingGate struct {
	open        bool
	opens, aims atomic.Int32
}

func (g *countingGate) Open() bool { g.opens.Add(1); return g.open }
func (g *countingGate) Aim()       { g.aims.Add(1) }

// limitPolicy stops at the limits unless the deciding attempt is open, and records the inputs.
type limitPolicy struct {
	atLimit bool
	inputs  []DecisionInput
}

func (p *limitPolicy) Decide(input DecisionInput) DecisionOutput {
	p.inputs = append(p.inputs, input)
	switch {
	case !p.atLimit:
		return DecisionOutput{Action: ActionRetry, Reason: "Default"}
	case input.DecidingAttemptOpen:
		return DecisionOutput{Action: ActionRetry, Reason: DecisionReasonDecidingAttempt}
	default:
		return DecisionOutput{Action: ActionStop, Reason: "ErrorToleranceExceeded", AtLimit: true}
	}
}

func (p *limitPolicy) OnSendRelayResult(error, bool, Selection) SendResult { return SendSuccess }
func (p *limitPolicy) GetConsecutiveBatchErrors() int                      { return 0 }

// summaryChecker is a ResultsCheckerInf whose summary is fixed.
type summaryChecker struct{ summary ResultsSummary }

func (c summaryChecker) WaitForResults(context.Context) error   { return nil }
func (c summaryChecker) HasRequiredNodeResults(int) (bool, int) { return false, 0 }
func (c summaryChecker) GetResultsSummary() ResultsSummary      { return c.summary }
func (c summaryChecker) CrossValidationMissingOnlyGroups() bool { return false }

// TestDecideAfterResults_AsksTheGateAtTheLimitsOnly: the request's DecidingAttemptGate is asked only
// when a completed attempt's decision stops at the limits, the request has failures, and it has not
// made its deciding attempt; when the gate opens, the policy decides again with it open.
func TestDecideAfterResults_AsksTheGateAtTheLimitsOnly(t *testing.T) {
	failed := ResultsSummary{NodeErrors: 4}
	machine := func(gate *countingGate, policy *limitPolicy, summary ResultsSummary) *UnifiedRelayStateMachine {
		return &UnifiedRelayStateMachine{
			ctx:             WithDecidingAttemptGate(context.Background(), gate),
			policy:          policy,
			usedProviders:   routersession.NewUsedProviders(nil),
			protocolMessage: grpcProtocolMessage(),
			resultsChecker:  summaryChecker{summary},
		}
	}

	t.Run("below the limits the gate is not asked", func(t *testing.T) {
		gate, policy := &countingGate{open: true}, &limitPolicy{}
		out := machine(gate, policy, failed).decideAfterResults()
		require.Equal(t, "Default", out.Reason)
		require.Zero(t, gate.opens.Load())
		require.Len(t, policy.inputs, 1)
	})

	t.Run("at the limits a closed gate leaves the stop", func(t *testing.T) {
		gate, policy := &countingGate{}, &limitPolicy{atLimit: true}
		out := machine(gate, policy, failed).decideAfterResults()
		require.Equal(t, ActionStop, out.Action)
		require.Equal(t, int32(1), gate.opens.Load())
		require.Len(t, policy.inputs, 1)
	})

	t.Run("at the limits an open gate makes the deciding attempt", func(t *testing.T) {
		gate, policy := &countingGate{open: true}, &limitPolicy{atLimit: true}
		out := machine(gate, policy, failed).decideAfterResults()
		require.Equal(t, ActionRetry, out.Action)
		require.Equal(t, DecisionReasonDecidingAttempt, out.Reason)
		require.Len(t, policy.inputs, 2)
		require.False(t, policy.inputs[0].DecidingAttemptOpen)
		require.True(t, policy.inputs[1].DecidingAttemptOpen)
	})

	t.Run("once made, the gate is not asked again", func(t *testing.T) {
		gate, policy := &countingGate{open: true}, &limitPolicy{atLimit: true}
		sm := machine(gate, policy, failed)
		sm.decidingAttemptMade = true
		out := sm.decideAfterResults()
		require.Equal(t, ActionStop, out.Action)
		require.Zero(t, gate.opens.Load())
	})

	t.Run("with no failures the gate is not asked", func(t *testing.T) {
		gate, policy := &countingGate{open: true}, &limitPolicy{atLimit: true}
		out := machine(gate, policy, ResultsSummary{}).decideAfterResults()
		require.Equal(t, ActionStop, out.Action)
		require.Zero(t, gate.opens.Load())
	})

	t.Run("a request with no gate stops at the limits", func(t *testing.T) {
		policy := &limitPolicy{atLimit: true}
		sm := machine(&countingGate{}, policy, failed)
		sm.ctx = context.Background()
		out := sm.decideAfterResults()
		require.Equal(t, ActionStop, out.Action)
	})
}

// blockingChecker is a ResultsCheckerInf whose summary is fixed and whose WaitForResults returns
// once per value sent on results, and otherwise waits for the request to end.
type blockingChecker struct {
	summary ResultsSummary
	results chan struct{}
}

func (c blockingChecker) WaitForResults(ctx context.Context) error {
	select {
	case <-c.results:
	case <-ctx.Done():
	}
	return nil
}
func (c blockingChecker) HasRequiredNodeResults(int) (bool, int) { return false, 0 }
func (c blockingChecker) GetResultsSummary() ResultsSummary      { return c.summary }
func (c blockingChecker) CrossValidationMissingOnlyGroups() bool { return false }

// windowSender is a RelaySenderInf with a 5 s processing budget and a 100 ms attempt window.
type windowSender struct{ stubRelaySender }

func (windowSender) GetProcessingTimeout(chainlib.ChainMessage) (time.Duration, time.Duration) {
	return 5 * time.Second, 100 * time.Millisecond
}

// TestDecidingAttempt_EndsTheReadAfterOneAttemptWindow drives the state machine's loop: a read at
// its limits makes its deciding attempt (Aim), and when that attempt has not answered one attempt
// window later, the read answers its client (StopReasonDecidingAttemptUnanswered) with no further
// attempt.
func TestDecidingAttempt_EndsTheReadAfterOneAttemptWindow(t *testing.T) {
	gate := &countingGate{open: true}
	usedProviders := routersession.NewUsedProviders(nil)
	sm, err := NewUnifiedRelayStateMachine(WithDecidingAttemptGate(context.Background(), gate), usedProviders,
		&windowSender{stubRelaySender{t: t}}, newRetryTestProtocolMessage(t, nil, nil), nil, false,
		StateMachineConfig{MaxRetries: 10, SendRelayAttempts: 3}, &limitPolicy{atLimit: true}, nil, false)
	require.NoError(t, err)
	checker := blockingChecker{summary: ResultsSummary{NodeErrors: 4}, results: make(chan struct{}, 1)}
	sm.SetResultsChecker(checker)

	tasks, err := sm.GetRelayTaskChannel()
	require.NoError(t, err)
	first := <-tasks
	require.False(t, first.IsDone(), "the first attempt")
	require.False(t, first.DecidingAttempt)

	checker.results <- struct{}{} // the attempts so far came back, at the limits
	deciding := <-tasks
	require.False(t, deciding.IsDone(), "the deciding attempt")
	require.True(t, deciding.DecidingAttempt, "the instruction that sends it says so")
	sent := time.Now()
	require.Equal(t, int32(1), gate.aims.Load())

	end := <-tasks
	waited := time.Since(sent)
	require.True(t, end.IsDone())
	require.Equal(t, StopReasonDecidingAttemptUnanswered, end.StopReason)
	require.GreaterOrEqual(t, waited, 90*time.Millisecond, "the deciding attempt gets a whole attempt window")
	require.Less(t, waited, time.Second, "and no more")
}

// retrySendPolicy is limitPolicy whose OnSendRelayResult asks for a failed send again.
type retrySendPolicy struct{ limitPolicy }

func (p *retrySendPolicy) OnSendRelayResult(err error, _ bool, _ Selection) SendResult {
	if err != nil {
		return SendRetry
	}
	return SendSuccess
}

// TestDecidingAttempt_ASendRepeatedAfterAFailedDispatchKeepsTheMark: when the deciding attempt's
// dispatch fails before it reaches a provider and the policy sends it again, the repeated send is
// still the deciding attempt, so the relay path still runs it detached from the read. A send repeated
// after a confirmed dispatch is not.
func TestDecidingAttempt_ASendRepeatedAfterAFailedDispatchKeepsTheMark(t *testing.T) {
	gate := &countingGate{open: true}
	sm, err := NewUnifiedRelayStateMachine(WithDecidingAttemptGate(context.Background(), gate), routersession.NewUsedProviders(nil),
		&windowSender{stubRelaySender{t: t}}, newRetryTestProtocolMessage(t, nil, nil), nil, false,
		StateMachineConfig{MaxRetries: 10, SendRelayAttempts: 3}, &retrySendPolicy{limitPolicy{atLimit: true}}, nil, false)
	require.NoError(t, err)
	checker := blockingChecker{summary: ResultsSummary{NodeErrors: 4}, results: make(chan struct{}, 1)}
	sm.SetResultsChecker(checker)
	tasks, err := sm.GetRelayTaskChannel()
	require.NoError(t, err)

	first := <-tasks
	require.False(t, first.DecidingAttempt)
	sm.UpdateBatch(errors.New("no session"))
	repeated := <-tasks
	require.False(t, repeated.DecidingAttempt, "a repeated ordinary send is not the deciding attempt")
	sm.UpdateBatch(nil)

	checker.results <- struct{}{} // at the limits
	deciding := <-tasks
	require.True(t, deciding.DecidingAttempt)
	sm.UpdateBatch(errors.New("no session"))
	resend := <-tasks
	require.False(t, resend.IsDone())
	require.True(t, resend.DecidingAttempt, "the deciding attempt's dispatch reached no provider: the repeated send is the deciding attempt")
	sm.UpdateBatch(nil)
	end := <-tasks
	require.True(t, end.IsDone(), "the read still ends one attempt window after the deciding attempt")
	require.Equal(t, StopReasonDecidingAttemptUnanswered, end.StopReason)
}
