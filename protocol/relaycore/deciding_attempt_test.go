package relaycore

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// countingGate is a DecidingAttemptGate that answers open and counts how often it is asked.
type countingGate struct {
	open  bool
	opens int
}

func (g *countingGate) Open() bool { g.opens++; return g.open }
func (g *countingGate) Aim()       {}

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
		require.Zero(t, gate.opens)
		require.Len(t, policy.inputs, 1)
	})

	t.Run("at the limits a closed gate leaves the stop", func(t *testing.T) {
		gate, policy := &countingGate{}, &limitPolicy{atLimit: true}
		out := machine(gate, policy, failed).decideAfterResults()
		require.Equal(t, ActionStop, out.Action)
		require.Equal(t, 1, gate.opens)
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
		require.Zero(t, gate.opens)
	})

	t.Run("with no failures the gate is not asked", func(t *testing.T) {
		gate, policy := &countingGate{open: true}, &limitPolicy{atLimit: true}
		out := machine(gate, policy, ResultsSummary{}).decideAfterResults()
		require.Equal(t, ActionStop, out.Action)
		require.Zero(t, gate.opens)
	})

	t.Run("a request with no gate stops at the limits", func(t *testing.T) {
		policy := &limitPolicy{atLimit: true}
		sm := machine(&countingGate{}, policy, failed)
		sm.ctx = context.Background()
		out := sm.decideAfterResults()
		require.Equal(t, ActionStop, out.Action)
	})
}
