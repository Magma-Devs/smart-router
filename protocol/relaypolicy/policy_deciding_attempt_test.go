package relaypolicy

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/relaycore"
)

// TestDecide_DecidingAttempt: a read whose failures are all faults held until another provider
// answers makes one attempt past its limits, its deciding attempt, when the state machine opens it.
// Nothing else changes: below the limits it retries as before, and the modes and failures that stop
// a request before its limits are read still stop it.
func TestDecide_DecidingAttempt(t *testing.T) {
	config := PolicyConfig{MaxRetries: 10, RelayRetryLimit: 3, DisableBatchRetry: true, SendRelayAttempts: 3}
	overLimit := relaycore.ResultsSummary{NodeErrors: 4}
	decide := func(input relaycore.DecisionInput) relaycore.DecisionOutput {
		return NewPolicy(config).Decide(input)
	}

	t.Run("past the error tolerance", func(t *testing.T) {
		out := decide(relaycore.DecisionInput{Selection: relaycore.Stateless, Summary: overLimit, DecidingAttemptOpen: true})
		require.Equal(t, relaycore.ActionRetry, out.Action)
		require.Equal(t, relaycore.DecisionReasonDecidingAttempt, out.Reason)
	})

	t.Run("past the attempt ceiling", func(t *testing.T) {
		out := decide(relaycore.DecisionInput{Selection: relaycore.Stateless, AttemptNumber: 10, Summary: relaycore.ResultsSummary{NodeErrors: 1}, DecidingAttemptOpen: true})
		require.Equal(t, relaycore.ActionRetry, out.Action)
		require.Equal(t, relaycore.DecisionReasonDecidingAttempt, out.Reason)
	})

	t.Run("not opened: the limits stop the request, marked as at the limits", func(t *testing.T) {
		out := decide(relaycore.DecisionInput{Selection: relaycore.Stateless, Summary: overLimit})
		require.Equal(t, relaycore.ActionStop, out.Action)
		require.Equal(t, "ErrorToleranceExceeded", out.Reason)
		require.True(t, out.AtLimit)
		out = decide(relaycore.DecisionInput{Selection: relaycore.Stateless, AttemptNumber: 10, Summary: relaycore.ResultsSummary{NodeErrors: 1}})
		require.Equal(t, relaycore.ActionStop, out.Action)
		require.Equal(t, "MaxRetriesReached", out.Reason)
		require.True(t, out.AtLimit)
	})

	t.Run("below the limits it is an ordinary retry", func(t *testing.T) {
		out := decide(relaycore.DecisionInput{Selection: relaycore.Stateless, Summary: relaycore.ResultsSummary{NodeErrors: 2}, DecidingAttemptOpen: true})
		require.Equal(t, relaycore.ActionRetry, out.Action)
		require.Equal(t, "Default", out.Reason)
	})

	t.Run("never while another attempt is still out", func(t *testing.T) {
		out := decide(relaycore.DecisionInput{Selection: relaycore.Stateless, Summary: overLimit, AttemptsInFlight: 1, DecidingAttemptOpen: true})
		require.Equal(t, relaycore.ActionStop, out.Action)
		require.Equal(t, "ErrorToleranceExceeded", out.Reason)
		require.True(t, out.AtLimit, "a stop at the limits, decided again when the attempt still out comes back")
		out = decide(relaycore.DecisionInput{Selection: relaycore.Stateless, AttemptNumber: 10, Summary: relaycore.ResultsSummary{NodeErrors: 1}, AttemptsInFlight: 2, DecidingAttemptOpen: true})
		require.Equal(t, relaycore.ActionStop, out.Action)
		require.Equal(t, "MaxRetriesReached", out.Reason)
		require.True(t, out.AtLimit)
	})

	t.Run("never on a hedge", func(t *testing.T) {
		out := decide(relaycore.DecisionInput{Selection: relaycore.Stateless, AttemptNumber: 10, Summary: overLimit, IsTickerHedge: true, DecidingAttemptOpen: true})
		require.Equal(t, relaycore.ActionStop, out.Action)
		require.Equal(t, "MaxRetriesReached", out.Reason)
	})

	t.Run("never for a batch with batch retries off", func(t *testing.T) {
		out := decide(relaycore.DecisionInput{Selection: relaycore.Stateless, IsBatch: true, AttemptNumber: 10, Summary: overLimit, DecidingAttemptOpen: true})
		require.Equal(t, relaycore.ActionStop, out.Action)
		require.Equal(t, "MaxRetriesReached", out.Reason)
		out = decide(relaycore.DecisionInput{Selection: relaycore.Stateless, IsBatch: true, Summary: relaycore.ResultsSummary{NodeErrors: 1}, DecidingAttemptOpen: true})
		require.Equal(t, relaycore.ActionStop, out.Action)
		require.Equal(t, "BatchDisabled", out.Reason)
		require.False(t, out.AtLimit, "batch retries off is not a stop at the limits")
	})

	t.Run("a batch with batch retries on", func(t *testing.T) {
		withBatchRetry := config
		withBatchRetry.DisableBatchRetry = false
		out := NewPolicy(withBatchRetry).Decide(relaycore.DecisionInput{Selection: relaycore.Stateless, IsBatch: true, Summary: overLimit, DecidingAttemptOpen: true})
		require.Equal(t, relaycore.ActionRetry, out.Action)
		require.Equal(t, relaycore.DecisionReasonDecidingAttempt, out.Reason)
	})

	for _, tc := range []struct {
		name   string
		input  relaycore.DecisionInput
		reason string
	}{
		{"a write", relaycore.DecisionInput{Selection: relaycore.Stateful, Summary: overLimit, DecidingAttemptOpen: true}, "Stateful"},
		{"cross-validation", relaycore.DecisionInput{Selection: relaycore.CrossValidation, Summary: overLimit, DecidingAttemptOpen: true}, "CrossValidation"},
		{"a pinned request", relaycore.DecisionInput{Selection: relaycore.Stateless, Pinned: true, Summary: overLimit, DecidingAttemptOpen: true}, "Pinned"},
		{"a non-retryable failure", relaycore.DecisionInput{Selection: relaycore.Stateless, Summary: relaycore.ResultsSummary{NodeErrors: 4, HasNonRetryableNodeError: true}, DecidingAttemptOpen: true}, "NonRetryableNodeError"},
	} {
		t.Run("never for "+tc.name, func(t *testing.T) {
			out := decide(tc.input)
			require.Equal(t, relaycore.ActionStop, out.Action)
			require.Equal(t, tc.reason, out.Reason)
			require.False(t, out.AtLimit, "not a stop at the limits")
		})
	}
}
