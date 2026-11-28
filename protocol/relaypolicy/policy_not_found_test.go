package relaypolicy

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/relaycore"
)

// MAG-4448, the not-found rule: a not-found it treats as the answer (bitcoind's -5 transaction and
// block not-found) is asked of one more provider, then the node's reply is the answer. The request
// ends at the second, and after the first it sends nothing while an attempt is still out, by retry
// or by hedge, unless that attempt has been silent for a whole window: then the ticker sends one
// hedge in its place.
func TestDecide_NotFoundIsAskedOfOneMoreProvider(t *testing.T) {
	policy := NewPolicy(PolicyConfig{MaxRetries: 10, RelayRetryLimit: 3, SendRelayAttempts: 3, DisableBatchRetry: true})
	// decide reads a stateless request whose attempts still out all went out within the window.
	decide := func(summary relaycore.ResultsSummary, attemptsInFlight, withinWindow, notFoundHedges int, hedge bool) relaycore.DecisionOutput {
		return policy.Decide(relaycore.DecisionInput{
			Selection: relaycore.Stateless, AttemptNumber: summary.NodeErrors + summary.ProtocolErrors + attemptsInFlight,
			Summary: summary, AttemptsInFlight: attemptsInFlight, AttemptsInFlightWithinWindow: withinWindow,
			NotFoundHedges: notFoundHedges, IsTickerHedge: hedge,
		})
	}
	read := func(summary relaycore.ResultsSummary, attemptsInFlight int, hedge bool) relaycore.DecisionOutput {
		return decide(summary, attemptsInFlight, attemptsInFlight, 0, hedge)
	}

	t.Run("the first not-found is asked of one more provider", func(t *testing.T) {
		out := read(relaycore.ResultsSummary{NodeErrors: 1, NotFoundAnswers: 1}, 0, false)
		require.Equal(t, relaycore.ActionRetry, out.Action)
	})
	t.Run("the second not-found ends the request", func(t *testing.T) {
		out := read(relaycore.ResultsSummary{NodeErrors: 2, NotFoundAnswers: 2}, 0, false)
		require.Equal(t, relaycore.ActionStop, out.Action)
		require.Equal(t, "NotFound", out.Reason)
		require.True(t, out.Answered, "the request has its answer")
	})
	t.Run("the second not-found ends the request with an attempt still out", func(t *testing.T) {
		out := read(relaycore.ResultsSummary{NodeErrors: 2, NotFoundAnswers: 2}, 1, false)
		require.Equal(t, relaycore.ActionStop, out.Action)
		require.True(t, out.Answered, "the attempt still out is not waited for")
	})
	t.Run("an attempt still out after the first not-found is the one more provider", func(t *testing.T) {
		out := read(relaycore.ResultsSummary{NodeErrors: 1, NotFoundAnswers: 1}, 1, false)
		require.Equal(t, relaycore.ActionStop, out.Action)
		require.Equal(t, "NotFound", out.Reason)
	})
	t.Run("no hedge while the one more provider is out", func(t *testing.T) {
		out := read(relaycore.ResultsSummary{NodeErrors: 1, NotFoundAnswers: 1}, 1, true)
		require.Equal(t, relaycore.ActionStop, out.Action)
		require.False(t, out.Answered, "the request waits for it")
	})
	t.Run("one hedge replaces a one more provider silent for a whole window", func(t *testing.T) {
		out := decide(relaycore.ResultsSummary{NodeErrors: 1, NotFoundAnswers: 1}, 1, 0, 0, true)
		require.Equal(t, relaycore.ActionRetry, out.Action)
	})
	t.Run("only one", func(t *testing.T) {
		out := decide(relaycore.ResultsSummary{NodeErrors: 1, NotFoundAnswers: 1}, 2, 0, 1, true)
		require.Equal(t, relaycore.ActionStop, out.Action)
		require.Equal(t, "NotFound", out.Reason)
	})
	t.Run("a retry after an answer still waits for a silent one more provider", func(t *testing.T) {
		out := decide(relaycore.ResultsSummary{NodeErrors: 1, NotFoundAnswers: 1}, 1, 0, 0, false)
		require.Equal(t, relaycore.ActionStop, out.Action, "a slow first provider and its hedge stay two calls")
	})
	t.Run("a hedge before any not-found is unchanged", func(t *testing.T) {
		out := read(relaycore.ResultsSummary{}, 1, true)
		require.Equal(t, relaycore.ActionRetry, out.Action)
	})
	t.Run("a one more provider that fails without answering is not counted", func(t *testing.T) {
		out := read(relaycore.ResultsSummary{NodeErrors: 1, ProtocolErrors: 1, NotFoundAnswers: 1}, 0, false)
		require.Equal(t, relaycore.ActionRetry, out.Action, "another provider is asked, within the error limit")
	})
	t.Run("other node errors keep the error limit", func(t *testing.T) {
		out := read(relaycore.ResultsSummary{NodeErrors: 3}, 0, false)
		require.Equal(t, relaycore.ActionRetry, out.Action)
		out = read(relaycore.ResultsSummary{NodeErrors: 4}, 0, false)
		require.Equal(t, "ErrorToleranceExceeded", out.Reason)
	})
	t.Run("the earlier stops keep their reasons", func(t *testing.T) {
		out := policy.Decide(relaycore.DecisionInput{Selection: relaycore.Stateful, Summary: relaycore.ResultsSummary{NodeErrors: 2, NotFoundAnswers: 2}})
		require.Equal(t, "Stateful", out.Reason, "a write is a stateful broadcast")
		out = read(relaycore.ResultsSummary{NodeErrors: 2, NotFoundAnswers: 1, HasNonRetryableNodeError: true}, 0, false)
		require.Equal(t, "NonRetryableNodeError", out.Reason)
	})
}
