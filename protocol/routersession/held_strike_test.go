package routersession

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A strike held for confirmation belongs to the run of refusals it was observed in: applied with no
// reset of the endpoint's health in between, it counts, with its reason; applied after a reset (an
// operator's reset, a relay the endpoint served, a probe's re-enable), it does nothing.
func TestHeldStrike_CountsOnlyInTheRunItWasObservedIn(t *testing.T) {
	t.Run("no reset in between: it counts", func(t *testing.T) {
		withBenchAfter(t, 2)
		e := &Endpoint{NetworkAddress: "http://held-strike-test", Enabled: true}
		strike := e.HeldStrike(EndpointDisableNodeError)
		require.Zero(t, e.ConnectionRefusals, "taking the strike applies nothing")

		e.MarkUnhealthy(EndpointDisableUnreachable)
		strike()
		require.EqualValues(t, 2, e.ConnectionRefusals, "another failure of the same run does not clear it")
		require.False(t, e.IsEnabled())
		require.Equal(t, EndpointDisableNodeError, e.HealthSnapshot().DisableReason, "it disables with its own reason")
	})

	t.Run("an operator's reset in between: it does nothing", func(t *testing.T) {
		withBenchAfter(t, 1)
		e := &Endpoint{NetworkAddress: "http://held-strike-test", Enabled: true}
		strike := e.HeldStrike(EndpointDisableNodeError)
		e.ResetHealth()
		strike()
		require.Zero(t, e.ConnectionRefusals)
		require.True(t, e.IsEnabled())

		e.HeldStrike(EndpointDisableNodeError)()
		require.False(t, e.IsEnabled(), "a strike taken after the reset counts")
	})

	t.Run("a probe's re-enable in between: it does nothing", func(t *testing.T) {
		withBenchAfter(t, 1)
		e := &Endpoint{NetworkAddress: "http://held-strike-test", Enabled: true}
		strike := e.HeldStrike(EndpointDisableNodeError)
		e.MarkUnhealthy(EndpointDisableUnreachable)
		require.False(t, e.IsEnabled(), "setup: disabled")
		require.True(t, e.RecordProbeVerdict(time.Now().Add(time.Second), true, 1), "setup: the probe re-enables it")

		strike()
		require.True(t, e.IsEnabled(), "the strike held before the re-enable does not disable it again")
	})
}
