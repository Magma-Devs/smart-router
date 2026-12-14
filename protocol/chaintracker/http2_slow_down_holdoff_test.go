package chaintracker

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"

	"github.com/magma-Devs/smart-router/internal/testutil"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
)

// A head poll cut off by a server's HTTP/2 ENHANCE_YOUR_CALM, a stream reset or a GOAWAY, is the
// server asking the router to slow down: the tracker holds the url off and floors its next poll, as
// it does for a typed 429 (MAG-4165). It carries no status, so it was read as a connection error
// that records nothing, and the poller went straight back into the limit (MAG-5866).
func TestNoteFetchOutcome_HTTP2SlowDownHoldsTheURLOff_MAG5866(t *testing.T) {
	for _, tc := range []struct {
		name   string
		answer func(framer *http2.Framer)
	}{
		{"stream reset", func(framer *http2.Framer) { _ = framer.WriteRSTStream(1, http2.ErrCodeEnhanceYourCalm) }},
		{"GOAWAY with the stream received", func(framer *http2.Framer) { _ = framer.WriteGoAway(1, http2.ErrCodeEnhanceYourCalm, nil) }},
		{"GOAWAY with the stream never received", func(framer *http2.Framer) { _ = framer.WriteGoAway(0, http2.ErrCodeEnhanceYourCalm, nil) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registry := holdoff.NewRegistryWithClock(time.Now) // no jitter: the hold-off is exact
			cs := &ChainTracker{
				flatPollInterval: 6 * time.Second,
				rateLimitHoldoff: registry,
				holdoffProvider:  holdoffTestProvider,
				holdoffURL:       holdoffTestURL,
			}
			slowDown := testutil.RealHTTP2SlowDown(t, tc.answer)

			require.Equal(t, holdoff.InitialHoldoff, cs.noteFetchOutcome(slowDown), "the applied hold-off is reported back: %v", slowDown)
			require.True(t, registry.HeldOff(holdoffTestURL, holdoffTestURL), "held off in the shared registry under the url alone")
			require.Greater(t, cs.computePollInterval(0), holdoff.InitialHoldoff-time.Second, "the next poll waits the hold-off out")

			cs.noteFetchOutcome(nil)
			require.False(t, registry.HeldOff(holdoffTestURL, holdoffTestURL), "an answer clears it")
		})
	}

	t.Run("a GOAWAY without ENHANCE_YOUR_CALM records nothing, as before", func(t *testing.T) {
		registry := holdoff.NewRegistryWithClock(time.Now)
		cs := &ChainTracker{flatPollInterval: 6 * time.Second, rateLimitHoldoff: registry, holdoffProvider: holdoffTestProvider, holdoffURL: holdoffTestURL}
		reset := testutil.RealHTTP2SlowDown(t, func(framer *http2.Framer) { _ = framer.WriteGoAway(1, http2.ErrCodeNo, nil) })

		require.Zero(t, cs.noteFetchOutcome(reset))
		require.False(t, registry.HeldOff(holdoffTestURL, holdoffTestURL))
	})
}
