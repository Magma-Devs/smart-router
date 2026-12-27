package chaintracker

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"

	"github.com/magma-Devs/smart-router/internal/testutil"
	"github.com/magma-Devs/smart-router/protocol/common"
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

// A first fetch cut off by a server's HTTP/2 ENHANCE_YOUR_CALM ends the init burst as a typed 429
// does (TestFetchInitDataWithRetry_RateLimitEndsTheBurst): one attempt, the url held off, and the
// start error typed as a 429 with the applied hold-off as its Retry-After, so the monitor's start
// retry waits it out with the tracker in retrying_start naming the 429. The burst used to go on: its
// next attempt slept the whole hold-off out inside the start, where the tracker reads "starting"
// with no error (MAG-5866).
func TestFetchInitDataWithRetry_HTTP2SlowDownEndsTheBurst_MAG5866(t *testing.T) {
	for _, tc := range []struct {
		name   string
		answer func(framer *http2.Framer)
	}{
		{"stream reset", func(framer *http2.Framer) { _ = framer.WriteRSTStream(1, http2.ErrCodeEnhanceYourCalm) }},
		{"GOAWAY with the stream received", func(framer *http2.Framer) { _ = framer.WriteGoAway(1, http2.ErrCodeEnhanceYourCalm, nil) }},
		{"GOAWAY with the stream never received", func(framer *http2.Framer) { _ = framer.WriteGoAway(0, http2.ErrCodeEnhanceYourCalm, nil) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registry := holdoff.NewRegistryWithClock(time.Now)
			slowDown := testutil.RealHTTP2SlowDown(t, tc.answer)
			fetcher := newFakeFetcher(0)
			fetcher.latest = func(context.Context, int) (int64, error) { return 0, slowDown }
			ct := newHoldoffTracker(t, fetcher, registry)

			// Bounded: a burst that goes on waits the hold-off out, and ends with the context's error.
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			err := ct.fetchInitDataWithRetry(ctx)
			require.ErrorIs(t, err, common.StatusCodeError429, "the start error names the rate limit: %v", err)
			require.Equal(t, int64(1), fetcher.latestCalls(), "one refused attempt ends the burst")
			require.True(t, registry.HeldOff(holdoffTestURL, holdoffTestURL))

			heldFor, ok := common.RetryAfterFrom(err)
			require.True(t, ok, "the start error must carry the applied hold-off")
			require.InDelta(t, time.Until(registry.ReadyAt(holdoffTestURL, holdoffTestURL)), heldFor, float64(time.Second))
		})
	}
}
