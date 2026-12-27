package chaintracker

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// The floor is read at each scheduling, so a url follows it both ways while its tracker runs, and
// failure backoff grows from the raised interval (MAG-6734).
func TestPollIntervalFloor_IsReadAtEachScheduling(t *testing.T) {
	var floor time.Duration
	ct := newInitRetryTracker(t, newFakeFetcher(100))
	require.Equal(t, time.Millisecond, ct.pollCadence(0), "no floor set")

	ct.pollIntervalFloor = func() time.Duration { return floor }
	require.Equal(t, time.Millisecond, ct.pollCadence(0), "a zero floor leaves the interval")
	floor = 30 * time.Second
	require.Equal(t, 30*time.Second, ct.pollCadence(0))
	require.Equal(t, BACKOFF_MAX_TIME, ct.pollCadence(1), "one failure doubles the raised interval")
	require.Equal(t, BACKOFF_MAX_TIME, ct.pollCadence(9), "and never past the cap")
	floor = time.Microsecond
	require.Equal(t, time.Millisecond, ct.pollCadence(0), "a floor under the interval changes nothing")
}

// The running tracker: polled every interval while there is no floor, every floor while there is one,
// and every interval again once it is gone.
func TestPollIntervalFloor_PacesTheRunningTracker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var floor time.Duration
		fetcher := newFakeFetcher(100)
		cfg := flatTrackerConfig(time.Second)
		cfg.HeadOnlyTracking = true
		cfg.PollIntervalFloor = func() time.Duration { return floor }
		tracker, err := NewChainTracker(t.Context(), fetcher, cfg)
		require.NoError(t, err)
		require.NoError(t, tracker.StartAndServe(t.Context()))
		pollsIn := func(d time.Duration) int64 {
			before := fetcher.latestCalls()
			time.Sleep(d)
			synctest.Wait()
			return fetcher.latestCalls() - before
		}
		time.Sleep(time.Second / 2) // between two polls, so no count sits on a boundary
		require.EqualValues(t, 60, pollsIn(time.Minute))
		floor = 30 * time.Second
		require.EqualValues(t, 1, pollsIn(time.Second), "the wait already scheduled runs out first")
		require.EqualValues(t, 2, pollsIn(time.Minute))
		floor = 0
		require.EqualValues(t, 1, pollsIn(30*time.Second))
		require.EqualValues(t, 60, pollsIn(time.Minute))
	})
}
