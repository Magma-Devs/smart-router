package chaintracker

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// stepFailingFetcher is a fakeFetcher at block 100 whose head fetch fails headFailures times and
// whose block-hash fetch fails blockFailures times before each answers. The fetcher counts the
// calls of each: latestCalls and hashCalls.
func stepFailingFetcher(headFailures, blockFailures int64) *fakeFetcher {
	fetcher := newFakeFetcher(100)
	fetcher.latest = func(_ context.Context, call int) (int64, error) {
		if int64(call) <= headFailures {
			return 0, fmt.Errorf("head fetch refused")
		}
		return fetcher.headBlock(), nil
	}
	fetcher.hash = func(_ context.Context, blockNum int64) (string, error) {
		if fetcher.hashCalls.Load() <= blockFailures {
			return "", fmt.Errorf("block fetch refused")
		}
		return fmt.Sprintf("hash-%d", blockNum), nil
	}
	return fetcher
}

func newInitRetryTracker(t *testing.T, fetcher ChainFetcher) *ChainTracker {
	t.Helper()
	tracker := newCustomChainTracker(fetcher, ChainTrackerConfig{
		BlocksToSave:          1,
		AverageBlockTime:      20 * time.Millisecond,
		ServerBlockMemory:     100,
		ChainId:               "ETH1",
		ParseDirectiveEnabled: true,
		FlatPollInterval:      time.Millisecond,
	})
	ct, ok := tracker.(*ChainTracker)
	require.True(t, ok)
	return ct
}

// The two init steps used to be two loops that had drifted apart: the head fetch got
// initRetriesCount+1 attempts, the block fetch initRetriesCount, under a comment claiming the
// same spacing. A node that answers on the last attempt of either step must start (MAG-5022).
func TestFetchInitDataWithRetry_BothStepsGetTheSameAttempts(t *testing.T) {
	fetcher := stepFailingFetcher(initRetriesCount, initRetriesCount)
	ct := newInitRetryTracker(t, fetcher)

	require.NoError(t, ct.fetchInitDataWithRetry(context.Background()),
		"a node that answers on the last attempt of each step must start")
	require.Equal(t, int64(initRetriesCount+1), fetcher.latestCalls(), "head fetch: one attempt and initRetriesCount retries")
	require.Equal(t, int64(initRetriesCount+1), fetcher.hashCalls.Load(), "block fetch: the same attempts as the head fetch")
}

// A node that never answers fails the start after the same attempts on either step, and the
// failure reaches the caller with its cause intact.
func TestFetchInitDataWithRetry_SpentAttemptsFailTheStep(t *testing.T) {
	for name, fetcher := range map[string]*fakeFetcher{
		"head fetch":  stepFailingFetcher(initRetriesCount+1, 0),
		"block fetch": stepFailingFetcher(0, initRetriesCount+1),
	} {
		t.Run(name, func(t *testing.T) {
			ct := newInitRetryTracker(t, fetcher)
			err := ct.fetchInitDataWithRetry(context.Background())
			require.Error(t, err)
			require.Contains(t, err.Error(), name+" refused", "the step's own failure is the cause")
			calls := fetcher.latestCalls()
			if name == "block fetch" {
				calls = fetcher.hashCalls.Load()
			}
			require.Equal(t, int64(initRetriesCount+1), calls, "the step stops after its attempts, not before and not after")
		})
	}
}

// A dead endpoint used to log "critical ... chain tracker creation error" at ERROR on every
// start attempt, although the start is retried for as long as the endpoint is down and the
// retry loop already warns once per attempt. The spent-attempts failure is now returned to that
// loop and logged no higher than debug (MAG-5022).
func TestFetchInitDataWithRetry_SpentAttemptsLogNoError(t *testing.T) {
	var logged bytes.Buffer
	restore := utils.SetStdLogger(zerolog.New(&logged).Level(zerolog.WarnLevel))
	t.Cleanup(restore)

	fetcher := stepFailingFetcher(initRetriesCount+1, 0)
	ct := newInitRetryTracker(t, fetcher)
	require.Error(t, ct.fetchInitDataWithRetry(context.Background()))

	for _, line := range strings.Split(strings.TrimSpace(logged.String()), "\n") {
		if line == "" {
			continue
		}
		require.NotContains(t, line, `"level":"error"`, "a retried start failure is not an ERROR: %s", line)
	}
}

// deadlineFetcher is a fakeFetcher whose head fetch always times out.
func deadlineFetcher() *fakeFetcher {
	fetcher := newFakeFetcher(100)
	fetcher.latest = func(context.Context, int) (int64, error) {
		return 0, common.ContextDeadlineExceededError
	}
	return fetcher
}

// At the router's default --log-level (info) the spent failure still names its step and its
// attempts, and a timeout still carries the suggestion. Built by a debug-level Format call,
// it came back as the bare cause whenever debug was off, so the start loop's WARN printed only
// "head fetch refused" (MAG-5022).
func TestFetchInitDataWithRetry_SpentFailureNamesItsStepAtTheDefaultLogLevel(t *testing.T) {
	utils.SetGlobalLoggingLevel("info")
	t.Cleanup(func() { utils.SetGlobalLoggingLevel("debug") }) // utils' package default

	attempts := fmt.Sprintf("after %d attempts", initRetriesCount+1)
	for step, fetcher := range map[string]*fakeFetcher{
		"head fetch":  stepFailingFetcher(initRetriesCount+1, 0),
		"block fetch": stepFailingFetcher(0, initRetriesCount+1),
	} {
		err := newInitRetryTracker(t, fetcher).fetchInitDataWithRetry(context.Background())
		require.ErrorContains(t, err, step+" failed "+attempts, "the failure names its step and its attempts")
		require.ErrorContains(t, err, step+" refused", "and keeps its cause")
	}

	err := newInitRetryTracker(t, deadlineFetcher()).fetchInitDataWithRetry(context.Background())
	require.ErrorIs(t, err, common.ContextDeadlineExceededError, "the cause stays matchable")
	require.ErrorContains(t, err, "'node-url' config option", "a timeout carries the suggestion")
}

// Cancellation during the spacing between attempts returns at once with the context's error,
// not the step's.
func TestFetchInitDataWithRetry_CancelBetweenAttempts(t *testing.T) {
	fetcher := stepFailingFetcher(initRetriesCount+1, 0)
	ct := newInitRetryTracker(t, fetcher)
	ct.flatPollInterval = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		for fetcher.latestCalls() == 0 {
			time.Sleep(time.Millisecond)
		}
		cancel()
	}()
	err := ct.fetchInitDataWithRetry(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, int64(1), fetcher.latestCalls(), "the cancelled wait makes no further attempt")
}

// lastAttemptCancelFetcher is a fakeFetcher that fails every head fetch, and calls cancel, ending
// the start's context, during the last attempt the step gets.
func lastAttemptCancelFetcher(cancel context.CancelFunc) *fakeFetcher {
	fetcher := newFakeFetcher(100)
	fetcher.latest = func(_ context.Context, call int) (int64, error) {
		if call == initRetriesCount+1 {
			cancel()
		}
		return 0, fmt.Errorf("head fetch refused")
	}
	return fetcher
}

// The spacing runs between attempts only: a step whose last attempt failed returns its own
// failure at once, not one interval later. The context ends during that last attempt, so a wait
// after it would return the context's error instead of the step's (MAG-5022).
func TestFetchInitDataWithRetry_NoWaitAfterTheLastAttempt(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	fetcher := lastAttemptCancelFetcher(cancel)
	ct := newInitRetryTracker(t, fetcher)
	ct.flatPollInterval = 20 * time.Millisecond

	err := ct.fetchInitDataWithRetry(ctx)
	require.NotErrorIs(t, err, context.Canceled, "the step waited after its last attempt")
	require.ErrorContains(t, err, fmt.Sprintf("head fetch failed after %d attempts", initRetriesCount+1))
	require.Equal(t, int64(initRetriesCount+1), fetcher.latestCalls())
}

// A node that takes a request and never answers must not hold the first fetch for good. The fetch ends
// after FetchTimeout, so the next attempt can start the tracker. The clock is synctest's: with no
// limit on the fetch, every goroutine waits for good and the test fails.
func TestFetchInitDataWithRetry_ASilentNodeEndsTheAttempt(t *testing.T) {
	silentOnce := func(ctx context.Context, silent bool) error {
		if !silent {
			return nil
		}
		<-ctx.Done()
		return ctx.Err()
	}
	for step, fetcher := range map[string]*fakeFetcher{"head fetch": newFakeFetcher(100), "block fetch": newFakeFetcher(100)} {
		t.Run(step, func(t *testing.T) {
			fetcher.latest = func(ctx context.Context, call int) (int64, error) {
				return 100, silentOnce(ctx, step == "head fetch" && call == 1)
			}
			fetcher.hash = func(ctx context.Context, blockNum int64) (string, error) {
				return fmt.Sprintf("hash-%d", blockNum), silentOnce(ctx, step == "block fetch" && fetcher.hashCalls.Load() == 1)
			}
			ct := newInitRetryTracker(t, fetcher)
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				require.NoError(t, ct.fetchInitDataWithRetry(t.Context()), "the attempt after the silent one starts the tracker")
				require.Equal(t, FetchTimeout()+time.Millisecond, time.Since(start), "one silent attempt, then the poll interval")
			})
			require.EqualValues(t, 100, ct.GetAtomicLatestBlockNum())
		})
	}
}

// FetchTimeout is for one upstream fetch and not for the attempt: a node that takes most of it for
// every block still starts, although the blocks together take longer.
func TestFetchInitDataWithRetry_ASlowNodeThatAnswersStarts(t *testing.T) {
	fetcher := newFakeFetcher(100)
	perFetch := FetchTimeout() - time.Second
	fetcher.latest = func(ctx context.Context, _ int) (int64, error) { return 100, sleepOrEnd(ctx, perFetch) }
	fetcher.hash = func(ctx context.Context, blockNum int64) (string, error) {
		return fmt.Sprintf("hash-%d", blockNum), sleepOrEnd(ctx, perFetch)
	}
	ct := newInitRetryTracker(t, fetcher)
	ct.blocksToSave = 10 // what the endpoint monitor tracks
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		require.NoError(t, ct.fetchInitDataWithRetry(t.Context()))
		require.Equal(t, time.Duration(1+ct.blocksToSave)*perFetch, time.Since(start), "the head and every block, once each")
	})
}

func sleepOrEnd(ctx context.Context, d time.Duration) error {
	select {
	case <-time.After(d):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
