package endpointstate

import (
	"context"
	"testing"
	"time"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// GateFullInterval (MAG-6866): a relay's or another pod's reading replaces a poll for a full poll
// interval instead of one block time.

func newFullIntervalMonitor(t *testing.T, blockTime time.Duration, divisor float64, full bool, store PeerObservationStore) *EndpointMonitor {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	m := NewEndpointMonitor(ctx, EndpointChainTrackerConfig{
		ChainID:             "ETH1",
		ApiInterface:        spectypes.APIInterfaceJsonRPC,
		AverageBlockTime:    blockTime,
		PollIntervalDivisor: divisor,
		GateFullInterval:    full,
		BlocksToSave:        1,
		PeerObservations:    store,
	})
	t.Cleanup(m.Stop)
	return m
}

func TestGateFullInterval_Window(t *testing.T) {
	for _, tc := range []struct {
		name      string
		blockTime time.Duration
		divisor   float64
		full      bool
		want      time.Duration
	}{
		{"off: one block time at any divisor", 12 * time.Second, 0.25, false, 12 * time.Second},
		{"on: the poll interval", 12 * time.Second, 0.25, true, 48 * time.Second},
		{"on, polled more than once a block: still one block time", 12 * time.Second, 2, true, 12 * time.Second},
		{"on: the interval the trackers wait, capped at a minute", 30 * time.Second, 0.25, true, time.Minute},
		{"on, blocks longer than the cap: still one block time", 10 * time.Minute, 0.25, true, 10 * time.Minute},
		{"on, interval held at the floor", 100 * time.Millisecond, 2, true, MinPollInterval},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newFullIntervalMonitor(t, tc.blockTime, tc.divisor, tc.full, nil)
			require.Equal(t, tc.want, m.relayGateFreshness)
		})
	}
}

func TestGateFullInterval_RelayReplacesAPollForAWholeInterval(t *testing.T) {
	const url = "http://full-interval-relay:8545"
	now := time.Now()
	for _, full := range []bool{false, true} {
		m := newFullIntervalMonitor(t, 12*time.Second, 0.25, full, nil)
		gen := m.registerGenForTest(url)
		require.True(t, m.RecordRelayObservation(url, gen, 1000, now))

		_, ok := m.freshRelayTip(url, now.Add(12*time.Second))
		require.True(t, ok, "full=%v: a block time old", full)
		_, ok = m.freshRelayTip(url, now.Add(48*time.Second))
		require.Equal(t, full, ok, "full=%v: a poll interval old", full)
		_, ok = m.freshRelayTip(url, now.Add(48*time.Second+time.Millisecond))
		require.False(t, ok, "full=%v: past the interval", full)
		m.RemoveTracker(url)
	}
}

// With the window wider than a block time, a peer reading must bring a higher block, whatever its age.
// One that repeats the block is no news about the endpoint: borrowing it would keep this pod from polling a stuck node, which is
// the only evidence its head-stall rule counts.
func TestGateFullInterval_PeerReadingMustBringAHigherBlock(t *testing.T) {
	const (
		url       = "http://full-interval-peer:8545"
		blockTime = 12 * time.Second
		held      = int64(1000)
	)
	now := time.Now()
	for _, tc := range []struct {
		name    string
		full    bool
		divisor float64
		block   int64
		age     time.Duration
		want    bool
	}{
		{"off, older than a block time", false, 0.25, held + 3, blockTime + time.Millisecond, false},
		{"higher block, older than a block time", true, 0.25, held + 3, blockTime + time.Millisecond, true},
		{"higher block, a whole interval old", true, 0.25, held + 3, 4 * blockTime, true},
		{"higher block, past the interval", true, 0.25, held + 3, 4*blockTime + time.Millisecond, false},
		{"same block, older than a block time", true, 0.25, held, blockTime + time.Millisecond, false},
		{"lower block, older than a block time", true, 0.25, held - 1, blockTime + time.Millisecond, false},
		{"same block, just read", true, 0.25, held, time.Millisecond, false},
		{"same block, just read, off", false, 0.25, held, time.Millisecond, true},
		// Polled more often than blocks come, the same block is what a healthy endpoint answers.
		{"same block, just read, two polls a block", true, 2, held, time.Millisecond, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakePeerStore{}
			m := newFullIntervalMonitor(t, blockTime, tc.divisor, tc.full, store)
			gen := m.registerHealthyGenForTest(url, held, now.Add(-4*blockTime))
			t.Cleanup(func() { m.RemoveTracker(url) })

			store.set(tc.block, "other-pod/abcd", tc.age)
			_, ok := m.freshPeerTip(url, gen, now)
			require.Equal(t, tc.want, ok)
		})
	}
}

// A node that stops is polled by the borrowing pod again from the second cycle that shows the same
// block: the first one still brings a higher block than this pod held.
func TestGateFullInterval_StuckNodeIsPolledAgainAfterOneBorrow(t *testing.T) {
	const (
		url       = "http://full-interval-stuck:8545"
		blockTime = 12 * time.Second
		interval  = 4 * blockTime
	)
	store := &fakePeerStore{}
	m := newFullIntervalMonitor(t, blockTime, 0.25, true, store)
	t.Cleanup(func() { m.RemoveTracker(url) })
	start := time.Now()
	gen := m.registerHealthyGenForTest(url, 1000, start)

	store.set(1003, "other-pod/abcd", interval/2) // the node stopped at 1003
	_, ok := m.freshPeerTip(url, gen, start.Add(interval))
	require.True(t, ok, "the first reading of the stuck block is still news")
	_, ok = m.freshPeerTip(url, gen, start.Add(2*interval))
	require.False(t, ok, "the same block again: this pod polls")
}

// The shared reading has to outlive the window it is judged against, and to be renewed inside it.
func TestGateFullInterval_PublishingFollowsTheWindow(t *testing.T) {
	const url = "http://full-interval-publish:8545"
	store := &fakePeerStore{}
	m := newFullIntervalMonitor(t, 12*time.Second, 0.25, true, store)
	gen := m.registerGenForTest(url)
	t.Cleanup(func() { m.RemoveTracker(url) })
	now := time.Now()

	m.recordPollObservation(url, gen, 1000, time.Millisecond, nil, now)
	require.Eventually(t, func() bool { return store.publishes.Load() == 1 }, time.Second, 5*time.Millisecond)
	store.mu.Lock()
	require.Equal(t, 96*time.Second, store.lastPublish.ttl, "twice the window")
	store.mu.Unlock()

	m.obsMu.Lock()
	defer m.obsMu.Unlock()
	require.False(t, m.shouldPublishLocked(url, now.Add(24*time.Second-time.Millisecond)), "inside half the window")
	require.True(t, m.shouldPublishLocked(url, now.Add(24*time.Second)), "half the window later")
}
