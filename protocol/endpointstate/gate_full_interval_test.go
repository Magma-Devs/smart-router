package endpointstate

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/routersession"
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

// A server without a monitor reads the accessors the probe cycle and the tests use.
func TestGateFullInterval_NilMonitor(t *testing.T) {
	var m *EndpointMonitor
	require.Zero(t, m.GateWindow())
	require.False(t, m.IsOutOfRotation("http://any:8545"))
	require.NotPanics(t, func() { m.ReviewRotation(rotationEndpoints(false, "http://any:8545")) })
}

func TestGateFullInterval_RelayReplacesAPollForAWholeInterval(t *testing.T) {
	const url = "http://full-interval-relay:8545"
	now := time.Now()
	for _, full := range []bool{false, true} {
		m := newFullIntervalMonitor(t, 12*time.Second, 0.25, full, nil)
		gen := m.registerGenForTest(url)
		t.Cleanup(func() { m.RemoveTracker(url) })
		require.True(t, m.RecordRelayObservation(url, gen, 1000, now))

		_, ok := m.freshRelayTip(url, now.Add(12*time.Second))
		require.True(t, ok, "full=%v: a block time old", full)
		_, ok = m.freshRelayTip(url, now.Add(48*time.Second))
		require.Equal(t, full, ok, "full=%v: a poll interval old", full)
		_, ok = m.freshRelayTip(url, now.Add(48*time.Second+time.Millisecond))
		require.False(t, ok, "full=%v: past the interval", full)
	}
}

// With the window wider than a block time, a peer reading must bring a higher block, whatever its age.
// One that repeats the block is no news about the endpoint: borrowing it would keep this pod from
// polling a stuck node, which is the only evidence its head-stall rule counts.
func TestGateFullInterval_PeerReadingMustBringAHigherBlock(t *testing.T) {
	const (
		url  = "http://full-interval-peer:8545"
		eth  = 12 * time.Second
		fast = 250 * time.Millisecond
		held = int64(1000)
	)
	now := time.Now()
	for _, tc := range []struct {
		name      string
		full      bool
		blockTime time.Duration
		divisor   float64
		block     int64
		age       time.Duration
		want      bool
	}{
		{"off, older than a block time", false, eth, 0.25, held + 3, eth + time.Millisecond, false},
		{"higher block, older than a block time", true, eth, 0.25, held + 3, eth + time.Millisecond, true},
		{"higher block, a whole interval old", true, eth, 0.25, held + 3, 4 * eth, true},
		{"higher block, past the interval", true, eth, 0.25, held + 3, 4*eth + time.Millisecond, false},
		{"same block, older than a block time", true, eth, 0.25, held, eth + time.Millisecond, false},
		{"lower block, older than a block time", true, eth, 0.25, held - 1, eth + time.Millisecond, false},
		{"same block, just read", true, eth, 0.25, held, time.Millisecond, false},
		{"same block, just read, off", false, eth, 0.25, held, time.Millisecond, true},
		// Polled more often than blocks come, the same block is what a healthy endpoint answers.
		{"same block, just read, two polls a block", true, eth, 2, held, time.Millisecond, true},
		// MinPollInterval is longer than this chain's block, so the window is wider at any divisor.
		{"interval at the floor: same block", true, fast, 2, held, time.Millisecond, false},
		{"interval at the floor: higher block, older than a block time", true, fast, 2, held + 1, MinPollInterval, true},
		{"interval at the floor, off: same block", false, fast, 2, held, time.Millisecond, true},
		{"interval at the floor, off: older than a block time", false, fast, 2, held + 1, MinPollInterval, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakePeerStore{}
			m := newFullIntervalMonitor(t, tc.blockTime, tc.divisor, tc.full, store)
			gen := m.registerHealthyGenForTest(url, held, now.Add(-4*tc.blockTime))
			t.Cleanup(func() { m.RemoveTracker(url) })

			store.set(tc.block, "other-pod/abcd", tc.age)
			_, ok := m.freshPeerTip(url, gen, now)
			require.Equal(t, tc.want, ok)
		})
	}
}

// The block a peer reading must beat is the tip this pod holds, which a client relay can have moved
// past this pod's last poll.
func TestGateFullInterval_PeerReadingMustBeatATipARelayMoved(t *testing.T) {
	const url = "http://full-interval-relay-tip:8545"
	store := &fakePeerStore{}
	m := newFullIntervalMonitor(t, 12*time.Second, 0.25, true, store)
	now := time.Now()
	gen := m.registerHealthyGenForTest(url, 1000, now.Add(-time.Minute))
	t.Cleanup(func() { m.RemoveTracker(url) })
	require.True(t, m.RecordRelayObservation(url, gen, 1005, now.Add(-50*time.Second)))

	store.set(1003, "other-pod/abcd", time.Second)
	_, ok := m.freshPeerTip(url, gen, now)
	require.False(t, ok, "above this pod's poll, under the tip a relay brought")
	store.set(1006, "other-pod/abcd", time.Second)
	_, ok = m.freshPeerTip(url, gen, now)
	require.True(t, ok, "above the tip")
}

func rotationEndpoints(usable bool, urls ...string) []*routersession.EndpointWithDirectConnection {
	eps := make([]*routersession.EndpointWithDirectConnection, 0, len(urls))
	for _, url := range urls {
		eps = append(eps, &routersession.EndpointWithDirectConnection{
			Endpoint: &routersession.Endpoint{NetworkAddress: url, Enabled: usable},
		})
	}
	return eps
}

// A url that is out of rotation comes back on this pod's own polls: one above the stuck block for the
// head-stall rule, several since the switch-off for the probe. With the window wider than a block
// time every borrowed cycle is an interval without one, so such a url borrows nothing, and the
// store is not asked. With the window at one block time it borrows as a url in rotation does.
func TestGateFullInterval_URLOutOfRotationBorrowsNothing(t *testing.T) {
	const (
		url       = "http://full-interval-out:8545"
		other     = "http://full-interval-in:8545"
		blockTime = 12 * time.Second
	)
	now := time.Now()
	disabled := rotationEndpoints(false, url)
	stalled := rotationEndpoints(true, url)
	require.True(t, stalled[0].Endpoint.AddStateReason(routersession.EndpointDisableHeadStalled, now, 1000))
	// Two providers list the url; one of them holds it out.
	shared := append(rotationEndpoints(true, url), disabled...)

	for _, tc := range []struct {
		name      string
		full      bool
		endpoints []*routersession.EndpointWithDirectConnection
		wantOut   bool
	}{
		{"switched off", true, disabled, true},
		{"held head-stalled", true, stalled, true},
		{"out for the second of the two providers that list it", true, shared, true},
		{"out for the first of the two providers that list it", true, []*routersession.EndpointWithDirectConnection{shared[1], shared[0]}, true},
		{"in rotation", true, rotationEndpoints(true, url), false},
		{"switched off, window at one block time", false, disabled, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakePeerStore{}
			m := newFullIntervalMonitor(t, blockTime, 0.25, tc.full, store)
			gen := m.registerHealthyGenForTest(url, 1000, now.Add(-4*blockTime))
			otherGen := m.registerHealthyGenForTest(other, 1000, now.Add(-4*blockTime))
			t.Cleanup(func() { m.RemoveTracker(url); m.RemoveTracker(other) })
			// A higher block, young enough for either window: what a healthy url borrows.
			store.set(1003, "other-pod/abcd", time.Second)

			m.ReviewRotation(append(tc.endpoints, rotationEndpoints(true, other)...))
			require.Equal(t, tc.wantOut, m.IsOutOfRotation(url))
			_, ok := m.freshPeerTip(url, gen, now)
			require.Equal(t, !tc.wantOut, ok)
			if tc.wantOut {
				require.Zero(t, store.fetches.Load(), "the store is not asked for a url that cannot borrow")
			}
			_, ok = m.freshPeerTip(other, otherGen, now)
			require.True(t, ok, "another url of the pairing still borrows")

			// The next review finds the url back in rotation.
			m.ReviewRotation(rotationEndpoints(true, url, other))
			require.False(t, m.IsOutOfRotation(url))
			store.set(1004, "other-pod/abcd", time.Second)
			_, ok = m.freshPeerTip(url, gen, now)
			require.True(t, ok, "back in rotation")
		})
	}
}

// A relay reaches a url that is out of rotation through another provider that lists it, or as the
// last chance. With the window wider than a block time it replaces no poll there.
func TestGateFullInterval_RelayReplacesNoPollOfAURLOutOfRotation(t *testing.T) {
	const url = "http://full-interval-out-relay:8545"
	now := time.Now()
	for _, full := range []bool{false, true} {
		m := newFullIntervalMonitor(t, 12*time.Second, 0.25, full, nil)
		gen := m.registerGenForTest(url)
		t.Cleanup(func() { m.RemoveTracker(url) })
		require.True(t, m.RecordRelayObservation(url, gen, 1000, now))

		m.ReviewRotation(rotationEndpoints(false, url))
		_, ok := m.freshRelayTip(url, now.Add(time.Second))
		require.Equal(t, !full, ok, "full=%v: out of rotation", full)

		m.ReviewRotation(rotationEndpoints(true, url))
		_, ok = m.freshRelayTip(url, now.Add(time.Second))
		require.True(t, ok, "full=%v: back in rotation", full)
	}
}

// risingPeerStore answers every fetch as another pod that has just read the endpoint: one block
// higher each time while rising is set, the same block again otherwise.
type risingPeerStore struct {
	block   atomic.Int64
	rising  atomic.Bool
	fetches atomic.Int32
}

func (s *risingPeerStore) Publish(context.Context, string, string, string, string, int64, time.Duration) error {
	return nil
}

func (s *risingPeerStore) Fetch(context.Context, string, string, string) (int64, string, time.Duration, bool, error) {
	s.fetches.Add(1)
	if s.rising.Load() {
		return s.block.Add(1), "other-pod/abcd", 10 * time.Millisecond, true, nil
	}
	return s.block.Load(), "other-pod/abcd", 10 * time.Millisecond, true, nil
}

// The rules through a real tracker and its skip budget, on the SOLANA path the peer gate's own
// end-to-end test uses: 100ms blocks, so the interval and, with the setting on, the window are
// MinPollInterval. Another pod's readings replace this pod's polls while they bring higher blocks
// and the url is in rotation, and every cycle polls once they repeat a block or the url is out.
func TestGateFullInterval_ThroughARealTracker(t *testing.T) {
	ensureRandSeeded()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const url = "https://solana-full-interval:443/"
	store := &risingPeerStore{}
	store.block.Store(250000000)
	store.rising.Store(true)
	conn := &countingDirectRPCConnection{
		mockDirectRPCConnection: mockDirectRPCConnection{
			url: url,
			responses: map[string][]byte{
				svmLatestBlockRequest: []byte(`{"jsonrpc":"2.0","id":1,"result":{"context":{"slot":250000000},"value":{"blockhash":"solhash"}}}`),
			},
		},
		matchSubstr: "getLatestBlockhash",
	}
	var peerSkips atomic.Int32
	m := NewEndpointMonitor(ctx, EndpointChainTrackerConfig{
		ChainParser:      newRealChainParser(t, "SOLANA", spectypes.APIInterfaceJsonRPC),
		ChainID:          "SOLANA",
		ApiInterface:     spectypes.APIInterfaceJsonRPC,
		AverageBlockTime: 100 * time.Millisecond,
		GateFullInterval: true,
		BlocksToSave:     1,
		PeerObservations: store,
		OnGateSkip: func(_ string, source string) {
			if source == "peer" {
				peerSkips.Add(1)
			}
		},
	})
	t.Cleanup(m.Stop)
	require.Equal(t, MinPollInterval, m.PollInterval())
	require.Equal(t, MinPollInterval, m.GateWindow())

	_, err := m.GetOrCreateTracker("", &routersession.Endpoint{NetworkAddress: url, Enabled: true}, conn)
	require.NoError(t, err)

	// waitFor lets the tracker run until one counter has grown by n, and returns how far the polls
	// and the skips moved meanwhile.
	waitFor := func(counter func() int32, n int32) (polls, skips int32) {
		t.Helper()
		pollsBefore, skipsBefore, before := conn.matchedSends.Load(), peerSkips.Load(), counter()
		require.Eventually(t, func() bool { return counter()-before >= n }, 10*time.Second, 10*time.Millisecond)
		return conn.matchedSends.Load() - pollsBefore, peerSkips.Load() - skipsBefore
	}

	polls, _ := waitFor(peerSkips.Load, int32(4))
	require.LessOrEqual(t, polls, int32(1), "higher blocks from another pod: the skip budget runs out before a poll goes")

	store.rising.Store(false)
	_, skips := waitFor(conn.matchedSends.Load, 3)
	require.LessOrEqual(t, skips, int32(1), "the same block again: every cycle polls")

	m.ReviewRotation(rotationEndpoints(false, url))
	store.rising.Store(true)
	fetchesBefore := store.fetches.Load()
	_, skips = waitFor(conn.matchedSends.Load, 3)
	require.Zero(t, skips, "out of rotation: every cycle polls, whatever another pod read")
	require.Equal(t, fetchesBefore, store.fetches.Load(), "and the store is not asked")

	m.ReviewRotation(rotationEndpoints(true, url))
	polls, _ = waitFor(peerSkips.Load, 4)
	require.LessOrEqual(t, polls, int32(1), "back in rotation: readings replace polls again")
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
