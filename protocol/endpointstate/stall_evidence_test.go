package endpointstate

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// MAG-3986 — stall evidence. Each endpoint counts consecutive tracker cycles in which it answered
// without going above the highest block it has shown. These tests pin every row of the counting table in the plan, the relay
// de-duplication (H9), the threshold rounding (D20, H10), and the repeat flag on the tip hook.

var stallBase = time.Unix(1_800_000_000, 0)

func obsOf(t *testing.T, m *EndpointMonitor, url string) EndpointObservation {
	t.Helper()
	o, ok := m.GetObservation(url)
	require.True(t, ok)
	return o
}

func TestStallEvidence_PollRows(t *testing.T) {
	m := newObsMonitor(t)
	const url = "https://stall-poll.example"
	gen := registerGen(m, url)
	at := stallBase
	poll := func(block int64, err error) {
		at = at.Add(time.Second)
		m.recordPollObservation(url, gen, block, time.Millisecond, err, at)
	}

	poll(100, nil) // first answer: sets the highest, counts nothing (D18)
	o := obsOf(t, m, url)
	require.Equal(t, int64(100), o.HighestBlockSeen)
	require.Equal(t, 0, o.SameBlockCycles)

	poll(100, nil) // same block: +1
	poll(100, nil) // same block: +1
	require.Equal(t, 2, obsOf(t, m, url).SameBlockCycles)

	poll(0, errors.New("timeout")) // failed poll: unchanged (D16)
	poll(0, nil)                   // no block parsed: unchanged
	require.Equal(t, 2, obsOf(t, m, url).SameBlockCycles)

	poll(99, nil) // a lower block is not movement: +1, highest kept
	o = obsOf(t, m, url)
	require.Equal(t, 3, o.SameBlockCycles)
	require.Equal(t, int64(99), o.LastAnsweredBlock)
	require.Equal(t, int64(100), o.HighestBlockSeen)

	poll(101, nil) // higher: reset
	o = obsOf(t, m, url)
	require.Equal(t, 0, o.SameBlockCycles)
	require.Equal(t, int64(101), o.HighestBlockSeen)
}

// A load balancer that fails over to a backend frozen BELOW what the url already reported (the
// Chainstack half of the Plasma incident) must still count: stuck means no answer above the
// highest block the url has shown.
func TestStallEvidence_FrozenBelowHighestStillCounts(t *testing.T) {
	m := newObsMonitor(t)
	const url = "https://stall-below.example"
	gen := registerGen(m, url)
	m.recordPollObservation(url, gen, 1003, time.Millisecond, nil, stallBase)
	for i := 1; i <= 25; i++ {
		m.recordPollObservation(url, gen, 1000, time.Millisecond, nil, stallBase.Add(time.Duration(i)*time.Second))
	}
	o := obsOf(t, m, url)
	require.Equal(t, int64(1003), o.HighestBlockSeen)
	require.Equal(t, int64(1000), o.LastAnsweredBlock)
	require.Equal(t, 25, o.SameBlockCycles, "every answer below the highest is a cycle without movement")
}

// A frozen Solana node answers two frozen slots: relays report context.slot at the client's
// commitment (confirmed), the poll the finalized one. Alternating between them is not movement.
// Comparing each answer with the previous one reset the counter on every switch, so a busy frozen
// node peaked at 4 cycles and was never marked.
func TestStallEvidence_FrozenAlternatingSlotsStillCount(t *testing.T) {
	freshness := time.Hour
	m := newGatedMonitor(t, freshness)
	const url = "https://stall-solana.example"
	gen := m.registerGenForTest(url)
	const confirmed, finalized = int64(5032), int64(5000)

	at := stallBase
	m.recordPollObservation(url, gen, finalized, time.Millisecond, nil, at)
	for cycle := 1; cycle <= 25; cycle++ {
		at = at.Add(time.Second)
		if cycle%5 == 0 { // the traffic gate forces a real poll every 5th cycle
			m.recordPollObservation(url, gen, finalized, time.Millisecond, nil, at)
			continue
		}
		require.True(t, m.RecordRelayObservation(url, gen, confirmed, at))
		tip, ok := m.freshRelayTip(url, at)
		require.True(t, ok)
		m.countRelayCoveredCycle(url, gen, tip)
	}
	o := obsOf(t, m, url)
	require.Equal(t, confirmed, o.HighestBlockSeen)
	require.Equal(t, 25, o.SameBlockCycles, "every cycle counts: polls below the highest slot and relay-covered cycles alike")
}

func TestStallEvidence_RelayOnlyAdvances(t *testing.T) {
	m := newObsMonitor(t)
	const url = "https://stall-relay.example"
	gen := registerGen(m, url)

	m.recordPollObservation(url, gen, 100, time.Millisecond, nil, stallBase)
	m.recordPollObservation(url, gen, 100, time.Millisecond, nil, stallBase.Add(time.Second))
	require.Equal(t, 1, obsOf(t, m, url).SameBlockCycles)

	// A relay repeating the block never counts by itself: per-request rate must not inflate it.
	for i := 0; i < 5; i++ {
		m.RecordRelayObservation(url, gen, 100, stallBase.Add(time.Duration(2+i)*time.Second))
	}
	require.Equal(t, 1, obsOf(t, m, url).SameBlockCycles)

	// A relay with a higher block resets, like a poll.
	m.RecordRelayObservation(url, gen, 105, stallBase.Add(10*time.Second))
	o := obsOf(t, m, url)
	require.Equal(t, 0, o.SameBlockCycles)
	require.Equal(t, int64(105), o.HighestBlockSeen)
}

// A peer pod's observation is another pod's view (D14): it feeds the tip store but never this pod's
// stall evidence.
func TestStallEvidence_PeerNeverCounts(t *testing.T) {
	m := newObsMonitor(t)
	const url = "https://stall-peer.example"
	gen := registerGen(m, url)
	m.recordPollObservation(url, gen, 100, time.Millisecond, nil, stallBase)

	m.recordPeerObservation(url, gen, 100, stallBase.Add(time.Second))
	m.recordPeerObservation(url, gen, 500, stallBase.Add(2*time.Second))
	o := obsOf(t, m, url)
	require.Equal(t, 0, o.SameBlockCycles)
	require.Equal(t, int64(100), o.HighestBlockSeen, "a peer's higher block is not this pod's evidence of movement")
}

// A cycle the traffic gate skipped because this pod's fresh relay covered it counts once per NEW
// relay answer (H9): one relay spanning two poll cycles is one piece of evidence.
func TestStallEvidence_RelayCoveredCycleCountsOncePerRelay(t *testing.T) {
	freshness := time.Hour // keep the relay tip fresh for the whole test
	m := newGatedMonitor(t, freshness)
	const url = "https://stall-gate.example"
	gen := m.registerGenForTest(url)

	m.recordPollObservation(url, gen, 100, time.Millisecond, nil, stallBase)
	require.True(t, m.RecordRelayObservation(url, gen, 100, stallBase.Add(time.Second)))

	now := stallBase.Add(2 * time.Second)
	tip, ok := m.freshRelayTip(url, now)
	require.True(t, ok)
	m.countRelayCoveredCycle(url, gen, tip)
	m.countRelayCoveredCycle(url, gen, tip) // same relay answer, second skipped cycle
	require.Equal(t, 1, obsOf(t, m, url).SameBlockCycles)

	require.True(t, m.RecordRelayObservation(url, gen, 100, stallBase.Add(3*time.Second)))
	tip, ok = m.freshRelayTip(url, stallBase.Add(4*time.Second))
	require.True(t, ok)
	m.countRelayCoveredCycle(url, gen, tip)
	require.Equal(t, 2, obsOf(t, m, url).SameBlockCycles)

	// A stale generation (a replaced tracker) never counts.
	m.countRelayCoveredCycle(url, gen+99, tip)
	require.Equal(t, 2, obsOf(t, m, url).SameBlockCycles)
}

func TestStallEvidence_ResetStallCountersKeepsHighest(t *testing.T) {
	m := newObsMonitor(t)
	const url = "https://stall-reset.example"
	gen := registerGen(m, url)
	for i := 0; i < 4; i++ {
		m.recordPollObservation(url, gen, 100, time.Millisecond, nil, stallBase.Add(time.Duration(i)*time.Second))
	}
	require.Equal(t, 3, obsOf(t, m, url).SameBlockCycles)

	m.ResetStallCounters()
	o := obsOf(t, m, url)
	require.Equal(t, 0, o.SameBlockCycles)
	require.Equal(t, int64(100), o.HighestBlockSeen)
}

func TestStallCycleThreshold(t *testing.T) {
	for _, c := range []struct {
		divisor float64
		want    int
		why     string
	}{
		{0, 20, "0 means the default divisor of 2"},
		{2, 20, "the default"},
		{0.25, 3, "2.5 rounds up to 3, and the floor is 3"},
		{0.5, 5, ""},
		{3, 30, "an interval that does not divide evenly must not round up to 31"},
		{8, 80, "the maximum divisor"},
		{20, 20, "an out-of-range divisor reverts to the default, and so does the threshold"},
	} {
		ctx, cancel := context.WithCancel(context.Background())
		m := NewEndpointMonitor(ctx, EndpointChainTrackerConfig{
			ChainID: "ETH", ApiInterface: "jsonrpc", AverageBlockTime: 12 * time.Second, BlocksToSave: 10,
			PollIntervalDivisor: c.divisor,
		})
		require.Equal(t, c.want, m.StallCycleThreshold(), "divisor %v: %s", c.divisor, c.why)
		m.Stop()
		cancel()
	}

	require.Equal(t, 20, newObsMonitor(t).StallCycleThreshold(), "a monitor with no divisor uses the default")
}

// On a chain MinPollInterval holds back, the threshold counts the polls sent, so it still covers 10
// block times (or minStallCycles polls). For blocks of 3 seconds or less that is within the
// head-stall grace.
func TestStallCycleThreshold_FollowsTheShortestInterval(t *testing.T) {
	for _, c := range []struct {
		avgBlockTime time.Duration
		divisor      float64
		want         int
		why          string
	}{
		{2 * time.Second, 8, 50, "250ms asked for, 400ms waited: 50 polls are 10 block times, 80 would be 16"},
		{3200 * time.Millisecond, 8, 80, "exactly the shortest interval: the divisor's own count"},
		{200 * time.Millisecond, 0.5, 5, "exactly the shortest interval, on a fast chain"},
		{200 * time.Millisecond, 2, 5, "the default divisor, held back"},
		{250 * time.Millisecond, 2, 7, "10 block times are 6.25 polls: rounded up, so they are covered"},
		{40 * time.Millisecond, 2, minStallCycles, "10 block times are one poll: the floor decides"},
		{40 * time.Millisecond, 0.25, minStallCycles, "held back at the slowest divisor too"},
	} {
		got := stallCyclesFor(c.avgBlockTime, c.divisor)
		require.Equal(t, c.want, got, "%s at divisor %v: %s", c.avgBlockTime, c.divisor, c.why)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := NewEndpointMonitor(ctx, EndpointChainTrackerConfig{
		ChainID: "BASE", ApiInterface: "jsonrpc", AverageBlockTime: 2 * time.Second, BlocksToSave: 10,
		PollIntervalDivisor: MaxPollDivisor,
	})
	defer m.Stop()
	require.Equal(t, 50, m.StallCycleThreshold())
	require.LessOrEqual(t, time.Duration(m.StallCycleThreshold())*m.PollInterval(), m.StallGrace())
}

// MAG-5243 — the time a url's highest block was reached is the clock of the head-stall grace. Only
// a NEW highest block moves it, from a poll or from a relay; a repeat, a lower answer, a failed poll,
// a relay-covered cycle and the operator reset leave it where it was.
func TestStallEvidence_HighestBlockSinceMovesOnlyOnANewHighestBlock(t *testing.T) {
	freshness := time.Hour
	m := newGatedMonitor(t, freshness)
	const url = "https://stall-since.example"
	gen := m.registerGenForTest(url)
	since := func() time.Time { return obsOf(t, m, url).HighestBlockSince }
	at := func(sec int) time.Time { return stallBase.Add(time.Duration(sec) * time.Second) }

	m.recordPollObservation(url, gen, 100, time.Millisecond, nil, at(0))
	require.Equal(t, at(0), since(), "the first answer starts the clock")

	m.recordPollObservation(url, gen, 100, time.Millisecond, nil, at(1))
	m.recordPollObservation(url, gen, 99, time.Millisecond, nil, at(2))
	m.recordPollObservation(url, gen, 0, time.Millisecond, errors.New("timeout"), at(3))
	require.True(t, m.RecordRelayObservation(url, gen, 100, at(4)))
	tip, ok := m.freshRelayTip(url, at(5))
	require.True(t, ok)
	m.countRelayCoveredCycle(url, gen, tip)
	m.recordPeerObservation(url, gen, 500, at(6))
	m.ResetStallCounters()
	require.Equal(t, at(0), since(), "nothing but a new highest block from this pod moves the clock")

	m.recordPollObservation(url, gen, 101, time.Millisecond, nil, at(7))
	require.Equal(t, at(7), since(), "a poll with a new highest block")

	require.True(t, m.RecordRelayObservation(url, gen, 600, at(8)))
	require.Equal(t, at(8), since(), "a relay with a new highest block")
}

// The grace is 6 block times and never under 30 seconds. One rule: it does not read the poll
// divisor, so the 60-second cap on the tracker tick cannot shorten it.
func TestStallGrace(t *testing.T) {
	for _, c := range []struct {
		chain     string
		blockTime time.Duration
		want      time.Duration
	}{
		{"Solana", 400 * time.Millisecond, 30 * time.Second},
		{"a 5 s chain sits exactly on the floor", 5 * time.Second, 30 * time.Second},
		{"a 6 s chain is the first above it", 6 * time.Second, 36 * time.Second},
		{"Ethereum", 12 * time.Second, 72 * time.Second},
		{"Bitcoin", 10 * time.Minute, 60 * time.Minute},
	} {
		for _, divisor := range []float64{0.25, 0.5, 2, 8} {
			ctx, cancel := context.WithCancel(context.Background())
			m := NewEndpointMonitor(ctx, EndpointChainTrackerConfig{
				ChainID: "X", ApiInterface: "jsonrpc", AverageBlockTime: c.blockTime, BlocksToSave: 10,
				PollIntervalDivisor: divisor,
			})
			require.Equal(t, c.want, m.StallGrace(), "%s, divisor %v", c.chain, divisor)
			m.Stop()
			cancel()
		}
	}
}

type repeatCall struct {
	url    string
	block  int64
	repeat bool
}

type repeatSink struct {
	mu    sync.Mutex
	calls []repeatCall
}

func (s *repeatSink) record(url string, block int64, repeat bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, repeatCall{url, block, repeat})
}

func (s *repeatSink) last() repeatCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls[len(s.calls)-1]
}

// The tip hook carries the url and whether the block repeats that url's stored tip — what the
// router needs to refuse a repeat vote from a head-stalled endpoint.
func TestOnTipObservation_CarriesURLAndRepeat(t *testing.T) {
	sink := &repeatSink{}
	m := newTipMonitor(t, nil)
	m.onTipObservation = sink.record
	const url = "https://stall-hook.example"
	gen := registerGen(m, url)

	m.recordPollObservation(url, gen, 100, time.Millisecond, nil, stallBase)
	require.Equal(t, repeatCall{url, 100, false}, sink.last(), "first block is not a repeat")

	m.recordPollObservation(url, gen, 100, time.Millisecond, nil, stallBase.Add(time.Second))
	require.Equal(t, repeatCall{url, 100, true}, sink.last(), "same block again is a repeat")

	m.RecordRelayObservation(url, gen, 100, stallBase.Add(2*time.Second))
	require.Equal(t, repeatCall{url, 100, true}, sink.last(), "a relay repeating it is a repeat too")

	m.recordPeerObservation(url, gen, 100, stallBase.Add(3*time.Second))
	require.Equal(t, repeatCall{url, 100, true}, sink.last(), "and so is a peer pod's repeat")

	m.RecordRelayObservation(url, gen, 101, stallBase.Add(4*time.Second))
	require.Equal(t, repeatCall{url, 101, false}, sink.last(), "a higher block is an advance")
}

// MAG-6848: an answer above the ceiling, the highest block that can be a head of the chain now, is
// only the url's last answer. It neither raises the highest block nor counts as a cycle, and it leaves
// the clock of the head-stall grace alone. That holds on the three paths that note an answer.
func TestStallEvidence_AnAnswerAboveTheCeilingIsOnlyTheLastAnswer(t *testing.T) {
	const absurd = int64(6_238_095_088)
	newMonitor := func(t *testing.T, ceiling *int64) (*EndpointMonitor, string, uint64) {
		m := newGatedMonitor(t, time.Hour)
		m.answerCeiling = func() (int64, bool) { return *ceiling, *ceiling > 0 }
		url := "https://" + t.Name() + ".example"
		return m, url, m.registerGenForTest(url)
	}
	want := func(t *testing.T, m *EndpointMonitor, url string, last, highest int64, since time.Time, cycles int) {
		t.Helper()
		o := obsOf(t, m, url)
		require.Equal(t, last, o.LastAnsweredBlock)
		require.Equal(t, highest, o.HighestBlockSeen)
		require.Equal(t, since, o.HighestBlockSince)
		require.Equal(t, cycles, o.SameBlockCycles)
	}
	at := func(s int) time.Time { return stallBase.Add(time.Duration(s) * time.Second) }

	t.Run("poll", func(t *testing.T) {
		ceiling := int64(200)
		m, url, gen := newMonitor(t, &ceiling)
		poll := func(block int64, s int) { m.recordPollObservation(url, gen, block, time.Millisecond, nil, at(s)) }
		poll(100, 0)
		poll(100, 1)
		poll(absurd, 2)
		want(t, m, url, absurd, 100, at(0), 1)
		poll(100, 3)
		want(t, m, url, 100, 100, at(0), 2)
		poll(200, 4)
		want(t, m, url, 200, 200, at(4), 0) // the ceiling itself is an answer like any other
	})

	t.Run("relay and the cycle it covers", func(t *testing.T) {
		ceiling := int64(200)
		m, url, gen := newMonitor(t, &ceiling)
		m.recordPollObservation(url, gen, 100, time.Millisecond, nil, at(0))
		m.RecordRelayObservation(url, gen, absurd, at(1))
		want(t, m, url, absurd, 100, at(0), 0)
		tip, ok := m.freshRelayTip(url, at(2))
		require.True(t, ok)
		require.Equal(t, absurd, tip.Block)
		m.countRelayCoveredCycle(url, gen, tip)
		want(t, m, url, absurd, 100, at(0), 0)
	})

	// Until a tip has been checked nothing gives a ceiling, and a pod's first answer can be the absurd
	// one. It stands until there is a ceiling and an answer within it: the evidence starts over there.
	t.Run("a highest block taken with no ceiling gives way", func(t *testing.T) {
		ceiling := int64(0)
		m, url, gen := newMonitor(t, &ceiling)
		poll := func(block int64, s int) { m.recordPollObservation(url, gen, block, time.Millisecond, nil, at(s)) }
		poll(absurd, 0)
		poll(100, 1)
		want(t, m, url, 100, absurd, at(0), 1)
		ceiling = 200
		poll(absurd, 2)
		want(t, m, url, absurd, absurd, at(0), 1)
		poll(101, 3)
		want(t, m, url, 101, 101, at(3), 0)
		poll(101, 4)
		want(t, m, url, 101, 101, at(3), 1)
	})
}
