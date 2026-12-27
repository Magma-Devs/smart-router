package endpointstate

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainstate"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// TestResolvePollDivisor pins the validation contract: absent means default, in-range passes
// through untouched, and anything outside the range REVERTS to the default rather than clamping
// to the nearest bound. The distinction matters operationally — a clamp would let someone who
// asked for 20 polls per block read the resulting metric as confirmation they got it.
func TestResolvePollDivisor(t *testing.T) {
	for _, tc := range []struct {
		name     string
		provided float64
		want     float64
	}{
		{name: "absent (0) takes the built-in default", provided: 0, want: DefaultPollDivisor},
		{name: "1 is one poll per block time", provided: 1, want: 1},
		{name: "the lower bound is inclusive: one poll per four block times", provided: MinPollDivisor, want: MinPollDivisor},
		{name: "a fractional value between the bounds is kept as given", provided: 0.5, want: 0.5},
		{name: "below the range reverts, it does not clamp to Min", provided: 0.1, want: DefaultPollDivisor},
		{name: "the default may be passed explicitly", provided: DefaultPollDivisor, want: DefaultPollDivisor},
		{name: "the upper bound is inclusive", provided: MaxPollDivisor, want: MaxPollDivisor},
		{name: "above the range reverts, it does not clamp to Max", provided: MaxPollDivisor + 1, want: DefaultPollDivisor},
		{name: "far above the range reverts", provided: 100, want: DefaultPollDivisor},
		// A negative divisor would produce a negative interval, which time.NewTimer fires
		// immediately on — a hot loop against the upstream. It must never reach the tracker.
		{name: "negative reverts", provided: -1, want: DefaultPollDivisor},
		// NaN fails every ordinary comparison, so without an explicit check it would pass the
		// range test and make the interval NaN — which time.Duration renders as a huge negative,
		// i.e. a timer that fires immediately and hot-loops the upstream.
		{name: "NaN reverts", provided: math.NaN(), want: DefaultPollDivisor},
		{name: "+Inf reverts", provided: math.Inf(1), want: DefaultPollDivisor},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, resolvePollDivisor(tc.provided, "ETH1", spectypes.APIInterfaceJsonRPC))
		})
	}
}

// TestResolveFlatPollInterval covers the derivation itself, including on a sub-second chain where
// the divisor scales the interval down rather than up — the property that lets ONE process-wide
// ratio serve chains whose block times differ by 30x.
func TestResolveFlatPollInterval(t *testing.T) {
	for _, tc := range []struct {
		name         string
		avgBlockTime time.Duration
		divisor      float64
		want         time.Duration
	}{
		{name: "ethereum at the default divisor", avgBlockTime: 12 * time.Second, divisor: DefaultPollDivisor, want: 6 * time.Second},
		{name: "ethereum at divisor 1 halves the request rate", avgBlockTime: 12 * time.Second, divisor: 1, want: 12 * time.Second},
		{name: "bsc at divisor 1 stays sub-second", avgBlockTime: 450 * time.Millisecond, divisor: 1, want: 450 * time.Millisecond},
		{name: "solana at divisor 0.5 is exactly the floor", avgBlockTime: 200 * time.Millisecond, divisor: 0.5, want: MinPollInterval},
		{name: "solana at divisor 0.25 is above the floor", avgBlockTime: 200 * time.Millisecond, divisor: 0.25, want: 800 * time.Millisecond},
		{name: "solana at the default divisor is floored", avgBlockTime: 200 * time.Millisecond, divisor: DefaultPollDivisor, want: MinPollInterval},
		{name: "a 40ms chain is floored at every divisor, the slowest included", avgBlockTime: 40 * time.Millisecond, divisor: MinPollDivisor, want: MinPollInterval},
		{name: "the fastest allowed divisor cannot pass the floor", avgBlockTime: 2 * time.Second, divisor: MaxPollDivisor, want: MinPollInterval},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, resolveFlatPollInterval(tc.avgBlockTime, tc.divisor))
		})
	}
}

// TestMinPollInterval_IsTheLongestThatKeepsTheWindow ties the floor to the two values it comes
// from: at the floor the longest gap the traffic gate allows between real polls is exactly the
// shortest staleness window. A change to either fails here until the floor moves with it.
func TestMinPollInterval_IsTheLongestThatKeepsTheWindow(t *testing.T) {
	require.Equal(t, chainstate.StalenessWindow(0), worstCaseGapBetweenPolls(MinPollInterval))
}

// TestNewEndpointMonitor_ResolvesFlatPollInterval checks the resolution happens at construction,
// against the FLOORED block time — a chain whose spec omits average_block_time must divide
// DefaultAverageBlockTime, not zero, or the divisor would produce a 0 interval and leave the
// tracker on NewChainTracker's floor (one poll per block time) rather than the resolved cadence.
func TestNewEndpointMonitor_ResolvesFlatPollInterval(t *testing.T) {
	for _, tc := range []struct {
		name         string
		avgBlockTime time.Duration
		divisor      float64
		want         time.Duration
	}{
		{name: "default divisor", avgBlockTime: 12 * time.Second, divisor: 0, want: 6 * time.Second},
		{name: "divisor 1", avgBlockTime: 12 * time.Second, divisor: 1, want: 12 * time.Second},
		{name: "rejected divisor falls back to the default cadence", avgBlockTime: 12 * time.Second, divisor: 99, want: 6 * time.Second},
		{name: "spec omits average_block_time: divides the floored default", avgBlockTime: 0, divisor: 1, want: DefaultAverageBlockTime},
		// The point of the fractional low end: an interval LONGER than the chain's block time.
		{name: "divisor 0.25 gives four block times", avgBlockTime: 12 * time.Second, divisor: 0.25, want: 48 * time.Second},
		{name: "divisor 0.5 gives two block times", avgBlockTime: 12 * time.Second, divisor: 0.5, want: 24 * time.Second},
		{name: "a fast chain stays sub-second at the slowest divisor", avgBlockTime: 400 * time.Millisecond, divisor: 0.25, want: 1600 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			m := NewEndpointMonitor(ctx, EndpointChainTrackerConfig{
				ChainID:             "ETH1",
				ApiInterface:        spectypes.APIInterfaceJsonRPC,
				AverageBlockTime:    tc.avgBlockTime,
				PollIntervalDivisor: tc.divisor,
			})
			require.NotNil(t, m)
			defer m.Stop()

			require.Equal(t, tc.want, m.flatPollInterval)
			require.Positive(t, m.flatPollInterval, "a zero interval would re-enable the adaptive scheduler")
		})
	}
}

// TestEndpointMonitor_PollDivisor_ReachesLiveTracker is the production-path proof. The tests above
// exercise the resolution in isolation, and the chaintracker cadence tests set FlatPollInterval
// directly — so without this one the wiring between them could be missing entirely and every other
// test would still pass. It reads the cadence back through the same accessor /debug/endpoint-state
// reports as PollIntervalMs.
//
// Every case's interval is long enough that the poll timer cannot fire inside the test, so what is
// asserted is the cadence the tracker scheduled after init and never a backed-off one.
//
// The tracker caps a healthy interval at chaintracker.BACKOFF_MAX_TIME, so the divisor cases use a
// block time short enough to stay under the cap, and the last two pin the cap itself: a slower
// interval runs at one minute from the first poll on. PollInterval, which the router sizes a url's
// answer timeout from (MAG-4249), must report that same interval.
func TestEndpointMonitor_PollDivisor_ReachesLiveTracker(t *testing.T) {
	for _, tc := range []struct {
		name         string
		avgBlockTime time.Duration
		divisor      float64
		want         time.Duration
	}{
		{name: "default divisor gives half the block time", avgBlockTime: 12 * time.Second, divisor: 0, want: 6 * time.Second},
		{name: "divisor 1 gives a full block time", avgBlockTime: 12 * time.Second, divisor: 1, want: 12 * time.Second},
		{name: "divisor 0.25 gives four block times", avgBlockTime: 12 * time.Second, divisor: 0.25, want: 48 * time.Second},
		{name: "four one-minute blocks run at the one-minute cap", avgBlockTime: time.Minute, divisor: 0.25, want: time.Minute},
		{name: "a 10-minute chain polls every minute", avgBlockTime: 10 * time.Minute, divisor: 0, want: time.Minute},
		{name: "a 40ms chain polls at the floor", avgBlockTime: 40 * time.Millisecond, divisor: 0, want: MinPollInterval},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			ensureRandSeeded()

			const url = "http://eth-poll-divisor:8545"
			m := NewEndpointMonitor(ctx, EndpointChainTrackerConfig{
				ChainParser:         newRealChainParser(t, "ETH1", spectypes.APIInterfaceJsonRPC),
				ChainID:             "ETH1",
				ApiInterface:        spectypes.APIInterfaceJsonRPC,
				AverageBlockTime:    tc.avgBlockTime,
				BlocksToSave:        1,
				PollIntervalDivisor: tc.divisor,
			})
			require.NotNil(t, m)
			defer m.Stop()

			conn := &pollNowConn{url: url}
			conn.block.Store(1000)
			_, err := m.GetOrCreateTracker("", &routersession.Endpoint{NetworkAddress: url, Enabled: true}, conn)
			require.NoError(t, err)

			require.Eventually(t, func() bool {
				state, _, exists := m.GetTrackerState(url)
				return exists && state == EndpointChainTrackerPolling
			}, 10*time.Second, 20*time.Millisecond, "the tracker must reach its poll loop before its cadence is read")

			require.Equal(t, tc.want, m.BackoffSnapshot()[url])
			require.Equal(t, tc.want, m.PollInterval(), "PollInterval is the interval the live tracker waits")
		})
	}
}
