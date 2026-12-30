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

// MAG-6878: the traffic gate replaces no poll of a url that is out of rotation.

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
// head-stall rule, several since the switch-off for the probe. Every borrowed cycle is an interval
// without one, so such a url borrows nothing, and the store is not asked.
func TestRotationGate_URLOutOfRotationBorrowsNothing(t *testing.T) {
	const (
		url       = "http://rotation-gate-out:8545"
		other     = "http://rotation-gate-in:8545"
		blockTime = 12 * time.Second
	)
	now := time.Now()
	disabled := rotationEndpoints(false, url)
	stalled := rotationEndpoints(true, url)
	require.True(t, stalled[0].Endpoint.AddStateReason(routersession.EndpointDisableHeadStalled, now, 1000))
	// Two providers list the url; one of them holds it out.
	shared := append(rotationEndpoints(true, url), disabled...)
	// No poll lifts a verification that decided nothing. The chart lists an archive url twice, plain
	// and with the add-on, and verification can hold one entry of the two.
	unverified := rotationEndpoints(true, url)
	require.True(t, unverified[0].Endpoint.AddStateReason(routersession.EndpointDisableVerificationInconclusive, now, 0))
	unverifiedAndStalled := rotationEndpoints(true, url)
	require.True(t, unverifiedAndStalled[0].Endpoint.AddStateReason(routersession.EndpointDisableVerificationInconclusive, now, 0))
	require.True(t, unverifiedAndStalled[0].Endpoint.AddStateReason(routersession.EndpointDisableHeadStalled, now, 1000))
	unverifiedAndOff := rotationEndpoints(false, url)
	require.True(t, unverifiedAndOff[0].Endpoint.AddStateReason(routersession.EndpointDisableVerificationInconclusive, now, 0))

	for _, tc := range []struct {
		name      string
		endpoints []*routersession.EndpointWithDirectConnection
		wantOut   bool
	}{
		{"switched off", disabled, true},
		{"held head-stalled", stalled, true},
		{"out for the second of the two providers that list it", shared, true},
		{"out for the first of the two providers that list it", []*routersession.EndpointWithDirectConnection{shared[1], shared[0]}, true},
		{"held by a verification that decided nothing", unverified, false},
		{"in rotation plain, its other entry held by verification", append(rotationEndpoints(true, url), unverified...), false},
		{"held by verification and head-stalled", unverifiedAndStalled, true},
		{"held by verification and switched off", unverifiedAndOff, true},
		{"in rotation", rotationEndpoints(true, url), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakePeerStore{}
			m := newPeerGatedMonitor(t, blockTime, store)
			gen := m.registerHealthyGenForTest(url, 1000, now.Add(-4*blockTime))
			otherGen := m.registerHealthyGenForTest(other, 1000, now.Add(-4*blockTime))
			t.Cleanup(func() { m.RemoveTracker(url); m.RemoveTracker(other) })
			store.set(1003, "other-pod/abcd", time.Second)

			require.False(t, m.IsOutOfRotation(url), "before the first review no url is out")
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
// last chance. It replaces no poll there.
func TestRotationGate_RelayReplacesNoPollOfAURLOutOfRotation(t *testing.T) {
	const url = "http://rotation-gate-out-relay:8545"
	now := time.Now()
	m := newPeerGatedMonitor(t, 12*time.Second, nil)
	gen := m.registerGenForTest(url)
	t.Cleanup(func() { m.RemoveTracker(url) })
	require.True(t, m.RecordRelayObservation(url, gen, 1000, now))

	_, ok := m.freshRelayTip(url, now.Add(time.Second))
	require.True(t, ok, "in rotation: the relay's block replaces the poll")

	m.ReviewRotation(rotationEndpoints(false, url))
	_, ok = m.freshRelayTip(url, now.Add(time.Second))
	require.False(t, ok, "out of rotation")

	m.ReviewRotation(rotationEndpoints(true, url))
	_, ok = m.freshRelayTip(url, now.Add(time.Second))
	require.True(t, ok, "back in rotation")
}

// A monitor that was never built answers like one that has reviewed nothing.
func TestRotationGate_NilMonitor(t *testing.T) {
	var m *EndpointMonitor
	m.ReviewRotation(rotationEndpoints(false, "http://rotation-gate-nil:8545"))
	require.False(t, m.IsOutOfRotation("http://rotation-gate-nil:8545"))
}

// freshReadingStore answers every fetch as another pod that read the endpoint 10 ms ago.
type freshReadingStore struct {
	fetches atomic.Int32
}

func (s *freshReadingStore) Publish(context.Context, string, string, string, string, int64, time.Duration) error {
	return nil
}

func (s *freshReadingStore) Fetch(context.Context, string, string, string) (int64, string, time.Duration, bool, error) {
	s.fetches.Add(1)
	return 250000000, "other-pod/abcd", 10 * time.Millisecond, true, nil
}

// The rule through a real tracker and its skip budget, on the SOLANA path the peer gate's own
// end-to-end test uses. In rotation, another pod's readings replace this pod's polls until the skip
// budget runs out. Out of rotation every cycle polls and the store is not asked. Back in rotation
// the readings replace polls again.
func TestRotationGate_ThroughARealTracker(t *testing.T) {
	ensureRandSeeded()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const url = "https://solana-rotation-gate:443/"
	store := &freshReadingStore{}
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
		BlocksToSave:     1,
		PeerObservations: store,
		OnGateSkip: func(_ string, source string) {
			if source == "peer" {
				peerSkips.Add(1)
			}
		},
	})
	t.Cleanup(m.Stop)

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

	polls, _ := waitFor(peerSkips.Load, 4)
	require.LessOrEqual(t, polls, int32(1), "in rotation: the skip budget runs out before a poll goes")

	m.ReviewRotation(rotationEndpoints(false, url))
	waitFor(conn.matchedSends.Load, 1) // a cycle that read the rotation before the review may still end
	fetchesBefore := store.fetches.Load()
	_, skips := waitFor(conn.matchedSends.Load, 3)
	require.Zero(t, skips, "out of rotation: every cycle polls, whatever another pod read")
	require.Equal(t, fetchesBefore, store.fetches.Load(), "and the store is not asked")

	m.ReviewRotation(rotationEndpoints(true, url))
	polls, _ = waitFor(peerSkips.Load, 4)
	require.LessOrEqual(t, polls, int32(1), "back in rotation: readings replace polls again")
}
