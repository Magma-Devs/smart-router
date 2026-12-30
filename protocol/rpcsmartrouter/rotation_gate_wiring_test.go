package rpcsmartrouter

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/endpointstate"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/stretchr/testify/require"
)

// MAG-6878 — the probe cycle tells the tracker which urls are out of rotation, and the traffic
// gate replaces no poll of those.

// The monitor reads the rotation the cycle's head-stall step left. Cycle 1: a url held head-stalled
// is out. Cycle 2: its block moved on, the step releases it, and the monitor reads it back in
// rotation after that same cycle. Deleting the ReviewRotation call from runProbeCycle fails cycle 1;
// moving it before runHeadStall fails cycle 2.
func TestRotationGate_ProbeCycleReportsTheRotationTheHeadStallStepLeft(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var headA, headB atomic.Int64
	headA.Store(1100)
	headB.Store(1000)
	nodeA, nodeB := blockNode(&headA), blockNode(&headB)
	defer nodeA.Close()
	defer nodeB.Close()

	f := newReconcileFixture(t, ctx)
	startTrackers(t, ctx, f, nodeA.URL, nodeB.URL)
	for url, want := range map[string]int64{nodeA.URL: 1100, nodeB.URL: 1000} {
		require.Eventually(t, func() bool {
			_, _, _ = f.monitor.PollNow(ctx, url)
			obs, _ := f.monitor.GetObservation(url)
			return obs.HighestBlockSeen == want
		}, 10*time.Second, 20*time.Millisecond)
	}
	b := fixtureEndpoint(t, f, nodeB.URL)
	require.True(t, b.AddStateReason(routersession.EndpointDisableHeadStalled, time.Now(), 1000))
	cfg := probeVerdictConfigFor(30*time.Second, nil)

	f.server.runProbeCycle(nil, cfg)
	require.True(t, f.monitor.IsOutOfRotation(nodeB.URL), "cycle 1: the url is out")
	require.False(t, f.monitor.IsOutOfRotation(nodeA.URL), "the url ahead stays in rotation")

	headB.Store(1100)
	require.Eventually(t, func() bool {
		_, _, _ = f.monitor.PollNow(ctx, nodeB.URL)
		obs, _ := f.monitor.GetObservation(nodeB.URL)
		return obs.HighestBlockSeen == 1100
	}, 10*time.Second, 20*time.Millisecond)
	f.server.runProbeCycle(nil, cfg)
	_, held := b.StateReason(routersession.EndpointDisableHeadStalled)
	require.False(t, held, "cycle 2: the head-stall step released the url")
	require.False(t, f.monitor.IsOutOfRotation(nodeB.URL), "cycle 2: the monitor reads the release")
}

func fixtureEndpoint(t *testing.T, f *reconcileFixture, url string) *routersession.Endpoint {
	t.Helper()
	for _, e := range f.csm.GetAllDirectRPCEndpoints() {
		if e.Endpoint.NetworkAddress == url {
			return e.Endpoint
		}
	}
	require.FailNow(t, "no endpoint for "+url)
	return nil
}

// anotherPodStore answers every fetch as another pod that has just read the same head.
type anotherPodStore struct{ head *atomic.Int64 }

func (s anotherPodStore) Publish(context.Context, string, string, string, string, int64, time.Duration) error {
	return nil
}

func (s anotherPodStore) Fetch(context.Context, string, string, string) (int64, string, time.Duration, bool, error) {
	return s.head.Load(), "another-pod/abcd", 10 * time.Millisecond, true, nil
}

// Two urls whose polls succeed, and another pod with a fresh reading of each at every cycle. The
// url a probe cycle found switched off has no poll replaced; the url in rotation has. After the
// probe switches the first url on again, its polls are replaced too.
func TestRotationGate_NoReadingReplacesAPollOfAURLTheProbeCycleFoundOut(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var head atomic.Int64
	head.Store(1000)
	nodeA, nodeB := blockNode(&head), blockNode(&head)
	defer nodeA.Close()
	defer nodeB.Close()

	var mu sync.Mutex
	polls, skips := map[string]int{}, map[string]int{}
	count := func(m map[string]int, url string) int {
		mu.Lock()
		defer mu.Unlock()
		return m[url]
	}
	f := newReconcileFixtureWith(t, ctx, func(cfg *endpointstate.EndpointChainTrackerConfig) {
		cfg.AverageBlockTime = time.Second // one poll per 500 ms
		cfg.PeerObservations = anotherPodStore{head: &head}
		cfg.OnPollBlock = func(url string, _ int64) {
			mu.Lock()
			defer mu.Unlock()
			polls[url]++
		}
		cfg.OnGateSkip = func(url, _ string) {
			mu.Lock()
			defer mu.Unlock()
			skips[url]++
		}
	})
	startTrackers(t, ctx, f, nodeA.URL, nodeB.URL)
	b := fixtureEndpoint(t, f, nodeB.URL)
	for n := 0; b.IsUsable() && n < 100; n++ {
		b.MarkUnhealthy(routersession.EndpointDisableNodeError)
	}
	require.False(t, b.IsUsable())
	// A verdict the probe cannot switch the url on with: only the rotation is reviewed.
	cfg := probeVerdictConfigFor(time.Second, nil)
	cfg.ReEnableHysteresis = 1 << 20
	f.server.runProbeCycle(nil, cfg)
	require.True(t, f.monitor.IsOutOfRotation(nodeB.URL))

	// A cycle that read the rotation before the review may still end as a skip: start counting
	// after the next poll.
	pollsB := count(polls, nodeB.URL)
	require.Eventually(t, func() bool { return count(polls, nodeB.URL) > pollsB }, 10*time.Second, 10*time.Millisecond)
	pollsA, pollsB, skipsA, skipsB := count(polls, nodeA.URL), count(polls, nodeB.URL), count(skips, nodeA.URL), count(skips, nodeB.URL)
	require.Eventually(t, func() bool { return count(polls, nodeB.URL)-pollsB >= 4 }, 20*time.Second, 10*time.Millisecond)
	require.Zero(t, count(skips, nodeB.URL)-skipsB, "out of rotation: no cycle of the url is skipped")
	require.GreaterOrEqual(t, count(skips, nodeA.URL)-skipsA, 2, "in rotation: another pod's readings replace polls")
	require.Less(t, count(polls, nodeA.URL)-pollsA, 3, "in rotation: fewer polls than the url that is out")

	// The probe switches the url on, and the same cycle hands the tracker the new rotation.
	cfg.ReEnableHysteresis = 1
	require.Eventually(t, func() bool {
		f.server.runProbeCycle(nil, cfg)
		return b.IsUsable()
	}, 10*time.Second, 20*time.Millisecond)
	require.False(t, f.monitor.IsOutOfRotation(nodeB.URL))
	skipsB = count(skips, nodeB.URL)
	require.Eventually(t, func() bool { return count(skips, nodeB.URL)-skipsB >= 2 }, 20*time.Second, 10*time.Millisecond,
		"back in rotation: readings replace polls again")
}
