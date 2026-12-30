package endpointstate

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chaintracker"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// The rules of the fleet tracker gate, seen from the whole fleet: several pods with real trackers, one
// shared store, and the clock of a synctest bubble, so every count below is exact and no test waits
// (MAG-6864). peer_gate_test.go proves the parts of the gate on one monitor and a store set by hand.

const (
	gateFleetBlockTime = 12 * time.Second
	// The default cadence, two polls per block time. The gate's freshness window is one block time, so a
	// note is borrowable at the two ticks that follow it.
	gateFleetTick = gateFleetBlockTime / DefaultPollDivisor
	// gateFleetHead is the head every provider starts at. It moves one block every block time.
	gateFleetHead = int64(1000)
)

// gateFleetStore is the store the pods share. Like the real one it keeps the note with the highest
// block, an equal one replacing it, until the note's lifetime is over, and it measures a note's age
// itself.
type gateFleetStore struct {
	mu    sync.Mutex
	notes map[string]gateFleetNote
}

type gateFleetNote struct {
	block       int64
	podID       string
	at, expires time.Time
}

func (s *gateFleetStore) Publish(_ context.Context, _, _, endpointID, podID string, block int64, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if held, ok := s.notes[endpointID]; ok && now.Before(held.expires) && held.block > block {
		return nil
	}
	s.notes[endpointID] = gateFleetNote{block: block, podID: podID, at: now, expires: now.Add(ttl)}
	return nil
}

func (s *gateFleetStore) Fetch(_ context.Context, _, _, endpointID string) (int64, string, time.Duration, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	note, ok := s.notes[endpointID]
	if !ok || !now.Before(note.expires) {
		return 0, "", 0, false, nil
	}
	return note.block, note.podID, now.Sub(note.at), true, nil
}

// gateFleetConn is one pod's own path to one provider. It counts the polls the pod sends on it.
type gateFleetConn struct {
	pollNowConn
	started time.Time
	polls   atomic.Int64
}

func (c *gateFleetConn) SendRequest(ctx context.Context, data []byte, headers map[string]string) (*routersession.DirectRPCResponse, error) {
	c.polls.Add(1)
	c.block.Store(gateFleetHead + int64(time.Since(c.started)/gateFleetBlockTime))
	return c.pollNowConn.SendRequest(ctx, data, headers)
}

// gateFleetPod is one router pod: a monitor with a real tracker per provider.
type gateFleetPod struct {
	*EndpointMonitor
	paths    map[string]*gateFleetConn // by provider url
	mu       sync.Mutex
	borrowed map[string]int64 // provider url -> polls skipped because another pod's note covered them
}

// gateFleetCount is what one pod did for one provider: the polls it sent, and the polls it skipped on
// another pod's note.
type gateFleetCount struct{ polled, borrowed int64 }

func (p *gateFleetPod) count(url string) gateFleetCount {
	p.mu.Lock()
	defer p.mu.Unlock()
	return gateFleetCount{polled: p.paths[url].polls.Load(), borrowed: p.borrowed[url]}
}

type gateFleet struct {
	store *gateFleetStore
	pods  []*gateFleetPod
	urls  []string
}

// run lets the fleet run for a number of ticks, and returns what each pod did for each provider in them.
func (f *gateFleet) run(ticks int) map[string][]gateFleetCount {
	did := map[string][]gateFleetCount{}
	for _, url := range f.urls {
		for _, pod := range f.pods {
			did[url] = append(did[url], pod.count(url))
		}
	}
	time.Sleep(time.Duration(ticks) * gateFleetTick)
	synctest.Wait()
	for _, url := range f.urls {
		for i, pod := range f.pods {
			after := pod.count(url)
			did[url][i] = gateFleetCount{polled: after.polled - did[url][i].polled, borrowed: after.borrowed - did[url][i].borrowed}
		}
	}
	return did
}

// requireFreshNoteOf requires the store to hold a note of the provider that podID published and that is
// inside the gate's freshness window: something for another pod to borrow.
func (f *gateFleet) requireFreshNoteOf(t *testing.T, podID, url string) {
	t.Helper()
	_, publishedBy, age, found, err := f.store.Fetch(t.Context(), "", "", EndpointID(url))
	require.NoError(t, err)
	require.True(t, found, "%s has a note", url)
	require.Equal(t, podID, publishedBy)
	require.LessOrEqual(t, age, gateFleetBlockTime)
}

// runGateFleet starts the pods on one store, a second apart, and hands them to test half a second after
// a tick of the first one, so that no two pods, and no pod and the test, act at the same moment.
//
// All the pods live in one process, where a pod's tips and rate-limit hold-offs are kept in process-wide
// tables keyed by chain. Each pod gets a chain id of its own, so nothing one pod learned reaches another
// except through the store, which here addresses a note by the provider's url alone.
func runGateFleet(t *testing.T, pods int, urls []string, test func(t *testing.T, fleet *gateFleet)) {
	t.Helper()
	ensureRandSeeded()
	parser := newRealChainParser(t, "ETH1", spectypes.APIInterfaceJsonRPC)
	synctest.Test(t, func(t *testing.T) {
		fleet := &gateFleet{store: &gateFleetStore{notes: map[string]gateFleetNote{}}, urls: urls}
		started := time.Now()
		for i := range pods {
			pod := &gateFleetPod{paths: map[string]*gateFleetConn{}, borrowed: map[string]int64{}}
			pod.EndpointMonitor = NewEndpointMonitor(t.Context(), EndpointChainTrackerConfig{
				ChainParser:      parser,
				ChainID:          fmt.Sprintf("%s-pod-%d", t.Name(), i),
				ApiInterface:     spectypes.APIInterfaceJsonRPC,
				AverageBlockTime: gateFleetBlockTime,
				BlocksToSave:     1,
				PeerObservations: fleet.store,
				OnGateSkip: func(url, source string) {
					if source == metrics.TrackerGateSkipSourcePeer {
						pod.mu.Lock()
						defer pod.mu.Unlock()
						pod.borrowed[url]++
					}
				},
			})
			pod.podID = fmt.Sprintf("pod-%d", i)
			t.Cleanup(pod.Stop)
			for _, url := range urls {
				pod.paths[url] = &gateFleetConn{pollNowConn: pollNowConn{url: url}, started: started}
				_, err := pod.GetOrCreateTracker("", &routersession.Endpoint{NetworkAddress: url, Enabled: true}, pod.paths[url])
				require.NoError(t, err)
				// Every bubble's clock starts at the same moment, so a tip left behind would be in the
				// future of the next run.
				t.Cleanup(func() { pod.RemoveTracker(url) })
			}
			fleet.pods = append(fleet.pods, pod)
			time.Sleep(time.Second)
		}
		time.Sleep(gateFleetTick - time.Duration(pods)*time.Second + 500*time.Millisecond)
		synctest.Wait()
		test(t, fleet)
	})
}

var gateFleetProviders = []string{"http://provider-1:8545", "http://provider-2:8545"}

// A pod's own note never replaces its poll. A pod with no peers finds a fresh note of every provider at
// every tick, its own, and still polls them all at every tick.
func TestFleetGate_OnePodAlonePollsEveryProviderAtEveryTick(t *testing.T) {
	runGateFleet(t, 1, gateFleetProviders, func(t *testing.T, fleet *gateFleet) {
		const ticks = 20
		did := fleet.run(ticks)
		for _, url := range fleet.urls {
			fleet.requireFreshNoteOf(t, "pod-0", url)
			require.Equal(t, gateFleetCount{polled: ticks}, did[url][0], url)
		}
	})
}

// Pods that share a store split the polls. The fleet polls a provider about once per tick, however many
// pods it has, and the split is fair: a pod polls at least once in every run of ticks the tracker may
// skip, and borrows the rest.
func TestFleetGate_ThreePodsSplitThePolls(t *testing.T) {
	runGateFleet(t, 3, gateFleetProviders, func(t *testing.T, fleet *gateFleet) {
		const ticks = 60
		did := fleet.run(ticks)
		for _, url := range fleet.urls {
			var fleetPolled int64
			for i, pod := range did[url] {
				fleetPolled += pod.polled
				require.EqualValues(t, ticks, pod.polled+pod.borrowed, "%s, pod %d: every tick is a poll or a borrow", url, i)
				require.GreaterOrEqual(t, pod.polled, int64(ticks/(chaintracker.DefaultMaxRelaySkipsBeforePoll+1)), "%s, pod %d polls its own share", url, i)
				require.Greater(t, pod.borrowed, pod.polled, "%s, pod %d borrows most of its ticks", url, i)
			}
			require.GreaterOrEqual(t, fleetPolled, int64(ticks), "%s is polled at every tick by some pod", url)
			require.LessOrEqual(t, fleetPolled, int64(ticks*3/2), "%s is polled about once per tick, not once per pod", url)
		}
	})
}

// What a client request read is worth as much to the fleet as a poll. A pod with no clients borrows the
// block a busy pod read while it served its own. No poll ever answers that block here, so the note can
// only have come from the busy pod's clients.
func TestFleetGate_AnIdlePodBorrowsWhatABusyPodLearnedFromItsClients(t *testing.T) {
	runGateFleet(t, 2, gateFleetProviders[:1], func(t *testing.T, fleet *gateFleet) {
		const (
			ticks       = 20
			clientsRead = gateFleetHead + 500
		)
		url := fleet.urls[0]
		busy, idle := fleet.pods[0], fleet.pods[1]
		generation, ok := busy.ObservationGeneration(url)
		require.True(t, ok)
		clients := time.NewTicker(time.Second)
		defer clients.Stop()
		go func() {
			for {
				select {
				case <-clients.C:
					busy.RecordRelayObservation(url, generation, clientsRead, time.Now())
				case <-t.Context().Done():
					return
				}
			}
		}()
		fleet.run(1) // the busy pod's first note after its clients arrive

		did := fleet.run(ticks)[url][1]
		require.Equal(t, gateFleetCount{polled: ticks / 5, borrowed: ticks * 4 / 5}, did, "the idle pod sends only the poll the tracker forces after four skips")
		tip, ok := idle.GetObservation(url)
		require.True(t, ok)
		require.Equal(t, clientsRead, tip.LatestBlock, "the block the busy pod's clients read")
		require.Equal(t, ObservationSourcePeer, tip.Source)
	})
}

// A note says that some pod reaches the provider, not that this one does. A pod whose own path to a
// provider breaks stops borrowing for that provider and keeps polling it, while a fresh note of it is in
// the store at every tick. It goes on borrowing for the provider it still reaches.
func TestFleetGate_APodThatLosesItsPathToAProviderStopsBorrowingForThatProviderOnly(t *testing.T) {
	runGateFleet(t, 2, gateFleetProviders, func(t *testing.T, fleet *gateFleet) {
		lost, reached := fleet.urls[0], fleet.urls[1]
		cutOff := fleet.pods[1]
		before := fleet.run(10)
		require.Positive(t, before[lost][1].borrowed, "with its path up the pod borrows for both providers")
		require.Positive(t, before[reached][1].borrowed)

		cutOff.paths[lost].fail.Store(true)
		// Its next own poll finds out, at the latest after the skips the tracker allows in a row.
		fleet.run(chaintracker.DefaultMaxRelaySkipsBeforePoll + 1)

		did := fleet.run(30)
		fleet.requireFreshNoteOf(t, "pod-0", lost)
		require.Zero(t, did[lost][1].borrowed, "the note of the provider it cannot reach is left alone")
		require.Positive(t, did[lost][1].polled, "and the pod keeps polling it itself")
		require.Positive(t, did[reached][1].borrowed, "the other provider's notes still count")
		require.EqualValues(t, 30, did[reached][1].polled+did[reached][1].borrowed)
	})
}
