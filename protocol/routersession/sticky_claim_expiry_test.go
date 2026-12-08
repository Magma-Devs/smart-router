package routersession

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A fleet claim lives for as long as the registry holds it, and a pod trusts its own copy for
// exactly that long (MAG-4128). Before that, the pod judged its copy by the claim's epoch, which
// runs out earlier than the registry's hold by however far into its epoch the claim was made. In
// between, every request for the session read the registry, proposed an upstream of its own, was
// refused and adopted the old claim again: two round trips each, counted as lost_race or claimed.

// advanceEpochs moves a pod n epochs on with an unchanged pairing, as the epoch timer does.
func advanceEpochs(t *testing.T, csm *ConsumerSessionManager, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		require.NoError(t, csm.UpdateAllProviders(csm.atomicReadCurrentEpoch()+1, createPairingList("", true), nil))
	}
}

// stickyCSMWithProviders is stickyCSM over a pairing of exactly these providers.
func stickyCSMWithProviders(t *testing.T, store SharedStickyStore, names ...string) *ConsumerSessionManager {
	t.Helper()
	csm := CreateConsumerSessionManager()
	csm.SetSharedStickyStore(store, 15*time.Minute)
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, createNamedPairingList(names...), nil))
	return csm
}

// The ticket's window. The claim's epoch has run out and the registry still holds the claim: the
// pod that made it keeps answering from memory.
func TestStickyClaimExpiry_AClaimTheRegistryStillHoldsCostsNoRoundTripAfterItsEpochRanOut(t *testing.T) {
	store := newFakeSharedSticky()
	pod := stickyCSM(t, store)
	claimed := resolvedProvider(t, pod, "session-1")

	advanceEpochs(t, pod, 2)
	require.False(t, pod.stickyEpochValid(firstEpochHeight), "control: the epoch rule alone calls this claim stale")

	fetches, writes := store.fetches, store.writes
	for i := 0; i < 10; i++ {
		require.Equal(t, claimed, resolvedProvider(t, pod, "session-1"))
	}
	require.Equal(t, fetches, store.fetches, "the registry still holds the claim, so the pod's copy is still good")
	require.Equal(t, writes, store.writes, "and nothing is proposed over a live claim")

	_, counts := pod.StickyClaimCounts()
	require.Equal(t, uint64(1), counts["claimed"])
	require.Equal(t, uint64(10), counts["local_hit"])
	require.Zero(t, counts["lost_race"], "no peer raced this pod")
}

// The same window on a pod that did not make the claim. It reads the claim once, takes it as the
// live claim it is, and proposes nothing: before, a claim read with a run-out epoch was refused,
// and the pod wrote its own pick over it on every request.
func TestStickyClaimExpiry_APeerTakesALiveClaimWhoseEpochRanOut(t *testing.T) {
	store := newFakeSharedSticky()
	maker := stickyCSM(t, store)
	claimed := resolvedProvider(t, maker, "session-1")

	peer := stickyCSM(t, store)
	advanceEpochs(t, peer, 2)
	fetches, writes := store.fetches, store.writes
	for i := 0; i < 10; i++ {
		require.Equal(t, claimed, resolvedProvider(t, peer, "session-1"))
	}
	require.Equal(t, fetches+1, store.fetches, "one read to learn the claim, then memory")
	require.Equal(t, writes, store.writes)

	_, counts := peer.StickyClaimCounts()
	require.Equal(t, uint64(1), counts["adopted"])
	require.Equal(t, uint64(9), counts["local_hit"])
	require.Zero(t, counts["lost_race"])
	require.Zero(t, counts["claimed"])
}

// The other end of the same rule: a pod's copy ends when the registry's claim does. The registry
// here says the claim has one nanosecond left, then forgets it, and a peer's claim names another
// upstream. The pod must follow the registry's claim and not its own old copy.
//
// The control is the same story with a claim the registry says it holds for another half hour,
// and loses anyway (a flushed or restarted registry): the pod keeps its copy, because a copy is
// what makes a live claim cost no round trip. That stale copy is the split a lost registry leaves
// behind until the copy's own end.
func TestStickyClaimExpiry_ALocalCopyEndsWhenTheRegistrysClaimDoes(t *testing.T) {
	for name, tc := range map[string]struct {
		left          time.Duration
		followsTheNew bool
	}{
		"the registry's claim ran out":             {left: time.Nanosecond, followsTheNew: true},
		"control: the registry lost a claim early": {left: 30 * time.Minute, followsTheNew: false},
	} {
		t.Run(name, func(t *testing.T) {
			store := newFakeSharedSticky()
			store.left = tc.left
			pod := stickyCSM(t, store)
			old := resolvedProvider(t, pod, "session-1")

			// The registry no longer holds the claim, and a peer's new claim names another upstream.
			other := "provider1"
			if old == other {
				other = "provider2"
			}
			store.purge()
			store.claims["stub|stub|base|"+StickyIDDigest("session-1")] = StickySession{Provider: other, Epoch: firstEpochHeight}

			want := old
			if tc.followsTheNew {
				want = other
			}
			require.Equal(t, want, resolvedProvider(t, pod, "session-1"))
		})
	}
}

// A registry that does not say how long it still holds a claim (a cache server older than the
// field) leaves the pod on the epoch rule, as before. The missing value must read as neither
// "already over", which would send every request to the registry, nor "never ends".
func TestStickyClaimExpiry_ARegistryThatReportsNoTimeLeftIsJudgedByEpoch(t *testing.T) {
	store := newFakeSharedSticky()
	store.legacy = true
	pod := stickyCSM(t, store)
	claimed := resolvedProvider(t, pod, "session-1")
	fetches, writes := store.fetches, store.writes

	advanceEpochs(t, pod, 1)
	require.Equal(t, claimed, resolvedProvider(t, pod, "session-1"))
	require.Equal(t, fetches, store.fetches, "the epoch after the claim's is still covered, from memory")
	require.Equal(t, writes, store.writes)

	advanceEpochs(t, pod, 1)
	require.Equal(t, claimed, resolvedProvider(t, pod, "session-1"), "the session stays on its upstream")
	require.Greater(t, store.fetches, fetches, "with its epoch run out, the claim is read again")
	require.Greater(t, store.writes, writes, "and proposed over, which the registry refuses: the old window")
}

// claimed counts the writes that created a claim, and nothing else. A pod whose write is refused
// lost a race to a peer, and that is lost_race even when the peer's claim names the upstream this
// pod picked: with one upstream to pick from, it always does. Before, that case counted as
// claimed, so claimed summed over the fleet read higher than the number of claims made.
//
// A registry that does not say whether a write created the claim leaves only the two names to
// compare, and the same case still counts as claimed there.
func TestStickyClaimExpiry_ARefusedWriteIsALostRaceWhicheverUpstreamItNames(t *testing.T) {
	for name, tc := range map[string]struct {
		legacy  bool
		outcome string
	}{
		"the registry says whether the write created the claim": {legacy: false, outcome: "lost_race"},
		"a registry too old to say":                             {legacy: true, outcome: "claimed"},
	} {
		t.Run(name, func(t *testing.T) {
			store := newFakeSharedSticky()
			store.legacy = tc.legacy
			maker := stickyCSMWithProviders(t, store, "only")
			racer := stickyCSMWithProviders(t, store, "only")
			require.Equal(t, "only", resolvedProvider(t, maker, "session-1"))

			// The maker's claim lands between the racer's read and its write.
			store.lateForReads = true
			require.Equal(t, "only", resolvedProvider(t, racer, "session-1"))

			_, made := maker.StickyClaimCounts()
			_, raced := racer.StickyClaimCounts()
			require.Equal(t, uint64(1), made["claimed"])
			require.Equal(t, uint64(1), raced[tc.outcome])
			if !tc.legacy {
				require.Equal(t, uint64(1), made["claimed"]+raced["claimed"], "one claim was made, by one pod")
			}
		})
	}
}

// The pod-local table's cleanup at an epoch boundary. A fleet claim that carries its own end is
// kept until that end, across the boundary that used to drop it, and dropped after it, whatever
// its epoch. A pin with no end is dropped by its epoch as before.
func TestStickyClaimExpiry_EpochCleanupFollowsAClaimsOwnEnd(t *testing.T) {
	now := time.Now()
	s := NewStickySessionStore()
	s.Set("live claim, old epoch", &StickySession{Provider: "p", Epoch: 1, Confirmed: true, Expires: now.Add(time.Hour)})
	s.Set("ended claim, current epoch", &StickySession{Provider: "p", Epoch: 9, Confirmed: true, Expires: now.Add(-time.Second)})
	s.Set("no end, old epoch", &StickySession{Provider: "p", Epoch: 1})
	s.Set("no end, current epoch", &StickySession{Provider: "p", Epoch: 9})

	s.DeleteOldSessions(9)

	kept := func(id string) bool {
		_, ok := s.Get(id)
		return ok
	}
	require.True(t, kept("live claim, old epoch"))
	require.False(t, kept("ended claim, current epoch"))
	require.False(t, kept("no end, old epoch"))
	require.True(t, kept("no end, current epoch"))
}

// A pod counts a claim's remaining life from the moment it SENT the request, not from the moment
// the reply arrived. The registry measured the remaining life somewhere in between, so only the
// first keeps the pod's copy from outliving the registry's claim.
//
// The registry here takes 100 ms to answer and says the claim has 150 ms left. Counted from the
// send, the copy ends 50 ms after the reply. Counted from the reply, it would end 150 ms after it.
// The test waits 80 ms, between the two, and the pod must ask the registry again. Both ways a
// pod learns a claim are covered: its own write, and a read of a peer's claim.
func TestStickyClaimExpiry_RemainingLifeIsCountedFromWhenTheRequestWasSent(t *testing.T) {
	for name, madeByAPeer := range map[string]bool{
		"a claim this pod wrote":         false,
		"a claim read from the registry": true,
	} {
		t.Run(name, func(t *testing.T) {
			store := newFakeSharedSticky()
			if madeByAPeer {
				resolvedProvider(t, stickyCSM(t, store), "session-1")
			}
			pod := stickyCSM(t, store)
			store.delay = 100 * time.Millisecond
			store.left = 150 * time.Millisecond
			claimed := resolvedProvider(t, pod, "session-1")
			fetches := store.fetches

			time.Sleep(80 * time.Millisecond)
			require.Equal(t, claimed, resolvedProvider(t, pod, "session-1"))
			require.Equal(t, fetches+1, store.fetches, "the copy ended 150 ms after the request was sent, so the pod reads the registry again")
		})
	}
}
