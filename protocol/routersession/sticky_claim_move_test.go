package routersession

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// Under --shared-state a session claimed to a provider that is gone from the config, down, or out of
// rotation, moves to one that can serve it (MAG-6881). A claim left on the dead provider fails every
// request of the session until it expires, up to two epochs later.

// fleetClaim is the provider the registry holds for a session of the base service class.
func fleetClaim(t *testing.T, csm *SessionManager, store *fakeSharedSticky, stickyID string) string {
	t.Helper()
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.claims[fleetClaimKey(csm, StickyServiceScope("", nil), stickyID)].Provider
}

func stickyGet(csm *SessionManager, usedProviders *UsedProviders, stickyID string) (string, error) {
	sessions, err := csm.GetSessions(context.Background(), 1, cuForFirstRequest, usedProviders, servicedBlockNumber, "", nil, common.NO_STATE, 0, stickyID, "")
	for provider := range sessions {
		return provider, err
	}
	return "", err
}

// takeProviderDown switches every url of a provider off, and blocks it when a request has already
// found that out.
func takeProviderDown(t *testing.T, csm *SessionManager, name string, blocked bool) {
	t.Helper()
	csm.lock.RLock()
	provider := csm.pairing[name]
	csm.lock.RUnlock()
	disableEveryEndpoint(t, provider)
	if blocked {
		require.NoError(t, csm.blockProvider(context.Background(), name, BlockReasonAllEndpointsDisabled, false, csm.atomicReadCurrentEpoch(), 0, 0, nil))
	}
}

// makeRecheckDue ages this pod's copy of a claim past the interval it is trusted unread for.
func makeRecheckDue(t *testing.T, csm *SessionManager, stickyID string) {
	t.Helper()
	key := StickyLocalKey(StickyServiceScope("", nil), stickyID)
	pin, ok := csm.stickySessions.Get(key)
	require.True(t, ok)
	aged := *pin
	aged.CheckedAt = time.Now().Add(-stickyClaimRecheckInterval)
	csm.stickySessions.Set(key, &aged)
}

func TestStickyClaimMove_ASessionLeavesADeadProvider(t *testing.T) {
	for name, tc := range map[string]struct {
		// kill makes the claimed provider dead and returns the pod that serves the session next.
		kill func(t *testing.T, pod *SessionManager, store *fakeSharedSticky, claimed string) *SessionManager
	}{
		"every provider replaced, on a running pod": {func(t *testing.T, pod *SessionManager, _ *fakeSharedSticky, _ string) *SessionManager {
			require.NoError(t, pod.UpdateAllProviders(pod.atomicReadCurrentEpoch(), createNamedPairingList("green1", "green2"), nil))
			return pod
		}},
		"every provider replaced, on a new pod": {func(t *testing.T, _ *SessionManager, store *fakeSharedSticky, _ string) *SessionManager {
			return stickyCSMWithProviders(t, store, "green1", "green2")
		}},
		"down and blocked": {func(t *testing.T, pod *SessionManager, _ *fakeSharedSticky, claimed string) *SessionManager {
			takeProviderDown(t, pod, claimed, true)
			return pod
		}},
		"down, and no request has blocked it yet": {func(t *testing.T, pod *SessionManager, _ *fakeSharedSticky, claimed string) *SessionManager {
			takeProviderDown(t, pod, claimed, false)
			return pod
		}},
	} {
		t.Run(name, func(t *testing.T) {
			store := newFakeSharedSticky()
			pod := stickyCSMWithProviders(t, store, "blue1", "blue2", "blue3")
			claimed := resolvedProvider(t, pod, "s1")
			pod = tc.kill(t, pod, store, claimed)
			_, before := pod.StickyClaimCounts()

			moved := resolvedProvider(t, pod, "s1") // the first request after the change is served
			require.NotEqual(t, claimed, moved)
			for i := 0; i < 10; i++ {
				require.Equal(t, moved, resolvedProvider(t, pod, "s1"), "the session stays where it moved")
			}
			require.Equal(t, moved, fleetClaim(t, pod, store, "s1"), "the claim moved for the whole fleet")

			_, counts := pod.StickyClaimCounts()
			require.Equal(t, uint64(1), counts["moved"]-before["moved"])
			require.Equal(t, uint64(10), counts["local_hit"]-before["local_hit"])
			require.Equal(t, before["claimed"], counts["claimed"], "a move is not a new session")
			require.Equal(t, before["invalidated"], counts["invalidated"], "no request failed on the dead claim")
		})
	}
}

// A provider that stops answering stays in rotation for --bench-after failed requests, which a session
// pinned to it would have to send itself. The session leaves once its requests and the provider's own
// health poll both fail. Either signal alone does not move it.
func TestStickyClaimMove_AProviderThatStoppedAnswering(t *testing.T) {
	for name, tc := range map[string]struct {
		failures    int
		pollFailing bool
		answered    bool // one request got an answer after the failures
		moves       bool
	}{
		"requests and polls fail":               {failures: 3, pollFailing: true, moves: true},
		"too few requests failed":               {failures: 2, pollFailing: true},
		"requests fail, polls are answered":     {failures: 10},
		"polls fail, no request failed":         {pollFailing: true},
		"a request was answered after failures": {failures: 10, pollFailing: true, answered: true},
	} {
		t.Run(name, func(t *testing.T) {
			store := newFakeSharedSticky()
			pod := stickyCSMWithProviders(t, store, "p1", "p2", "p3")
			claimed := resolvedProvider(t, pod, "s1")
			for _, endpoint := range pod.pairing[claimed].Endpoints {
				for i := 0; i < tc.failures; i++ {
					endpoint.MarkUnhealthy(EndpointDisableUnreachable)
				}
				endpoint.RecordPollOutcome(tc.pollFailing, true)
				if tc.answered {
					endpoint.ResetHealth()
				}
			}

			next := resolvedProvider(t, pod, "s1")
			require.True(t, pod.pairing[claimed].inRotation(), "rotation is not touched")
			if !tc.moves {
				require.Equal(t, claimed, next)
				return
			}
			require.NotEqual(t, claimed, next)
			require.Equal(t, next, fleetClaim(t, pod, store, "s1"))
			for i := 0; i < 20; i++ {
				require.NotEqual(t, claimed, resolvedProvider(t, pod, "new-"+strconv.Itoa(i)), "no new session is claimed to it")
			}
		})
	}
}

// Once a dead node's last block is too far behind the tip, the consistency gate stops sending it the
// requests that would have failed on it, so those refusals count as failures too. They count only while
// the url is silent: a node that lags but still answers keeps its sessions.
func TestStickyClaimMove_ANodeTheConsistencyGateKeepsRequestsFrom(t *testing.T) {
	for name, tc := range map[string]struct {
		failures    int
		pollFailing bool
		alive       bool
		letBackIn   bool // the probe turned the url back on, and no request has been answered since
		refusals    int
		then        func(e *Endpoint)
		moves       bool
	}{
		"too few requests failed before the gate closed": {failures: 2, pollFailing: true, refusals: 1, moves: true},
		"no request reached it before the gate closed":   {pollFailing: true, refusals: 3, moves: true},
		"too few in all":                         {failures: 1, pollFailing: true, refusals: 1},
		"it lags, and answers its polls":         {alive: true, refusals: 50},
		"it lags, and one poll failed":           {pollFailing: true, alive: true, refusals: 50},
		"a url the probe has just let back in":   {letBackIn: true, pollFailing: true, refusals: 3, moves: true},
		"let back in, too few refusals":          {letBackIn: true, pollFailing: true, refusals: 2},
		"a poll was answered after the refusals": {pollFailing: true, refusals: 3, then: func(e *Endpoint) { e.RecordPollOutcome(false, true); e.RecordPollOutcome(true, false) }},
		"a request was answered after them":      {pollFailing: true, refusals: 3, then: func(e *Endpoint) { e.ResetHealth() }},
	} {
		t.Run(name, func(t *testing.T) {
			store := newFakeSharedSticky()
			pod := stickyCSMWithProviders(t, store, "p1", "p2", "p3")
			claimed := resolvedProvider(t, pod, "s1")
			endpoint := pod.pairing[claimed].Endpoints[0]
			if tc.letBackIn {
				for i := uint64(0); i < BenchAfter(); i++ {
					endpoint.MarkUnhealthy(EndpointDisableUnreachable)
				}
				require.True(t, endpoint.RecordProbeVerdict(time.Now().Add(time.Second), true, 1))
			}
			for i := 0; i < tc.failures; i++ {
				endpoint.MarkUnhealthy(EndpointDisableUnreachable)
			}
			endpoint.RecordPollOutcome(tc.pollFailing, tc.alive)
			for i := 0; i < tc.refusals; i++ {
				endpoint.NoteStaleRefusal()
			}
			if tc.then != nil {
				tc.then(endpoint)
			}

			next := resolvedProvider(t, pod, "s1")
			require.True(t, pod.pairing[claimed].inRotation(), "rotation is not touched")
			if tc.moves {
				require.NotEqual(t, claimed, next)
				require.Equal(t, next, fleetClaim(t, pod, store, "s1"))
			} else {
				require.Equal(t, claimed, next)
			}
		})
	}
}

// A provider often lists one node several times, a plain url and one per add-on. Requests go to the
// first, so the others never fail one, and they do not hold the session on the node.
func TestStickyClaimMove_AProviderThatStoppedAnsweringWithSeveralURLs(t *testing.T) {
	store := newFakeSharedSticky()
	csm := CreateSessionManager()
	csm.SetSharedStickyStore(store, 15*time.Minute)
	providers := map[uint64]*ProviderSessions{0: plainAndArchiveProvider("p1"), 1: plainAndArchiveProvider("p2")}
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, providers, nil))
	store.claims[fleetClaimKey(csm, StickyServiceScope("", nil), "s1")] = StickySession{Provider: "p1", Epoch: firstEpochHeight}
	for _, endpoint := range providers[0].Endpoints {
		endpoint.RecordPollOutcome(true, true)
	}
	for i := uint64(0); i < stickyDownAfterFailures; i++ {
		require.Equal(t, "p1", resolvedProvider(t, csm, "s1"))
		providers[0].Endpoints[0].MarkUnhealthy(EndpointDisableUnreachable)
	}
	require.Equal(t, "p2", resolvedProvider(t, csm, "s1"))
}

// A url the probe has let back in carries a failure count near the threshold and no failed request.
// One failed poll does not move the session; three failed requests do, by taking the url out.
func TestStickyClaimMove_AURLTheProbeLetBackIn(t *testing.T) {
	store := newFakeSharedSticky()
	pod := stickyCSMWithProviders(t, store, "p1", "p2")
	claimed := resolvedProvider(t, pod, "s1")
	endpoint := pod.pairing[claimed].Endpoints[0]
	for i := uint64(0); i < BenchAfter(); i++ {
		endpoint.MarkUnhealthy(EndpointDisableUnreachable)
	}
	require.True(t, endpoint.RecordProbeVerdict(time.Now().Add(time.Second), true, 1))
	endpoint.RecordPollOutcome(true, true)
	for i := uint64(0); i < probeReenableTrialBudget; i++ {
		require.Equal(t, claimed, resolvedProvider(t, pod, "s1"), "after %d failed requests", i)
		endpoint.MarkUnhealthy(EndpointDisableUnreachable)
	}
	require.NotEqual(t, claimed, resolvedProvider(t, pod, "s1"))
}

// With every primary down there is nowhere to move: the request is served as one without a sticky id
// is, and the claim stands. The session is back on its provider with the first poll that is answered.
func TestStickyClaimMove_EveryPrimaryStoppedAnswering(t *testing.T) {
	store := newFakeSharedSticky()
	pod := stickyCSMWithProviders(t, store, "p1", "p2")
	claimed := resolvedProvider(t, pod, "s1")
	for _, provider := range pod.pairing {
		for i := uint64(0); i < stickyDownAfterFailures; i++ {
			provider.Endpoints[0].MarkUnhealthy(EndpointDisableUnreachable)
		}
		provider.Endpoints[0].RecordPollOutcome(true, true)
	}
	_, err := stickyGet(pod, NewUsedProviders(nil), "s1")
	require.NoError(t, err)
	require.Equal(t, claimed, fleetClaim(t, pod, store, "s1"))

	pod.pairing[claimed].Endpoints[0].RecordPollOutcome(false, true)
	for i := 0; i < 10; i++ {
		require.Equal(t, claimed, resolvedProvider(t, pod, "s1"))
	}
}

// takeDown makes a provider down (nextRelayURLDown) and leaves it in rotation.
func takeDown(t *testing.T, provider *ProviderSessions) {
	t.Helper()
	for i := uint64(0); i < stickyDownAfterFailures; i++ {
		provider.Endpoints[0].MarkUnhealthy(EndpointDisableUnreachable)
	}
	provider.Endpoints[0].RecordPollOutcome(true, false)
	require.True(t, provider.inRotation())
}

// With every primary down, backup serves the session. A sticky request gets one attempt, and a primary
// that is down is still in rotation, so selection has to be kept off it: handed the request, it fails it.
func TestStickyClaimMove_BackupServesTheSessionWhenEveryPrimaryIsDown(t *testing.T) {
	setup := func(t *testing.T, statefulToBackup bool) (*SessionManager, *fakeSharedSticky, string) {
		store := newFakeSharedSticky()
		csm := CreateSessionManager()
		csm.statefulToBackup = statefulToBackup
		csm.SetSharedStickyStore(store, common.StandaloneEpochDuration)
		require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, createNamedPairingList(claimOutagePrimaries...), createNamedPairingList(claimOutageBackups...)))
		claimed := resolvedProvider(t, csm, "s1")
		for _, primary := range csm.pairing {
			takeDown(t, primary)
		}
		return csm, store, claimed
	}
	// served is the providers one request goes to.
	served := func(t *testing.T, csm *SessionManager, stickyID string, stateful uint32) []string {
		t.Helper()
		sessions, err := csm.GetSessions(context.Background(), 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "", nil, stateful, 0, stickyID, "")
		require.NoError(t, err)
		providers := slices.Collect(maps.Keys(sessions))
		for _, session := range sessions {
			session.Session.Free(nil)
		}
		return providers
	}

	t.Run("reads", func(t *testing.T) {
		csm, store, claimed := setup(t, false)
		for i := 0; i < 20; i++ {
			require.Subset(t, claimOutageBackups, served(t, csm, "s1", common.NO_STATE))
			require.Subset(t, claimOutageBackups, served(t, csm, "new-"+strconv.Itoa(i), common.NO_STATE))
		}
		require.Equal(t, claimed, fleetClaim(t, csm, store, "s1"), "the claim stands")
		csm.pairing[claimed].Endpoints[0].RecordPollOutcome(false, true)
		require.Equal(t, []string{claimed}, served(t, csm, "s1", common.NO_STATE), "the session is back with the first answered poll")
	})
	t.Run("a backup that is down is passed over", func(t *testing.T) {
		csm, _, _ := setup(t, false)
		takeDown(t, csm.backupProviders["backupA"])
		for i := 0; i < 20; i++ {
			require.Equal(t, []string{"backupB"}, served(t, csm, "s1", common.NO_STATE))
		}
	})
	t.Run("no backup can take it", func(t *testing.T) {
		csm, _, _ := setup(t, false)
		takeDown(t, csm.backupProviders["backupA"])
		disableEveryEndpoint(t, csm.backupProviders["backupB"])
		require.Subset(t, claimOutagePrimaries, served(t, csm, "s1", common.NO_STATE), "a primary that looks down is still asked, as there is nothing else to ask")
	})
	t.Run("a request without a sticky id is routed as before", func(t *testing.T) {
		csm, _, _ := setup(t, false)
		for i := 0; i < 20; i++ {
			require.Subset(t, claimOutagePrimaries, served(t, csm, "", common.NO_STATE))
		}
	})
	t.Run("a write goes to a backup", func(t *testing.T) {
		csm, _, _ := setup(t, false)
		require.Subset(t, claimOutageBackups, served(t, csm, "s1", common.CONSISTENCY_SELECT_ALL_PROVIDERS))
	})
	t.Run("a write that is broadcast to the backups as well keeps its whole broadcast", func(t *testing.T) {
		csm, _, _ := setup(t, true)
		require.ElementsMatch(t, append(slices.Clone(claimOutagePrimaries), claimOutageBackups...), served(t, csm, "s1", common.CONSISTENCY_SELECT_ALL_PROVIDERS))
	})
}

// Many pods find the same provider dead at once, and end on one upstream. Each proposes its own pick,
// and only the first write takes the place of the dead claim.
func TestStickyClaimMove_PodsMovingOneSessionTogetherEndOnOneProvider(t *testing.T) {
	store := newFakeSharedSticky()
	claimed := resolvedProvider(t, stickyCSMWithProviders(t, store, "blue"), "s1")
	require.Equal(t, "blue", claimed)

	pods := make([]*SessionManager, 8)
	for i := range pods {
		pods[i] = stickyCSMWithProviders(t, store, "green1", "green2", "green3", "green4", "green5")
	}
	served := make([]string, len(pods))
	errs := make([]error, len(pods))
	var wg sync.WaitGroup
	for i := range pods {
		wg.Add(1)
		go func() {
			defer wg.Done()
			served[i], errs[i] = stickyGet(pods[i], NewUsedProviders(nil), "s1")
		}()
	}
	wg.Wait()

	moves := uint64(0)
	for i := range pods {
		require.NoError(t, errs[i])
		require.Equal(t, served[0], served[i], "one session, one upstream")
		_, counts := pods[i].StickyClaimCounts()
		moves += counts["moved"]
	}
	require.Equal(t, uint64(1), moves, "one pod moved it, and the others followed")
}

// One pod loses its connection to the claimed provider and moves the session. A peer that still
// reaches that provider follows once its copy is due for a check, and not at the copy's own end up to
// two epochs later. Until then it answers from memory without a round trip.
func TestStickyClaimMove_APeerThatStillReachesTheOldProviderFollows(t *testing.T) {
	store := newFakeSharedSticky()
	podA := stickyCSMWithProviders(t, store, "p1", "p2", "p3")
	podB := stickyCSMWithProviders(t, store, "p1", "p2", "p3")
	claimed := resolvedProvider(t, podA, "s1")
	require.Equal(t, claimed, resolvedProvider(t, podB, "s1"))

	takeProviderDown(t, podA, claimed, true)
	moved := resolvedProvider(t, podA, "s1")
	require.NotEqual(t, claimed, moved)

	fetches := store.fetches
	require.Equal(t, claimed, resolvedProvider(t, podB, "s1"), "control: within the interval the peer answers from its copy")
	require.Equal(t, fetches, store.fetches)

	makeRecheckDue(t, podB, "s1")
	require.Equal(t, moved, resolvedProvider(t, podB, "s1"), "the peer follows the fleet's claim")
	require.Equal(t, moved, resolvedProvider(t, podB, "s1"))
	require.Equal(t, fetches+1, store.fetches, "for one read")
	_, counts := podB.StickyClaimCounts()
	require.Zero(t, counts["moved"], "the peer did not move it back")
}

// A copy that is due for a check and has not changed costs one read and is counted apart from a claim
// taken from a peer, so adopted keeps meaning that sessions cross pods.
func TestStickyClaimMove_AnUnchangedClaimIsConfirmedOncePerInterval(t *testing.T) {
	store := newFakeSharedSticky()
	pod := stickyCSM(t, store)
	claimed := resolvedProvider(t, pod, "s1")
	fetches, writes := store.fetches, store.writes

	makeRecheckDue(t, pod, "s1")
	for i := 0; i < 5; i++ {
		require.Equal(t, claimed, resolvedProvider(t, pod, "s1"))
	}
	require.Equal(t, fetches+1, store.fetches)
	require.Equal(t, writes, store.writes)
	_, counts := pod.StickyClaimCounts()
	require.Equal(t, uint64(1), counts["confirmed"])
	require.Equal(t, uint64(4), counts["local_hit"])
	require.Zero(t, counts["adopted"])
}

// An unreachable registry does not refuse a session this pod holds a live copy of, and costs it one
// attempt per interval. A session whose copy names a dead provider cannot be moved then, and fails:
// a pod that chose alone would split the session from its peers.
func TestStickyClaimMove_ARegistryOutage(t *testing.T) {
	store := newFakeSharedSticky()
	pod := stickyCSM(t, store)
	claimed := resolvedProvider(t, pod, "s1")
	fetches := store.fetches
	store.err = errors.New("cache backend unreachable")

	makeRecheckDue(t, pod, "s1")
	for i := 0; i < 5; i++ {
		require.Equal(t, claimed, resolvedProvider(t, pod, "s1"))
	}
	require.Equal(t, fetches+1, store.fetches, "one attempt, then memory until the next interval")

	takeProviderDown(t, pod, claimed, true)
	_, err := stickyGet(pod, NewUsedProviders(nil), "s1")
	require.ErrorIs(t, err, ErrStickyUnavailable)

	store.err = nil
	require.NotEqual(t, claimed, resolvedProvider(t, pod, "s1"), "and moves once the registry is back")
}

// A registry that lost the claim (a flush, a restart) is offered the provider this pod still holds.
func TestStickyClaimMove_ARegistryThatLostTheClaimDoesNotMoveTheSession(t *testing.T) {
	for _, id := range []string{"s1", "s2", "s3", "s4", "s5", "s6"} {
		store := newFakeSharedSticky()
		pod := stickyCSM(t, store)
		claimed := resolvedProvider(t, pod, id)
		store.purge()
		makeRecheckDue(t, pod, id)
		require.Equal(t, claimed, resolvedProvider(t, pod, id))
		require.Equal(t, claimed, fleetClaim(t, pod, store, id))
	}
}

// Old and new pods of a rolling change that replaces every provider hold none in common. Every request
// is served, and each pod keeps the session on one provider: the session is on two, one old and one
// new, and does not take another at every read of the registry.
func TestStickyClaimMove_PodsWithNoProviderInCommonServeTheSession(t *testing.T) {
	store := newFakeSharedSticky()
	oldPod := stickyCSMWithProviders(t, store, "blue1", "blue2", "blue3")
	newPod := stickyCSMWithProviders(t, store, "green1", "green2", "green3")
	onOld := resolvedProvider(t, oldPod, "s1")
	onNew := resolvedProvider(t, newPod, "s1")
	require.Contains(t, []string{"blue1", "blue2", "blue3"}, onOld)
	require.Contains(t, []string{"green1", "green2", "green3"}, onNew)
	for i := 0; i < 12; i++ {
		makeRecheckDue(t, oldPod, "s1")
		makeRecheckDue(t, newPod, "s1")
		require.Equal(t, onOld, resolvedProvider(t, oldPod, "s1"), "read %d", i)
		require.Equal(t, onNew, resolvedProvider(t, newPod, "s1"), "read %d", i)
	}
}

// A roll has several new pods. One that first reads the session while the claim names an old provider
// takes its own pick. It joins its peer when it reads the peer's claim, and from then no pod moves.
func TestStickyClaimMove_NewPodsOfARollSettleOnOneProvider(t *testing.T) {
	store := newFakeSharedSticky()
	greens := []string{"green1", "green2", "green3"}
	oldPod := stickyCSMWithProviders(t, store, "blue1", "blue2", "blue3")
	newA := stickyCSMWithProviders(t, store, greens...)
	newB := stickyCSMWithProviders(t, store, greens...)
	onOld := resolvedProvider(t, oldPod, "s1")
	onNew := resolvedProvider(t, newA, "s1")
	makeRecheckDue(t, oldPod, "s1")
	require.Equal(t, onOld, resolvedProvider(t, oldPod, "s1"))
	require.Equal(t, onOld, fleetClaim(t, oldPod, store, "s1"), "the claim names the old provider again")
	require.Contains(t, greens, resolvedProvider(t, newB, "s1"))

	pods := []*SessionManager{oldPod, newA, newB}
	names := []string{"old", "new A", "new B"}
	want := []string{onOld, onNew, onNew}
	for read := 0; read < 8; read++ {
		for _, pod := range pods {
			makeRecheckDue(t, pod, "s1")
		}
		for turn := range pods {
			k := (read + turn) % len(pods)
			require.Equal(t, want[k], resolvedProvider(t, pods[k], "s1"), "%s pod, read %d", names[k], read)
		}
	}
}

// Both at once, as when the old nodes of a swap are shut down while old pods still run: the claim
// names a provider this pod does not have, and the provider this pod holds the session on is dead.
// The pod does not propose the one it holds. It moves the session to another of its own.
func TestStickyClaimMove_AHeldProviderThatIsDeadIsNotProposed(t *testing.T) {
	blues := []string{"blue1", "blue2", "blue3"}
	for name, blocked := range map[string]bool{"blocked": true, "down, still in rotation": false} {
		t.Run(name, func(t *testing.T) {
			store := newFakeSharedSticky()
			oldPod := stickyCSMWithProviders(t, store, blues...)
			newPod := stickyCSMWithProviders(t, store, "green1", "green2", "green3")
			onOld := resolvedProvider(t, oldPod, "s1")
			onNew := resolvedProvider(t, newPod, "s1")
			require.Equal(t, onNew, fleetClaim(t, newPod, store, "s1"))

			takeProviderDown(t, oldPod, onOld, blocked)
			moved := resolvedProvider(t, oldPod, "s1")
			require.Contains(t, blues, moved)
			require.NotEqual(t, onOld, moved)
			require.Equal(t, moved, fleetClaim(t, oldPod, store, "s1"))
		})
	}
}

// A request already sent to the claimed provider is never sent to a second one, even when that
// provider goes down in between: it may be a write that ran. The session's next request moves.
//
// The caller's own router-providers-block list is not an answer from the provider: naming the dead
// provider in it does not hold the session there.
func TestStickyClaimMove_ARequestAlreadySentIsNotMoved(t *testing.T) {
	store := newFakeSharedSticky()
	pod := stickyCSMWithProviders(t, store, "p1", "p2", "p3")
	request := NewUsedProviders(nil)
	claimed, err := stickyGet(pod, request, "s1")
	require.NoError(t, err)
	takeProviderDown(t, pod, claimed, true)

	_, err = stickyGet(pod, request, "s1")
	require.ErrorIs(t, err, SelectedProviderUnavailableError)
	require.Equal(t, claimed, fleetClaim(t, pod, store, "s1"))

	next, err := stickyGet(pod, NewUsedProviders(blockedProviders{claimed}), "s1")
	require.NoError(t, err, "a caller that blocks the dead provider is served")
	require.NotEqual(t, claimed, next)
}

// Nor is it when the claim has changed since: a peer has moved the session, or the claim is gone.
func TestStickyClaimMove_ARequestAlreadySentDoesNotFollowTheClaim(t *testing.T) {
	for name, claimNow := range map[string]string{"moved to a provider that is up": "p3", "moved to one this pod does not have": "green", "gone": ""} {
		t.Run(name, func(t *testing.T) {
			store := newFakeSharedSticky()
			pod := stickyCSMWithProviders(t, store, "p1", "p2")
			request := NewUsedProviders(nil)
			claimed, err := stickyGet(pod, request, "s1")
			require.NoError(t, err)
			require.NoError(t, pod.UpdateAllProviders(pod.atomicReadCurrentEpoch(), createNamedPairingList("p1", "p2", "p3"), nil))
			key := fleetClaimKey(pod, StickyServiceScope("", nil), "s1")
			delete(store.claims, key)
			if claimNow != "" {
				store.claims[key] = StickySession{Provider: claimNow, Epoch: pod.atomicReadCurrentEpoch()}
			}
			makeRecheckDue(t, pod, "s1")

			second, err := stickyGet(pod, request, "s1")
			require.ErrorIs(t, err, SelectedProviderAlreadyFailedError, "sent to %s, then to %s", claimed, second)
			require.Equal(t, claimNow, store.claims[key].Provider, "and it writes no claim")
		})
	}
}

// A provider on the blocked list whose url is usable again. While another primary can take the
// session it moves, as a pod-local session does. With none, the session stays: its request releases
// its own provider and is served by it, rather than by backup.
func TestStickyClaimMove_ABlockedProviderThatWorksAgain(t *testing.T) {
	block := func(t *testing.T, csm *SessionManager, name string) {
		require.NoError(t, csm.blockProvider(context.Background(), name, BlockReasonAllEndpointsDisabled, false, csm.atomicReadCurrentEpoch(), 0, 0, nil))
	}
	setup := func(t *testing.T) (*SessionManager, *fakeSharedSticky, string, string) {
		store := newFakeSharedSticky()
		csm := CreateSessionManager()
		csm.SetSharedStickyStore(store, common.StandaloneEpochDuration)
		require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, createNamedPairingList(claimOutagePrimaries...), createNamedPairingList(claimOutageBackups...)))
		claimed := resolvedProvider(t, csm, "s1")
		other := claimOutagePrimaries[0]
		if other == claimed {
			other = claimOutagePrimaries[1]
		}
		block(t, csm, claimed)
		return csm, store, claimed, other
	}

	t.Run("another primary is up", func(t *testing.T) {
		csm, store, _, other := setup(t)
		require.Equal(t, other, resolvedProvider(t, csm, "s1"))
		require.Equal(t, other, fleetClaim(t, csm, store, "s1"))
	})
	t.Run("no other primary is up", func(t *testing.T) {
		csm, store, claimed, other := setup(t)
		takeProviderDown(t, csm, other, true)
		require.Equal(t, claimed, resolvedProvider(t, csm, "s1"))
		require.Equal(t, claimed, fleetClaim(t, csm, store, "s1"))
	})
}

// A claim belongs to one service class. With the provider's archive url out, its archive session
// moves, and its plain session stays on the plain url.
func TestStickyClaimMove_OnlyTheServiceClassWhoseUrlIsOutMoves(t *testing.T) {
	store := newFakeSharedSticky()
	csm := CreateSessionManager()
	csm.SetSharedStickyStore(store, 15*time.Minute)
	providers := map[uint64]*ProviderSessions{0: plainAndArchiveProvider("p1"), 1: plainAndArchiveProvider("p2")}
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, providers, nil))
	for _, scope := range []string{StickyServiceScope("", nil), StickyServiceScope("", []string{"archive"})} {
		store.claims[fleetClaimKey(csm, scope, "s1")] = StickySession{Provider: "p1", Epoch: firstEpochHeight}
	}
	archive := providers[0].Endpoints[1]
	for i := uint64(0); i < MaxConsecutiveConnectionAttempts; i++ {
		archive.MarkUnhealthy(EndpointDisableNodeError)
	}

	require.Equal(t, "p1", resolvedProvider(t, csm, "s1"))
	sessions, err := csm.GetSessions(context.Background(), 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "", []*spectypes.Extension{{Name: "archive"}}, common.NO_STATE, 0, "s1", "")
	require.NoError(t, err)
	require.Contains(t, sessions, "p2")
	require.Equal(t, "p1", fleetClaim(t, csm, store, "s1"), "the plain claim stands")
}
