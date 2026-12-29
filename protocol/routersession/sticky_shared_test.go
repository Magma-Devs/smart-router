package routersession

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// fakeSharedSticky is one fleet-wide claim registry shared by several session managers, which
// is what a cache backend is to several router pods.
type fakeSharedSticky struct {
	mu      sync.Mutex
	claims  map[string]StickySession
	err     error
	fetches int
	writes  int
	// left is how long the registry says it still holds a claim, on every reply that returns one.
	left time.Duration
	// legacy makes this a cache server older than MAG-4128: it reports neither how long it still
	// holds a claim nor whether a write created it.
	legacy bool
	// noReplace makes this a cache server older than MAG-6881: a write never takes the place of a
	// live claim, whatever the claim names.
	noReplace bool
	// lateForReads hides the claims from Fetch while PublishIfAbsent still finds them: a peer's
	// write that lands between this pod's read and its own write, which is a real race.
	lateForReads bool
	// delay is how long a call takes before the registry answers it. The registry measures the
	// remaining life it reports at the end of that time, as a real one does after the network hop.
	delay time.Duration
}

func newFakeSharedSticky() *fakeSharedSticky {
	return &fakeSharedSticky{claims: map[string]StickySession{}, left: 30 * time.Minute}
}

// reported is what this registry says about a claim it returns: nothing, when it is a legacy one.
func (f *fakeSharedSticky) reported(created bool) (time.Duration, bool) {
	if f.legacy {
		return 0, false
	}
	return f.left, created
}

func (f *fakeSharedSticky) Fetch(_ context.Context, chainID, apiInterface, service, stickyID string) (string, uint64, time.Duration, bool, error) {
	time.Sleep(f.delay)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fetches++
	if f.err != nil {
		return "", 0, 0, false, f.err
	}
	claim, ok := f.claims[chainID+"|"+apiInterface+"|"+service+"|"+stickyID]
	if !ok || f.lateForReads {
		return "", 0, 0, false, nil
	}
	left, _ := f.reported(false)
	return claim.Provider, claim.Epoch, left, true, nil
}

func (f *fakeSharedSticky) PublishIfAbsent(_ context.Context, chainID, apiInterface, service, stickyID, provider string, epoch uint64, _ time.Duration) (string, uint64, time.Duration, bool, error) {
	time.Sleep(f.delay)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.writes++
	if f.err != nil {
		return "", 0, 0, false, f.err
	}
	key := chainID + "|" + apiInterface + "|" + service + "|" + stickyID
	if existing, ok := f.claims[key]; ok {
		left, created := f.reported(false)
		return existing.Provider, existing.Epoch, left, created, nil
	}
	f.claims[key] = StickySession{Provider: provider, Epoch: epoch}
	left, created := f.reported(true)
	return provider, epoch, left, created, nil
}

func (f *fakeSharedSticky) Replace(ctx context.Context, chainID, apiInterface, service, stickyID, dead, provider string, epoch uint64, ttl time.Duration) (string, uint64, time.Duration, bool, error) {
	f.mu.Lock()
	key := chainID + "|" + apiInterface + "|" + service + "|" + stickyID
	if claim, ok := f.claims[key]; ok && claim.Provider == dead && !f.noReplace && f.err == nil {
		f.claims[key] = StickySession{Provider: provider, Epoch: epoch}
		f.writes++
		left, created := f.reported(true)
		f.mu.Unlock()
		return provider, epoch, left, created, nil
	}
	f.mu.Unlock()
	return f.PublishIfAbsent(ctx, chainID, apiInterface, service, stickyID, provider, epoch, ttl)
}

// purge drops every claim, which is what a cache purge does to the registry: /debug/reset-all flushes
// the cache that holds the claims along with the pod's local pins.
func (f *fakeSharedSticky) purge() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.claims = map[string]StickySession{}
}

func stickyCSM(t *testing.T, store SharedStickyStore) *SessionManager {
	t.Helper()
	csm := CreateSessionManager()
	csm.SetSharedStickyStore(store, 15*time.Minute)
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, createPairingList("", true), nil))
	return csm
}

func resolvedProvider(t *testing.T, csm *SessionManager, stickyID string) string {
	t.Helper()
	sessions, err := csm.GetSessions(context.Background(), 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "", nil, common.NO_STATE, 0, stickyID, "")
	require.NoError(t, err)
	require.Len(t, sessions, 1)
	for provider := range sessions {
		return provider
	}
	return ""
}

// The requirement. Two session managers are two router pods; one registry is the cache backend.
// Without the shared claim each pod runs its own optimizer and they disagree.
func TestSharedSticky_TwoPodsResolveOneUpstream(t *testing.T) {
	store := newFakeSharedSticky()
	podA := stickyCSM(t, store)
	podB := stickyCSM(t, store)

	chosenByA := resolvedProvider(t, podA, "session-1")
	chosenByB := resolvedProvider(t, podB, "session-1")
	require.Equal(t, chosenByA, chosenByB, "both pods must route one session to one upstream")

	// And it holds across repeated requests to either pod.
	for i := 0; i < 5; i++ {
		require.Equal(t, chosenByA, resolvedProvider(t, podA, "session-1"))
		require.Equal(t, chosenByA, resolvedProvider(t, podB, "session-1"))
	}
}

// CONTROL for the test above. Two pods that share no registry must actually disagree, or the
// test proves nothing — both session managers would simply be picking the same upstream on
// their own. Measured at the time of writing: they disagreed on all eight ids.
//
// Keep this alongside the test it guards. If a future change makes independent pods converge
// (a deterministic optimizer seed, say), this fails loudly instead of leaving the requirement
// test quietly passing for the wrong reason.
func TestSharedSticky_ControlPodsDisagreeWithoutARegistry(t *testing.T) {
	disagreements := 0
	ids := []string{"s1", "s2", "s3", "s4", "s5", "s6", "s7", "s8"}
	for _, id := range ids {
		podA := stickyCSM(t, nil)
		podB := stickyCSM(t, nil)
		if resolvedProvider(t, podA, id) != resolvedProvider(t, podB, id) {
			disagreements++
		}
	}
	require.Positive(t, disagreements,
		"unshared pods never disagreed, so TestSharedSticky_TwoPodsResolveOneUpstream proves nothing")
}

// Distinct sessions must still spread over the pool — the customer relies on this alongside
// affinity, so pinning everything to one upstream would be a regression, not a fix.
func TestSharedSticky_DistinctSessionsStillSpread(t *testing.T) {
	store := newFakeSharedSticky()
	csm := stickyCSM(t, store)

	seen := map[string]struct{}{}
	for _, id := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
		seen[resolvedProvider(t, csm, id)] = struct{}{}
	}
	require.Greater(t, len(seen), 1, "different sticky ids must not collapse onto one upstream")
}

// Fail closed. An unreachable registry means this pod cannot know the fleet's claim, and
// serving anyway is the silent split the feature removes.
func TestSharedSticky_UnreachableRegistryFailsTheRequest(t *testing.T) {
	store := newFakeSharedSticky()
	store.err = errors.New("cache backend unreachable")
	csm := stickyCSM(t, store)

	_, err := csm.GetSessions(context.Background(), 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "", nil, common.NO_STATE, 0, "session-1", "")
	require.ErrorIs(t, err, ErrStickyUnavailable)
}

// Traffic without a sticky id is untouched by an unreachable registry: only sticky requests
// carry the guarantee, so only they may fail for it.
func TestSharedSticky_UnreachableRegistryDoesNotAffectPlainTraffic(t *testing.T) {
	store := newFakeSharedSticky()
	store.err = errors.New("cache backend unreachable")
	csm := stickyCSM(t, store)

	sessions, err := csm.GetSessions(context.Background(), 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "", nil, common.NO_STATE, 0, "", "")
	require.NoError(t, err)
	require.Len(t, sessions, 1)
}

// requireStickyUnavailable sends one request with stickyID and requires it to fail because the fleet's
// claim could not be established.
func requireStickyUnavailable(t *testing.T, csm *SessionManager, stickyID string) {
	t.Helper()
	_, err := csm.GetSessions(context.Background(), 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "", nil, common.NO_STATE, 0, stickyID, "")
	require.ErrorIs(t, err, ErrStickyUnavailable)
}

// An outage of the registry costs only the sessions this pod holds no claim for. A session whose claim
// it confirmed before the outage is answered from memory, by the same provider, for as long as the
// claim lives: the registry could not have given it to another provider in the meantime. A new session
// that fails during the outage takes nothing away from it (MAG-6867).
func TestSharedSticky_ConfirmedClaimIsServedWhileTheRegistryIsUnreachable(t *testing.T) {
	store := newFakeSharedSticky()
	pod := stickyCSM(t, store)
	claimed := resolvedProvider(t, pod, "session-1")

	store.err = errors.New("cache backend unreachable")
	for range 5 {
		require.Equal(t, claimed, resolvedProvider(t, pod, "session-1"), "the claim names the same provider during the outage")
		requireStickyUnavailable(t, pod, "session-2")
	}

	_, counts := pod.StickyClaimCounts()
	require.EqualValues(t, 1, counts["claimed"], "the claim made before the outage")
	require.EqualValues(t, 5, counts["local_hit"], "every request of the held session was answered from memory")
	require.EqualValues(t, 5, counts["error"], "every request of the new session failed on the registry")
}

// The outage leaves nothing behind. Once the registry answers again a session nobody holds is claimed,
// and the claim is shared: the other pod adopts it, and both route the session to one provider. This
// holds for a session that both pods refused during the outage as for one first seen after it
// (MAG-6867).
func TestSharedSticky_ClaimsAreMadeAndSharedAgainOnceTheRegistryReturns(t *testing.T) {
	store := newFakeSharedSticky()
	podA := stickyCSM(t, store)
	podB := stickyCSM(t, store)

	store.err = errors.New("cache backend unreachable")
	requireStickyUnavailable(t, podA, "refused-in-the-outage")
	requireStickyUnavailable(t, podB, "refused-in-the-outage")
	store.err = nil

	for i, stickyID := range []string{"refused-in-the-outage", "first-seen-after-it"} {
		chosenByA := resolvedProvider(t, podA, stickyID)
		require.Equal(t, chosenByA, resolvedProvider(t, podB, stickyID), "%s: both pods route the session to one provider", stickyID)

		_, a := podA.StickyClaimCounts()
		_, b := podB.StickyClaimCounts()
		require.EqualValues(t, i+1, a["claimed"], "%s: pod A made the claim", stickyID)
		require.EqualValues(t, i+1, b["adopted"], "%s: pod B took it from the registry", stickyID)
		require.Zero(t, b["claimed"], "%s: pod B made no claim of its own", stickyID)

		for range 5 {
			require.Equal(t, chosenByA, resolvedProvider(t, podA, stickyID), stickyID)
			require.Equal(t, chosenByA, resolvedProvider(t, podB, stickyID), stickyID)
		}
	}

	for name, pod := range map[string]*SessionManager{"pod A": podA, "pod B": podB} {
		_, counts := pod.StickyClaimCounts()
		require.EqualValues(t, 1, counts["error"], "%s: only the request sent during the outage failed", name)
	}
}

// A confirmed claim answers from memory. Without this the registry would be consulted on every
// relay, which is the cost the read-through design exists to avoid.
func TestSharedSticky_ConfirmedClaimCostsNoRoundTrip(t *testing.T) {
	store := newFakeSharedSticky()
	csm := stickyCSM(t, store)

	resolvedProvider(t, csm, "session-1")
	fetchesAfterFirst, writesAfterFirst := store.fetches, store.writes

	for i := 0; i < 10; i++ {
		resolvedProvider(t, csm, "session-1")
	}
	require.Equal(t, fetchesAfterFirst, store.fetches, "a confirmed claim must not re-read the registry")
	require.Equal(t, writesAfterFirst, store.writes)
}

// A pod that loses the race adopts the winner rather than keeping its own pick, so the two pods
// converge inside the request that raced instead of disagreeing until the claim expires.
func TestSharedSticky_LoserOfARaceAdoptsTheWinner(t *testing.T) {
	store := newFakeSharedSticky()
	csm := stickyCSM(t, store)

	// A peer claimed this session first, naming an upstream this pod also knows.
	store.claims["stub|stub|base|"+StickyIDDigest("session-1")] = StickySession{Provider: "provider1", Epoch: firstEpochHeight}

	require.Equal(t, "provider1", resolvedProvider(t, csm, "session-1"))
}

// An unconfirmed pin is this pod's private opinion — the pre-existing single-pod behaviour, and
// what the subscription managers create. It must never be routed on as though the fleet agreed.
func TestSharedSticky_UnconfirmedLocalPinIsNotTrusted(t *testing.T) {
	store := newFakeSharedSticky()
	csm := stickyCSM(t, store)

	csm.stickySessions.Set("session-1", &StickySession{Provider: "provider1", Epoch: firstEpochHeight})
	resolvedProvider(t, csm, "session-1")
	require.Positive(t, store.fetches, "an unconfirmed pin must still consult the fleet registry")
}

// With no registry wired the router keeps exactly the behaviour it had before this feature.
func TestSharedSticky_NilStoreKeepsPodLocalBehaviour(t *testing.T) {
	csm := CreateSessionManager()
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, createPairingList("", true), nil))

	first := resolvedProvider(t, csm, "session-1")
	require.Equal(t, first, resolvedProvider(t, csm, "session-1"), "pod-local stickiness still applies")
}

func TestStickyIDDigest_HidesThePlaintextAndIsStable(t *testing.T) {
	id := "customer-user-42"
	digest := StickyIDDigest(id)
	require.NotContains(t, digest, id, "the raw session id must not travel to the registry")
	require.Equal(t, digest, StickyIDDigest(id), "every pod must derive the same key")
	require.NotEqual(t, digest, StickyIDDigest("customer-user-43"))
}

// --- regressions found in review of the first cut ---------------------------------------

// router-select-provider names an upstream explicitly, which is the more specific ask, and it has
// always taken priority — getValidProviderAddresses handles it and returns before the sticky
// block. The first cut of cross-pod stickiness overwrote it unconditionally, inverting that
// order on any deployment running --shared-state.
func TestSharedSticky_SelectProviderBeatsAStickyClaim(t *testing.T) {
	store := newFakeSharedSticky()
	csm := stickyCSM(t, store)

	// A live fleet claim for this session names provider1.
	store.claims["stub|stub|base|"+StickyIDDigest("session-1")] = StickySession{Provider: "provider1", Epoch: firstEpochHeight}

	sessions, err := csm.GetSessions(context.Background(), 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "", nil, common.NO_STATE, 0, "session-1", "provider3")
	require.NoError(t, err)
	require.Len(t, sessions, 1)
	for provider := range sessions {
		require.Equal(t, "provider3", provider, "the explicitly named provider must win over the fleet claim")
	}
}

// Selection is filtered by add-on and extension, so an upstream serving the base collection may
// be unable to serve an archive call. A single claim spanning both would pin such a session to
// an upstream that cannot answer half of it — and since a resolved claim is enforced as a hard
// pin, that half would fail for as long as the claim lived.
func TestSharedSticky_ClaimsAreScopedPerServiceClass(t *testing.T) {
	require.NotEqual(t, StickyServiceScope("", nil), StickyServiceScope("", []string{"archive"}),
		"an archive request must not share a claim with a plain one")
	require.NotEqual(t, StickyServiceScope("", nil), StickyServiceScope("debug", nil))

	// Extension order must not change the key, or two pods handed the same set in a different
	// order would claim separately and split the session.
	require.Equal(t, StickyServiceScope("debug", []string{"archive", "trace"}),
		StickyServiceScope("debug", []string{"trace", "archive"}))

	// The pod-local table is scoped the same way, or the wedge just moves from the registry
	// into local memory.
	require.NotEqual(t, StickyLocalKey("base", "s1"), StickyLocalKey("base+archive", "s1"))
	require.NotEqual(t, StickyLocalKey("base", "s1"), StickyLocalKey("base", "s2"))
}

// A claim outliving the upstream it names, in a registry that cannot move it: a cache server older
// than MAG-6881 ignores the replacement and hands the dead claim back. The claim is a hard pin, so
// the request fails, and the local copy is dropped, so the next request asks the registry again and
// the session recovers as soon as the registry can answer differently.
func TestSharedSticky_UnusableClaimIsDroppedSoTheNextRequestRecovers(t *testing.T) {
	store := newFakeSharedSticky()
	store.noReplace = true
	csm := stickyCSM(t, store)

	pinned := resolvedProvider(t, csm, "session-1")
	localKey := StickyLocalKey(StickyServiceScope("", nil), "session-1")
	_, cached := csm.stickySessions.Get(localKey)
	require.True(t, cached, "the resolved claim should be remembered locally")

	// The pinned upstream stops being selectable on this pod.
	csm.lock.Lock()
	remaining := make([]string, 0, len(csm.validAddresses))
	for _, address := range csm.validAddresses {
		if address != pinned {
			remaining = append(remaining, address)
		}
	}
	csm.validAddresses = remaining
	// getValidAddresses answers from the per-addon cache when it is warm, so trimming the base
	// list alone changes nothing until that cache is dropped too.
	csm.addonAddresses = nil
	csm.lock.Unlock()

	_, err := csm.GetSessions(context.Background(), 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "", nil, common.NO_STATE, 0, "session-1", "")
	require.Error(t, err, "a hard pin on an unusable upstream must fail rather than reroute silently")

	_, stillCached := csm.stickySessions.Get(localKey)
	require.False(t, stillCached, "the dead claim must be dropped, or every later request replays it")

	store.noReplace = false // the cache server is upgraded
	require.NotEqual(t, pinned, resolvedProvider(t, csm, "session-1"))
}

// The guarantee has to survive a claimed upstream that is BUSY, not just one that is gone.
//
// Every earlier test here made an upstream unusable by removing it from the valid set — the
// failure shape of a drained or unhealthy node. There is a second, much more ordinary shape:
// the upstream is valid, healthy and serving, but cannot take THIS relay because its compute
// units for the epoch are spent or it is at its session cap. That check happens later, in the
// refill loop, and the refill used to blank the pin — so the request was quietly served by a
// different upstream with no error and no metric.
//
// For this feature that is the exact split it exists to remove, arriving under ordinary load
// rather than during an incident, and invisible when it does.
func TestSharedSticky_BusyClaimedUpstreamFailsRatherThanRerouting(t *testing.T) {
	store := newFakeSharedSticky()
	csm := stickyCSM(t, store)

	pinned := resolvedProvider(t, csm, "session-1")

	// Spend the pinned upstream's compute units for this epoch. It stays a valid address —
	// not blocked, still serving the collection — it simply cannot take this relay.
	csm.lock.RLock()
	cswp := csm.pairing[pinned]
	csm.lock.RUnlock()
	cswp.Lock.Lock()
	cswp.UsedComputeUnits = cswp.MaxComputeUnits
	cswp.Lock.Unlock()

	sessions, err := csm.GetSessions(context.Background(), 1, cuForFirstRequest, NewUsedProviders(nil),
		servicedBlockNumber, "", nil, common.NO_STATE, 0, "session-1", "")

	if err == nil {
		served := ""
		for provider := range sessions {
			served = provider
		}
		require.Failf(t, "the claim was silently abandoned",
			"the fleet claim named %s, but %s served the request with no error — a busy upstream must fail the request, not reroute it",
			pinned, served)
	}
	require.ErrorIs(t, err, SelectedProviderAlreadyFailedError)

	// The claim is deliberately KEPT. A busy upstream is not a bad one: the fleet's answer is
	// still correct and the next request should use it. Dropping it would spend a registry
	// round trip to be handed the very same claim back.
	//
	// This is the distinction between the two sentinels. `Unavailable` — blocked, unhealthy, or
	// missing the add-on — means the claim names something that cannot serve this class at all,
	// and THAT one drops the local pin (see the deferred invalidation in GetSessions).
	// `AlreadyFailed` means healthy but busy this instant, and leaves it alone.
	pin, held := csm.stickySessions.Get(StickyLocalKey(StickyServiceScope("", nil), "session-1"))
	require.True(t, held, "a busy upstream must not cost the session its claim")
	require.Equal(t, pinned, pin.Provider)
}

// Pod-local stickiness (no fleet registry — the default deployment) must not spin when the
// pinned provider cannot take the relay.
//
// Selection tops itself up in a loop: a provider that is returned but cannot serve — compute
// units for the epoch spent, connection down, session cap reached — is added to the ignored set
// and a replacement is requested. The sticky lookup used to consult only the valid-address list,
// which still contains that provider (being out of budget is not the same as being unhealthy),
// so it handed back the same one every time. That loop has no counter, no context check, and
// holds the read lock throughout, so it pegs a core and starves the next provider-list update —
// the whole chain stops.
//
// Written with an explicit deadline because the failure mode is a hang, which would otherwise
// surface as a ten-minute package timeout with no attribution.
func TestStickyPodLocal_ExhaustedProviderDoesNotSpinTheRefillLoop(t *testing.T) {
	csm := CreateSessionManager()
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, createPairingList("", true), nil))

	pinned := resolvedProvider(t, csm, "session-1")

	// Spend the pinned provider's budget for the epoch. It stays healthy and stays a valid
	// address; it simply cannot take another relay.
	csm.lock.RLock()
	cswp := csm.pairing[pinned]
	csm.lock.RUnlock()
	cswp.Lock.Lock()
	cswp.UsedComputeUnits = cswp.MaxComputeUnits
	cswp.Lock.Unlock()

	type outcome struct {
		sessions SessionsMap
		err      error
	}
	done := make(chan outcome, 1)
	go func() {
		sessions, err := csm.GetSessions(context.Background(), 1, cuForFirstRequest, NewUsedProviders(nil),
			servicedBlockNumber, "", nil, common.NO_STATE, 0, "session-1", "")
		done <- outcome{sessions, err}
	}()

	select {
	case got := <-done:
		// What this test guards is that it terminates. The answer itself is an error since
		// MAG-4826: a sticky request is answered by its node or fails, so a busy node fails the
		// request instead of moving the session (TestStickyPodLocal_BusyProviderFailsRatherThanMoving).
		require.ErrorIs(t, got.err, SelectedProviderUnavailableError)
	case <-time.After(15 * time.Second):
		t.Fatal("GetSessions did not return: the refill loop is spinning on the pinned provider, " +
			"holding csm.lock.RLock and starving every writer on this chain")
	}
}

// A sticky request must not invent an outage when there is no PRIMARY to claim.
//
// Claims only ever name primaries today, so with the primary pool empty there is nothing for
// the request to be consistent with. Failing closed would buy the caller nothing and cost it
// the backup tier that identical traffic without the header still gets — so an
// all-primaries-blocked incident would hard-fail every NEW sticky session while ordinary
// traffic rode it out on backups.
//
// Fail closed protects a claim that exists. It must not fire where no claim could be made.
func TestSharedSticky_NoPrimaryToClaimServesFromBackupUnpinned(t *testing.T) {
	csm := CreateSessionManager()
	csm.SetSharedStickyStore(newFakeSharedSticky(), 15*time.Minute)

	backup := NewProviderSessions("backupA",
		[]*Endpoint{{NetworkAddress: grpcListener, Enabled: true, Connections: []*EndpointConnection{}}},
		999999, firstEpochHeight, int64(0))
	backup.StaticProvider = true
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, nil, map[uint64]*ProviderSessions{0: backup}))

	sessions, err := csm.GetSessions(context.Background(), 1, cuForFirstRequest, NewUsedProviders(nil),
		servicedBlockNumber, "", nil, common.NO_STATE, 0, "session-1", "")

	require.NoError(t, err, "a sticky request must still reach the backup tier when no primary can be claimed")
	require.Len(t, sessions, 1)
	for provider := range sessions {
		require.Equal(t, "backupA", provider)
	}
}

// --- a request holding a fleet claim during an outage of every primary (MAG-4731) -------------

var (
	claimOutagePrimaries = []string{"primaryA", "primaryB"}
	claimOutageBackups   = []string{"backupA", "backupB"}
)

// sharedClaimPrimaryOutage builds the state MAG-4731 was found in. Two primaries and two backups sit
// behind one fleet registry, and s1 is claimed to a primary while both are up. Then both go down the
// way production takes them down: the relay path's failure counter disables each one's endpoint, and
// each provider is blocked by the call GetSessions makes when it finds nothing left to dial. Plain
// traffic has to be on backup by the time this returns, or the outage was never established.
func sharedClaimPrimaryOutage(t *testing.T) (csm *SessionManager, store *fakeSharedSticky, claimed string) {
	t.Helper()
	store = newFakeSharedSticky()
	csm = CreateSessionManager()
	csm.SetSharedStickyStore(store, common.StandaloneEpochDuration)
	primaries := createNamedPairingList(claimOutagePrimaries...)
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, primaries, createNamedPairingList(claimOutageBackups...)))

	claimed = resolvedProvider(t, csm, "s1")
	require.Contains(t, claimOutagePrimaries, claimed, "claims only ever name primaries")

	for _, primary := range primaries {
		disableEveryEndpoint(t, primary)
		require.NoError(t, csm.blockProvider(context.Background(), primary.PublicAddress, BlockReasonAllEndpointsDisabled, true,
			csm.atomicReadCurrentEpoch(), MaxConsecutiveConnectionAttempts, 0, nil))
	}

	require.Contains(t, claimOutageBackups, resolvedProvider(t, csm, ""),
		"with every primary down, a request without a sticky id is served by backup")
	return csm, store, claimed
}

// disableEveryEndpoint takes a provider out of rotation the way the relay path's failure counter
// does, and does nothing else: blocking it is left to the caller.
func disableEveryEndpoint(t *testing.T, provider *ProviderSessions) {
	t.Helper()
	for _, endpoint := range provider.Endpoints {
		for i := uint64(0); i < MaxConsecutiveConnectionAttempts; i++ {
			endpoint.MarkUnhealthy(EndpointDisableNodeError)
		}
	}
	require.False(t, provider.inRotation(), "%s still has a usable url", provider.PublicAddress)
}

// primaryOutageNotYetBlocked takes the given primaries out of rotation and leaves them unblocked:
// their urls are disabled, but no request has picked them since, so they are still valid addresses.
func primaryOutageNotYetBlocked(t *testing.T, dead ...string) (csm *SessionManager, store *fakeSharedSticky) {
	t.Helper()
	store = newFakeSharedSticky()
	csm = CreateSessionManager()
	csm.SetSharedStickyStore(store, common.StandaloneEpochDuration)
	primaries := createNamedPairingList(claimOutagePrimaries...)
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, primaries, createNamedPairingList(claimOutageBackups...)))
	for _, primary := range primaries {
		if slices.Contains(dead, primary.PublicAddress) {
			disableEveryEndpoint(t, primary)
		}
	}
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	require.ElementsMatch(t, claimOutagePrimaries, csm.validAddresses, "no request has blocked a primary yet")
	return csm, store
}

// A new sticky session is never claimed to a primary with no usable url, even before any request has
// blocked it (MAG-5078). The claim binds the session on every replica for two epochs, and a sticky
// request is answered by its node or fails, so a claim on a dead primary failed the session until it
// expired. Eight ids, because the pick between two live-looking primaries spreads them.
func TestSharedSticky_NewSessionIsNotClaimedToAPrimaryWithNoUsableURL(t *testing.T) {
	csm, store := primaryOutageNotYetBlocked(t, "primaryA")

	scope := StickyServiceScope("", nil)
	for _, id := range []string{"s1", "s2", "s3", "s4", "s5", "s6", "s7", "s8"} {
		sessions, err := csm.GetSessions(context.Background(), 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "", nil, common.NO_STATE, 0, id, "")
		require.NoErrorf(t, err, "session %s was claimed to the primary with no usable url", id)
		require.Len(t, sessions, 1)
		for provider := range sessions {
			require.Equal(t, "primaryB", provider)
		}
		claimed, _, _, found, fetchErr := store.Fetch(context.Background(), csm.rpcEndpoint.ChainID, csm.rpcEndpoint.ApiInterface, scope, StickyIDDigest(id))
		require.NoError(t, fetchErr)
		require.True(t, found, "a live primary is there to claim")
		require.Equal(t, "primaryB", claimed)
	}
}

// With every primary out of rotation and none blocked yet, there is nothing to claim: a new session
// is served by backup, unclaimed, as it is once the primaries are blocked
// (TestVerify_B_SharedNewIdDuringOutage_Clean).
func TestSharedSticky_NewSessionDuringAnUnblockedPrimaryOutageIsServedUnclaimed(t *testing.T) {
	csm, store := primaryOutageNotYetBlocked(t, claimOutagePrimaries...)
	requireNewSessionServedByBackupUnclaimed(t, csm, store, "s-new")
}

// plainAndArchiveProvider is a primary with two urls: a plain one, and one that serves the archive
// extension.
func plainAndArchiveProvider(name string) *ProviderSessions {
	return &ProviderSessions{
		PublicAddress: name,
		Endpoints: []*Endpoint{
			{Connections: []*EndpointConnection{}, NetworkAddress: grpcListener, Enabled: true},
			{Connections: []*EndpointConnection{}, NetworkAddress: grpcListener, Enabled: true, Extensions: map[string]struct{}{"archive": {}}},
		},
		Sessions:        map[int64]*SingleSession{},
		MaxComputeUnits: 200,
		PairingEpoch:    firstEpochHeight,
	}
}

// A new session on the archive scope is never claimed to a primary whose archive url is out, even
// though its plain url keeps it in rotation (MAG-5078). Only the archive url can serve the session,
// so such a claim failed every request of it on every replica until the claim expired. Eight ids,
// because the pick between two live-looking primaries spreads them.
func TestSharedSticky_NewExtensionSessionIsNotClaimedToAPrimaryWhoseExtensionURLIsOut(t *testing.T) {
	store := newFakeSharedSticky()
	csm := CreateSessionManager()
	csm.SetSharedStickyStore(store, common.StandaloneEpochDuration)
	primaries := map[uint64]*ProviderSessions{0: plainAndArchiveProvider("primaryA"), 1: plainAndArchiveProvider("primaryB")}
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, primaries, createNamedPairingList(claimOutageBackups...)))
	archiveURL := primaries[0].Endpoints[1]
	for i := uint64(0); i < MaxConsecutiveConnectionAttempts; i++ {
		archiveURL.MarkUnhealthy(EndpointDisableNodeError)
	}
	require.True(t, primaries[0].inRotation(), "primaryA's plain url is still up")

	extensions := []*spectypes.Extension{{Name: "archive"}}
	scope := StickyServiceScope("", []string{"archive"})
	for _, id := range []string{"s1", "s2", "s3", "s4", "s5", "s6", "s7", "s8"} {
		sessions, err := csm.GetSessions(context.Background(), 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "", extensions, common.NO_STATE, 0, id, "")
		require.NoErrorf(t, err, "session %s was claimed to the primary whose archive url is out", id)
		require.Len(t, sessions, 1)
		for provider := range sessions {
			require.Equal(t, "primaryB", provider)
		}
		claimed, _, _, found, fetchErr := store.Fetch(context.Background(), csm.rpcEndpoint.ChainID, csm.rpcEndpoint.ApiInterface, scope, StickyIDDigest(id))
		require.NoError(t, fetchErr)
		require.True(t, found, "a live primary is there to claim")
		require.Equal(t, "primaryB", claimed)
	}
}

// requireNewSessionServedByBackupUnclaimed sends the first request of a sticky session the fleet has
// never seen, during that outage. With no primary up there is nothing to claim, so the request is
// served by backup, unpinned, and the registry gains nothing a later request could be held to
// (TestSharedSticky_NoPrimaryToClaimServesFromBackupUnpinned).
func requireNewSessionServedByBackupUnclaimed(t *testing.T, csm *SessionManager, store *fakeSharedSticky, stickyID string) {
	t.Helper()
	sessions, err := csm.GetSessions(context.Background(), 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "", nil, common.NO_STATE, 0, stickyID, "")
	require.NoError(t, err, "a new sticky session must ride out the primary outage on backup, as plain traffic does")
	require.Len(t, sessions, 1)
	for provider := range sessions {
		require.Contains(t, claimOutageBackups, provider)
	}

	scope := StickyServiceScope("", nil)
	_, _, _, claimedFleetWide, fetchErr := store.Fetch(context.Background(), csm.rpcEndpoint.ChainID, csm.rpcEndpoint.ApiInterface, scope, StickyIDDigest(stickyID))
	require.NoError(t, fetchErr)
	require.False(t, claimedFleetWide, "a new session must not be claimed fleet-wide while no primary can serve it")
	_, pinned := csm.stickySessions.Get(StickyLocalKey(scope, stickyID))
	require.False(t, pinned, "nor pinned on this pod")
}

// TestVerify_B_SharedClaimAllPrimariesBlocked: with every primary down, a session holding a fleet
// claim on one of them has no primary to move to, so backup serves it, as it serves plain traffic and
// new sessions. The claim is left as it is, and the session is back on its node if that returns first.
//
// Serving it must not undo the outage for every other relay (MAG-4731). If it released the
// whole blocked list, the claimed primary would be blocked again by the same request, but the other
// dead primary would stay in the pool, and the next new sticky session would be claimed to it
// fleet-wide.
func TestVerify_B_SharedClaimAllPrimariesBlocked(t *testing.T) {
	csm, store, claimed := sharedClaimPrimaryOutage(t)
	blockBefore := blockedRecord(t, csm, claimed)

	for i := 0; i < 3; i++ {
		require.Contains(t, claimOutageBackups, resolvedProvider(t, csm, "s1"))
	}
	require.Equal(t, claimed, fleetClaim(t, csm, store, "s1"), "the claim stands: there was no primary to move it to")

	csm.lock.RLock()
	valid := slices.Clone(csm.validAddresses)
	blocked := slices.Clone(csm.currentlyBlockedProviderAddresses)
	csm.lock.RUnlock()
	require.Empty(t, valid, "the request holding the claim put a dead primary back in front of every other relay")
	require.ElementsMatch(t, claimOutagePrimaries, blocked)
	require.Equal(t, blockBefore, blockedRecord(t, csm, claimed),
		"its node's block must be left as it was, not released and re-applied by every request the session sends")

	requireNewSessionServedByBackupUnclaimed(t, csm, store, "s-new")
}

// TestVerify_B_SharedNewIdDuringOutage_Clean is the control: the same new session, arriving before any
// request that holds a claim, is served by backup with nothing claimed. It passes with and without the
// MAG-4731 fix, which is what pins the failure above on the request holding the claim.
func TestVerify_B_SharedNewIdDuringOutage_Clean(t *testing.T) {
	csm, store, _ := sharedClaimPrimaryOutage(t)
	requireNewSessionServedByBackupUnclaimed(t, csm, store, "s-new")
}
