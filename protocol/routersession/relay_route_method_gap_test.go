package routersession

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// MAG-5857: when a provider has no url for a request's method in its config (lacksURLForMethod), a
// sticky session or fleet claim on it keeps its pin while the request is served by a provider that
// can take it, an allow-retry selection of it fails over, and neither the backup tier nor the
// cross-validation capacity guard counts it.

// methodGapGet asks GetSessions for one session of method on the root collection, with the request's
// stickiness, selected provider and options.
func methodGapGet(t *testing.T, csm *ConsumerSessionManager, method, stickiness, selected string, opts GetSessionsOptions) (ConsumerSessionsMap, error) {
	t.Helper()
	root := ""
	opts.InternalPath = &root
	opts.Method = method
	return csm.GetSessions(context.Background(), 1, 10, NewUsedProviders(nil), spectypes.LATEST_BLOCK, "", nil, common.NO_STATE, 0, stickiness, selected, opts)
}

// A session pinned to the provider that holds its filter keeps that provider when one of its requests
// is for a method the provider has no url for: the filter is still read where it was created. When
// the pin moved instead, the session's next eth_getFilterChanges went to a node that does not hold
// the filter.
func TestMethodGap_AStickySessionKeepsTheProviderThatHoldsItsFilter(t *testing.T) {
	filters := urlPickProvider("filters", methodsEndpoint(t, "http://127.0.0.1:1", "", "eth_newFilter", "eth_getFilterChanges"))
	catchAll := urlPickProvider("catchall", methodsEndpoint(t, "http://127.0.0.1:2", ""))
	csm := lcCSM(t, []*ConsumerSessionsWithProvider{filters, catchAll}, nil)
	csm.stickySessions.Set("session", &StickySession{Provider: "filters", Epoch: csm.atomicReadCurrentEpoch()})

	sessions, err := methodGapGet(t, csm, "eth_blockNumber", "session", "", GetSessionsOptions{})
	require.NoError(t, err)
	require.Equal(t, "catchall", relayRouteProvider(t, sessions), "the filters provider has no url for eth_blockNumber")

	sessions, err = methodGapGet(t, csm, "eth_getFilterChanges", "session", "", GetSessionsOptions{})
	require.NoError(t, err)
	require.Equal(t, "filters", relayRouteProvider(t, sessions), "the filter is read on the node that created it")
	require.Equal(t, "catchall", gapPinProvider(t, csm, "session", 1), "the eth_blockNumber node is the session's gap pin")
}

// A fleet-wide claim on a provider with no url for the request's method is not enforced for that
// request: it is served unpinned by a provider that can take it, and the claim stays for the methods
// its provider serves. Enforced, the claim refused every request of that method on the session for
// as long as it lived, since a claim is scoped by add-on and extensions, not by method.
func TestMethodGap_AFleetClaimStaysWhileAMethodItsProviderLacksIsServedElsewhere(t *testing.T) {
	catchAll := urlPickProvider("catchall", methodsEndpoint(t, "http://127.0.0.1:1", ""))
	callOnly := urlPickProvider("callonly", methodsEndpoint(t, "http://127.0.0.1:2", "", "eth_call"))
	csm := lcCSM(t, []*ConsumerSessionsWithProvider{catchAll, callOnly}, nil)
	store := newFakeSharedSticky()
	csm.SetSharedStickyStore(store, 15*time.Minute)
	key := csm.rpcEndpoint.ChainID + "|" + csm.rpcEndpoint.ApiInterface + "|" + StickyServiceScope("", nil) + "|" + StickyIDDigest("session")
	store.claims[key] = StickySession{Provider: "callonly", Epoch: csm.atomicReadCurrentEpoch()}

	for range 3 {
		sessions, err := methodGapGet(t, csm, "eth_getBalance", "session", "", GetSessionsOptions{})
		require.NoError(t, err, "the claim's provider has no url for eth_getBalance, and the request is served elsewhere")
		require.Equal(t, "catchall", relayRouteProvider(t, sessions))
	}
	require.Equal(t, "callonly", store.claims[key].Provider, "the claim stays")

	sessions, err := methodGapGet(t, csm, "eth_call", "session", "", GetSessionsOptions{})
	require.NoError(t, err)
	require.Equal(t, "callonly", relayRouteProvider(t, sessions), "the claim still decides the methods its provider serves")
}

// A router-select-provider sent with router-select-provider-allow-retry names a first choice, so a
// provider with no url for the method is passed over and the rest of the pool serves the request. A
// strict selection of the same provider is refused as unavailable.
func TestMethodGap_AnAllowRetrySelectionOfAProviderWithNoUrlForTheMethodFailsOver(t *testing.T) {
	catchAll := urlPickProvider("catchall", methodsEndpoint(t, "http://127.0.0.1:1", ""))
	callOnly := urlPickProvider("callonly", methodsEndpoint(t, "http://127.0.0.1:2", "", "eth_call"))
	csm := lcCSM(t, []*ConsumerSessionsWithProvider{catchAll, callOnly}, nil)

	sessions, err := methodGapGet(t, csm, "eth_getBalance", "", "callonly", GetSessionsOptions{SelectedProviderMayFailOver: true})
	require.NoError(t, err)
	require.Equal(t, "catchall", relayRouteProvider(t, sessions))

	sessions, err = methodGapGet(t, csm, "eth_call", "", "callonly", GetSessionsOptions{SelectedProviderMayFailOver: true})
	require.NoError(t, err)
	require.Equal(t, "callonly", relayRouteProvider(t, sessions), "a provider that can take the method still gets the first attempt")

	_, err = methodGapGet(t, csm, "eth_getBalance", "", "callonly", GetSessionsOptions{})
	require.ErrorIs(t, err, SelectedProviderUnavailableError, "a strict selection is refused")
}

// A backup with no url for the request's method is not a candidate for the emergency fallback or the
// max-participants top-up, and the capacity guard does not count it.
func TestMethodGap_ABackupWithNoUrlForTheMethodIsNotACandidate(t *testing.T) {
	primary := urlPickProvider("primary", methodsEndpoint(t, "http://127.0.0.1:1", ""))
	callBackup := urlPickProvider("callbackup", methodsEndpoint(t, "http://127.0.0.1:2", "", "eth_call"))
	plainBackup := urlPickProvider("plainbackup", methodsEndpoint(t, "http://127.0.0.1:3", ""))
	csm := lcCSM(t, []*ConsumerSessionsWithProvider{primary}, []*ConsumerSessionsWithProvider{callBackup, plainBackup})
	ctx := context.Background()

	csm.lock.RLock()
	balance := csm.eligibleBackupAddresses("", nil, newRelayRoute(nil, "eth_getBalance"), nil, ctx)
	call := csm.eligibleBackupAddresses("", nil, newRelayRoute(nil, "eth_call"), nil, ctx)
	csm.lock.RUnlock()
	require.Equal(t, []string{"plainbackup"}, balance)
	require.ElementsMatch(t, []string{"callbackup", "plainbackup"}, call)
	require.Equal(t, 1, csm.BackupCountForRequest("", nil, "eth_getBalance", ctx))
	require.Equal(t, 2, csm.BackupCountForRequest("", nil, "eth_call", ctx))
	require.Equal(t, 2, csm.BackupCountForRequest("", nil, "", ctx), "no method counts every backup")
}

// The capacity guard counts the primaries selection offers a request: one with no url for its method
// is not a candidate, as one without its add-on is not.
func TestMethodGap_TheCapacityGuardCountsOnlyPrimariesWithAUrlForTheMethod(t *testing.T) {
	catchAll := urlPickProvider("catchall", methodsEndpoint(t, "http://127.0.0.1:1", ""))
	callOnly := urlPickProvider("callonly", methodsEndpoint(t, "http://127.0.0.1:2", "", "eth_call"))
	callOnly.GroupLabel = "eu"
	csm := lcCSM(t, []*ConsumerSessionsWithProvider{catchAll, callOnly}, nil)
	ctx := context.Background()

	providers, groups := csm.ProviderAndGroupCountsForRequest("", nil, "eth_getBalance", ctx)
	require.Equal(t, 1, providers)
	require.Equal(t, 1, groups)
	providers, groups = csm.ProviderAndGroupCountsForRequest("", nil, "eth_call", ctx)
	require.Equal(t, 2, providers)
	require.Equal(t, 2, groups)
	require.Len(t, csm.GroupCountsForRequest("", nil, "eth_getBalance", ctx), 1)
	require.Len(t, csm.GroupCountsForRequest("", nil, "eth_call", ctx), 2)
}

// A read-your-writes preference for a provider with no url for the request's method is not used: the
// request goes straight to ordinary selection rather than through a pass over that provider.
func TestMethodGap_APreferredProviderWithNoUrlForTheMethodIsNotPreferred(t *testing.T) {
	catchAll := urlPickProvider("catchall", methodsEndpoint(t, "http://127.0.0.1:1", ""))
	callOnly := urlPickProvider("callonly", methodsEndpoint(t, "http://127.0.0.1:2", "", "eth_call"))
	csm := lcCSM(t, []*ConsumerSessionsWithProvider{catchAll, callOnly}, nil)
	request := &ignoredProviders{providers: map[string]struct{}{}, preferredProvider: "callonly"}

	csm.lock.RLock()
	defer csm.lock.RUnlock()
	preferred, reason := csm.usablePreferredProvider(context.Background(), request, "", nil, newRelayRoute(nil, "eth_getBalance"))
	require.Empty(t, preferred)
	require.Equal(t, "no url for the method", reason)
	preferred, _ = csm.usablePreferredProvider(context.Background(), request, "", nil, newRelayRoute(nil, "eth_call"))
	require.Equal(t, "callonly", preferred)
}

// A config without methods lists is judged as before them: a provider whose only archive url is off
// has no url for an archive request "out" by a list, so methods lists do not move a sticky session
// off it. The rules that held before methods lists decide it.
func TestMethodGap_AConfigWithoutListsIsJudgedAsBefore(t *testing.T) {
	plain := methodsEndpoint(t, "http://127.0.0.1:1", "")
	archive := methodsEndpoint(t, "http://127.0.0.1:2", "")
	archive.Extensions = map[string]struct{}{"archive": {}}
	first := urlPickProvider("first", plain, archive)
	other := methodsEndpoint(t, "http://127.0.0.1:3", "")
	other.Extensions = map[string]struct{}{"archive": {}}
	second := urlPickProvider("second", other)
	csm := lcCSM(t, []*ConsumerSessionsWithProvider{first, second}, nil)
	switchOff(t, archive)
	route := newRelayRoute(nil, "eth_getBalance")
	require.False(t, first.methodURLsOut("", []string{"archive"}, route), "no list names the method, so no list put the archive url out")

	csm.stickySessions.Set("session", &StickySession{Provider: "first", Epoch: csm.atomicReadCurrentEpoch()})
	root := ""
	sessions, err := csm.GetSessions(context.Background(), 1, 10, NewUsedProviders(nil), spectypes.LATEST_BLOCK, "", []*spectypes.Extension{{Name: "archive"}}, common.NO_STATE, 0, "session", "",
		GetSessionsOptions{InternalPath: &root, Method: "eth_getBalance"})
	require.ErrorIs(t, err, SelectedProviderUnavailableError, "the session's provider cannot take the archive request, and a sticky request is not served by another provider")
	require.Empty(t, sessions)
	pin, ok := csm.stickySessions.Get("session")
	require.True(t, ok)
	require.Equal(t, "first", pin.Provider)
}

// Only the urls that serve the request's add-on decide whether a provider has a url for its method:
// a plain url without a list does not serve a debug request, so a provider whose only debug url lists
// other methods has none for it.
func TestMethodGap_OnlyUrlsServingTheAddOnDecideIt(t *testing.T) {
	plain := methodsEndpoint(t, "http://127.0.0.1:1", "")
	debug := methodsEndpoint(t, "http://127.0.0.1:2", "", "debug_traceTransaction")
	debug.Addons = map[string]struct{}{"debug": {}}
	provider := urlPickProvider("p", plain, debug)

	require.True(t, provider.lacksURLForMethod("debug", nil, newRelayRoute(nil, "debug_traceBlockByNumber")))
	require.False(t, provider.lacksURLForMethod("debug", nil, newRelayRoute(nil, "debug_traceTransaction")))
	require.False(t, provider.lacksURLForMethod("", nil, newRelayRoute(nil, "debug_traceBlockByNumber")), "the plain url takes it outside the add-on")
}

// A websocket url cannot answer a relay, so it does not give its provider a url for a method: the
// common shape of an https url restricted to some methods beside a wss url still has no url for the
// others. A sticky session on it keeps its pin while such a request is served elsewhere.
func TestMethodGap_AWebsocketUrlDoesNotGiveItsProviderAUrlForAMethod(t *testing.T) {
	https := methodsEndpoint(t, "http://127.0.0.1:1", "", "eth_call")
	wss := methodsEndpoint(t, "ws://127.0.0.1:2", "")
	callAndWS := urlPickProvider("callws", https, wss)
	catchAll := urlPickProvider("catchall", methodsEndpoint(t, "http://127.0.0.1:3", ""))
	require.True(t, callAndWS.lacksURLForMethod("", nil, newRelayRoute(nil, "eth_getBalance")))

	csm := lcCSM(t, []*ConsumerSessionsWithProvider{callAndWS, catchAll}, nil)
	csm.stickySessions.Set("session", &StickySession{Provider: "callws", Epoch: csm.atomicReadCurrentEpoch()})
	sessions, err := methodGapGet(t, csm, "eth_getBalance", "session", "", GetSessionsOptions{})
	require.NoError(t, err)
	require.Equal(t, "catchall", relayRouteProvider(t, sessions))
	pin, ok := csm.stickySessions.Get("session")
	require.True(t, ok)
	require.Equal(t, "callws", pin.Provider)
}

// gapPinProvider is the provider of the session's pod-local gap pin in slot (base collection), "" when
// the slot is free.
func gapPinProvider(t *testing.T, csm *ConsumerSessionManager, stickiness string, slot int) string {
	t.Helper()
	pin, ok := csm.stickySessions.Get(StickyLocalKey(StickyGapScope(StickyServiceScope("", nil), slot), stickiness))
	if !ok {
		return ""
	}
	return pin.Provider
}

// gapFleet is a pairing of a provider whose only url lists the filter methods, and three providers with
// no list. names gives every provider's name; a session pinned to "filters" sends every other method to
// one of the three.
func gapFleet(t *testing.T) []*ConsumerSessionsWithProvider {
	t.Helper()
	providers := []*ConsumerSessionsWithProvider{
		urlPickProvider("filters", methodsEndpoint(t, "http://127.0.0.1:1", "", "eth_newFilter", "eth_getFilterChanges")),
	}
	for i := 2; i <= 4; i++ {
		providers = append(providers, urlPickProvider(fmt.Sprintf("full%d", i), methodsEndpoint(t, fmt.Sprintf("http://127.0.0.1:%d", i), "")))
	}
	return providers
}

// methodGapServedBy runs one GetSessions of method for the session and returns the provider that took it.
func methodGapServedBy(t *testing.T, csm *ConsumerSessionManager, method, stickiness string) string {
	t.Helper()
	sessions, err := methodGapGet(t, csm, method, stickiness, "", GetSessionsOptions{})
	require.NoError(t, err, method)
	return relayRouteProvider(t, sessions)
}

// fleetClaimKey is the fake fleet store's key for the session's claim under scope.
func fleetClaimKey(csm *ConsumerSessionManager, scope, stickiness string) string {
	return csm.rpcEndpoint.ChainID + "|" + csm.rpcEndpoint.ApiInterface + "|" + scope + "|" + StickyIDDigest(stickiness)
}

// A session pinned to a provider with no url for some of its methods sends every such method to one
// node, its gap pin, with three providers that could take them. A head read and the fetch of the block
// it named are therefore answered by the same node, and the filter is still read where it was created.
// Served by ordinary selection each time instead, the two scattered across the three providers.
func TestMethodGap_ASessionsHeadReadAndFetchLandOnOneNode(t *testing.T) {
	csm := lcCSM(t, gapFleet(t), nil)
	for i := range 40 {
		session := fmt.Sprintf("session-%d", i)
		csm.stickySessions.Set(session, &StickySession{Provider: "filters", Epoch: csm.atomicReadCurrentEpoch()})
		head := methodGapServedBy(t, csm, "eth_blockNumber", session)
		require.NotEqual(t, "filters", head)
		for range 3 {
			require.Equal(t, head, methodGapServedBy(t, csm, "eth_getBlockByNumber", session), "session %d: the fetch goes to the head read's node", i)
			require.Equal(t, head, methodGapServedBy(t, csm, "eth_blockNumber", session), "session %d", i)
		}
		require.Equal(t, "filters", methodGapServedBy(t, csm, "eth_getFilterChanges", session), "session %d: the filter is read where it was created", i)
		pin, ok := csm.stickySessions.Get(session)
		require.True(t, ok)
		require.Equal(t, "filters", pin.Provider, "session %d keeps its pin", i)
		require.Equal(t, head, gapPinProvider(t, csm, session, 1))
	}
}

// The same with --shared-state: the session's claim names the filters provider, and its gap claim, a
// claim of its own in the fleet store, takes every other method.
func TestMethodGap_AFleetSessionsHeadReadAndFetchLandOnOneNode(t *testing.T) {
	csm := lcCSM(t, gapFleet(t), nil)
	store := newFakeSharedSticky()
	csm.SetSharedStickyStore(store, 15*time.Minute)
	heads := map[string]string{}
	for i := range 40 {
		session := fmt.Sprintf("session-%d", i)
		store.claims[fleetClaimKey(csm, StickyServiceScope("", nil), session)] = StickySession{Provider: "filters", Epoch: csm.atomicReadCurrentEpoch()}
		head := methodGapServedBy(t, csm, "eth_blockNumber", session)
		require.NotEqual(t, "filters", head)
		for range 3 {
			require.Equal(t, head, methodGapServedBy(t, csm, "eth_getBlockByNumber", session), "session %d: the fetch goes to the head read's node", i)
		}
		require.Equal(t, "filters", methodGapServedBy(t, csm, "eth_getFilterChanges", session), "session %d", i)
		heads[session] = head
	}
	for session, head := range heads {
		require.Equal(t, "filters", store.claims[fleetClaimKey(csm, StickyServiceScope("", nil), session)].Provider, "%s: the claim stays", session)
		require.Equal(t, head, store.claims[fleetClaimKey(csm, StickyGapScope(StickyServiceScope("", nil), 1), session)].Provider, "%s: the gap claim names the node", session)
	}
}

// Two pods sharing a fleet store agree on a session's gap upstream: the first to need it claims it, and
// the other adopts the claim. Without a shared gap claim, each pod picked its own.
func TestMethodGap_TwoPodsAgreeOnTheGapClaim(t *testing.T) {
	store := newFakeSharedSticky()
	podA, podB := lcCSM(t, gapFleet(t), nil), lcCSM(t, gapFleet(t), nil)
	podA.SetSharedStickyStore(store, 15*time.Minute)
	podB.SetSharedStickyStore(store, 15*time.Minute)
	for i := range 30 {
		session := fmt.Sprintf("session-%d", i)
		store.claims[fleetClaimKey(podA, StickyServiceScope("", nil), session)] = StickySession{Provider: "filters", Epoch: podA.atomicReadCurrentEpoch()}
		head := methodGapServedBy(t, podA, "eth_blockNumber", session)
		require.Equal(t, head, methodGapServedBy(t, podB, "eth_getBlockByNumber", session), "session %d: the other pod sends the fetch to the same node", i)
		require.Equal(t, head, methodGapServedBy(t, podB, "eth_blockNumber", session), "session %d", i)
	}
}

// A method the gap pin's provider has no url for either gets the next gap pin, and each method then keeps
// its node: the second gap pin does not replace the first. g1 alone has eth_blockNumber and
// eth_getBlockByNumber, and g2 alone has eth_call, so neither gap pin can take the other's methods.
func TestMethodGap_AMethodTheGapPinCannotTakeGetsTheNextGapPin(t *testing.T) {
	fleet := func(t *testing.T) []*ConsumerSessionsWithProvider {
		return []*ConsumerSessionsWithProvider{
			urlPickProvider("filters", methodsEndpoint(t, "http://127.0.0.1:1", "", "eth_newFilter", "eth_getFilterChanges")),
			urlPickProvider("g1", methodsEndpoint(t, "http://127.0.0.1:2", "", "eth_blockNumber", "eth_getBlockByNumber")),
			urlPickProvider("g2", methodsEndpoint(t, "http://127.0.0.1:3", "", "eth_call")),
		}
	}
	walk := func(t *testing.T, csm *ConsumerSessionManager) {
		t.Helper()
		for range 3 {
			require.Equal(t, "g1", methodGapServedBy(t, csm, "eth_blockNumber", "session"))
			require.Equal(t, "g2", methodGapServedBy(t, csm, "eth_call", "session"))
			require.Equal(t, "g1", methodGapServedBy(t, csm, "eth_getBlockByNumber", "session"))
			require.Equal(t, "filters", methodGapServedBy(t, csm, "eth_getFilterChanges", "session"))
		}
	}
	t.Run("pod-local", func(t *testing.T) {
		csm := lcCSM(t, fleet(t), nil)
		csm.stickySessions.Set("session", &StickySession{Provider: "filters", Epoch: csm.atomicReadCurrentEpoch()})
		walk(t, csm)
		require.Equal(t, [2]string{"g1", "g2"}, [2]string{gapPinProvider(t, csm, "session", 1), gapPinProvider(t, csm, "session", 2)})
	})
	t.Run("--shared-state", func(t *testing.T) {
		csm := lcCSM(t, fleet(t), nil)
		store := newFakeSharedSticky()
		csm.SetSharedStickyStore(store, 15*time.Minute)
		store.claims[fleetClaimKey(csm, StickyServiceScope("", nil), "session")] = StickySession{Provider: "filters", Epoch: csm.atomicReadCurrentEpoch()}
		walk(t, csm)
		require.Equal(t, "g1", store.claims[fleetClaimKey(csm, StickyGapScope(StickyServiceScope("", nil), 1), "session")].Provider)
		require.Equal(t, "g2", store.claims[fleetClaimKey(csm, StickyGapScope(StickyServiceScope("", nil), 2), "session")].Provider)
	})
}

// A write in a sticky session goes to the node that answers the session's requests for its method, and to
// no other: for a method the session's provider has no url for, the gap pin's node. That holds for the
// write that creates the gap pin and for one that follows a read, with and without --shared-state. Served
// unpinned, a write was broadcast to every provider.
func TestMethodGap_AStickyWriteGoesToTheGapNodeOnly(t *testing.T) {
	write := func(t *testing.T, csm *ConsumerSessionManager, session string) string {
		t.Helper()
		root := ""
		sessions, err := csm.GetSessions(context.Background(), 4, 10, NewUsedProviders(nil), spectypes.LATEST_BLOCK, "", nil, common.CONSISTENCY_SELECT_ALL_PROVIDERS, 0, session, "",
			GetSessionsOptions{InternalPath: &root, Method: "eth_sendRawTransaction"})
		require.NoError(t, err)
		return relayRouteProvider(t, sessions)
	}
	modes := map[string]func(t *testing.T, csm *ConsumerSessionManager, session string){
		"pod-local": func(t *testing.T, csm *ConsumerSessionManager, session string) {
			csm.stickySessions.Set(session, &StickySession{Provider: "filters", Epoch: csm.atomicReadCurrentEpoch()})
		},
		"--shared-state": func(t *testing.T, csm *ConsumerSessionManager, session string) {
			store := newFakeSharedSticky()
			csm.SetSharedStickyStore(store, 15*time.Minute)
			store.claims[fleetClaimKey(csm, StickyServiceScope("", nil), session)] = StickySession{Provider: "filters", Epoch: csm.atomicReadCurrentEpoch()}
		},
	}
	for name, pin := range modes {
		t.Run(name, func(t *testing.T) {
			for i := range 10 {
				csm := lcCSM(t, gapFleet(t), nil)
				pin(t, csm, "write-first")
				node := write(t, csm, "write-first")
				require.Equal(t, node, write(t, csm, "write-first"), "run %d: the next write goes to the same node", i)
				require.Equal(t, node, methodGapServedBy(t, csm, "eth_getTransactionReceipt", "write-first"), "run %d: the receipt is read where the write went", i)

				csm = lcCSM(t, gapFleet(t), nil)
				pin(t, csm, "read-first")
				head := methodGapServedBy(t, csm, "eth_blockNumber", "read-first")
				require.Equal(t, head, write(t, csm, "read-first"), "run %d: the write goes to the gap pin's node", i)
			}
		})
	}
}

// A gap pin's node out of rotation moves the gap pin, as it moves the session's own pin (MAG-4826), and the
// session keeps its own pin. The consistency gate's refusal of a gap node behind the chain tip is
// TestConsistencyGate_RefusesAStickyRequestWhoseGapNodeLags in rpcsmartrouter.
func TestMethodGap_AGapPinsNodeOutOfRotationMovesTheGapPin(t *testing.T) {
	csm := lcCSM(t, gapFleet(t), nil)
	csm.stickySessions.Set("session", &StickySession{Provider: "filters", Epoch: csm.atomicReadCurrentEpoch()})
	gap := methodGapServedBy(t, csm, "eth_blockNumber", "session")

	for _, provider := range csm.pairing {
		if provider.PublicAddress == gap {
			for _, endpoint := range provider.Endpoints {
				switchOff(t, endpoint)
			}
		}
	}
	moved := methodGapServedBy(t, csm, "eth_blockNumber", "session")
	require.NotEqual(t, gap, moved, "the gap pin's node is out of rotation, so the gap pin moves")
	require.NotEqual(t, "filters", moved)
	require.Equal(t, moved, gapPinProvider(t, csm, "session", 1))
	require.Equal(t, moved, methodGapServedBy(t, csm, "eth_getBlockByNumber", "session"))
	require.Equal(t, "filters", methodGapServedBy(t, csm, "eth_getFilterChanges", "session"), "the session's own pin stays")
}

// A busy gap node refuses the request rather than the request moving, as the session's own busy node
// does (MAG-4826): its compute units for the epoch are spent, and no other provider is handed the
// request. The gap pin stays, and once the budget is back the node serves the session again.
func TestMethodGap_ABusyGapNodeRefusesTheRequest(t *testing.T) {
	csm := lcCSM(t, gapFleet(t), nil)
	csm.stickySessions.Set("session", &StickySession{Provider: "filters", Epoch: csm.atomicReadCurrentEpoch()})
	gap := methodGapServedBy(t, csm, "eth_blockNumber", "session")

	csm.lock.RLock()
	busy := csm.pairing[gap]
	csm.lock.RUnlock()
	busy.Lock.Lock()
	spent := busy.UsedComputeUnits
	busy.UsedComputeUnits = busy.MaxComputeUnits
	busy.Lock.Unlock()

	sessions, err := methodGapGet(t, csm, "eth_getBlockByNumber", "session", "", GetSessionsOptions{})
	require.ErrorIs(t, err, SelectedProviderUnavailableError, "the gap node is busy, and the request is not served elsewhere")
	require.Empty(t, sessions)
	require.Equal(t, gap, gapPinProvider(t, csm, "session", 1), "the gap pin stays")

	busy.Lock.Lock()
	busy.UsedComputeUnits = spent
	busy.Lock.Unlock()
	require.Equal(t, gap, methodGapServedBy(t, csm, "eth_getBlockByNumber", "session"))
}

// A freed gap pin does not move a later gap pin's method. Slot 1 is free (its pin expired, or its node
// went out of rotation and the request it failed was lent a node instead of pinning one) while slot 2
// still names the eth_call node, g2 or g3: eth_call stays on slot 2's node, and slot 1 stays free for a
// method no gap pin's node can take. Ending the walk at the first free slot sent eth_call to whichever
// of g2 and g3 selection picked for slot 1.
func TestMethodGap_AFreedGapPinDoesNotMoveALaterGapPinsMethod(t *testing.T) {
	for i := range 20 {
		csm := lcCSM(t, []*ConsumerSessionsWithProvider{
			urlPickProvider("filters", methodsEndpoint(t, "http://127.0.0.1:1", "", "eth_newFilter", "eth_getFilterChanges")),
			urlPickProvider("g1", methodsEndpoint(t, "http://127.0.0.1:2", "", "eth_blockNumber")),
			urlPickProvider("g2", methodsEndpoint(t, "http://127.0.0.1:3", "", "eth_call")),
			urlPickProvider("g3", methodsEndpoint(t, "http://127.0.0.1:4", "", "eth_call")),
		}, nil)
		callNode := []string{"g2", "g3"}[i%2]
		csm.stickySessions.Set("session", &StickySession{Provider: "filters", Epoch: csm.atomicReadCurrentEpoch()})
		csm.stickySessions.Set(StickyLocalKey(StickyGapScope(StickyServiceScope("", nil), 2), "session"), &StickySession{Provider: callNode, Epoch: csm.atomicReadCurrentEpoch()})

		require.Equal(t, callNode, methodGapServedBy(t, csm, "eth_call", "session"), "session %d: eth_call keeps slot 2's node", i)
		require.Empty(t, gapPinProvider(t, csm, "session", 1), "session %d: slot 1 stays free", i)
		require.Equal(t, "g1", methodGapServedBy(t, csm, "eth_blockNumber", "session"), "session %d: a method no gap pin's node can take fills the free slot", i)
		require.Equal(t, "g1", gapPinProvider(t, csm, "session", 1))
		require.Equal(t, callNode, methodGapServedBy(t, csm, "eth_call", "session"), "session %d", i)
	}
}

// The same with --shared-state. Slot 1's claim expired (it was made an epoch before slot 2's, so it
// expires first) while slot 2's still names the eth_call node, g2 or g3. eth_call stays on slot 2's
// node, on a pod that holds a copy of the claim and on one that holds none, and slot 1 is claimed only
// for a method no gap claim's node can take. Proposing on the first free slot sent eth_call to
// whichever of g2 and g3 the proposal picked.
func TestMethodGap_AFreedGapClaimDoesNotMoveALaterGapClaimsMethod(t *testing.T) {
	providers := func(t *testing.T) []*ConsumerSessionsWithProvider {
		return []*ConsumerSessionsWithProvider{
			urlPickProvider("filters", methodsEndpoint(t, "http://127.0.0.1:1", "", "eth_newFilter", "eth_getFilterChanges")),
			urlPickProvider("g1", methodsEndpoint(t, "http://127.0.0.1:2", "", "eth_blockNumber")),
			urlPickProvider("g2", methodsEndpoint(t, "http://127.0.0.1:3", "", "eth_call")),
			urlPickProvider("g3", methodsEndpoint(t, "http://127.0.0.1:4", "", "eth_call")),
		}
	}
	scope := StickyServiceScope("", nil)
	for i := range 20 {
		store := newFakeSharedSticky()
		podA, podB := lcCSM(t, providers(t), nil), lcCSM(t, providers(t), nil)
		podA.SetSharedStickyStore(store, 15*time.Minute)
		podB.SetSharedStickyStore(store, 15*time.Minute)
		callNode := []string{"g2", "g3"}[i%2]
		store.claims[fleetClaimKey(podA, scope, "session")] = StickySession{Provider: "filters", Epoch: podA.atomicReadCurrentEpoch()}
		store.claims[fleetClaimKey(podA, StickyGapScope(scope, 2), "session")] = StickySession{Provider: callNode, Epoch: podA.atomicReadCurrentEpoch()}
		slot1 := fleetClaimKey(podA, StickyGapScope(scope, 1), "session")

		require.Equal(t, callNode, methodGapServedBy(t, podA, "eth_call", "session"), "run %d: eth_call keeps slot 2's node", i)
		require.Equal(t, callNode, methodGapServedBy(t, podA, "eth_call", "session"), "run %d: from this pod's copy of the claim", i)
		require.Equal(t, callNode, methodGapServedBy(t, podB, "eth_call", "session"), "run %d: and on a pod that holds no copy", i)
		_, claimed := store.claims[slot1]
		require.False(t, claimed, "run %d: slot 1 stays free", i)

		require.Equal(t, "g1", methodGapServedBy(t, podB, "eth_blockNumber", "session"), "run %d: a method no gap claim's node can take fills the free slot", i)
		require.Equal(t, "g1", store.claims[slot1].Provider)
		require.Equal(t, "g1", methodGapServedBy(t, podA, "eth_blockNumber", "session"), "run %d: the other pod adopts it", i)
		require.Equal(t, callNode, methodGapServedBy(t, podA, "eth_call", "session"), "run %d", i)
		require.Equal(t, callNode, methodGapServedBy(t, podB, "eth_call", "session"), "run %d", i)
	}
}

// ServedCollections lists each add-on and each extension a relay url of a primary serves, sorted. A
// websocket url answers no relay, so its add-ons are not listed.
func TestServedCollections_ListsTheRelayUrlsAddOnsAndExtensions(t *testing.T) {
	archive := methodsEndpoint(t, "http://127.0.0.1:1", "")
	archive.Extensions = map[string]struct{}{"archive": {}}
	debug := methodsEndpoint(t, "http://127.0.0.1:2", "")
	debug.Addons = map[string]struct{}{"debug": {}, "trace": {}}
	ws := methodsEndpoint(t, "ws://127.0.0.1:3", "")
	ws.Addons = map[string]struct{}{"wsonly": {}}
	csm := lcCSM(t, []*ConsumerSessionsWithProvider{urlPickProvider("p1", archive, ws), urlPickProvider("p2", debug)}, nil)

	require.Equal(t, []ServedCollection{{Addon: "debug"}, {Addon: "trace"}, {Extensions: []string{"archive"}}}, csm.ServedCollections())
}

// router-select-provider with router-select-provider-allow-retry next to router-stickiness: a selected
// provider with no url for the method is passed over, and the session's pin for the method decides, its
// gap pin here. The request is never served by whichever provider the pool would pick. A strict selection
// of that provider is refused.
func TestMethodGap_AnAllowRetrySelectionInAStickySessionFollowsTheSession(t *testing.T) {
	providers := append(gapFleet(t), urlPickProvider("callonly", methodsEndpoint(t, "http://127.0.0.1:5", "", "eth_call")))
	csm := lcCSM(t, providers, nil)
	csm.stickySessions.Set("session", &StickySession{Provider: "filters", Epoch: csm.atomicReadCurrentEpoch()})
	gap := methodGapServedBy(t, csm, "eth_blockNumber", "session")

	for range 10 {
		sessions, err := methodGapGet(t, csm, "eth_getBlockByNumber", "session", "callonly", GetSessionsOptions{SelectedProviderMayFailOver: true})
		require.NoError(t, err)
		require.Equal(t, gap, relayRouteProvider(t, sessions), "the session's gap pin takes the request")
	}
	_, err := methodGapGet(t, csm, "eth_getBlockByNumber", "session", "callonly", GetSessionsOptions{})
	require.ErrorIs(t, err, SelectedProviderUnavailableError, "a strict selection is refused")
}
