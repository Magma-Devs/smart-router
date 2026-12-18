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
	pin, ok := csm.stickySessions.Get("session")
	require.True(t, ok)
	require.Equal(t, "filters", pin.Provider, "the session keeps its pin")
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
	guardCounts := func(method string) int { return csm.CrossValidationCountsForRequest("", nil, method, ctx).Backups }
	require.Equal(t, 1, guardCounts("eth_getBalance"))
	require.Equal(t, 2, guardCounts("eth_call"))
	require.Equal(t, 2, guardCounts(""), "no method counts every backup")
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
	require.Equal(t, map[string]int{common.DefaultProviderGroup: 1}, csm.CrossValidationCountsForRequest("", nil, "eth_getBalance", ctx).PrimariesByGroup)
	require.Equal(t, map[string]int{common.DefaultProviderGroup: 1, "eu": 1}, csm.CrossValidationCountsForRequest("", nil, "eth_call", ctx).PrimariesByGroup)
}

// ProvidersLackingURLForMethod counts each primary with no url for the method under its cross-validation
// group, and one with no group label under the default group, as ProviderGroupAssignmentsInRotation counts it. The
// startup prediction subtracts these counts from that layout label by label (crossValidationShortfall),
// so an unlabelled provider counted under "" was never subtracted, and a policy that only the providers
// with a url for the method cannot meet went unpredicted.
func TestMethodGap_ProvidersLackingAUrlForTheMethodAreCountedByGroup(t *testing.T) {
	catchAll := urlPickProvider("catchall", methodsEndpoint(t, "http://127.0.0.1:1", ""))
	unlabelled := urlPickProvider("unlabelled", methodsEndpoint(t, "http://127.0.0.1:2", "", "eth_call"))
	labelled := urlPickProvider("labelled", methodsEndpoint(t, "http://127.0.0.1:3", "", "eth_call"))
	labelled.GroupLabel = "eu"
	callBackup := urlPickProvider("callbackup", methodsEndpoint(t, "http://127.0.0.1:4", "", "eth_call"))
	csm := lcCSM(t, []*ConsumerSessionsWithProvider{catchAll, unlabelled, labelled}, []*ConsumerSessionsWithProvider{callBackup})
	require.Equal(t, map[string][]string{common.DefaultProviderGroup: {"catchall", "unlabelled"}, "eu": {"labelled"}}, csm.ProviderGroupAssignmentsInRotation(),
		"premise: the layout counts an unlabelled provider under the default group")

	byGroup, backups := csm.ProvidersLackingURLForMethod("eth_getBalance", "", nil)
	require.Equal(t, map[string]int{common.DefaultProviderGroup: 1, "eu": 1}, byGroup)
	require.Equal(t, 1, backups)

	byGroup, backups = csm.ProvidersLackingURLForMethod("eth_call", "", nil)
	require.Empty(t, byGroup)
	require.Zero(t, backups)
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

// gapFleet is a pairing of a provider whose only url lists the filter methods, and three providers with
// no list. A session pinned to "filters" has every other method served by one of the three.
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

// A write in a sticky session, for a method the session's provider has no url for, goes to one provider
// that can take it, as every sticky write goes to one node. Nothing is pinned for it: the session keeps
// its pin or its claim, and no other pin or claim is made. That holds with and without --shared-state.
// With --shared-state the request was served as if it carried no sticky id, and the write was broadcast
// to every provider that could take it.
func TestMethodGap_AStickyWriteForAMethodItsProviderLacksGoesToOneNode(t *testing.T) {
	write := func(t *testing.T, csm *ConsumerSessionManager) string {
		t.Helper()
		root := ""
		sessions, err := csm.GetSessions(context.Background(), 4, 10, NewUsedProviders(nil), spectypes.LATEST_BLOCK, "", nil, common.CONSISTENCY_SELECT_ALL_PROVIDERS, 0, "session", "",
			GetSessionsOptions{InternalPath: &root, Method: "eth_sendRawTransaction"})
		require.NoError(t, err)
		require.Len(t, sessions, 1, "a sticky write goes to one node")
		return relayRouteProvider(t, sessions)
	}
	t.Run("pod-local", func(t *testing.T) {
		csm := lcCSM(t, gapFleet(t), nil)
		csm.stickySessions.Set("session", &StickySession{Provider: "filters", Epoch: csm.atomicReadCurrentEpoch()})
		for range 5 {
			require.NotEqual(t, "filters", write(t, csm), "the filters provider has no url for the write")
		}
		pin, ok := csm.stickySessions.Get("session")
		require.True(t, ok)
		require.Equal(t, "filters", pin.Provider, "the session keeps its pin")
		require.Equal(t, "filters", methodGapServedBy(t, csm, "eth_getFilterChanges", "session"))
	})
	t.Run("--shared-state", func(t *testing.T) {
		csm := lcCSM(t, gapFleet(t), nil)
		store := newFakeSharedSticky()
		csm.SetSharedStickyStore(store, 15*time.Minute)
		key := fleetClaimKey(csm, StickyServiceScope("", nil), "session")
		store.claims[key] = StickySession{Provider: "filters", Epoch: csm.atomicReadCurrentEpoch()}
		for range 5 {
			require.NotEqual(t, "filters", write(t, csm), "the filters provider has no url for the write")
		}
		require.Equal(t, map[string]StickySession{key: {Provider: "filters", Epoch: csm.atomicReadCurrentEpoch()}}, store.claims, "the claim stays, and no other claim is made")
		require.Zero(t, store.writes, "no claim is proposed")
		_, pinned := csm.stickySessions.Get("session")
		require.False(t, pinned, "the pod-local table holds no pin under the session's id")
		require.Equal(t, "filters", methodGapServedBy(t, csm, "eth_getFilterChanges", "session"))
	})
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
// provider with no url for the method is passed over, and the session decides. Its provider takes a
// method it serves; a method it has no url for goes to ordinary selection, and the session keeps its
// pin. The selected provider never takes the request. A strict selection of it is refused.
func TestMethodGap_AnAllowRetrySelectionInAStickySessionFollowsTheSession(t *testing.T) {
	providers := append(gapFleet(t), urlPickProvider("callonly", methodsEndpoint(t, "http://127.0.0.1:5", "", "eth_call")))
	csm := lcCSM(t, providers, nil)
	csm.stickySessions.Set("session", &StickySession{Provider: "filters", Epoch: csm.atomicReadCurrentEpoch()})

	for range 10 {
		sessions, err := methodGapGet(t, csm, "eth_getFilterChanges", "session", "callonly", GetSessionsOptions{SelectedProviderMayFailOver: true})
		require.NoError(t, err)
		require.Equal(t, "filters", relayRouteProvider(t, sessions), "the session's provider takes a method it serves")

		sessions, err = methodGapGet(t, csm, "eth_getBlockByNumber", "session", "callonly", GetSessionsOptions{SelectedProviderMayFailOver: true})
		require.NoError(t, err)
		require.NotContains(t, []string{"filters", "callonly"}, relayRouteProvider(t, sessions), "a provider with a url for the method takes it")
	}
	pin, ok := csm.stickySessions.Get("session")
	require.True(t, ok)
	require.Equal(t, "filters", pin.Provider, "the session keeps its pin")

	_, err := methodGapGet(t, csm, "eth_getBlockByNumber", "session", "callonly", GetSessionsOptions{})
	require.ErrorIs(t, err, SelectedProviderUnavailableError, "a strict selection is refused")
}
