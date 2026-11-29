package routersession

import (
	"context"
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
	sessions, _ := csm.GetSessions(context.Background(), 1, 10, NewUsedProviders(nil), spectypes.LATEST_BLOCK, "", []*spectypes.Extension{{Name: "archive"}}, common.NO_STATE, 0, "session", "",
		GetSessionsOptions{InternalPath: &root, Method: "eth_getBalance"})
	require.NotContains(t, sessions, "second", "methods lists do not move the session")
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
