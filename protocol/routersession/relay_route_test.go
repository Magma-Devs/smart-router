package routersession

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// MAG-5667: a node url's `methods` list restricts it to the apis it names, and an api a url names
// goes only to the urls that name it while one of them is usable, as the chain router routes them
// (chainlib/chain_router.go).

func methodsEndpoint(t *testing.T, url, internalPath string, methods ...string) *Endpoint {
	t.Helper()
	endpoint := urlPickEndpoint(t, url, internalPath)
	if len(methods) > 0 {
		endpoint.Methods = map[string]struct{}{}
		for _, method := range methods {
			endpoint.Methods[method] = struct{}{}
		}
	}
	return endpoint
}

// switchOff takes an endpoint out of rotation the way relay failures do.
func switchOff(t *testing.T, endpoint *Endpoint) {
	t.Helper()
	for i := uint64(0); i < MaxConsecutiveConnectionAttempts; i++ {
		endpoint.MarkUnhealthy(EndpointDisableUnreachable)
	}
	require.False(t, endpoint.IsEnabled())
}

// pickedURLs is every url the walk would hand out for one request of this route, in pick order.
func pickedURLs(t *testing.T, cswp *ConsumerSessionsWithProvider, route *RelayRoute) []string {
	t.Helper()
	connected, endpoints, _, err := cswp.fetchEndpointConnectionFromConsumerSessionWithProvider(context.Background(), endpointPickSkipDisabled, true, "", nil, route, nil)
	require.NoError(t, err)
	if !connected {
		return nil
	}
	urls := make([]string, 0, len(endpoints))
	for _, endpoint := range endpoints {
		urls = append(urls, endpoint.endpoint.NetworkAddress)
	}
	return urls
}

func TestRelayRoute_MethodsListPartitionsTheProvidersUrls(t *testing.T) {
	const a, b, c = "https://a.example", "https://b.example", "https://c.example"
	root := ""
	method := func(name string) *RelayRoute { return newRelayRoute(&root, name) }
	provider := urlPickProvider("p",
		methodsEndpoint(t, a, ""),
		methodsEndpoint(t, b, "", "eth_call"),
		methodsEndpoint(t, c, "", "eth_call"),
	)

	require.Equal(t, []string{b, c}, pickedURLs(t, provider, method("eth_call")), "a method a url names goes only to the urls that name it")
	require.Equal(t, []string{b, c}, provider.relayURLs("", nil, method("eth_call")), "the rate-limit read counts the same urls")
	for _, other := range []string{"eth_getBalance", "eth_getCode", "eth_getTransactionCount"} {
		require.Equal(t, []string{a}, pickedURLs(t, provider, method(other)), "%s stays off the urls restricted to eth_call", other)
		require.Equal(t, []string{a}, provider.relayURLs("", nil, method(other)))
	}
	require.Equal(t, []string{a, b, c}, pickedURLs(t, provider, nil), "a probe has no method and keeps every url")
}

// Config order does not matter: MAG-5587's run 4 listed the eth_call url first.
func TestRelayRoute_MethodUrlListedFirstStillTakesOnlyItsMethods(t *testing.T) {
	const a, b = "https://a.example", "https://b.example"
	root := ""
	provider := urlPickProvider("p", methodsEndpoint(t, b, "", "eth_call"), methodsEndpoint(t, a, ""))

	require.Equal(t, []string{a}, pickedURLs(t, provider, newRelayRoute(&root, "eth_getBalance")))
	require.Equal(t, []string{b}, pickedURLs(t, provider, newRelayRoute(&root, "eth_call")))
}

// A url's list claims its methods on its own path only, as a method route is keyed by path in the
// chain router: on another path the method goes to that path's urls.
func TestRelayRoute_MethodClaimIsPerPath(t *testing.T) {
	const v2, v3, v3Call = "https://ton.example/v2", "https://ton.example/v3", "https://call.example/v3"
	provider := urlPickProvider("ton",
		methodsEndpoint(t, v2, "/v2"),
		methodsEndpoint(t, v3, "/v3"),
		methodsEndpoint(t, v3Call, "/v3", "runGetMethod"),
	)
	p2, p3 := "/v2", "/v3"

	require.Equal(t, []string{v2}, pickedURLs(t, provider, newRelayRoute(&p2, "runGetMethod")), "no /v2 url names it, so /v2's catch-all takes it")
	require.Equal(t, []string{v3Call}, pickedURLs(t, provider, newRelayRoute(&p3, "runGetMethod")))
	require.Equal(t, []string{v3}, pickedURLs(t, provider, newRelayRoute(&p3, "getAccount")))
}

// A provider whose every url names other methods has nothing for this one: it is passed over, as
// one without the request's add-on is.
func TestRelayRoute_NoUrlForTheMethodPassesTheProviderOver(t *testing.T) {
	root := ""
	provider := urlPickProvider("p", methodsEndpoint(t, "https://b.example", "", "eth_call"))

	require.Empty(t, pickedURLs(t, provider, newRelayRoute(&root, "eth_getBalance")))
	require.Empty(t, provider.relayURLs("", nil, newRelayRoute(&root, "eth_getBalance")))
}

// While every url that names a method is switched off, the catch-all takes the method rather than
// the provider being passed over for it, and the switched-off url still takes nothing else. Once
// it is back, the method returns to it.
func TestRelayRoute_SwitchedOffMethodUrlLeavesItsMethodToTheCatchAll(t *testing.T) {
	const a, b, c = "https://a.example", "https://b.example", "https://c.example"
	root := ""
	callB, callC := methodsEndpoint(t, b, "", "eth_call"), methodsEndpoint(t, c, "", "eth_call")
	provider := urlPickProvider("p", methodsEndpoint(t, a, ""), callB, callC)

	switchOff(t, callB)
	require.Equal(t, []string{c}, pickedURLs(t, provider, newRelayRoute(&root, "eth_call")), "one url naming it is still usable")
	switchOff(t, callC)
	require.Equal(t, []string{a}, pickedURLs(t, provider, newRelayRoute(&root, "eth_call")), "none is: the catch-all answers")
	require.Equal(t, []string{a}, provider.relayURLs("", nil, newRelayRoute(&root, "eth_call")))
	require.Equal(t, []string{a}, pickedURLs(t, provider, newRelayRoute(&root, "eth_getBalance")))

	require.True(t, callB.ResetHealth())
	require.Equal(t, []string{b}, pickedURLs(t, provider, newRelayRoute(&root, "eth_call")))
}

// relayRouteGet asks GetSessions for one session of method on the root collection, as a relay does,
// with the request's stickiness.
func relayRouteGet(t *testing.T, csm *ConsumerSessionManager, method, stickiness string) (ConsumerSessionsMap, error) {
	t.Helper()
	root := ""
	return csm.GetSessions(context.Background(), 1, 10, NewUsedProviders(nil), spectypes.LATEST_BLOCK, "", nil, common.NO_STATE, 0, stickiness, "",
		GetSessionsOptions{InternalPath: &root, Method: method})
}

// relayRouteProvider is the provider the only session in sessions was handed.
func relayRouteProvider(t *testing.T, sessions ConsumerSessionsMap) string {
	t.Helper()
	require.Len(t, sessions, 1)
	for address := range sessions {
		return address
	}
	return ""
}

// A provider whose every url for a method is out stays in rotation through a url restricted to other
// methods, so normal selection passes it over and nothing blocks it. For the request it is out of
// rotation, so the last chance lends it its url for the method, through GetSessions (787-1). Before,
// the request ended in "No pairings available" and no url was asked.
func TestRelayRoute_LastChanceLendsAProviderWhoseUrlsForTheMethodAreOut(t *testing.T) {
	const a, b, c = "http://127.0.0.1:1", "http://127.0.0.1:2", "http://127.0.0.1:3"
	t.Run("the catch-all is off and another url names other methods", func(t *testing.T) {
		catchAll := methodsEndpoint(t, a, "")
		provider := urlPickProvider("primary", catchAll, methodsEndpoint(t, b, "", "eth_call"))
		csm := lcCSM(t, []*ConsumerSessionsWithProvider{provider}, nil)
		switchOff(t, catchAll)

		sessions, err := relayRouteGet(t, csm, "eth_getBalance", "")
		require.NoError(t, err)
		require.Equal(t, a, lcServedURL(t, sessions), "the catch-all is lent: the eth_call url never takes eth_getBalance")
		require.False(t, catchAll.IsEnabled(), "lending does not switch it back on")
	})
	t.Run("the only url naming the method is off, beside a url for another method", func(t *testing.T) {
		callB := methodsEndpoint(t, b, "", "eth_call")
		provider := urlPickProvider("primary", callB, methodsEndpoint(t, c, "", "eth_getBalance"))
		csm := lcCSM(t, []*ConsumerSessionsWithProvider{provider}, nil)
		switchOff(t, callB)

		sessions, err := relayRouteGet(t, csm, "eth_call", "")
		require.NoError(t, err)
		require.Equal(t, b, lcServedURL(t, sessions), "the eth_getBalance url is never lent an eth_call")
	})
}

// A sticky session on a provider whose every url for the method is out moves, as one on a blocked
// provider does (787-1). The provider stays a valid address, so the pin was kept and every request
// of that method on the session failed, with a healthy second provider beside it.
func TestRelayRoute_StickySessionOnAProviderWhoseUrlsForTheMethodAreOutMoves(t *testing.T) {
	catchAll := methodsEndpoint(t, "http://127.0.0.1:1", "")
	first := urlPickProvider("first", catchAll, methodsEndpoint(t, "http://127.0.0.1:2", "", "eth_call"))
	second := urlPickProvider("second", methodsEndpoint(t, "http://127.0.0.1:3", ""))
	csm := lcCSM(t, []*ConsumerSessionsWithProvider{first, second}, nil)
	switchOff(t, catchAll)
	csm.stickySessions.Set("session", &StickySession{Provider: "first", Epoch: csm.atomicReadCurrentEpoch()})

	sessions, err := relayRouteGet(t, csm, "eth_getBalance", "session")
	require.NoError(t, err)
	require.Equal(t, "second", relayRouteProvider(t, sessions))
	pin, ok := csm.stickySessions.Get("session")
	require.True(t, ok)
	require.Equal(t, "second", pin.Provider, "the session is pinned to the provider that served it")
}

// A sticky session on a provider with no url for the method in its configuration keeps its pin, and
// the request is served by a provider that can take it (MAG-5857). The session's node never answers
// that method, so the request cannot be its node's; moving the session instead would send its next
// request for a method its node does serve to a node that does not hold its state. A strict
// router-select-provider pin on that provider is refused as unavailable.
func TestRelayRoute_StickySessionOnAProviderWithNoUrlForTheMethodKeepsItsPin(t *testing.T) {
	catchAllOnly := urlPickProvider("catchall", methodsEndpoint(t, "http://127.0.0.1:1", ""))
	callOnly := urlPickProvider("callonly", methodsEndpoint(t, "http://127.0.0.1:2", "", "eth_call"))
	csm := lcCSM(t, []*ConsumerSessionsWithProvider{catchAllOnly, callOnly}, nil)
	csm.stickySessions.Set("session", &StickySession{Provider: "callonly", Epoch: csm.atomicReadCurrentEpoch()})

	for range 3 {
		sessions, err := relayRouteGet(t, csm, "eth_getBalance", "session")
		require.NoError(t, err)
		require.Equal(t, "catchall", relayRouteProvider(t, sessions), "the method goes to a provider that can take it")
		pin, ok := csm.stickySessions.Get("session")
		require.True(t, ok)
		require.Equal(t, "callonly", pin.Provider, "the session keeps its provider")
	}
	sessions, err := relayRouteGet(t, csm, "eth_call", "session")
	require.NoError(t, err)
	require.Equal(t, "callonly", relayRouteProvider(t, sessions), "a method the session's provider serves still goes to it")

	root := ""
	_, err = csm.GetSessions(context.Background(), 1, 10, NewUsedProviders(nil), spectypes.LATEST_BLOCK, "", nil, common.NO_STATE, 0, "", "callonly",
		GetSessionsOptions{InternalPath: &root, Method: "eth_getBalance"})
	require.ErrorIs(t, err, SelectedProviderUnavailableError, "a strict router-select-provider pin on it is refused as unavailable")
}

// The rate-limit hold-off reads the urls that can take the method (MAG-4732): a held eth_call url
// holds the provider for eth_call, and leaves it free for every other method.
func TestRelayRoute_HoldoffReadsTheMethodsUrls(t *testing.T) {
	const a, b = "https://a.example", "https://b.example"
	reg, _ := urlPickRegistry()
	csm := urlPickCSM(reg, "ETH1", "jsonrpc", urlPickProvider("p", methodsEndpoint(t, a, ""), methodsEndpoint(t, b, "", "eth_call")))
	reg.RecordRateLimit(csm.holdoffKey("p"), b, time.Minute)
	root := ""

	_, held := csm.providerHeldOff("p", "", nil, newRelayRoute(&root, "eth_call"))
	require.True(t, held, "the only url for eth_call is held")
	_, held = csm.providerHeldOff("p", "", nil, newRelayRoute(&root, "eth_getBalance"))
	require.False(t, held, "eth_getBalance goes to a, which never answered 429")
}

// A fleet-wide sticky claim is proposed only on a provider that can take the request's method now:
// not on one whose every url for the method is out (787-1), nor on one with no url for it (787-2).
// Claimed, either would pin the session on every replica to a provider that fails the method.
func TestRelayRoute_StickyClaimSkipsAProviderThatCannotTakeTheMethod(t *testing.T) {
	catchAll := methodsEndpoint(t, "http://127.0.0.1:1", "")
	urlsOut := urlPickProvider("urlsout", catchAll, methodsEndpoint(t, "http://127.0.0.1:2", "", "eth_call"))
	callOnly := urlPickProvider("callonly", methodsEndpoint(t, "http://127.0.0.1:3", "", "eth_call"))
	healthy := urlPickProvider("healthy", methodsEndpoint(t, "http://127.0.0.1:4", ""))
	csm := lcCSM(t, []*ConsumerSessionsWithProvider{urlsOut, callOnly, healthy}, nil)
	switchOff(t, catchAll)
	root := ""

	for range 20 {
		candidate, err := csm.stickyCandidate(context.Background(), 10, spectypes.LATEST_BLOCK, "", nil, newRelayRoute(&root, "eth_getBalance"), common.NO_STATE)
		require.NoError(t, err)
		require.Equal(t, "healthy", candidate)
	}
}
