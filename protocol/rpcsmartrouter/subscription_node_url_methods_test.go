package rpcsmartrouter

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// MAG-5678: a node url's `methods` list restricts subscriptions as it restricts relays (MAG-5667).
// A url whose list does not name the subscribe api never takes the subscription, and within one
// provider a url with no list gives the api up to a url that names it while that url is in rotation.

// subscribableURLs lists every url selection would place a subscription to method on, in the order
// it tries them: each pick is marked tried, as a failed attempt is (subscribeWithFailover).
func subscribableURLs(t *testing.T, endpoints *subscriptionEndpoints, clientKey, method string) []string {
	t.Helper()
	tried := map[string]struct{}{}
	var urls []string
	for {
		ep, err := endpoints.selectUntriedEndpoint(context.Background(), clientKey, method, tried)
		if err != nil {
			return urls
		}
		urls = append(urls, ep.Url)
		tried[ep.Url] = struct{}{}
	}
}

func TestSubscriptionSelection_ANodeURLsMethodsListRestrictsTheSubscribeAPI(t *testing.T) {
	const (
		subscribe = "eth_subscribe"
		other     = "eth_call"
	)
	// p1 has a url that names the subscribe api and one with no list; p2's one url is restricted to
	// another api; p3's one url has no list. The backup's url is restricted to another api too.
	p1Named := &common.NodeUrl{Url: "ws://p1-named", Methods: []string{subscribe}}
	p1Open := &common.NodeUrl{Url: "ws://p1-open"}
	p2Other := &common.NodeUrl{Url: "ws://p2-other", Methods: []string{other}}
	p3Open := &common.NodeUrl{Url: "ws://p3-open"}
	backupOther := &common.NodeUrl{Url: "ws://backup-other", Methods: []string{other}}
	names := map[string]string{
		p1Named.Url: "p1", p1Open.Url: "p1", p2Other.Url: "p2", p3Open.Url: "p3", backupOther.Url: "backup",
	}

	for _, tc := range []struct {
		name   string
		method string
		out    []string // urls out of rotation
		want   []string
	}{
		{
			name:   "the subscribe api goes to the url naming it and to other providers' urls with no list",
			method: subscribe,
			want:   []string{p1Named.Url, p3Open.Url},
		},
		{
			name:   "while the url naming it is out, its provider's url with no list takes it, before the lent url",
			method: subscribe,
			out:    []string{p1Named.Url},
			want:   []string{p1Open.Url, p3Open.Url, p1Named.Url},
		},
		{
			name:   "an api a url names goes there and to the urls with no list of the providers that name it nowhere",
			method: other,
			want:   []string{p1Open.Url, p2Other.Url, p3Open.Url, backupOther.Url},
		},
		{
			name:   "an api no url names goes only to the urls with no list",
			method: "eth_newPendingTransactionFilter",
			want:   []string{p1Open.Url, p3Open.Url},
		},
		{
			name:   "a subscription that resolved no api is not restricted",
			method: "",
			want:   []string{p1Named.Url, p1Open.Url, p2Other.Url, p3Open.Url, backupOther.Url},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			endpoints := newSubscriptionEndpoints("test", "exhausted", "ETH1",
				[]*common.NodeUrl{p1Named, p1Open, p2Other, p3Open}, []*common.NodeUrl{backupOther}, nil)
			endpoints.endpointNames.set(names)
			endpoints.SetURLLendRank(func(url string) int {
				if slices.Contains(tc.out, url) {
					return inRotationRank + 1
				}
				return inRotationRank
			})
			require.Equal(t, tc.want, subscribableURLs(t, &endpoints, "", tc.method))
		})
	}

	t.Run("a client's affinity to a url that may not take the api is passed over", func(t *testing.T) {
		endpoints := newSubscriptionEndpoints("test", "exhausted", "ETH1",
			[]*common.NodeUrl{p1Named, p1Open, p2Other, p3Open}, nil, nil)
		endpoints.endpointNames.set(names)
		for _, sticky := range []string{p1Open.Url, p2Other.Url} {
			endpoints.stickyStore.Set("client", &routersession.StickySession{Provider: sticky})
			selected, err := endpoints.selectEndpoint(context.Background(), "client", subscribe)
			require.NoError(t, err)
			require.Equal(t, p1Named.Url, selected.Url, "sticky on %s", sticky)
		}
	})

	t.Run("every url restricted to other apis: no endpoint, and the refusal names the list", func(t *testing.T) {
		endpoints := newSubscriptionEndpoints("test", "no endpoint left", "ETH1",
			[]*common.NodeUrl{p2Other}, []*common.NodeUrl{backupOther}, nil)
		endpoints.endpointNames.set(names)
		_, err := endpoints.selectEndpoint(context.Background(), "", subscribe)
		require.EqualError(t, err, "no endpoint may take eth_subscribe: the methods list of every url leaves it out",
			"nothing was tried, so the refusal does not say every endpoint is exhausted")
	})

	t.Run("no url at all: the exhausted sentence", func(t *testing.T) {
		endpoints := newSubscriptionEndpoints("test", "no endpoint left", "ETH1", nil, nil, nil)
		_, err := endpoints.selectEndpoint(context.Background(), "", subscribe)
		require.EqualError(t, err, "no endpoint left")
	})
}

// The real boot and a client's eth_subscribe through the WebSocket manager, as
// TestNodeUrlMethodsListPartitionsRelaysByMethod sends relays. primary-1's ws urls: one restricted
// to eth_call, one with no list. primary-2's: one that names eth_subscribe, one with no list. Every
// subscription goes to primary-1's url with no list or to primary-2's url that names it.
func TestBoot_ANodeURLsMethodsListRestrictsWebSocketSubscriptions(t *testing.T) {
	u := newFakeUpstreams(t)
	paths := map[string]string{
		"restricted to eth_call":  "/primary-1/ws-call/" + upArchive,
		"primary-1 with no list":  "/primary-1/ws-open/" + upArchive,
		"names eth_subscribe":     "/primary-2/ws-subscribe/" + upArchive,
		"primary-2 with no list":  "/primary-2/ws-open/" + upArchive,
		"primary-1's http (none)": "/primary-1/http/" + upArchive,
	}
	server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{
		{
			Name: "primary-1", ChainID: "ETH1", ApiInterface: "jsonrpc",
			NodeUrls: []common.NodeUrl{
				{Url: u.httpURL(paths["primary-1's http (none)"])},
				{Url: u.wsURL(paths["restricted to eth_call"]), Methods: []string{"eth_call"}},
				{Url: u.wsURL(paths["primary-1 with no list"])},
			},
		},
		{
			Name: "primary-2", ChainID: "ETH1", ApiInterface: "jsonrpc",
			NodeUrls: []common.NodeUrl{
				{Url: u.httpURL("/primary-2/http/" + upArchive)},
				{Url: u.wsURL(paths["names eth_subscribe"]), Methods: []string{"eth_subscribe"}},
				{Url: u.wsURL(paths["primary-2 with no list"])},
			},
		},
	}, nil, nil)
	manager, ok := server.wsSubscriptionManager.(*DirectWSSubscriptionManager)
	require.True(t, ok, "a chain with ws urls gets the direct WebSocket manager")

	subscribes := func(path string) int {
		count := 0
		for _, method := range u.methods("ws", path) {
			if method == "eth_subscribe" {
				count++
			}
		}
		return count
	}

	const total = 16
	for i := range total {
		// Each its own filter, so each opens its own upstream subscription rather than joining one.
		request := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"eth_subscribe","params":["logs",{"address":"0x%040x"}]}`, i+1, i+1)
		message, err := server.ParseRelay(context.Background(), "", request, http.MethodPost, relayEndNoCustomerID, "", nil)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, _, err = manager.StartSubscription(ctx, message, "dapp", "1.1.1.1", fmt.Sprintf("client-%d", i), nil)
		cancel()
		require.NoError(t, err, "subscribe %d", i)
	}

	require.Zero(t, subscribes(paths["restricted to eth_call"]), "a url restricted to eth_call never takes eth_subscribe")
	require.Zero(t, subscribes(paths["primary-2 with no list"]), "primary-2's url that names eth_subscribe takes it from primary-2's url with no list")
	require.Equal(t, total, subscribes(paths["primary-1 with no list"])+subscribes(paths["names eth_subscribe"]),
		"every subscription goes to primary-1's url with no list or to primary-2's url that names it")
}

// The gRPC manager reads the streaming api's name the same way. Three nodes, listed first-available
// order: one restricted to another api, then one with no list and one that names the streaming api,
// both of one provider. Every stream opens on the url that names it.
func TestGRPCSubscribe_ANodeURLsMethodsListRestrictsStreams(t *testing.T) {
	restricted, open, named := startRestoreUpstream(t), startRestoreUpstream(t), startRestoreUpstream(t)
	url := func(upstream *restoreUpstream, methods ...string) *common.NodeUrl {
		return &common.NodeUrl{Url: "grpc://" + upstream.addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true}, Methods: methods}
	}
	tier := []*common.NodeUrl{
		url(restricted, "cosmos.bank.v1beta1.Query/AllBalances"),
		url(open),
		url(named, streamingMethodPath),
	}
	config := DefaultGRPCStreamingConfig()
	config.ConnectionTimeout = grpcFailoverDialTimeout
	manager := NewDirectGRPCSubscriptionManager(nil, "SUI", spectypes.APIInterfaceGrpc, tier, nil, nil, config)
	t.Cleanup(manager.Stop)
	manager.SetEndpointNames(map[string]string{tier[0].Url: "provider-1", tier[1].Url: "provider-2", tier[2].Url: "provider-2"})
	for _, endpoint := range tier {
		pool, err := manager.getOrCreatePool(endpoint)
		require.NoError(t, err)
		pool.descriptors.cache.Store("grpc.reflection.v1.ServerReflection.ServerReflectionInfo", streamingMethodDescriptor(t))
	}

	const subscribes = 4
	require.Zero(t, grpcOpenFailoverSubscribes(t, manager, subscribes), "every stream opens")
	require.Eventually(t, func() bool { return named.totalOpened() == subscribes },
		5*time.Second, 10*time.Millisecond, "the url that names the streaming api opens every stream")
	require.Zero(t, restricted.totalOpened(), "a url restricted to another api never opens the stream")
	require.Zero(t, open.totalOpened(), "the provider's url with no list gives the api up to the url that names it")
}

// --- Displaced subscriptions (MAG-5405) --------------------------------------------------------

// newMethodsListWSNode is a WebSocket node that takes every subscription, with an upstream id of
// its own (digit, repeated).
func newMethodsListWSNode(t *testing.T, digit string) *mockSubscriptionServer {
	t.Helper()
	srv := newMockSubscriptionServer()
	srv.messageInterval = 20 * time.Millisecond
	srv.subscriptionID = "0x" + strings.Repeat(digit, 32)
	t.Cleanup(srv.Close)
	return srv
}

// newMethodsListWSHarness is the displacement harness over primary and backup nodes, each url with
// the methods list methods gives it, every url in rotation at first.
func newMethodsListWSHarness(t *testing.T, primary, backup []*mockSubscriptionServer, methods map[*mockSubscriptionServer][]string) *displacementHarness {
	t.Helper()
	urls := func(nodes []*mockSubscriptionServer) []*common.NodeUrl {
		out := make([]*common.NodeUrl, 0, len(nodes))
		for _, node := range nodes {
			out = append(out, &common.NodeUrl{Url: node.URL(), Methods: methods[node]})
		}
		return out
	}
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "ETH", "jsonrpc", urls(primary), urls(backup), nil, nil)
	t.Cleanup(manager.Close)
	h := &displacementHarness{releaseHarness: &releaseHarness{t: t, srv: primary[0], manager: manager}, first: primary[0]}
	h.ranks.Store(&map[string]int{})
	manager.SetURLLendRank(func(url string) int { return (*h.ranks.Load())[url] })
	return h
}

// A displaced subscription's replacement is placed by the selection a client's own subscribe uses,
// so it reads the methods list too. The url restricted to eth_call is in rotation and comes before
// the url with no list, and the replacement passes it.
func TestWSJoin_AReplacementNeverOpensOnAUrlWhoseMethodsListLeavesTheSubscribeOut(t *testing.T) {
	first, restricted, open := newMethodsListWSNode(t, "a"), newMethodsListWSNode(t, "b"), newMethodsListWSNode(t, "c")
	h := newMethodsListWSHarness(t, []*mockSubscriptionServer{first, restricted, open}, nil,
		map[*mockSubscriptionServer][]string{restricted: {"eth_call"}})

	client := h.subscribe("ws-first")
	t.Cleanup(client.disconnect)
	require.Equal(t, first.URL(), h.urlOfSubscriptionFor(client.clientKey))

	h.takeOutOfRotation(first)
	joiner := h.subscribe("ws-joiner")
	t.Cleanup(joiner.disconnect)
	require.Equal(t, first.URL(), h.urlOfSubscriptionFor(joiner.clientKey), "the arriving client joins the live subscription at once")

	h.awaitReplacementOn(open)
	require.Zero(t, subscribeCalls(restricted), "the url restricted to eth_call never takes eth_subscribe, a replacement's included")
	require.Equal(t, 1, subscribeCalls(open), "the replacement opens on the url with no list")
}

// A url whose methods list leaves the subscribe api out is no url selection places the
// subscription on, so it holds no replacement back. The primaries are the url that holds the
// subscription, then out of rotation, and a url restricted to eth_call; the backup's url has no
// list. A client arriving joins the live subscription at once, and the replacement opens on the
// backup, where selection places a new subscription. A further client joins it.
func TestWSJoin_AUrlWhoseMethodsListLeavesTheSubscribeOutHoldsNoReplacementBack(t *testing.T) {
	first, restricted, backup := newMethodsListWSNode(t, "a"), newMethodsListWSNode(t, "b"), newMethodsListWSNode(t, "c")
	h := newMethodsListWSHarness(t, []*mockSubscriptionServer{first, restricted}, []*mockSubscriptionServer{backup},
		map[*mockSubscriptionServer][]string{restricted: {"eth_call"}})

	client := h.subscribe("ws-first")
	t.Cleanup(client.disconnect)
	require.Equal(t, first.URL(), h.urlOfSubscriptionFor(client.clientKey))

	h.takeOutOfRotation(first)
	joiner := h.subscribe("ws-joiner")
	t.Cleanup(joiner.disconnect)
	require.Equal(t, first.URL(), h.urlOfSubscriptionFor(joiner.clientKey), "the arriving client joins the live subscription at once")

	h.awaitReplacementOn(backup)
	third := h.subscribe("ws-third")
	t.Cleanup(third.disconnect)
	require.Equal(t, backup.URL(), h.urlOfSubscriptionFor(third.clientKey), "a further client joins the replacement")
	require.Zero(t, subscribeCalls(restricted))
}

// While the only url that may take the subscription holds it, out of rotation, a url restricted to
// other methods in rotation displaces nothing: a client arriving joins the subscription as the one
// it would be placed on, and no replacement is tried.
func TestWSJoin_AUrlWhoseMethodsListLeavesTheSubscribeOutDisplacesNoSubscription(t *testing.T) {
	first, restricted := newMethodsListWSNode(t, "a"), newMethodsListWSNode(t, "b")
	h := newMethodsListWSHarness(t, []*mockSubscriptionServer{first, restricted}, nil,
		map[*mockSubscriptionServer][]string{restricted: {"eth_call"}})

	client := h.subscribe("ws-first")
	t.Cleanup(client.disconnect)
	h.takeOutOfRotation(first)

	joiner := h.subscribe("ws-joiner")
	t.Cleanup(joiner.disconnect)
	require.Equal(t, first.URL(), h.urlOfSubscriptionFor(joiner.clientKey))
	require.Equal(t, 1, h.joinableSubscriptionCount(), "the subscription is still the one a client arriving joins")
	require.Zero(t, subscribeCalls(restricted))
}

// newMethodsListGRPCManager is a gRPC manager over primary and backup, with the streaming method's
// descriptor in each endpoint's cache, so no subscribe asks reflection.
func newMethodsListGRPCManager(t *testing.T, primary, backup []*common.NodeUrl) (*DirectGRPCSubscriptionManager, *atomic.Pointer[map[string]int]) {
	t.Helper()
	config := DefaultGRPCStreamingConfig()
	config.ConnectionTimeout = grpcFailoverDialTimeout
	manager := NewDirectGRPCSubscriptionManager(nil, "SUI", spectypes.APIInterfaceGrpc, primary, backup, nil, config)
	t.Cleanup(manager.Stop)
	for _, endpoint := range slices.Concat(primary, backup) {
		pool, err := manager.getOrCreatePool(endpoint)
		require.NoError(t, err)
		pool.descriptors.cache.Store("grpc.reflection.v1.ServerReflection.ServerReflectionInfo", streamingMethodDescriptor(t))
	}
	ranks := &atomic.Pointer[map[string]int]{}
	ranks.Store(&map[string]int{})
	manager.SetURLLendRank(func(url string) int { return (*ranks.Load())[url] })
	return manager, ranks
}

func methodsListGRPCURL(upstream *restoreUpstream, methods ...string) *common.NodeUrl {
	return &common.NodeUrl{Url: "grpc://" + upstream.addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true}, Methods: methods}
}

// The gRPC manager's replacement reads the methods list as the WebSocket manager's does.
func TestGRPCJoin_AReplacementNeverOpensOnAUrlWhoseMethodsListLeavesTheStreamOut(t *testing.T) {
	first, restricted, open := startRestoreUpstream(t), startRestoreUpstream(t), startRestoreUpstream(t)
	tier := []*common.NodeUrl{
		methodsListGRPCURL(first),
		methodsListGRPCURL(restricted, "cosmos.bank.v1beta1.Query/AllBalances"),
		methodsListGRPCURL(open),
	}
	manager, ranks := newMethodsListGRPCManager(t, tier, nil)

	subscribeHostFrom(t, manager, "feed", "stream-1")
	require.Eventually(t, func() bool { return first.totalOpened() == 1 }, 5*time.Second, 10*time.Millisecond)

	ranks.Store(&map[string]int{tier[0].Url: 2})
	subscribeHostFrom(t, manager, "feed", "stream-2")
	require.Equal(t, tier[0].Url, grpcEndpointOfClient(manager, manager.ClientKey("dapp", "1.1.1.1", "stream-2")),
		"the arriving client joins the live stream at once")

	awaitGRPCReplacementOn(t, manager, tier[2].Url)
	require.Zero(t, restricted.totalOpened(), "the restricted url never opens the stream, a replacement's included")
}

// The gRPC half of TestWSJoin_AUrlWhoseMethodsListLeavesTheSubscribeOutHoldsNoReplacementBack.
func TestGRPCJoin_AUrlWhoseMethodsListLeavesTheStreamOutHoldsNoReplacementBack(t *testing.T) {
	first, restricted, backup := startRestoreUpstream(t), startRestoreUpstream(t), startRestoreUpstream(t)
	primary := []*common.NodeUrl{methodsListGRPCURL(first), methodsListGRPCURL(restricted, "cosmos.bank.v1beta1.Query/AllBalances")}
	backups := []*common.NodeUrl{methodsListGRPCURL(backup)}
	manager, ranks := newMethodsListGRPCManager(t, primary, backups)

	subscribeHostFrom(t, manager, "feed", "stream-1")
	require.Eventually(t, func() bool { return first.totalOpened() == 1 }, 5*time.Second, 10*time.Millisecond)

	ranks.Store(&map[string]int{primary[0].Url: 2})
	subscribeHostFrom(t, manager, "feed", "stream-2")
	require.Equal(t, primary[0].Url, grpcEndpointOfClient(manager, manager.ClientKey("dapp", "1.1.1.1", "stream-2")))

	awaitGRPCReplacementOn(t, manager, backups[0].Url)
	require.Zero(t, restricted.totalOpened())
}
