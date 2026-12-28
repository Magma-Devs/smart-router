package rpcsmartrouter

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	specutils "github.com/magma-Devs/smart-router/utils/keeper"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// MAG-6837: smartrouter_route_urls, how many urls each route has in rotation and on fallback.

// routeTestParser is ETH1's JSON-RPC parser with every add-on and extension of the spec allowed, as
// boot allows the ones the configuration names. With paths, the base collection is served on each of
// them too, as on a chain with versioned paths.
func routeTestParser(t *testing.T, paths ...string) chainlib.ChainParser {
	t.Helper()
	spec, err := specutils.GetSpecFromLocalDirs([]string{"../../specs/"}, "ETH1")
	require.NoError(t, err)
	base := slices.IndexFunc(spec.ApiCollections, func(c *spectypes.ApiCollection) bool { return c.CollectionData.AddOn == "" })
	for _, path := range paths {
		versioned := *spec.ApiCollections[base]
		versioned.CollectionData.InternalPath = path
		versioned.ParseDirectives = nil
		spec.ApiCollections = append(spec.ApiCollections, &versioned)
	}
	parser, err := chainlib.NewChainParser("jsonrpc")
	require.NoError(t, err)
	parser.SetSpec(spec)
	require.NoError(t, parser.SetPolicy(staticPolicy{
		addons: []string{"", "debug", "trace", "bundler"}, extensions: []string{"archive"}, apiInterface: "jsonrpc",
	}, "ETH1", "jsonrpc"))
	return parser
}

func routeTestProvider(name string, urls ...common.NodeUrl) *routersession.RPCStaticProviderEndpoint {
	return &routersession.RPCStaticProviderEndpoint{Name: name, ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: urls}
}

// liveURL is the endpoint the session build makes of a url verification admitted in full.
func liveURL(provider string, url common.NodeUrl) *routersession.EndpointWithDirectConnection {
	live := ep(url.Url, provider, true)
	live.Endpoint.InternalPath = url.InternalPath
	live.Endpoint.StandaloneAddons = url.StandaloneAddons
	live.Endpoint.Methods = nodeUrlMethods(url)
	live.Endpoint.Addons = map[string]struct{}{}
	for _, addon := range url.Addons {
		live.Endpoint.Addons[addon] = struct{}{}
	}
	return live
}

func neverHeldOff(string, string) bool { return false }

// countsOf is countRouteURLs over the providers' own configuration.
func countsOf(t *testing.T, providers []*routersession.RPCStaticProviderEndpoint, endpoints []*routersession.EndpointWithDirectConnection) map[string]metrics.RouteURLs {
	t.Helper()
	return countRouteURLs(configuredRoutes(providers, routeTestParser(t)), endpoints, neverHeldOff)
}

func TestRouteURLs_ARoutePerAddOnAndInternalPath(t *testing.T) {
	providers := []*routersession.RPCStaticProviderEndpoint{
		routeTestProvider("a",
			common.NodeUrl{Url: "https://a.example", Addons: []string{"archive", "debug"}},
			common.NodeUrl{Url: "https://a.example/v3", InternalPath: "/v3"}),
		routeTestProvider("b", common.NodeUrl{Url: "https://b.example"}),
	}
	endpoints := []*routersession.EndpointWithDirectConnection{
		liveURL("a", providers[0].NodeUrls[0]), liveURL("a", providers[0].NodeUrls[1]), liveURL("b", providers[1].NodeUrls[0]),
	}
	require.Equal(t, map[string]metrics.RouteURLs{
		"-/-":       {InRotation: 2},
		"archive/-": {InRotation: 1},
		"debug/-":   {InRotation: 1},
		"-/v3":      {InRotation: 1},
	}, countsOf(t, providers, endpoints))
}

// A url that declares no internal path serves each path of the spec at a url the router derives, and
// each is a route of its own.
func TestRouteURLs_PathsTheSpecNames(t *testing.T) {
	providers := []*routersession.RPCStaticProviderEndpoint{routeTestProvider("a", common.NodeUrl{Url: "https://a.example", Addons: []string{"archive"}})}
	parser := routeTestParser(t, "/v2", "/v3")
	var endpoints []*routersession.EndpointWithDirectConnection
	for _, url := range dialedNodeUrls(providers[0].NodeUrls, parser, "jsonrpc") {
		endpoints = append(endpoints, liveURL("a", url))
	}
	require.Len(t, endpoints, 3)
	endpoints[2].Endpoint.AddStateReason(routersession.EndpointDisableHeadStalled, time.Now(), 0)
	require.Equal(t, "/v3", endpoints[2].Endpoint.InternalPath)

	require.Equal(t, map[string]metrics.RouteURLs{
		"-/-": {InRotation: 1}, "archive/-": {InRotation: 1},
		"-/v2": {InRotation: 1}, "archive/v2": {InRotation: 1},
		"-/v3": {Fallback: 1}, "archive/v3": {Fallback: 1},
	}, countRouteURLs(configuredRoutes(providers, parser), endpoints, neverHeldOff))
}

// A route whose every url verification refused has no endpoint at all. It reads 0 in both states: it
// must not vanish, which an alert cannot tell from a route nobody configured.
func TestRouteURLs_ARouteNoURLServesReadsZero(t *testing.T) {
	providers := []*routersession.RPCStaticProviderEndpoint{routeTestProvider("a", common.NodeUrl{Url: "https://a.example", Addons: []string{"archive"}})}

	require.Equal(t, map[string]metrics.RouteURLs{"-/-": {}, "archive/-": {}}, countsOf(t, providers, nil), "the provider was refused")

	// Admitted without its archive.
	live := liveURL("a", common.NodeUrl{Url: "https://a.example"})
	require.Equal(t, map[string]metrics.RouteURLs{"-/-": {InRotation: 1}, "archive/-": {}},
		countsOf(t, providers, []*routersession.EndpointWithDirectConnection{live}))
}

// A url out for any reason is still asked when its route has no other, so it is on fallback.
func TestRouteURLs_AURLOutOfRotationIsOnFallback(t *testing.T) {
	providers := []*routersession.RPCStaticProviderEndpoint{routeTestProvider("a", common.NodeUrl{Url: "https://a.example"}, common.NodeUrl{Url: "https://b.example"})}
	for _, reason := range []routersession.EndpointDisableReason{
		routersession.EndpointDisableUnreachable, routersession.EndpointDisableNodeError, routersession.EndpointDisableAccessRefused,
		routersession.EndpointDisableHeadStalled, routersession.EndpointDisableVerificationInconclusive,
	} {
		t.Run(string(reason), func(t *testing.T) {
			endpoints := []*routersession.EndpointWithDirectConnection{liveURL("a", providers[0].NodeUrls[0]), liveURL("a", providers[0].NodeUrls[1])}
			for i, want := range []metrics.RouteURLs{{InRotation: 1, Fallback: 1}, {Fallback: 2}} {
				switch reason {
				case routersession.EndpointDisableHeadStalled, routersession.EndpointDisableVerificationInconclusive:
					endpoints[i].Endpoint.AddStateReason(reason, time.Now(), 0)
				default:
					disableForTest(t, endpoints[i].Endpoint, reason)
				}
				require.Equal(t, map[string]metrics.RouteURLs{"-/-": want}, countsOf(t, providers, endpoints))
			}
		})
	}
}

// A pause after a relay's rate limit takes the url out of rotation. A poll's rate limit does not:
// relays still go to the url.
func TestRouteURLs_AURLPausedAfterARateLimitIsOnFallback(t *testing.T) {
	registry := withFreshRelayHoldoff(t)
	providers := []*routersession.RPCStaticProviderEndpoint{routeTestProvider("a", common.NodeUrl{Url: "https://a.example"})}
	live := liveURL("a", providers[0].NodeUrls[0])
	routes := configuredRoutes(providers, routeTestParser(t))
	count := func() metrics.RouteURLs {
		return countRouteURLs(routes, []*routersession.EndpointWithDirectConnection{live}, relayHoldoff().HeldOff)["-/-"]
	}

	registry.RecordRateLimit(live.Endpoint.NetworkAddress, live.Endpoint.NetworkAddress, time.Minute) // as a poll records it
	require.False(t, registry.URLReadyAt(live.HoldoffKey, live.Endpoint.NetworkAddress).IsZero())
	require.Equal(t, metrics.RouteURLs{InRotation: 1}, count())

	registry.RecordRateLimit(live.HoldoffKey, live.Endpoint.NetworkAddress, time.Minute)
	require.Equal(t, metrics.RouteURLs{Fallback: 1}, count())
}

// One url under two providers, or listed twice by one, is one url. It is in rotation while any of
// its entries is.
func TestRouteURLs_AURLListedMoreThanOnceCountsOnce(t *testing.T) {
	shared := common.NodeUrl{Url: "https://shared.example"}
	archive := common.NodeUrl{Url: "https://shared.example", Addons: []string{"archive"}}
	providers := []*routersession.RPCStaticProviderEndpoint{routeTestProvider("a", shared, archive), routeTestProvider("b", shared)}
	endpoints := []*routersession.EndpointWithDirectConnection{liveURL("a", shared), liveURL("a", archive), liveURL("b", shared)}
	require.Equal(t, map[string]metrics.RouteURLs{"-/-": {InRotation: 1}, "archive/-": {InRotation: 1}}, countsOf(t, providers, endpoints))

	disableForTest(t, endpoints[1].Endpoint, routersession.EndpointDisableNodeError)
	require.Equal(t, map[string]metrics.RouteURLs{"-/-": {InRotation: 1}, "archive/-": {Fallback: 1}}, countsOf(t, providers, endpoints))

	disableForTest(t, endpoints[2].Endpoint, routersession.EndpointDisableNodeError)
	require.Equal(t, map[string]metrics.RouteURLs{"-/-": {InRotation: 1}, "archive/-": {Fallback: 1}}, countsOf(t, providers, endpoints), "a's first entry still serves")

	disableForTest(t, endpoints[0].Endpoint, routersession.EndpointDisableNodeError)
	require.Equal(t, map[string]metrics.RouteURLs{"-/-": {Fallback: 1}, "archive/-": {Fallback: 1}}, countsOf(t, providers, endpoints))
}

// What gives no route: a ws/wss url, which takes no relay, an add-on name the spec does not define,
// and the base collection of a url that serves only its add-ons.
func TestRouteURLs_WhatGivesNoRoute(t *testing.T) {
	labels := func(url common.NodeUrl) []string {
		var got []string
		for _, route := range configuredRoutes([]*routersession.RPCStaticProviderEndpoint{routeTestProvider("a", url)}, routeTestParser(t)) {
			got = append(got, route.label)
		}
		slices.Sort(got)
		return got
	}
	require.Empty(t, labels(common.NodeUrl{Url: "wss://a.example", Addons: []string{"archive"}}))
	require.Equal(t, []string{"-/-"}, labels(common.NodeUrl{Url: "https://a.example", Addons: []string{"no-such-addon"}}))
	require.Equal(t, []string{"bundler/-"}, labels(common.NodeUrl{Url: "https://a.example", Addons: []string{"bundler"}, StandaloneAddons: true}))
	require.Empty(t, labels(common.NodeUrl{Url: "https://a.example", Addons: []string{"no-such-addon"}, StandaloneAddons: true}))
	// archive is an extension, not a collection of its own, so this url serves the base collection.
	require.Equal(t, []string{"-/-", "archive/-"}, labels(common.NodeUrl{Url: "https://a.example", Addons: []string{"archive"}, StandaloneAddons: true}))
	// A path an operator declared with the url's key in it.
	key := "9f8e7d6c5b4a39281706f5e4d3c2b1a0"
	require.Equal(t, []string{"-/redacted"}, labels(common.NodeUrl{Url: "https://a.example/" + key + "/v3", InternalPath: "/" + key + "/v3"}))
}

// A url that serves only its add-ons takes no base request, so it does not keep the base route up.
func TestRouteURLs_AStandaloneURLIsNotOnTheBaseRoute(t *testing.T) {
	bundler := common.NodeUrl{Url: "https://bundler.example", Addons: []string{"bundler"}, StandaloneAddons: true}
	base := common.NodeUrl{Url: "https://base.example"}
	endpoints := []*routersession.EndpointWithDirectConnection{liveURL("a", bundler), liveURL("a", base)}
	disableForTest(t, endpoints[1].Endpoint, routersession.EndpointDisableUnreachable)
	require.Equal(t, map[string]metrics.RouteURLs{"-/-": {Fallback: 1}, "bundler/-": {InRotation: 1}},
		countsOf(t, []*routersession.RPCStaticProviderEndpoint{routeTestProvider("a", bundler, base)}, endpoints))
}

func TestRouteURLs_AWebsocketEndpointIsNotCounted(t *testing.T) {
	conn, err := routersession.NewDirectRPCConnection(context.Background(), common.NodeUrl{Url: "wss://a.example"}, 5, "jsonrpc")
	require.NoError(t, err)
	wss := liveURL("a", common.NodeUrl{Url: "wss://a.example"})
	wss.Endpoint.DirectConnections = []routersession.DirectRPCConnection{conn}
	providers := []*routersession.RPCStaticProviderEndpoint{routeTestProvider("a", common.NodeUrl{Url: "wss://a.example"}, common.NodeUrl{Url: "https://a.example"})}
	require.Equal(t, map[string]metrics.RouteURLs{"-/-": {}}, countsOf(t, providers, []*routersession.EndpointWithDirectConnection{wss}))
}

// A url with a `methods` list takes only those methods, so it does not keep the route up when the
// url that takes the rest is out. It counts where no url takes the rest.
func TestRouteURLs_AURLWithAMethodsList(t *testing.T) {
	listed := common.NodeUrl{Url: "https://listed.example", Methods: []string{"eth_sendRawTransaction"}}
	full := common.NodeUrl{Url: "https://full.example"}
	endpoints := []*routersession.EndpointWithDirectConnection{liveURL("a", listed), liveURL("a", full)}
	disableForTest(t, endpoints[1].Endpoint, routersession.EndpointDisableUnreachable)
	require.Equal(t, map[string]metrics.RouteURLs{"-/-": {Fallback: 1}},
		countsOf(t, []*routersession.RPCStaticProviderEndpoint{routeTestProvider("a", listed, full)}, endpoints))
	require.Equal(t, map[string]metrics.RouteURLs{"-/-": {InRotation: 1}},
		countsOf(t, []*routersession.RPCStaticProviderEndpoint{routeTestProvider("a", listed)}, endpoints[:1]))
}

// routeSeries reads smartrouter_route_urls for ETH1's routes, as "<route> <state>" to value. Only the
// routes named: the default registry keeps what other tests' routers published.
func routeSeries(t *testing.T, routes ...string) map[string]float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	out := map[string]float64{}
	for _, f := range families {
		if f.GetName() != "smartrouter_route_urls" {
			continue
		}
		for _, series := range f.GetMetric() {
			labels := map[string]string{}
			for _, label := range series.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["spec"] == "ETH1" && labels["apiInterface"] == "jsonrpc" && slices.Contains(routes, labels["route"]) {
				out[labels["route"]+" "+labels["state"]] = series.GetGauge().GetValue()
			}
		}
	}
	return out
}

// A router booted as the binary boots it, with a primary whose archive the archive check refuses and
// a backup that alone has debug. Its own probe loop publishes the archive route at 0, though no
// endpoint has it, the debug route, though no primary names it, and counts the backup with the
// primary on the base route. Holding both urls takes the base route to fallback; the primary coming
// back takes it off again.
func TestRouteURLs_ABootedRouterPublishesThem(t *testing.T) {
	prevCadence := routersession.ProbeLoopInterval
	routersession.ProbeLoopInterval = 50 * time.Millisecond
	t.Cleanup(func() { routersession.ProbeLoopInterval = prevCadence })
	u := newFakeUpstreams(t)
	_, server := bootEndpointRouter(t, "ETH1", "jsonrpc", "../../specs/ethereum.json",
		[]*routersession.RPCStaticProviderEndpoint{routeTestProvider("primary-1", common.NodeUrl{Url: u.httpURL("/primary/" + upPruned), Addons: []string{"archive"}})},
		[]*routersession.RPCStaticProviderEndpoint{routeTestProvider("backup-1", common.NodeUrl{Url: u.httpURL("/backup/" + upPrunedDebug), Addons: []string{"debug"}})}, nil)
	eventually := func(base, debug metrics.RouteURLs) {
		t.Helper()
		want := map[string]float64{
			"-/- in_rotation": float64(base.InRotation), "-/- fallback": float64(base.Fallback),
			"debug/- in_rotation": float64(debug.InRotation), "debug/- fallback": float64(debug.Fallback),
			"archive/- in_rotation": 0, "archive/- fallback": 0,
		}
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.Equal(c, want, routeSeries(t, "-/-", "archive/-", "debug/-"))
		}, 5*time.Second, 20*time.Millisecond)
	}
	eventually(metrics.RouteURLs{InRotation: 2}, metrics.RouteURLs{InRotation: 1})

	endpoints := server.sessionManager.GetAllDirectRPCEndpoints()
	require.Len(t, endpoints, 2)
	for _, live := range endpoints {
		live.Endpoint.AddStateReason(routersession.EndpointDisableVerificationInconclusive, time.Now(), 0)
	}
	eventually(metrics.RouteURLs{Fallback: 2}, metrics.RouteURLs{Fallback: 1})

	primary := slices.IndexFunc(endpoints, func(live *routersession.EndpointWithDirectConnection) bool { return !live.Backup })
	endpoints[primary].Endpoint.RemoveStateReason(routersession.EndpointDisableVerificationInconclusive)
	eventually(metrics.RouteURLs{InRotation: 1, Fallback: 1}, metrics.RouteURLs{Fallback: 1})
}
