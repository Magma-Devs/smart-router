package rpcsmartrouter

import (
	"strings"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// MAG-6837: how many urls each route has in rotation, as smartrouter_route_urls (Part I, R-I).
//
// A route is one add-on or extension, or the base collection, on one internal path of the chain's
// spec. One dead url is no alert. A route with no url in rotation is, and nothing said so: a route
// can lose its last url while its provider keeps other urls and the chain keeps its tier.
//
// The routes come from the configuration, so one whose urls were all refused at boot reads 0
// instead of missing. Whether a url is in rotation comes from what url selection reads: the
// endpoint's own record, which rpc_endpoint_url_out_of_rotation shows too, and the rate-limit
// hold-off, where a pause lives. It only reads; nothing here decides whether a url is in or out.
//
// The rulebook also has routes for a single method, where a check removed the method from some
// url. No check does that today, so no route is named by a method.

// routeKey names a route: an add-on or extension the spec defines, or "" for the base collection,
// and an internal path, or "" for the root.
type routeKey struct{ service, internalPath string }

// configuredRoute is what the configuration says of one route.
type configuredRoute struct {
	// label is the route label of the route's series.
	label string
	// methodListsOnly is true when every url configured for the route has a `methods` list. Such a
	// url takes only the methods it names, so it counts for the route only when no other url does.
	methodListsOnly bool
}

// redactedRoutePath stands in the route label for an internal path that holds a value of the node
// url that may be a key.
const redactedRoutePath = "redacted"

// routeLabel writes a route as the rulebook does, `<add-on or ->/<internal path or ->`: `-/-` for
// the base route, `archive/-`, `-/v3`.
func routeLabel(service, internalPath string) string {
	if service == "" {
		service = "-"
	}
	internalPath = strings.TrimPrefix(internalPath, "/")
	if internalPath == "" {
		internalPath = "-"
	}
	return service + "/" + internalPath
}

// configuredRoutes lists the routes the providers' node urls are configured to serve, primaries and
// backups alike, from every url the router dials for them (dialedNodeUrls).
//
// A ws/wss url gives none: no relay is sent to one. Neither does an add-on name the spec does not
// define, which no request can ask for.
func configuredRoutes(providers []*routersession.RPCStaticProviderEndpoint, chainParser chainlib.ChainParser) map[routeKey]configuredRoute {
	routes := map[routeKey]configuredRoute{}
	for _, provider := range providers {
		for _, url := range dialedNodeUrls(provider.NodeUrls, chainParser, provider.ApiInterface) {
			if protocol, err := routersession.DetectProtocol(url.Url, provider.ApiInterface); err == nil &&
				(protocol == routersession.DirectRPCProtocolWS || protocol == routersession.DirectRPCProtocolWSS) {
				continue
			}
			path := publishedInternalPath(url.InternalPath, url)
			if path == "" && url.InternalPath != "" {
				path = redactedRoutePath
			}
			for _, service := range configuredServices(chainParser, url) {
				key := routeKey{service: service, internalPath: url.InternalPath}
				route, seen := routes[key]
				if !seen {
					route = configuredRoute{label: routeLabel(service, path), methodListsOnly: true}
				}
				route.methodListsOnly = route.methodListsOnly && len(url.Methods) > 0
				routes[key] = route
			}
		}
	}
	return routes
}

// configuredServices is what url is configured to serve: "" for the base collection, unless it opted
// out (chainlib.ServedAs), and each add-on and extension it declares that the spec defines.
func configuredServices(chainParser chainlib.ChainParser, url common.NodeUrl) []string {
	served, err := chainlib.ServedAs(chainParser, url)
	if err != nil {
		return nil // a standalone-addons url that names no add-on of the spec serves nothing
	}
	var services []string
	if served.ServesBaseCollection() {
		services = append(services, "")
	}
	defined, _ := chainlib.DefinedServices(chainParser, served.Addons)
	for _, service := range defined {
		if service != "" && service != chainlib.WebSocketExtension {
			services = append(services, service)
		}
	}
	return services
}

// countRouteURLs counts, for each configured route by its label, its urls in rotation and its urls
// a request is sent to only when none is.
//
// A url is in rotation when the endpoint is usable and the url is not paused after a rate limit. A
// url a poll found rate limited is not paused: relays still go to it, so the hold-off is read under
// the relay path's key alone. A url with no endpoint, which verification refused or whose provider
// left the pairing, takes no request and counts as neither.
//
// A url is counted once per route however many entries have it, under two providers or twice under
// one, and is in rotation when any of its entries is: the route can be served through that one.
func countRouteURLs(routes map[routeKey]configuredRoute, endpoints []*routersession.EndpointWithDirectConnection, heldOff func(holdoffKey, url string) bool) map[string]metrics.RouteURLs {
	inRotation := make(map[string]map[string]bool, len(routes)) // route label -> url -> in rotation
	for _, route := range routes {
		inRotation[route.label] = map[string]bool{}
	}
	for _, ep := range endpoints {
		if ep == nil || ep.Endpoint == nil || !ep.Endpoint.ServesDirectRelays() {
			continue
		}
		url := ep.Endpoint.NetworkAddress
		in := ep.Endpoint.IsUsable() && !heldOff(ep.HoldoffKey, url)
		count := func(service string) {
			route, configured := routes[routeKey{service: service, internalPath: ep.Endpoint.InternalPath}]
			if !configured || (len(ep.Endpoint.Methods) > 0 && !route.methodListsOnly) {
				return
			}
			inRotation[route.label][url] = inRotation[route.label][url] || in
		}
		if ep.Endpoint.ServesBaseCollection() {
			count("")
		}
		for service := range ep.Endpoint.Addons {
			count(service)
		}
	}

	counts := make(map[string]metrics.RouteURLs, len(inRotation))
	for label, urls := range inRotation {
		var n metrics.RouteURLs
		for _, in := range urls {
			if in {
				n.InRotation++
			} else {
				n.Fallback++
			}
		}
		counts[label] = n
	}
	return counts
}

// publishRouteURLs writes smartrouter_route_urls for this server's routes. It runs at the end of
// every probe cycle, beside publishURLsOutOfRotation and on the same endpoints, so the two agree.
func (rpcss *RPCSmartRouterServer) publishRouteURLs(endpoints []*routersession.EndpointWithDirectConnection) {
	if rpcss.smartRouterEndpointMetrics == nil || rpcss.listenEndpoint == nil || len(rpcss.configuredRoutes) == 0 {
		return
	}
	rpcss.smartRouterEndpointMetrics.PublishRouteURLs(rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface,
		countRouteURLs(rpcss.configuredRoutes, endpoints, relayHoldoff().HeldOff))
}
