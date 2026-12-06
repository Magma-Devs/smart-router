package chainlib

import (
	"context"
	"errors"
	"fmt"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// NodeUrlRouterFactory dials one node url and returns a router that sends every
// message to that url, whatever extensions the message asks for. The parser is the
// one the url's checks are crafted with; a gRPC proxy binds it to its connection.
type NodeUrlRouterFactory func(ctx context.Context, url common.NodeUrl, chainParser ChainParser) (ChainRouter, error)

// NewNodeUrlRouterFactory builds each node url's own chain proxy, on demand, for
// verification. The chain router keeps one url per set of declared services, so a
// check routed through it can land on another url than the one it verifies.
func NewNodeUrlRouterFactory(nConns uint, endpoint *routersession.RPCProviderEndpoint) (NodeUrlRouterFactory, error) {
	newProxy, err := chainProxyConstructor(endpoint.ApiInterface)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, url common.NodeUrl, chainParser ChainParser) (ChainRouter, error) {
		single := *endpoint
		single.NodeUrls = []common.NodeUrl{url}
		proxy, err := newProxy(ctx, nConns, single, chainParser)
		if err != nil {
			return nil, metrics.NodeError(err, endpoint.Name, url.Url)
		}
		return nodeUrlRouter{proxy: proxy, name: endpoint.Name}, nil
	}, nil
}

// nodeUrlRouter sends every message to one node url's proxy, of the provider name.
type nodeUrlRouter struct {
	proxy ChainProxy
	name  string
}

// SendNodeMsg's error names the node as relay_end names an upstream (metrics.NodeError).
func (r nodeUrlRouter) SendNodeMsg(ctx context.Context, chainMessage ChainMessageForSend, _ []string) (*RelayReplyWrapper, common.NodeUrl, string, error) {
	reply, err := r.proxy.SendNodeMsg(ctx, chainMessage)
	url, chainID := r.proxy.GetChainProxyInformation()
	return reply, url, chainID, metrics.NodeError(err, r.name, url.Url)
}

func chainProxyConstructor(apiInterface string) (func(context.Context, uint, routersession.RPCProviderEndpoint, ChainParser) (ChainProxy, error), error) {
	switch apiInterface {
	case spectypes.APIInterfaceJsonRPC:
		return NewJrpcChainProxy, nil
	case spectypes.APIInterfaceTendermintRPC:
		return NewtendermintRpcChainProxy, nil
	case spectypes.APIInterfaceRest:
		return NewRestChainProxy, nil
	case spectypes.APIInterfaceGrpc:
		return NewGrpcChainProxy, nil
	case spectypes.APIInterfaceGraphQL:
		return NewGraphQLChainProxy, nil
	default:
		return nil, fmt.Errorf("chain proxy for apiInterface (%s) not found", apiInterface)
	}
}

// ProviderShapeError is why the router cannot serve from a provider's node urls
// whatever they answer: no http url, none at all or none serving the root of a spec
// whose root path is enabled (see ChainParser.ServesRootCollection). Nil when the list
// is servable. It dials nothing.
//
// A missing websocket url is not one of them (MAG-3950): the provider serves over
// http without subscriptions, and MissingWebsocket says so.
func ProviderShapeError(endpoint *routersession.RPCProviderEndpoint, chainParser ChainParser) error {
	http, httpRoot := false, false
	for _, url := range endpoint.NodeUrls {
		if IsWebSocketURL(url.Url) {
			continue
		}
		http = true
		// A url pinned to a path that answers every root api serves the root too, as in
		// BatchNodeUrlsByServices: STRK's vendors bake the version into the url.
		if url.InternalPath == "" || chainParser.ServesRootCollection(url.InternalPath) {
			httpRoot = true
		}
	}
	if !http || (!httpRoot && chainParser.IsInternalPathEnabled("", endpoint.ApiInterface, "")) {
		return errors.New("HTTP/HTTPS is mandatory: configure an http(s) node url, and a ws(s) one beside it for subscriptions")
	}
	return nil
}

// MissingWebsocket reports whether a provider serves no subscriptions on a chain that
// has them: the spec subscribes over a socket and none of the provider's node urls is
// ws(s). The provider still serves everything else over http.
//
// It does not read --skip-websocket-verification. That flag stops the router running
// checks over a socket; it does not give a provider a socket it lacks, and the helm
// chart sets it on every router, so honouring it would hide every missing url.
func MissingWebsocket(nodeUrls []common.NodeUrl, chainParser ChainParser) bool {
	if chainParser == nil || !subscribesOverSocket(chainParser) {
		return false
	}
	for _, url := range nodeUrls {
		if IsWebSocketURL(url.Url) {
			return false
		}
	}
	return true
}

// subscribesOverSocket reports whether the spec has an enabled collection that
// subscribes over a websocket. A SUBSCRIBE directive on a gRPC collection describes
// server streaming, which rides the same HTTP/2 connection as every other gRPC call,
// so there is no socket to be missing (MAG-2643).
func subscribesOverSocket(chainParser ChainParser) bool {
	_, collection, subscribes := chainParser.GetParsingByTag(spectypes.FUNCTION_TAG_SUBSCRIBE)
	return subscribes && collection != nil && collection.Enabled &&
		collection.GetCollectionData().ApiInterface != spectypes.APIInterfaceGrpc
}
