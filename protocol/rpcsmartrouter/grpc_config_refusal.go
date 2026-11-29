package rpcsmartrouter

import (
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
)

// grpcConfigVerdict is what boot does with a config's gRPC grpc-configs (MAG-5134): the node urls
// it refuses (routersession.GRPCConfigRefusals), the ones it runs other than their config reads
// (routersession.GRPCConfigWarnings), the listeners it does not start, and the listeners and
// provider lists left. err is set when no listener is left, and the router refuses to start.
type grpcConfigVerdict struct {
	refusals         []routersession.GRPCConfigRefusal
	warnings         []routersession.GRPCConfigRefusal
	droppedListeners []*routersession.RPCEndpoint
	listeners        []*routersession.RPCEndpoint
	static, backup   []*routersession.RPCStaticProviderEndpoint
	err              error
}

// decideGRPCConfigs is what boot does with listeners and the provider lists' gRPC grpc-configs,
// without doing it: smart-router health reports the same verdict the router boots with. Only a
// refused url leaves its provider; a provider left with no url is left out. A listener needs a
// static provider (the command's own check, after this): one whose chain had static gRPC providers
// and has none left is not started. The router refuses to start only when no listener is left.
func decideGRPCConfigs(listeners []*routersession.RPCEndpoint, static, backup []*routersession.RPCStaticProviderEndpoint) grpcConfigVerdict {
	verdict := grpcConfigVerdict{
		warnings:  routersession.GRPCConfigWarnings(static, backup),
		refusals:  routersession.GRPCConfigRefusals(static, backup),
		listeners: listeners,
		static:    static,
		backup:    backup,
	}
	if len(verdict.refusals) == 0 {
		return verdict
	}
	verdict.static = routersession.WithoutGRPCConfigRefusals(static, verdict.refusals)
	verdict.backup = routersession.WithoutGRPCConfigRefusals(backup, verdict.refusals)
	verdict.listeners = make([]*routersession.RPCEndpoint, 0, len(listeners))
	for _, listener := range listeners {
		if servesListener(static, listener) && !servesListener(verdict.static, listener) {
			verdict.droppedListeners = append(verdict.droppedListeners, listener)
			continue
		}
		verdict.listeners = append(verdict.listeners, listener)
	}
	if len(verdict.listeners) == 0 && len(listeners) > 0 {
		verdict.err = utils.FormatErrorSilent("invalid direct-rpc endpoints definition: every listener's static gRPC node urls were refused for their grpc-config", nil)
	}
	return verdict
}

// refuseGRPCConfigs is decideGRPCConfigs at boot: it logs each url refused and why, each url run
// other than its config reads, and each listener not started, and returns what is left. One bad url
// does not stop every chain, as with any provider config the router cannot use.
func refuseGRPCConfigs(listeners []*routersession.RPCEndpoint, static, backup []*routersession.RPCStaticProviderEndpoint) ([]*routersession.RPCEndpoint, []*routersession.RPCStaticProviderEndpoint, []*routersession.RPCStaticProviderEndpoint, error) {
	verdict := decideGRPCConfigs(listeners, static, backup)
	for _, warning := range verdict.warnings {
		utils.FormatWarning("running a gRPC node url as reflection alone: its grpc-config's hybrid descriptor-source has no descriptor-set-path", nil,
			utils.LogAttr("chainID", warning.ChainID),
			utils.LogAttr("provider", warning.Provider),
			utils.LogAttr("url", warning.URL),
			utils.LogAttr("hint", "add the descriptor-set-path, or declare descriptor-source reflection"),
		)
	}
	for _, refusal := range verdict.refusals {
		utils.FormatError("refusing a gRPC node url for its grpc-config; the chain is served from its other urls", nil,
			utils.LogAttr("chainID", refusal.ChainID),
			utils.LogAttr("provider", refusal.Provider),
			utils.LogAttr("url", refusal.URL),
			utils.LogAttr("reason", refusal.Reason),
			utils.LogAttr("hint", "give every gRPC node url of the chain one valid descriptor-source and descriptor-set-path"),
		)
	}
	for _, listener := range verdict.droppedListeners {
		utils.FormatError("not serving a listener: every static gRPC node url of its chain was refused for its grpc-config", nil,
			utils.LogAttr("chainID", listener.ChainID),
			utils.LogAttr("apiInterface", listener.ApiInterface),
			utils.LogAttr("address", listener.NetworkAddress),
		)
	}
	if verdict.err != nil {
		return nil, nil, nil, utils.FormatError("refusing to start", verdict.err)
	}
	return verdict.listeners, verdict.static, verdict.backup, nil
}

// servesListener reports whether a provider of list serves listener's chain and api interface.
func servesListener(list []*routersession.RPCStaticProviderEndpoint, listener *routersession.RPCEndpoint) bool {
	for _, provider := range list {
		if provider.ChainID == listener.ChainID && provider.ApiInterface == listener.ApiInterface {
			return true
		}
	}
	return false
}

// configuredProviderNames lists every provider name in the config as written, before any url is
// refused: a router-select-provider name whose provider lost every url to a refusal is unavailable,
// not unknown (Part I R-Q).
func configuredProviderNames(lists ...[]*routersession.RPCStaticProviderEndpoint) []string {
	var names []string
	for _, list := range lists {
		for _, provider := range list {
			names = append(names, provider.Name)
		}
	}
	return names
}
