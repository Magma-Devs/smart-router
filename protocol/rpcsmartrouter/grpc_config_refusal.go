package rpcsmartrouter

import (
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
)

// refuseGRPCConfigs refuses each gRPC node url whose grpc-config the router cannot run as written
// (routersession.GRPCConfigRefusals, MAG-5134), logging each with what is wrong, and returns the
// listeners and provider lists without them. Only the url is refused: a provider keeps its other
// urls, and is left out only when none is left. The rest of the config boots, as with any provider
// config the router cannot use, so one bad url does not stop every chain.
//
// A listener needs a static provider (the command's own check, after this): a listener whose chain
// had static gRPC providers and has none left is not started, and is logged. The process is refused
// only when no listener is left.
func refuseGRPCConfigs(listeners []*routersession.RPCEndpoint, static, backup []*routersession.RPCStaticProviderEndpoint) ([]*routersession.RPCEndpoint, []*routersession.RPCStaticProviderEndpoint, []*routersession.RPCStaticProviderEndpoint, error) {
	refusals := routersession.GRPCConfigRefusals(static, backup)
	if len(refusals) == 0 {
		return listeners, static, backup, nil
	}
	for _, refusal := range refusals {
		utils.FormatError("refusing a gRPC node url for its grpc-config; the chain is served from its other urls", nil,
			utils.LogAttr("chainID", refusal.ChainID),
			utils.LogAttr("provider", refusal.Provider),
			utils.LogAttr("url", refusal.URL),
			utils.LogAttr("reason", refusal.Reason),
			utils.LogAttr("hint", "give every gRPC node url of the chain one valid descriptor-source and descriptor-set-path"),
		)
	}
	keptStatic := routersession.WithoutGRPCConfigRefusals(static, refusals)
	keptBackup := routersession.WithoutGRPCConfigRefusals(backup, refusals)

	keptListeners := make([]*routersession.RPCEndpoint, 0, len(listeners))
	for _, listener := range listeners {
		if servesListener(static, listener) && !servesListener(keptStatic, listener) {
			utils.FormatError("not serving a listener: every static gRPC node url of its chain was refused for its grpc-config", nil,
				utils.LogAttr("chainID", listener.ChainID),
				utils.LogAttr("apiInterface", listener.ApiInterface),
				utils.LogAttr("address", listener.NetworkAddress),
			)
			continue
		}
		keptListeners = append(keptListeners, listener)
	}
	if len(keptListeners) == 0 && len(listeners) > 0 {
		return nil, nil, nil, utils.FormatError("invalid direct-rpc endpoints definition: every listener's static gRPC node urls were refused for their grpc-config", nil)
	}
	return keptListeners, keptStatic, keptBackup, nil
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
