package rpcsmartrouter

import (
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
)

// grpcConfigVerdict is what boot does with a config's gRPC node urls (MAG-5134): the ones
// it refuses (routersession.GRPCConfigRefusals), the ones it runs other than their config reads
// (routersession.GRPCConfigWarnings), and the provider lists left.
type grpcConfigVerdict struct {
	refusals       []routersession.GRPCConfigRefusal
	warnings       []routersession.GRPCConfigRefusal
	static, backup []*routersession.RPCStaticProviderEndpoint
}

// decideGRPCConfigs is what boot does with the provider lists' gRPC node urls, without doing it:
// smart-router health reports the same verdict the router boots with. Only a refused url leaves its
// provider; a provider left with no url is left out. No chain loses every static gRPC url to a
// refusal (routersession.GRPCConfigRefusals), so every listener the config has still starts.
func decideGRPCConfigs(static, backup []*routersession.RPCStaticProviderEndpoint) grpcConfigVerdict {
	verdict := grpcConfigVerdict{
		warnings: routersession.GRPCConfigWarnings(static, backup),
		refusals: routersession.GRPCConfigRefusals(static, backup),
		static:   static,
		backup:   backup,
	}
	if len(verdict.refusals) > 0 {
		verdict.static = routersession.WithoutGRPCConfigRefusals(static, verdict.refusals)
		verdict.backup = routersession.WithoutGRPCConfigRefusals(backup, verdict.refusals)
	}
	return verdict
}

// refuseGRPCConfigs is decideGRPCConfigs at boot: it logs each url refused and why, and each url run
// other than its config reads, and returns the lists left. One bad url does not stop a chain, as
// with any provider config the router cannot use.
func refuseGRPCConfigs(static, backup []*routersession.RPCStaticProviderEndpoint) ([]*routersession.RPCStaticProviderEndpoint, []*routersession.RPCStaticProviderEndpoint) {
	verdict := decideGRPCConfigs(static, backup)
	for _, warning := range verdict.warnings {
		utils.FormatWarning("running a gRPC node url other than its config reads", nil,
			utils.LogAttr("chainID", warning.ChainID),
			utils.LogAttr("provider", warning.Provider),
			utils.LogAttr("endpoint", warning.Endpoint),
			utils.LogAttr("reason", warning.Reason),
		)
	}
	for _, refusal := range verdict.refusals {
		utils.FormatError("refusing a gRPC node url for its config; the chain is served from its other urls", nil,
			utils.LogAttr("chainID", refusal.ChainID),
			utils.LogAttr("provider", refusal.Provider),
			utils.LogAttr("endpoint", refusal.Endpoint),
			utils.LogAttr("reason", refusal.Reason),
			utils.LogAttr("hint", "give the url a grpc:// or grpcs:// scheme, and its grpc-config a valid descriptor-source, descriptor-set-path and reflection-timeout"),
		)
	}
	return verdict.static, verdict.backup
}

// bootDirectRPCLists is what boot serves from the configured provider lists: the lists left once the
// gRPC urls the router cannot run as configured are refused (refuseGRPCConfigs), and every provider
// name as configured. The names are read first, so a router-select-provider name whose provider lost
// every url to a refusal is unavailable, not unknown (Part I R-Q).
func bootDirectRPCLists(static, backup []*routersession.RPCStaticProviderEndpoint) (keptStatic, keptBackup []*routersession.RPCStaticProviderEndpoint, names []string) {
	names = configuredProviderNames(static, backup)
	keptStatic, keptBackup = refuseGRPCConfigs(static, backup)
	return keptStatic, keptBackup, names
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
