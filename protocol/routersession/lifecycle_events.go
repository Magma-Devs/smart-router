package routersession

import (
	"github.com/magma-Devs/smart-router/utils"
)

// The provider lifecycle events: the lines that say why a router's provider pool changed, written
// at every log level with a stable `event` field. docs/PROVIDER-LIFECYCLE-EVENTS.md is the contract.
// Each line's message and own fields are what text readers match, and stay part of the contract.
const providerLifecycleSchema = 1

var (
	// EventProviderBlocked: "provider blocked", a provider taken out of selection.
	EventProviderBlocked = utils.DeclaredEvent{Name: "provider_blocked", Schema: providerLifecycleSchema}
	// EventProviderUnblocked: "provider released", a provider back in selection, by any route.
	EventProviderUnblocked = utils.DeclaredEvent{Name: "provider_unblocked", Schema: providerLifecycleSchema}
	// EventProviderReconnected: the reconnect loop's probe of a blocked provider passed.
	EventProviderReconnected = utils.DeclaredEvent{Name: "provider_reconnected", Schema: providerLifecycleSchema}
	// EventProviderEpochRelease: the epoch pass lets a provider it re-blocked back in.
	EventProviderEpochRelease = utils.DeclaredEvent{Name: "provider_epoch_release", Schema: providerLifecycleSchema}
	// EventProviderReverified: a spec re-verification pass changed, or kept against a failure, a
	// provider's place in the pairing.
	EventProviderReverified = utils.DeclaredEvent{Name: "provider_reverified", Schema: providerLifecycleSchema}
	// EventProviderPoolEmpty: no provider can be selected for a request, once per pairing generation
	// and reason.
	EventProviderPoolEmpty = utils.DeclaredEvent{Name: "provider_pool_empty", Schema: providerLifecycleSchema}
)

// lifecycleAttrs are the fields every provider lifecycle event declares beside its own: the provider
// by name, and the listener it belongs to.
func (csm *ConsumerSessionManager) lifecycleAttrs(upstream string) []utils.Attribute {
	chain, apiInterface := "", ""
	if csm.rpcEndpoint != nil {
		chain, apiInterface = csm.rpcEndpoint.ChainID, csm.rpcEndpoint.ApiInterface
	}
	return LifecycleAttrs(upstream, chain, apiInterface)
}

// LifecycleAttrs are the declared fields of a provider lifecycle event: upstream, chain, api_interface.
func LifecycleAttrs(upstream, chain, apiInterface string) []utils.Attribute {
	return []utils.Attribute{
		utils.LogAttr("upstream", upstream),
		utils.LogAttr("chain", chain),
		utils.LogAttr("api_interface", apiInterface),
	}
}
