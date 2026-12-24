package rpcsmartrouter

import (
	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
)

// nodeSteeringDirective names the directive with which the caller chose the node that answers this
// request, or returns "" when the caller chose none: router-select-provider names the node,
// router-stickiness keeps a session on one, router-providers-block excludes some. A request that
// carries one neither reads the cache, on either tier, nor writes it (tryCacheWriteResolved).
//
// It does not read, because a cached answer came from whichever node served the request first, and
// its reply names no node (Router-Provider-Address: Cached). The caller could be handed the answer of
// a node it did not choose, even the very node it excluded, with no way to tell (MAG-3520, MAG-3864;
// Omer's ruling on MAG-4122 for the two that pin).
//
// It does not write, because the answer comes from a node the caller chose, not the router. It is
// that node's view, which can be behind or ahead of the chain's; written, it would answer every
// caller that steered nothing for the entry's lifetime, and nothing in the reply would say which node
// it came from (MAG-5249 for the two that pin, MAG-6688 for an exclusion).
//
// A directive counts when selection acts on it: a non-empty pin or session id (GetSessions ignores
// an empty one), or an exclusion list that names at least one node (GetBlockedProviders).
func nodeSteeringDirective(protocolMessage chainlib.ProtocolMessage) string {
	directives := protocolMessage.GetDirectiveHeaders()
	switch {
	case directives[common.SELECT_PROVIDER_HEADER_NAME] != "":
		return common.SELECT_PROVIDER_HEADER_NAME
	case directives[common.STICKINESS_HEADER_NAME] != "":
		return common.STICKINESS_HEADER_NAME
	case len(protocolMessage.GetBlockedProviders()) > 0:
		return common.BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME
	}
	return ""
}

// nodeSteeringWriteSkip is the reason a request steered by directive (nodeSteeringDirective) is not
// written to the cache under.
func nodeSteeringWriteSkip(directive string) string {
	if directive == common.BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME {
		return common.CacheWriteSkipNodeExclusion
	}
	return common.CacheWriteSkipNodePin
}
