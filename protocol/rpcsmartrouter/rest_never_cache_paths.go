package rpcsmartrouter

import (
	"github.com/magma-Devs/smart-router/protocol/chainlib"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// restNeverCachePaths are the REST paths whose answer is never served from the cache, because a
// healthy provider can give a wrong value that nothing in the reply tells apart from a right one
// (MAG-6551). It is to REST what graphQLNeverCacheRootFields is to GraphQL and grpcNeverCacheMethods
// to gRPC.
//
// The rule is here and not in the spec. A spec keeps an api out of the cache by reading no block
// from its request, and then the router cannot send a request for an old block to an archive
// provider (MAG-5328).
//
// The keys are the spec's api names, and are read for a REST request only. A row costs only the
// cache hits of that path.
var restNeverCachePaths = map[string]string{
	// Tron. java-tron answers this from balance records it keeps only with
	// storage.balance.history.lookup on, and that is off by default. With no record it answers 200
	// and a balance of 0, whatever the account holds, on an archive provider as on any other.
	"/wallet/getaccountbalance": "answers 0 from a provider that keeps no balance history, as it does for an account that held nothing",
}

// restNeverCacheReason says why a REST request's answer must never be served from the cache, or
// returns "" when it may be or the request is not REST.
func restNeverCacheReason(protocolMessage chainlib.ChainMessageForSend) string {
	collection := protocolMessage.GetApiCollection()
	if collection == nil || collection.CollectionData.ApiInterface != spectypes.APIInterfaceRest {
		return ""
	}
	api := protocolMessage.GetApi()
	if api == nil {
		return ""
	}
	if reason, ok := restNeverCachePaths[api.Name]; ok {
		return api.Name + " " + reason
	}
	return ""
}
