package rpcsmartrouter

import (
	"github.com/magma-Devs/smart-router/protocol/chainlib"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// cacheKey is where the cache keeps the answer to a request: the request's hash and the block the
// entry is filed under.
type cacheKey struct {
	hash []byte
	// formatter puts the caller's own request id into an answer read from the cache.
	formatter func([]byte) []byte
	block     int64
	// identity says the request is one identityKeyed names, so block is identityKeyBlock.
	identity bool
}

// cacheKeyOf is the key of the request's cache entry. The lookup in sendRelayToEndpoint and the
// write in decideCacheWrite both take it from here, so an answer is filed under the key a lookup of
// the same request asks for. Each passes the message and the relay data it holds itself: a retry's
// lookup and the write run later than the first lookup, and a request parsed before a tip was known
// is keyed by the tip known when each of them runs (latestCacheBlock).
//
// The block is the one the request names, with two exceptions:
//   - a request identified by the object it names (identityKeyed) lives under identityKeyBlock;
//   - the newest block is the tip latestCacheBlock resolves, 0 when no tip is known.
//
// A block tag (earliest, pending, safe, finalized) stays the negative number it parses to. The
// lookup asks under it and finds nothing, because the write stores no entry under a tag. The
// write's other rules for the block are its own and stay in decideCacheWrite.
func (rpcss *RPCSmartRouterServer) cacheKeyOf(protocolMessage chainlib.ProtocolMessage, relayData *pairingtypes.RelayPrivateData) (cacheKey, error) {
	chainID, _ := rpcss.GetChainIdAndApiInterface()
	hash, formatter, err := protocolMessage.HashCacheRequest(chainID)
	if err != nil {
		return cacheKey{}, err
	}
	key := cacheKey{hash: hash, formatter: formatter}
	if identityKeyed(protocolMessage) {
		key.block, key.identity = identityKeyBlock, true
		return key, nil
	}
	key.block, _ = protocolMessage.RequestedBlock()
	if key.block == spectypes.LATEST_BLOCK {
		key.block = rpcss.latestCacheBlock(relayData)
	}
	return key, nil
}
