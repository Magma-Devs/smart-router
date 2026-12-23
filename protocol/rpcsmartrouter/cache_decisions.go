package rpcsmartrouter

import (
	"context"
	"strings"
	"sync"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/performance"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// What the cache step decided for a request is recorded three ways from here: on the counters
// (docs/METRICS.md#cache), on the attempt's result for relay_end's cache object, and, for a miss, in
// cacheFlights. Nothing in this file changes what is looked up, served or written.

// cacheKeyKind names the kind of key a request is cached under (common.CacheKey*). identity is
// identityKeyed's answer for the request, requestedBlock the block it names, and tip the router's
// own chain tip, 0 when it knows none.
func cacheKeyKind(identity bool, requestedBlock, tip, finalizationDistance int64) string {
	switch {
	case identity:
		return common.CacheKeyIdentity
	case requestedBlock == spectypes.LATEST_BLOCK:
		return common.CacheKeyLatest
	case requestedBlock < 0:
		return common.CacheKeyTag
	case spectypes.IsFinalizedBlock(requestedBlock, tip, finalizationDistance):
		return common.CacheKeyFinalBlock
	default:
		return common.CacheKeyRecentBlock
	}
}

// cacheExclusionLabel is cacheExclusionReason's word as a label: stateful, node_bound or
// never_cache, the value the bypass and write-skip enums share for it.
func cacheExclusionLabel(reason string) string {
	return strings.ReplaceAll(reason, "-", "_")
}

// primaryLookupResult is primaryLookupVerdict's answer as one value of common.CacheLookup*. found is
// what the backend said of a lookup that served nothing, "" from a backend that does not say.
func primaryLookupResult(outcome string, unusable, passedOver bool, found string) string {
	switch {
	case outcome == common.CacheOutcomeHit:
		return common.CacheLookupHit
	case unusable:
		return common.CacheLookupUnusable
	case outcome == common.CacheOutcomeTimeout:
		return common.CacheLookupTimeout
	case outcome == common.CacheOutcomeError:
		return common.CacheLookupError
	case passedOver:
		return common.CacheLookupPassedOver
	case found != "":
		return found
	default:
		return common.CacheLookupMiss
	}
}

// primaryCacheGet is the primary lookup. found is what a backend that can say so found when it
// served nothing (performance.LookupDetailBackend), "" otherwise.
func primaryCacheGet(ctx context.Context, backend performance.CacheBackend, get *pairingtypes.RelayCacheGet) (reply *pairingtypes.CacheRelayReply, found string, err error) {
	if detailed, ok := backend.(performance.LookupDetailBackend); ok {
		return detailed.GetEntryDetailed(ctx, get)
	}
	reply, err = backend.GetEntry(ctx, get)
	return reply, "", err
}

// cacheLookupBypassed records that this attempt asked no cache tier, and why.
func (rpcss *RPCSmartRouterServer) cacheLookupBypassed(report *common.CacheLookupReport, protocolMessage chainlib.ProtocolMessage, reason string) {
	report.Bypass = reason
	chainId, apiInterface := rpcss.GetChainIdAndApiInterface()
	rpcss.smartRouterEndpointMetrics.RecordCacheLookupBypassed(chainId, apiInterface, protocolMessage.GetApi().GetName(), reason)
}

// notePrimaryLookup records what a primary lookup used and found. A lookup that served nothing also
// takes the request's place in cacheFlights, once per client request, and says whether another
// request for the same key was already there.
func (rpcss *RPCSmartRouterServer) notePrimaryLookup(ctx context.Context, report *common.CacheLookupReport, protocolMessage chainlib.ProtocolMessage, requestHash []byte, keyBlock, requestedBlock int64, result string) {
	chainId, apiInterface := rpcss.GetChainIdAndApiInterface()
	method := protocolMessage.GetApi().GetName()
	_, _, finalizationDistance, _ := rpcss.chainParser.ChainBlockStats()
	report.PrimaryResult = result
	report.KeyKind = cacheKeyKind(identityKeyed(protocolMessage), requestedBlock, int64(rpcss.getLatestBlock()), int64(finalizationDistance))
	report.KeyFingerprint, report.HasKey = common.CacheKeyFingerprint(requestHash)
	rpcss.smartRouterEndpointMetrics.RecordCacheLookupResult(chainId, apiInterface, method, report.KeyKind, result)
	if result == common.CacheLookupHit || !report.HasKey {
		return
	}
	first, others := cacheFlightFrom(ctx).enter(rpcss.cacheFlights, cacheFlightKey{fingerprint: report.KeyFingerprint, block: keyBlock})
	report.InFlight = others
	if first && others {
		rpcss.smartRouterEndpointMetrics.RecordCacheMissInFlight(chainId, apiInterface, method)
	}
}

// cacheWriteSkipped records that reply is not written to the cache, and why.
func (rpcss *RPCSmartRouterServer) cacheWriteSkipped(protocolMessage chainlib.ProtocolMessage, relayResult *common.RelayResult, reason string) {
	relayResult.CacheWrite = common.CacheWriteDecision{Skip: reason}
	chainId, apiInterface := rpcss.GetChainIdAndApiInterface()
	rpcss.smartRouterEndpointMetrics.RecordCacheWriteSkipped(chainId, apiInterface, protocolMessage.GetApi().GetName(), reason)
}

// cacheWriteGated records a reply that one of the two gates before tryCacheWrite kept out of the
// cache: it came from a url held out of rotation (FromUnverifiedURL), or the request was served
// without an extension it asked for (skipCacheWriteAfterDegrade). Like tryCacheWriteResolved, it
// records nothing while no cache is active.
func (rpcss *RPCSmartRouterServer) cacheWriteGated(protocolMessage chainlib.ProtocolMessage, relayResult *common.RelayResult) {
	if rpcss.cache == nil || !rpcss.cache.CacheActive() {
		return
	}
	reason := common.CacheWriteSkipDegradedExtension
	if relayResult.FromUnverifiedURL {
		reason = common.CacheWriteSkipUnverifiedURL
	}
	rpcss.cacheWriteSkipped(protocolMessage, relayResult, reason)
}

// cacheWritten records that reply was handed to the cache backend, under which kind of key and into
// which store.
func (rpcss *RPCSmartRouterServer) cacheWritten(protocolMessage chainlib.ProtocolMessage, relayResult *common.RelayResult, identity bool, requestedBlock, finalizationDistance int64, finalized bool) {
	store := common.CacheStoreNonFinalized
	if finalized {
		store = common.CacheStoreFinalized
	}
	relayResult.CacheWrite = common.CacheWriteDecision{Store: store}
	chainId, apiInterface := rpcss.GetChainIdAndApiInterface()
	key := cacheKeyKind(identity, requestedBlock, int64(rpcss.getLatestBlock()), finalizationDistance)
	rpcss.smartRouterEndpointMetrics.RecordCacheWrite(chainId, apiInterface, protocolMessage.GetApi().GetName(), key, store)
}

// cacheFlightKey names a cache entry without holding its key: the request hash's fingerprint and
// the block the key resolved to.
type cacheFlightKey struct {
	fingerprint uint64
	block       int64
}

// cacheFlights counts, for each cache key, the client requests on this router that missed the
// primary cache and have not ended yet. A request that finds its key already here is one that a
// router joining identical requests would not have sent to a provider
// (smartrouter_cache_misses_in_flight_total). It holds one small entry per such request and
// nothing once they end.
type cacheFlights struct {
	mu     sync.Mutex
	flying map[cacheFlightKey]int
}

func newCacheFlights() *cacheFlights {
	return &cacheFlights{flying: map[cacheFlightKey]int{}}
}

// enter adds a request under key and reports whether another was already there.
func (f *cacheFlights) enter(key cacheFlightKey) (others bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	others = f.flying[key] > 0
	f.flying[key]++
	return others
}

func (f *cacheFlights) leave(key cacheFlightKey) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.flying[key] <= 1 {
		delete(f.flying, key)
		return
	}
	f.flying[key]--
}

// cacheFlight is one client request's place in cacheFlights. Each of its attempts runs its own
// lookup, a retry after the first and a hedge beside it, so the request enters on the first lookup
// that serves nothing and the later ones read what that one found. A nil cacheFlight, which a relay
// that did not come through SendParsedRelay has, tracks nothing.
type cacheFlight struct {
	mu      sync.Mutex
	flights *cacheFlights
	key     cacheFlightKey
	entered bool
	others  bool
}

// enter takes the request's place under key. first is true on the call that took it, and others
// reports, on every call, whether another request was there when it did.
func (c *cacheFlight) enter(flights *cacheFlights, key cacheFlightKey) (first, others bool) {
	if c == nil || flights == nil {
		return false, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entered {
		return false, c.others
	}
	c.flights, c.key, c.entered = flights, key, true
	c.others = flights.enter(key)
	return true, c.others
}

// leave gives the place back when the request ends. A lookup that starts after it finds the
// request gone and does not enter again.
func (c *cacheFlight) leave() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entered && c.flights != nil {
		c.flights.leave(c.key)
	}
	// entered stays true with no flights, so an attempt that outlives the request (a hedge's
	// loser) takes no place nothing would give back.
	c.entered, c.flights = true, nil
}

type cacheFlightCtxKey struct{}

// withCacheFlight returns ctx carrying the request's cacheFlight, which its lookups enter.
func withCacheFlight(ctx context.Context) (context.Context, *cacheFlight) {
	flight := &cacheFlight{}
	return context.WithValue(ctx, cacheFlightCtxKey{}, flight), flight
}

func cacheFlightFrom(ctx context.Context) *cacheFlight {
	flight, _ := ctx.Value(cacheFlightCtxKey{}).(*cacheFlight)
	return flight
}
