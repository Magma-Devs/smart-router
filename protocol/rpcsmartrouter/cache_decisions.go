package rpcsmartrouter

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/cacheformat"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/performance"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// With --additional-cache-metrics, what the cache step decided for a request is recorded from here:
// on the counters (docs/METRICS.md#cache), on the attempt's result and the request's cacheFlight
// for relay_end's cache object, and, for a request no tier served, in cacheFlights. Without the
// flag the only thing recorded is a reply over --cache-max-entry-bytes, on its counter. Nothing in
// this file changes what is looked up, served or written.

// setAdditionalCacheMetrics turns the recording on or off, with the in-flight set and the hold replay
// it keeps.
func (rpcss *RPCSmartRouterServer) setAdditionalCacheMetrics(on bool) {
	rpcss.additionalCacheMetrics, rpcss.cacheFlights, rpcss.holdReplay = on, nil, nil
	if on {
		rpcss.cacheFlights, rpcss.holdReplay = newCacheFlights(), newHoldReplay()
	}
}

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
func (rpcss *RPCSmartRouterServer) cacheLookupBypassed(ctx context.Context, report *common.CacheLookupReport, protocolMessage chainlib.ProtocolMessage, reason string) {
	if !rpcss.additionalCacheMetrics {
		return
	}
	report.Bypass = reason
	cacheFlightFrom(ctx).noteLookup(*report)
	chainId, apiInterface := rpcss.GetChainIdAndApiInterface()
	rpcss.smartRouterEndpointMetrics.RecordCacheLookupBypassed(chainId, apiInterface, protocolMessage.GetApi().GetName(), reason)
}

// notePrimaryLookup records what a primary lookup used and found, how old the entry it found is, and
// how its request is spelled. writtenAt is the entry's own, 0 when it says nothing.
func (rpcss *RPCSmartRouterServer) notePrimaryLookup(report *common.CacheLookupReport, protocolMessage chainlib.ProtocolMessage, requestHash []byte, requestedBlock int64, result string, writtenAt int64) {
	if !rpcss.additionalCacheMetrics {
		return
	}
	chainId, apiInterface := rpcss.GetChainIdAndApiInterface()
	_, _, finalizationDistance, _ := rpcss.chainParser.ChainBlockStats()
	report.PrimaryResult = result
	report.KeyKind = cacheKeyKind(identityKeyed(protocolMessage), requestedBlock, int64(rpcss.getLatestBlock()), int64(finalizationDistance))
	report.KeyFingerprint, report.HasKey = common.CacheKeyFingerprint(requestHash)
	report.LookedUpAt = time.Now()
	method := protocolMessage.GetApi().GetName()
	rpcss.smartRouterEndpointMetrics.RecordCacheLookupResult(chainId, apiInterface, method, report.KeyKind, result)
	if result == common.CacheLookupHit && writtenAt > 0 {
		// The writer's clock may be another machine's and run ahead of this one's.
		report.HitAge, report.HasHitAge = max(report.LookedUpAt.Sub(time.UnixMilli(writtenAt)), 0), true
		if report.KeyKind == common.CacheKeyLatest {
			rpcss.smartRouterEndpointMetrics.RecordCacheLatestHitAge(chainId, apiInterface, report.HitAge)
		}
	}
	if !report.HasKey {
		return
	}
	// How the request is spelled is read here, behind the flag, and nowhere else: a router run
	// without it never reads it. The key the lookup used is the request's own either way.
	found, plainKey := chainlib.CacheKeySpelling(protocolMessage, chainId)
	for _, spelling := range cacheSpellings {
		if found&spelling.found != 0 {
			rpcss.smartRouterEndpointMetrics.RecordCacheLookupSpelling(chainId, apiInterface, method, spelling.label)
		}
	}
	report.SpellingKeyFingerprint, report.HasSpellingKey = common.CacheKeyFingerprint(plainKey)
}

// cacheSpellings gives each spelling cacheformat reads the label it is counted under.
var cacheSpellings = []struct {
	found cacheformat.Spelling
	label string
}{
	{cacheformat.SpellingEVMHexCase, common.CacheSpellingEVMHexCase},
	{cacheformat.SpellingJSONRPCEmptyParams, common.CacheSpellingJSONRPCEmptyParams},
	{cacheformat.SpellingRESTQuery, common.CacheSpellingRESTQuery},
	{cacheformat.SpellingEVMHexPrefix, common.CacheSpellingEVMHexPrefix},
	{cacheformat.SpellingEVMHexLeadingZero, common.CacheSpellingEVMHexLeadingZero},
	{cacheformat.SpellingJSONRPCNullParams, common.CacheSpellingJSONRPCNullParams},
	{cacheformat.SpellingJSONStringEscape, common.CacheSpellingJSONStringEscape},
}

// noteNoTierServed records that the tiers this attempt asked served nothing, so the attempt goes on
// to look for a provider: under the key its primary lookup used, the request takes its place in
// cacheFlights, once per client request, and says whether another request for the same key was
// already there. An attempt that made no primary lookup has no key and takes no place. The
// request keeps the attempt's report, which no result carries if the attempt sends nothing.
func (rpcss *RPCSmartRouterServer) noteNoTierServed(ctx context.Context, report *common.CacheLookupReport, protocolMessage chainlib.ProtocolMessage, keyBlock int64) {
	if !rpcss.additionalCacheMetrics {
		return
	}
	flight := cacheFlightFrom(ctx)
	if report.HasKey {
		first, others := flight.enter(rpcss.cacheFlights, cacheFlightKey{fingerprint: report.KeyFingerprint, block: keyBlock})
		report.InFlight = others
		if first && others {
			chainId, apiInterface := rpcss.GetChainIdAndApiInterface()
			rpcss.smartRouterEndpointMetrics.RecordCacheMissInFlight(chainId, apiInterface, protocolMessage.GetApi().GetName())
		}
	}
	flight.noteLookup(*report)
}

// cacheWriteSkipped records that reply is not written to the cache, and why. A reply over
// --cache-max-entry-bytes is counted without --additional-cache-metrics too.
func (rpcss *RPCSmartRouterServer) cacheWriteSkipped(protocolMessage chainlib.ProtocolMessage, relayResult *common.RelayResult, reason string) {
	if rpcss.additionalCacheMetrics {
		relayResult.CacheWrite = common.CacheWriteDecision{Skip: reason}
	} else if reason != common.CacheWriteSkipSize {
		return
	}
	chainId, apiInterface := rpcss.GetChainIdAndApiInterface()
	rpcss.smartRouterEndpointMetrics.RecordCacheWriteSkipped(chainId, apiInterface, protocolMessage.GetApi().GetName(), reason)
}

// cacheWriteGated records a reply that one of the three gates before tryCacheWrite kept out of the
// cache: it came from a url held out of rotation (FromUnverifiedURL), the request was served
// without an extension it asked for (skipCacheWriteAfterDegrade), or it won a cross-validation that
// compared one field (writesCrossValidationWinner). degraded says the second holds. Like
// tryCacheWriteResolved, it records nothing while no cache is active.
func (rpcss *RPCSmartRouterServer) cacheWriteGated(protocolMessage chainlib.ProtocolMessage, relayResult *common.RelayResult, degraded bool) {
	if rpcss.cache == nil || !rpcss.cache.CacheActive() {
		return
	}
	reason := common.CacheWriteSkipCompareField
	switch {
	case relayResult.FromUnverifiedURL:
		reason = common.CacheWriteSkipUnverifiedURL
	case degraded:
		reason = common.CacheWriteSkipDegradedExtension
	}
	rpcss.cacheWriteSkipped(protocolMessage, relayResult, reason)
}

// cacheWritten records that reply was handed to the cache backend, under which kind of key and into
// which store.
func (rpcss *RPCSmartRouterServer) cacheWritten(protocolMessage chainlib.ProtocolMessage, relayResult *common.RelayResult, identity bool, requestedBlock, finalizationDistance int64, finalized bool) {
	if !rpcss.additionalCacheMetrics {
		return
	}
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

// cacheFlights counts, for each cache key, the client requests on this router that no cache tier
// served and that have not ended yet. A request that finds its key already here is one that a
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

// cacheFlight is what one client request keeps of its cache step across its attempts: its place in
// cacheFlights, and the report of its latest attempt's cache step. Each attempt runs its own
// lookup, a retry after the first and a hedge beside it, so the request enters on the first attempt
// no tier serves and the later ones read what that one found. A nil cacheFlight, which a relay that
// did not come through SendParsedRelay has, tracks nothing.
type cacheFlight struct {
	mu      sync.Mutex
	flights *cacheFlights
	key     cacheFlightKey
	entered bool
	others  bool
	// lookup is the cache step of the request's latest attempt, which relay_end reads when the
	// relay ends with a result no attempt made; noted is true once an attempt has left one.
	lookup common.CacheLookupReport
	noted  bool
}

// noteLookup keeps report as the cache step of the request's latest attempt.
func (c *cacheFlight) noteLookup(report common.CacheLookupReport) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lookup, c.noted = report, true
}

// latestLookup is the report noteLookup kept last, false when no attempt ran the cache step.
func (c *cacheFlight) latestLookup() (common.CacheLookupReport, bool) {
	if c == nil {
		return common.CacheLookupReport{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lookup, c.noted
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

// trackCacheFlight is withCacheFlight on a router run with --additional-cache-metrics. Without the
// flag it returns ctx as it is and a nil cacheFlight, which tracks nothing.
func (rpcss *RPCSmartRouterServer) trackCacheFlight(ctx context.Context) (context.Context, *cacheFlight) {
	if !rpcss.additionalCacheMetrics {
		return ctx, nil
	}
	return withCacheFlight(ctx)
}

func cacheFlightFrom(ctx context.Context) *cacheFlight {
	flight, _ := ctx.Value(cacheFlightCtxKey{}).(*cacheFlight)
	return flight
}
