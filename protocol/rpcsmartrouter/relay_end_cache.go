package rpcsmartrouter

import (
	"context"
	"strconv"
	"time"

	zerolog "github.com/rs/zerolog"

	"github.com/magma-Devs/smart-router/protocol/common"
)

// relay_end's cache.lookup beside the common.CacheLookup* results, and its cache.write beside the
// two stores.
const (
	// relayEndCacheBypassed: a rule kept the attempt from asking any tier; cache.bypass names it.
	relayEndCacheBypassed = "bypassed"
	// relayEndCacheNoLookup: the attempt recorded no primary lookup and no rule, as when the
	// primary tier was not active when the attempt reached the cache step.
	relayEndCacheNoLookup = "none"
	// relayEndCacheWriteSkipped: the reply was not written; cache.write_skip names why.
	relayEndCacheWriteSkipped = "skipped"
)

// relayEndCache is relay_end's cache object: what the cache step did on the attempt whose result
// the relay ended with, and what the router decided about writing that result's reply.
type relayEndCache struct {
	lookup      string
	bypass      string
	key         string // the cache key's fingerprint, 16 hex digits; "" when no key was computed
	keyKind     string
	spellingKey string // the fingerprint of the key of the request written the plain way; "" when that is its own key
	inFlight    bool
	age         time.Duration // how old the entry a hit found is; read only when hasAge is true
	hasAge      bool
	write       string
	writeSkip   string
}

// relayEndCacheOf reads the object off the result the relay ended with. Nil when that result
// carries nothing of the cache step: no cache is configured, or the result was built off the
// relay path.
func relayEndCacheOf(result *common.RelayResult) *relayEndCache {
	if result == nil {
		return nil
	}
	report, decision := result.CacheLookup, result.CacheWrite
	if report.PrimaryResult == "" && report.Bypass == "" && decision == (common.CacheWriteDecision{}) {
		return nil
	}
	cache := &relayEndCache{lookup: relayEndCacheNoLookup, keyKind: report.KeyKind, inFlight: report.InFlight, age: report.HitAge, hasAge: report.HasHitAge}
	switch {
	case report.PrimaryResult != "":
		cache.lookup = report.PrimaryResult
	case report.Bypass != "":
		cache.lookup, cache.bypass = relayEndCacheBypassed, report.Bypass
	}
	if report.HasKey {
		cache.key = cacheKeyHex(report.KeyFingerprint)
		if report.HasSpellingKey {
			cache.spellingKey = cacheKeyHex(report.SpellingKeyFingerprint)
		}
	}
	switch {
	case decision.Skip != "":
		cache.write, cache.writeSkip = relayEndCacheWriteSkipped, decision.Skip
	case decision.Store != "":
		cache.write = decision.Store
	}
	return cache
}

// relayEndCacheFor is relay_end's cache object on a router run with --additional-cache-metrics:
// relayEndCacheOf the result the relay ended with, and, when that result carries nothing of the
// cache step, as one the router made itself does (a relay that ran out of time, a cross-validated
// round with no agreement), the cache step of the request's latest attempt. Without the flag
// relay_end has no cache object, whatever the result carries.
func (rpcss *RPCSmartRouterServer) relayEndCacheFor(ctx context.Context, result *common.RelayResult) *relayEndCache {
	if !rpcss.additionalCacheMetrics {
		return nil
	}
	if cache := relayEndCacheOf(result); cache != nil {
		return cache
	}
	if report, noted := cacheFlightFrom(ctx).latestLookup(); noted {
		return relayEndCacheOf(&common.RelayResult{CacheLookup: report})
	}
	return nil
}

// cacheKeyHex writes a key fingerprint as 16 hex digits, leading zeros kept, so every value has one
// length and a prefix of it selects a fixed share of all keys.
func cacheKeyHex(fingerprint uint64) string {
	const digits = 16
	hex := strconv.FormatUint(fingerprint, 16)
	for len(hex) < digits {
		hex = "0" + hex
	}
	return hex
}

func (c *relayEndCache) MarshalZerologObject(event *zerolog.Event) {
	event.Str("lookup", c.lookup)
	if c.bypass != "" {
		event.Str("bypass", c.bypass)
	}
	if c.key != "" {
		event.Str("key", c.key).Str("key_kind", c.keyKind)
	}
	if c.spellingKey != "" {
		event.Str("spelling_key", c.spellingKey)
	}
	if c.inFlight {
		event.Bool("in_flight", true)
	}
	if c.hasAge {
		event.Int64("age_ms", c.age.Milliseconds())
	}
	if c.write != "" {
		event.Str("write", c.write)
	}
	if c.writeSkip != "" {
		event.Str("write_skip", c.writeSkip)
	}
}

// relayEndMerge is relay_end's merge object: the wait the request made for another request's answer
// to its cache key (--inflight-merge).
type relayEndMerge struct {
	layer  string
	ending string
	wait   time.Duration
	leader string // the GUID of the request waited on; "" when it has none
}

// relayEndMergeOf is the object for a request's wait, nil when it made none.
func relayEndMergeOf(waited common.CacheMerge) *relayEndMerge {
	if !waited.Waited() {
		return nil
	}
	return &relayEndMerge{layer: waited.Layer, ending: waited.Ending, wait: waited.Wait, leader: waited.Leader}
}

func (m *relayEndMerge) MarshalZerologObject(event *zerolog.Event) {
	event.Str("layer", m.layer).Str("ending", m.ending).Int64("wait_ms", m.wait.Milliseconds())
	if m.leader != "" {
		event.Str("leader", m.leader)
	}
}
