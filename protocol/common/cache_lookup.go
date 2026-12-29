package common

import (
	"encoding/binary"
	"strings"
	"time"
)

// Cache tier and lookup-outcome values. Defined here rather than in protocol/metrics
// because two consumers now share them — the cache_tier/outcome metric labels and the
// per-request Router-Cache-Tier / Router-Cache-Outcome headers (MAG-3540) — and a metric
// label that disagreed with the header on the same request would defeat the point of
// having both. protocol/metrics aliases these; protocol/common must not import it.
const (
	CacheTierPrimary   = "primary"
	CacheTierSecondary = "secondary"
	// CacheTierNone is header-only: no tier served this response. It is emitted
	// explicitly rather than by omitting the header, so an absent Router-Cache-Tier can
	// only mean "router too old / directive not honored" and never "a provider served
	// it". Without it a test could pass having measured nothing.
	CacheTierNone = "none"

	// The four lookup outcomes, shared verbatim with the smartrouter_cache_* metric
	// labels. A tier reporting one of these was actually consulted on this request.
	CacheOutcomeHit     = "hit"
	CacheOutcomeMiss    = "miss"
	CacheOutcomeError   = "error"
	CacheOutcomeTimeout = "timeout"

	// The three not-consulted values. Header-only — no lookup happened, so there is
	// nothing to count and none of these ever labels a metric. They are kept distinct
	// rather than collapsed into one "n/a" because each sends the reader somewhere
	// different when a cache assertion fails.
	//
	// CacheOutcomeOff: the tier is unconfigured or its client reports itself
	// disconnected. The overwhelmingly common cause of a surprising secondary-cache
	// result, and the one an operator can fix.
	CacheOutcomeOff = "off"
	// CacheOutcomeSkipped: the tier is active but was not asked on this attempt —
	// either a bypass rule applied to both tiers (cross-validation, stateful,
	// router-force-cache-refresh, a non-cacheable requested block, a retry after a
	// cached node error), or the primary already hit and the secondary is only
	// consulted after a primary non-hit.
	CacheOutcomeSkipped = "skipped"
	// CacheOutcomeUnknown: this response was never built on a path that performs a
	// cache lookup at all (a fail-fast result, a synthesized error). Reported rather
	// than guessed "off": the tier may well be live, this response simply carries no
	// observation of it.
	CacheOutcomeUnknown = "unknown"
)

// Why no cache tier was asked on an attempt: CacheLookupReport.Bypass, the reason label of
// smartrouter_cache_lookup_bypassed_total and relay_end's cache.bypass. A closed enum, in the
// order sendRelayToEndpoint tests the rules.
const (
	CacheBypassCrossValidation  = "cross_validation"
	CacheBypassStateful         = "stateful"
	CacheBypassNodeBound        = "node_bound"
	CacheBypassNeverCache       = "never_cache"
	CacheBypassForceRefresh     = "force_refresh"
	CacheBypassNodeSteering     = "node_steering"
	CacheBypassCachedErrorRetry = "cached_error_retry"
	CacheBypassNoBlock          = "no_block"
	CacheBypassKeyError         = "key_error"
)

// CacheBypassReasons lists the enum above, for the documents and tests that must name every value.
var CacheBypassReasons = []string{
	CacheBypassCrossValidation, CacheBypassStateful, CacheBypassNodeBound, CacheBypassNeverCache,
	CacheBypassForceRefresh, CacheBypassNodeSteering, CacheBypassCachedErrorRetry, CacheBypassNoBlock,
	CacheBypassKeyError,
}

// What a primary lookup found, in more detail than the four outcomes: CacheLookupReport.PrimaryResult,
// the result label of smartrouter_cache_lookup_results_total and relay_end's cache.lookup. A closed
// enum. Each value belongs to one outcome: hit to hit; not_found, stale, hash_mismatch, miss and
// passed_over to miss; unusable and error to error; timeout to timeout.
const (
	CacheLookupHit = "hit"
	// CacheLookupNotFound: the backend holds no entry under the key.
	CacheLookupNotFound = "not_found"
	// CacheLookupStale: the backend holds an entry and refused it, because the entry was written
	// at an older chain tip than the lookup asks for.
	CacheLookupStale = "stale"
	// CacheLookupHashMismatch: the backend holds an entry bound to another block hash.
	CacheLookupHashMismatch = "hash_mismatch"
	// CacheLookupMiss: a clean miss from a backend that does not say which of the three above it
	// was (the gRPC cache-be).
	CacheLookupMiss = "miss"
	// CacheLookupPassedOver: the entry is a reply this router never writes, so it is not served.
	CacheLookupPassedOver = "passed_over"
	// CacheLookupUnusable: the entry's bytes are not a reply this router can serve on the interface.
	CacheLookupUnusable = "unusable"
	CacheLookupError    = "error"
	CacheLookupTimeout  = "timeout"
)

// CacheLookupResults lists the enum above.
var CacheLookupResults = []string{
	CacheLookupHit, CacheLookupNotFound, CacheLookupStale, CacheLookupHashMismatch, CacheLookupMiss,
	CacheLookupPassedOver, CacheLookupUnusable, CacheLookupError, CacheLookupTimeout,
}

// The kind of key a request is cached under: CacheLookupReport.KeyKind, the key label of
// smartrouter_cache_lookup_results_total and smartrouter_cache_writes_total, and relay_end's
// cache.key_kind. A closed enum.
const (
	// CacheKeyIdentity: the request names an object by its hash, or asks for a page of Starknet
	// events from a fixed block, and the entry lives under one constant key whatever the chain tip
	// is.
	CacheKeyIdentity = "identity"
	// CacheKeyFinalBlock: the request names a block number the router's tip puts past the
	// chain's finalization distance.
	CacheKeyFinalBlock = "final_block"
	// CacheKeyRecentBlock: the request names a block number that is not final yet, or the router
	// knows no tip to judge it by.
	CacheKeyRecentBlock = "recent_block"
	// CacheKeyLatest: the request names the newest block, so its key holds the tip the router
	// knew and moves with every block.
	CacheKeyLatest = "latest"
	// CacheKeyTag: the request names another block tag (earliest, pending, safe, finalized).
	CacheKeyTag = "tag"
)

// CacheKeyKinds lists the enum above.
var CacheKeyKinds = []string{CacheKeyIdentity, CacheKeyFinalBlock, CacheKeyRecentBlock, CacheKeyLatest, CacheKeyTag}

// A way a request is written that gives it a cache key of its own, though the plain way of writing
// it asks the same question: the spelling label of smartrouter_cache_lookup_spellings_total. A
// closed enum. The protocol reads the first three as it reads the plain way, and relay_end's
// cache.spelling_key is the key of the request written without them. The last four are counted
// and belong to no key.
const (
	// CacheSpellingEVMHexCase: an eth_, debug_ or trace_ call whose params hold a string of 0x
	// and hex digits with a digit in upper case.
	CacheSpellingEVMHexCase = "evm_hex_case"
	// CacheSpellingJSONRPCEmptyParams: a JSON-RPC or Tendermint RPC call written with
	// "params":[], which it may leave out.
	CacheSpellingJSONRPCEmptyParams = "jsonrpc_empty_params"
	// CacheSpellingRESTQuery: a REST url whose query pairs are not in the order of their names,
	// or whose query holds a percent-escape in lower case.
	CacheSpellingRESTQuery = "rest_query"
	// CacheSpellingEVMHexPrefix: an eth_, debug_ or trace_ call whose params hold a string of 0X
	// and hex digits.
	CacheSpellingEVMHexPrefix = "evm_hex_prefix"
	// CacheSpellingEVMHexLeadingZero: an eth_, debug_ or trace_ call whose params hold a hex
	// string of 2 to 16 digits that starts with a zero: a quantity written with a leading zero,
	// or bytes that short.
	CacheSpellingEVMHexLeadingZero = "evm_hex_leading_zero"
	// CacheSpellingJSONRPCNullParams: a JSON-RPC or Tendermint RPC call written with
	// "params":null.
	CacheSpellingJSONRPCNullParams = "jsonrpc_null_params"
	// CacheSpellingJSONStringEscape: a JSON-RPC or Tendermint RPC request with a string that
	// holds an escape its writer had no need of, as \u0041 for A.
	CacheSpellingJSONStringEscape = "json_string_escape"
)

// CacheSpellings lists the enum above.
var CacheSpellings = []string{
	CacheSpellingEVMHexCase, CacheSpellingJSONRPCEmptyParams, CacheSpellingRESTQuery, CacheSpellingEVMHexPrefix,
	CacheSpellingEVMHexLeadingZero, CacheSpellingJSONRPCNullParams, CacheSpellingJSONStringEscape,
}

// The holds the hold replay tries, as shares of the chain's average block time: the share label of
// smartrouter_cache_hold_replay_total, and what --cache-latest-block-share would be set to for that
// hold. A closed enum.
const (
	CacheHoldQuarterBlock = "0.25"
	CacheHoldHalfBlock    = "0.5"
	CacheHoldWholeBlock   = "1"
)

// CacheHoldShares lists the enum above.
var CacheHoldShares = []string{CacheHoldQuarterBlock, CacheHoldHalfBlock, CacheHoldWholeBlock}

// What a hold would have done with a request: the result label of
// smartrouter_cache_hold_replay_total. All but CacheHoldAskedOnHit are about a request a provider
// answered. A closed enum.
const (
	// CacheHoldAsked: no held answer was there for the request, or its lookup failed or refused the
	// entry it found, so it goes to a provider under the hold too.
	CacheHoldAsked = "asked"
	// CacheHoldSame: a held answer was there and it is the answer the provider gave.
	CacheHoldSame = "same"
	// CacheHoldChanged: a held answer was there, and the provider that gave it now answers
	// differently.
	CacheHoldChanged = "changed"
	// CacheHoldChangedAcrossProviders: a held answer was there and differs from the one another
	// provider gave. The two providers may differ on the same block, so the time between the
	// answers is not all of the difference.
	CacheHoldChangedAcrossProviders = "changed_across_providers"
	// CacheHoldAskedOnHit: the cache answered the request, from an entry newer than the answer the
	// hold kept, whose time is up. Under the hold that newer entry was never written, so the request
	// goes to a provider.
	CacheHoldAskedOnHit = "asked_on_hit"
)

// CacheHoldResults lists the enum above.
var CacheHoldResults = []string{CacheHoldAsked, CacheHoldSame, CacheHoldChanged, CacheHoldChangedAcrossProviders, CacheHoldAskedOnHit}

// The store a reply is written to, which decides how long it lives: CacheWriteDecision.Store, the
// store label of smartrouter_cache_writes_total and relay_end's cache.write. A closed enum.
const (
	CacheStoreFinalized    = "finalized"
	CacheStoreNonFinalized = "non_finalized"
)

// Why a reply the router served is not written to its cache: CacheWriteDecision.Skip, the reason
// label of smartrouter_cache_write_skipped_total and relay_end's cache.write_skip. A closed enum,
// in the order the gates are tested: the three before tryCacheWriteResolved, then its own.
const (
	CacheWriteSkipUnverifiedURL      = "unverified_url"
	CacheWriteSkipDegradedExtension  = "degraded_extension"
	CacheWriteSkipCompareField       = "compare_field"
	CacheWriteSkipStateful           = "stateful"
	CacheWriteSkipNodeBound          = "node_bound"
	CacheWriteSkipNeverCache         = "never_cache"
	CacheWriteSkipForceRefresh       = "force_refresh"
	CacheWriteSkipNodePin            = "node_pin"
	CacheWriteSkipNodeExclusion      = "node_exclusion"
	CacheWriteSkipNodeError          = "node_error"
	CacheWriteSkipFailedBatchElement = "failed_batch_element"
	CacheWriteSkipNotFoundAnswer     = "not_found_answer"
	CacheWriteSkipNeverCachedAnswer  = "never_cached_answer"
	CacheWriteSkipNoReply            = "no_reply"
	CacheWriteSkipNoBlock            = "no_block"
	CacheWriteSkipStatus             = "status"
	CacheWriteSkipSize               = "size"
	CacheWriteSkipEmptyResult        = "empty_result"
	CacheWriteSkipNoAnswerForBlock   = "no_answer_for_block"
	CacheWriteSkipGraphQLNotClean    = "graphql_not_clean"
	CacheWriteSkipKeyError           = "key_error"
	CacheWriteSkipUnsettledPage      = "unsettled_page"
	CacheWriteSkipNoTip              = "no_tip"
	CacheWriteSkipOlderThanTip       = "older_than_tip"
	CacheWriteSkipBlockTag           = "block_tag"
)

// CacheWriteSkipReasons lists the enum above.
var CacheWriteSkipReasons = []string{
	CacheWriteSkipUnverifiedURL, CacheWriteSkipDegradedExtension, CacheWriteSkipCompareField, CacheWriteSkipStateful, CacheWriteSkipNodeBound,
	CacheWriteSkipNeverCache, CacheWriteSkipForceRefresh, CacheWriteSkipNodePin, CacheWriteSkipNodeExclusion, CacheWriteSkipNodeError,
	CacheWriteSkipFailedBatchElement, CacheWriteSkipNotFoundAnswer, CacheWriteSkipNeverCachedAnswer,
	CacheWriteSkipNoReply, CacheWriteSkipNoBlock, CacheWriteSkipStatus, CacheWriteSkipSize,
	CacheWriteSkipEmptyResult, CacheWriteSkipNoAnswerForBlock, CacheWriteSkipGraphQLNotClean,
	CacheWriteSkipKeyError, CacheWriteSkipUnsettledPage, CacheWriteSkipNoTip, CacheWriteSkipOlderThanTip,
	CacheWriteSkipBlockTag,
}

// CacheWriteDecision is what the router decided about writing one reply to its cache. The zero
// value means no decision was made: no cache is active, or the reply is one attempt of a
// cross-validated request, whose winner alone is decided on.
type CacheWriteDecision struct {
	// Store is CacheStoreFinalized or CacheStoreNonFinalized when the reply was handed to the
	// backend, "" when it was not.
	Store string
	// Skip is the reason the reply was not handed to the backend, "" when it was.
	Skip string
}

// Where a request waited for another request's answer to the same cache key (--inflight-merge):
// CacheMerge.Layer, the layer label of smartrouter_inflight_merge_total and relay_end's merge.layer.
const (
	// CacheMergeLayerPod: on a request of this router process.
	CacheMergeLayerPod = "pod"
	// CacheMergeLayerStore: on a request of another router process, through its claim in the
	// cache store (--inflight-merge store).
	CacheMergeLayerStore = "store"
)

// CacheMergeLayers lists the enum above.
var CacheMergeLayers = []string{CacheMergeLayerPod, CacheMergeLayerStore}

// How such a wait ended: CacheMerge.Ending, the ending label of smartrouter_inflight_merge_total and
// relay_end's merge.ending. A closed enum. Only served answers the request; after every other one
// it goes to a provider, as a request that did not wait does.
const (
	// CacheMergeServed: the request was answered with the reply of the request it waited on.
	CacheMergeServed = "served"
	// CacheMergeNotShared: the request waited on ended with no reply the cache would keep.
	CacheMergeNotShared = "not_shared"
	// CacheMergeFailedCheck: the reply does not pass the checks a lookup makes for this request,
	// as when it is older than the block the request's caller has seen.
	CacheMergeFailedCheck = "failed_check"
	// CacheMergeWaitedOut: the request waited on had not ended when the wait's limit came. On the
	// store layer the limit is also the life of the other process's claim, which began before the
	// wait did.
	CacheMergeWaitedOut = "waited_out"
	// CacheMergeCancelled: this request's own context ended first.
	CacheMergeCancelled = "cancelled"
	// CacheMergeStoreError: a call to the cache store failed or ran over its budget while the
	// request waited on another router process. The store layer alone ends this way.
	CacheMergeStoreError = "store_error"
)

// CacheMergeEndings lists the enum above.
var CacheMergeEndings = []string{
	CacheMergeServed, CacheMergeNotShared, CacheMergeFailedCheck, CacheMergeWaitedOut, CacheMergeCancelled,
	CacheMergeStoreError,
}

// Why a request at the merge neither led nor waited, and went to a provider: the reason label of
// smartrouter_inflight_merge_not_joined_total. A closed enum.
const (
	// CacheMergeKeyHeld: the last provider call for the key ended with nothing to share, and the key
	// is not joined for a while after that. On the store layer it is the mark another router process
	// left in the store.
	CacheMergeKeyHeld = "held"
	// CacheMergeTooOld: another request for the key is out, for as long as this one may wait or longer.
	CacheMergeTooOld = "too_old"
)

// CacheMergeNotJoinedReasons lists the enum above.
var CacheMergeNotJoinedReasons = []string{CacheMergeKeyHeld, CacheMergeTooOld}

// What the call that takes a claim in the cache store found: the result label of
// smartrouter_inflight_merge_claim_milliseconds. A closed enum.
const (
	// CacheMergeClaimTaken: the claim was free, and the request holds it.
	CacheMergeClaimTaken = "taken"
	// CacheMergeClaimHeld: another router process holds it, and the request waits.
	CacheMergeClaimHeld = "held"
	// CacheMergeClaimNothingStored: its last holder stored no entry, and nobody takes it for a while.
	CacheMergeClaimNothingStored = "nothing_stored"
	// CacheMergeClaimError: the call failed, ran over its budget or was cut short.
	CacheMergeClaimError = "error"
)

// CacheMergeClaimResults lists the enum above.
var CacheMergeClaimResults = []string{CacheMergeClaimTaken, CacheMergeClaimHeld, CacheMergeClaimNothingStored, CacheMergeClaimError}

// CacheMergeNone is CacheMerge.HeaderValue for a request that waited on no other.
const CacheMergeNone = "none"

// CacheMerge is a request's wait for another request's answer to the same cache key. The zero
// value means the request did not wait.
type CacheMerge struct {
	// Layer is one of CacheMergeLayers, "" when the request did not wait.
	Layer string
	// Ending is one of CacheMergeEndings.
	Ending string
	// Wait is how long the request waited.
	Wait time.Duration
	// Leader is the GUID of the request waited on, "" when that request has none.
	Leader string
}

// Waited reports whether the request waited at all.
func (m CacheMerge) Waited() bool { return m.Layer != "" }

// Served reports whether the wait answered the request.
func (m CacheMerge) Served() bool { return m.Ending == CacheMergeServed }

// HeaderValue renders the Router-Cache-Merge value: "<layer>=<ending>", or "none" for a request
// that waited on no other.
func (m CacheMerge) HeaderValue() string {
	if !m.Waited() {
		return CacheMergeNone
	}
	return m.Layer + "=" + m.Ending
}

// CacheKeyFingerprint is the first eight bytes of a cache key's request hash, which is what
// relay_end writes of it: enough to tell two requests for the same thing apart from two requests
// for different things, and not the key itself. ok is false for a hash too short to have one.
func CacheKeyFingerprint(requestHash []byte) (fingerprint uint64, ok bool) {
	if len(requestHash) < 8 {
		return 0, false
	}
	return binary.BigEndian.Uint64(requestHash[:8]), true
}

// CacheLookupReport is what the cache tiers did on the attempt that produced a given
// RelayResult, carried on the result so it can be read at reply time.
//
// It exists because the only pre-existing answer to "which tier served request X" was
// the cache_tier metric label, incremented on a detached goroutine AFTER the reply is
// written (`go RecordCacheResult(...)`). Nothing orders the two, so a test reading the
// counter straight after its reply races it and has to poll — which makes correctness a
// matter of timing rather than of router behaviour (MAG-3540). A response header is
// immune by construction: it IS the reply, so "read after the reply" and "read the
// header" are the same instant.
//
// Per-ATTEMPT, not per-request. Retries and hedges each run their own cache lookup in
// their own sendRelayToEndpoint call, and each stamps its own results. The exception is
// a retry after a cached node error: it asks neither tier and reports each active tier
// as skipped. The report a caller sees therefore describes the lookups made on the
// attempt whose response won.
// That is what makes it race-free without a lock: every field is written before the
// attempt's relay goroutines start, and read-only thereafter.
type CacheLookupReport struct {
	// ServedTier is CacheTierPrimary, CacheTierSecondary, or CacheTierNone when a
	// provider (or nothing) answered.
	ServedTier string
	// PrimaryOutcome and SecondaryOutcome are one of the four lookup outcomes when the
	// tier was consulted, or one of the three not-consulted values when it was not.
	PrimaryOutcome   string
	SecondaryOutcome string
	// Bypass is why no tier was asked on this attempt (CacheBypass*), "" when a lookup was made
	// or no tier is active.
	Bypass string
	// PrimaryResult is what the primary lookup found (CacheLookup*), "" when the primary was
	// not asked.
	PrimaryResult string
	// KeyKind is the kind of key the lookup used (CacheKey*), "" when no key was computed.
	KeyKind string
	// KeyFingerprint is CacheKeyFingerprint of the lookup's request hash; read it only when
	// HasKey is true.
	KeyFingerprint uint64
	// SpellingKeyFingerprint is CacheKeyFingerprint of the request hash the lookup would have used
	// had the request been written the plain way (CacheSpelling*); read it only when
	// HasSpellingKey is true, which it is when that hash is not the lookup's own.
	SpellingKeyFingerprint uint64
	HasKey                 bool
	HasSpellingKey         bool
	// InFlight is true when no tier served the attempt while another request for the same key,
	// which no tier served either, had not ended on this router.
	InFlight bool
	// Merge is the attempt's wait for another request's answer to the same key (--inflight-merge),
	// the zero value when it did not wait. A result that Merge served names no tier in ServedTier.
	Merge CacheMerge
	// LookedUpAt is when the primary tier answered the lookup, zero when it was not asked.
	LookedUpAt time.Time
	// HitAge is how long before the lookup the entry it found was written, read only when
	// HasHitAge is true: the lookup is a hit on an entry that says when it was written.
	HitAge    time.Duration
	HasHitAge bool
}

// ServedBy returns a copy naming the tier that answered. A copy rather than a mutation
// so the caller's running report — which the request keeps using when this tier did not
// serve — cannot be left claiming a hit it did not produce.
func (r CacheLookupReport) ServedBy(tier string) CacheLookupReport {
	r.ServedTier = tier
	return r
}

// TierHeaderValue renders the Router-Cache-Tier value, mapping the zero value onto an
// explicit "none" so the header is never emitted empty.
func (r CacheLookupReport) TierHeaderValue() string {
	if r.ServedTier == "" {
		return CacheTierNone
	}
	return r.ServedTier
}

// OutcomeHeaderValue renders the Router-Cache-Outcome value as "primary=<x>,secondary=<y>".
//
// Both tiers are always named, always in that order, so a caller can assert the whole
// string rather than parsing for the field it cares about. An unset field renders as
// "unknown" — a result built off the cache path carries no observation of either tier,
// and reporting "off" there would state as fact something this response cannot know.
func (r CacheLookupReport) OutcomeHeaderValue() string {
	var b strings.Builder
	b.WriteString(CacheTierPrimary)
	b.WriteString("=")
	b.WriteString(outcomeOrUnknown(r.PrimaryOutcome))
	b.WriteString(",")
	b.WriteString(CacheTierSecondary)
	b.WriteString("=")
	b.WriteString(outcomeOrUnknown(r.SecondaryOutcome))
	return b.String()
}

func outcomeOrUnknown(outcome string) string {
	if outcome == "" {
		return CacheOutcomeUnknown
	}
	return outcome
}
