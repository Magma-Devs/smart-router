package core

import (
	"context"
	"time"
)

// KVStore is the storage surface the cache Engine runs on. The engine owns all
// cache semantics (key derivation, lookup precedence, seen-block validity,
// LATEST resolution, TTL selection); a store owns only representation and
// atomicity. Keys are opaque strings produced by this package's key builders —
// adapters may route on the kind prefix (see keys.go) but must never parse
// further.
//
// Two int64 write ops carry greater-OR-EQUAL semantics deliberately: an equal
// observation must rewrite the entry (refreshing its lifetime), or an actively
// observed but non-advancing chain tip would expire out from under its readers.
//
// The chain-tip pair is separate from the plain int64 pair because its
// freshness model differs: a chain tip has a fixed freshness horizon decided at
// write time and reads report staleness, and the write guard honours the same
// horizon: a stale tip is unreadable and fences nothing, so a lower write
// replaces it (MAG-3755).
// StickyPin is one fleet-wide sticky-session claim: the upstream bound to a sticky id, and the
// router epoch the binding was made in. Provider is the upstream's NAME (its routing identity,
// unique per chain + api interface), never a URL — URLs carry credentials. Epoch is the fallback
// for a reader that is not told how long the claim still lives (TimeLeft below): it then applies
// the staleness rule the pod-local pin table applies, without any clock comparison, because
// epochs are derived from wall clock and every pod computes the same number independently.
//
// TimeLeft and Created are filled by the store on the way OUT and ignored on the way in. TimeLeft
// is how long the store will still hold the claim, measured on the store's own clock, so a router
// can stop trusting its local copy at the moment the store forgets the claim (MAG-4128). Zero
// means the store did not say, and the reader falls back to the epoch rule. Created is true only
// on the write that stored the claim: a write that found a live claim gets that claim back with
// Created false, whichever upstream it names.
//
// Replaces is the opposite: read on the way IN and never stored or returned. It names the upstream
// of the one claim this write may take the place of (MAG-6881), so a router can move a session off
// an upstream that is gone or down. Empty means the write takes the place of nothing.
type StickyPin struct {
	Provider string
	Epoch    uint64
	TimeLeft time.Duration
	Created  bool
	Replaces string
}

// EndpointObservation is one pod's published poll result for one upstream endpoint: the block
// it saw and which pod saw it (the fleet tracker gate, MAG-2981). The store stamps it on write
// and reports an age on read, so no writing POD's wall clock enters a peer's freshness decision.
// Whether one clock does both depends on the store: the cache server's in-memory store stamps
// and measures on its own clock; the RESP store stamps with the key primary's TIME and measures
// with the read client's TIME, which is a different server under read-addresses (and an
// arbitrary shard under Cluster). Skew between those servers is bounded only by the entry's TTL
// (2× the freshness window), not cancelled — see redisstore's PublishEndpointObservation.
type EndpointObservation struct {
	Block int64
	PodID string
}

type KVStore interface {
	// GetEntries fetches relay envelopes for the given keys, index-aligned with
	// the input; a nil element is a miss. Adapters should batch where the
	// transport allows (one pipeline execution); an in-process store may simply
	// read sequentially.
	GetEntries(ctx context.Context, keys []string) ([]*Envelope, error)
	SetEntry(ctx context.Context, key string, env *Envelope, ttl time.Duration) error

	// Plain monotonic int64 (shared-state tip). Missing key reads as (0, false).
	GetInt64(ctx context.Context, key string) (int64, bool, error)
	SetInt64IfGreaterOrEqual(ctx context.Context, key string, value int64, ttl time.Duration) error

	// Chain tip with a write-time freshness horizon. fresh=false means unknown
	// (missing or stale).
	GetChainTip(ctx context.Context, key string) (block int64, fresh bool, err error)
	// SetChainTipIfGreaterOrEqualOrStale adopts block unless the stored tip is
	// both higher and still fresh. While fresh the tip is a monotonic maximum,
	// so a lagging writer cannot drag it backward; once its freshness horizon
	// has passed a lower write replaces it, so a false high value that no
	// writer keeps refreshing stops fencing honest writers the moment readers
	// stop trusting it. Same rule the router's own ChainState applies to its
	// tip (MAG-3755). An equal or higher block always writes and refreshes the
	// horizon. In a keyspace written less often than the horizon the tip is
	// simply the last writer's value, which is also all a reader could use.
	// Fresh is judged on the incoming writer's clock against a deadline the
	// previous writer stamped on its own, so on a store that routers write with
	// their own clocks (the RESP backend; the in-memory store has just one) a
	// writer whose clock runs ahead sees the fence shortened by its lead, and
	// gone once the lead reaches DefaultExpirationForNonFinalized (500ms): the
	// guard fails open and adopts that writer's lower write, which costs tip
	// lag rather than trust, because a router only ever publishes a head it
	// believed itself (replyLatestBlockForCacheWrite).
	SetChainTipIfGreaterOrEqualOrStale(ctx context.Context, key string, block int64) error

	// Block-hash → height scalars. Missing key reads as (0, false).
	GetHeight(ctx context.Context, key string) (int64, bool, error)

	// GetHeights fetches heights for the given keys, index-aligned with the
	// input; a false in the second slice is a miss. Adapters should batch where
	// the transport allows, for the same reason GetEntries does: a relay may
	// carry several block hashes, the lookup runs inside the caller's per-relay
	// cache budget (common.CacheTimeout, 50ms), and an adapter cannot batch
	// across separate GetHeight calls — over a remote backend that is one
	// network round trip per hash, and enough of them turn a warm cache into a
	// miss. An in-process store may simply read sequentially.
	GetHeights(ctx context.Context, keys []string) ([]int64, []bool, error)

	SetHeight(ctx context.Context, key string, height int64, ttl time.Duration) error

	// Sticky-session pins, claimed FIRST-WRITER-WINS.
	//
	// A pin binds one sticky session id to one upstream so every router replica routes that id
	// to the same node. Unlike the two int64 pairs above, the write is not monotonic and not
	// last-write-wins: it must not overwrite a live claim. Pods judge upstream health locally,
	// so under last-write-wins two pods with different health views would overwrite each other
	// indefinitely and the id would never settle.
	//
	// The one claim a write may take the place of is the one naming pin.Replaces, compared and
	// written in the same atomic step (MAG-6881). A claim naming any other upstream stands, so of
	// two pods moving a session off one dead upstream, the second is handed the first one's choice.
	// The claim it stores is a new one, with the whole ttl to live.
	//
	// SetStickyIfAbsent returns the EFFECTIVE pin — the claim just accepted, or the live claim
	// that beat it. Returning the winner rather than a bare "did I win" is what lets a losing
	// pod adopt the winner inside the request that raced, with no second round trip.
	//
	// A store must implement this atomically. A read-then-write in the adapter is not enough:
	// the whole point is to resolve a race between two pods.
	GetSticky(ctx context.Context, key string) (StickyPin, bool, error)
	SetStickyIfAbsent(ctx context.Context, key string, pin StickyPin, ttl time.Duration) (StickyPin, error)

	// Endpoint observations, BLOCK-MONOTONIC WHILE LIVE.
	//
	// PublishEndpointObservation stores an observation unless a live entry already holds a
	// higher block: a lower block from a slower peer must not regress what the fleet has seen.
	// An equal-or-higher block replaces the entry and refreshes its stamp; an expired entry is
	// always replaced (a reorg or a fresh restart may legitimately publish a lower block once the
	// old one aged out). Returns whether the write applied.
	//
	// GetEndpointObservation returns the live entry with its age measured by the STORE, or
	// found=false for a miss or an expired entry. Age is a store-side measurement on purpose:
	// the reader compares it against a freshness window, and two pods' wall clocks are not a
	// thing the gate should have to trust. A store spread over several servers may stamp and
	// measure on different servers' clocks (see EndpointObservation); the TTL still bounds how
	// stale an entry can be served.
	PublishEndpointObservation(ctx context.Context, key string, obs EndpointObservation, ttl time.Duration) (applied bool, err error)
	GetEndpointObservation(ctx context.Context, key string) (obs EndpointObservation, age time.Duration, found bool, err error)

	// Purge drops every entry this store holds (the FlushCache RPC).
	Purge(ctx context.Context) error
}
