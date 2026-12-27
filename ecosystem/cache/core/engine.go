package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/magma-Devs/smart-router/protocol/parser"
	relaytypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

var (
	NotFoundError     = errors.New("cache entry for specific block and request wasn't found")
	HashMismatchError = errors.New("cache entry for specific block and request had a mismatching hash stored")
	EntryTypeError    = errors.New("cache entry for specific block and request had a mismatching object stored")
	ErrEmptyStickyId  = errors.New("sticky session id is empty")
	// ErrInvalidEndpointObservation rejects a publish that names no endpoint or no positive
	// block — a writer bug, refused before it reaches any store.
	ErrInvalidEndpointObservation = errors.New("invalid endpoint observation")
	// StoreError marks a failure of the underlying KVStore itself (backend
	// unreachable, timeout), as opposed to the semantic miss reasons above.
	// Joined with the raw cause so errors.Is sees both this sentinel and the
	// original chain (e.g. context.DeadlineExceeded).
	StoreError = errors.New("cache store operation failed")
)

// Engine implements the cache semantics — key derivation, finality-aware
// lookup precedence, hash validation, seen-block validity, LATEST resolution,
// shared-state tip exchange, block-hash→height bookkeeping, and TTL selection —
// over any KVStore. It is the single implementation shared by every backend;
// stores contribute representation and atomicity only.
type Engine struct {
	Store  KVStore
	Policy Policy
}

// replaceRequestedBlock maps special block constants (LATEST, SAFE, etc.) to latestBlock.
func replaceRequestedBlock(requestedBlock, latestBlock int64) int64 {
	if latestBlock == tipReadFailed {
		// Whatever the tag asked for, the store failed to answer; carry that through.
		return tipReadFailed
	}
	switch requestedBlock {
	case spectypes.LATEST_BLOCK:
		return latestBlock
	case spectypes.SAFE_BLOCK:
		return latestBlock
	case spectypes.FINALIZED_BLOCK:
		return latestBlock
	case spectypes.PENDING_BLOCK:
		return latestBlock
	case spectypes.EARLIEST_BLOCK:
		return spectypes.NOT_APPLICABLE
	}
	return requestedBlock
}

// tipReadFailed is the block chainTip answers when the store could not be READ,
// as opposed to NOT_APPLICABLE, a tip the store does not hold. Far below every
// block tag, so nothing else can produce it.
const tipReadFailed = int64(math.MinInt64)

// errChainTipUnreadable names the failure GetRelay reports for tipReadFailed.
var errChainTipUnreadable = errors.New("chain tip could not be read from the store")

// chainTip resolves the chain-level latest block: NOT_APPLICABLE when unknown
// or stale, which is a miss, and tipReadFailed when the store could not be
// read, which is not. The two used to be folded together, so a request for a
// symbolic block against a backend that never answered came back as a clean
// miss with no error and the breaker counted it as a success (Codex review of
// #406). GetRelay turns the sentinel into a store error once the requested
// block is resolved.
func (e *Engine) chainTip(ctx context.Context, chainId string) int64 {
	tip, fresh, err := e.Store.GetChainTip(ctx, ChainTipKey(chainId))
	if err != nil {
		utils.FormatDebug("chain tip unreadable", utils.LogAttr("chainId", chainId), utils.LogAttr("error", err))
		return tipReadFailed
	}
	if !fresh {
		return spectypes.NOT_APPLICABLE
	}
	return tip
}

// GetSharedTip reads the fleet's published seen-block for a shared-state id;
// 0 when disabled, missing, or unreadable.
func (e *Engine) GetSharedTip(ctx context.Context, chainId, sharedStateId string) int64 {
	if sharedStateId == "" {
		return 0
	}
	key := SharedTipKey(chainId, sharedStateId)
	value, found, err := e.Store.GetInt64(ctx, key)
	if err != nil || !found {
		utils.FormatDebug("Failed fetching state from cache for this user id", utils.LogAttr("id", key))
		return 0
	}
	utils.FormatDebug("getting seen block cache", utils.LogAttr("id", key), utils.LogAttr("value", value))
	return value
}

// SetSharedTip publishes a seen-block under a shared-state id; writes are
// max-merged (greater-or-equal, so equal observations refresh the TTL).
func (e *Engine) SetSharedTip(ctx context.Context, chainId, sharedStateId string, seenBlock int64, ttl time.Duration) {
	if sharedStateId == "" {
		return
	}
	if err := e.Store.SetInt64IfGreaterOrEqual(ctx, SharedTipKey(chainId, sharedStateId), seenBlock, ttl); err != nil {
		utils.FormatWarning("failed setting shared-state tip", err, utils.LogAttr("chainId", chainId))
	}
}

// getBlockHeightsFromHashes resolves every requested hash in ONE store call.
// It runs inside the caller's per-relay cache budget (common.CacheTimeout,
// 50ms), so a per-hash loop costs one round trip per hash on a remote backend
// and a request carrying several hashes can spend the whole budget here.
// Batching is the adapter's job — it cannot batch across separate GetHeight
// calls — so the engine hands it the whole key set at once.
func (e *Engine) getBlockHeightsFromHashes(ctx context.Context, chainId string, hashes []*relaytypes.BlockHashToHeight) []*relaytypes.BlockHashToHeight {
	if len(hashes) == 0 {
		return hashes
	}
	keys := make([]string, len(hashes))
	for i, hashToHeight := range hashes {
		keys[i] = HeightKey(chainId, hashToHeight.Hash)
	}

	heights, found, err := e.Store.GetHeights(ctx, keys)
	if err != nil {
		for _, hashToHeight := range hashes {
			hashToHeight.Height = spectypes.NOT_APPLICABLE
		}
		return hashes
	}
	for i, hashToHeight := range hashes {
		if found[i] {
			hashToHeight.Height = heights[i]
		} else {
			hashToHeight.Height = spectypes.NOT_APPLICABLE
		}
	}
	return hashes
}

func (e *Engine) setBlocksHashesToHeights(ctx context.Context, chainId string, blocksHashesToHeights []*relaytypes.BlockHashToHeight) {
	for _, hashToHeight := range blocksHashesToHeights {
		if hashToHeight.Height >= 0 {
			if err := e.Store.SetHeight(ctx, HeightKey(chainId, hashToHeight.Hash), hashToHeight.Height, e.Policy.BlocksHashesToHeights); err != nil {
				utils.FormatWarning("failed setting block hash to height", err, utils.LogAttr("chainId", chainId))
			}
		}
	}
}

// getRelayInner is the entry lookup: both finality variants are fetched in
// precedence order and the first present one is hash-validated against the
// request. A nil stored hash serves unconditionally (finalized variant); a
// stored hash must match the request's block hash exactly.
//
// chainId is the request's chain id already scoped to its key prefix; the
// caller derives it once so every key of one lookup lands in one keyspace.
func (e *Engine) getRelayInner(ctx context.Context, relayCacheGet *relaytypes.RelayCacheGet, chainId string) (*relaytypes.CacheRelayReply, error) {
	keys := RelayLookupKeys(relayCacheGet.Finalized, chainId, relayCacheGet.RequestHash, relayCacheGet.RequestedBlock)
	entries, err := e.Store.GetEntries(ctx, keys[:])
	if err != nil {
		return nil, errors.Join(StoreError, err)
	}
	var cacheVal *Envelope
	var cacheSource string
	for i, entry := range entries {
		if entry != nil {
			cacheVal = entry
			cacheSource = "temp_cache"
			if (i == 0) == relayCacheGet.Finalized {
				cacheSource = "finalized_cache"
			}
			break
		}
	}
	if cacheVal == nil {
		return nil, NotFoundError
	}
	if cacheVal.Hash == nil {
		utils.FormatDebug("returning response",
			utils.Attribute{Key: "cache_source", Value: cacheSource},
			utils.Attribute{Key: "hash", Value: "nil"},
			utils.Attribute{Key: "response_data", Value: parser.CapForDebugLine(cacheVal.Response.Data)},
		)
		return cacheVal.ToCacheReply(), nil
	}
	if bytes.Equal(cacheVal.Hash, relayCacheGet.BlockHash) {
		utils.FormatDebug("returning response",
			utils.Attribute{Key: "cache_source", Value: cacheSource},
			utils.Attribute{Key: "hash", Value: "match"},
			utils.Attribute{Key: "response_data", Value: parser.CapForDebugLine(cacheVal.Response.Data)},
		)
		return cacheVal.ToCacheReply(), nil
	}
	return nil, HashMismatchError
}

// EntrySeenBlock is the seen block an entry is stored with: the newest block its reply or its
// writer knew.
func EntrySeenBlock(replyLatestBlock, writerSeenBlock int64) int64 {
	return max(replyLatestBlock, writerSeenBlock)
}

// EntryAnswersCaller reports whether an entry stored with entrySeenBlock answers a lookup for
// requestedBlock by a caller that has seen callerSeenBlock: the entry was written knowing the
// block asked for, or the newest block the caller has seen, whichever is lower. The one test a
// lookup and a request served another request's reply (the router's in-flight merge) both apply.
func EntryAnswersCaller(entrySeenBlock, callerSeenBlock, requestedBlock int64) bool {
	return entrySeenBlock >= min(callerSeenBlock, requestedBlock)
}

// GetRelay answers a cache lookup. The returned reply is always non-nil: on a
// miss its Reply field is nil while merged seen-block and block-hash→height
// data still flow back. hit reports whether an entry was found BEFORE the
// seen-block validity check nils the reply — a rejected entry counts as a hit
// for the server's own hit/miss accounting while the caller sees a miss —
// and err carries the miss reason for logging.
func (e *Engine) GetRelay(ctx context.Context, relayCacheGet *relaytypes.RelayCacheGet) (reply *relaytypes.CacheRelayReply, hit bool, err error) {
	cacheReply := &relaytypes.CacheRelayReply{}
	var cacheReplyTmp *relaytypes.CacheRelayReply
	var seenBlock int64

	defer func() {
		if err != nil {
			cacheReply.Reply = nil
		}
	}()

	// Every key this lookup derives — the entry, the chain tip that resolves a
	// negative block, the shared-state tip, the heights — is scoped to the
	// router's keyspace. The message's own ChainId is left untouched: the gRPC
	// handler reads it after this call for its metrics label, and it must keep
	// naming the chain, not the keyspace.
	chainId := ScopedChainId(relayCacheGet.KeyPrefix, relayCacheGet.ChainId)

	originalRequestedBlock := relayCacheGet.RequestedBlock
	if originalRequestedBlock < 0 {
		getLatestBlock := e.chainTip(ctx, chainId)
		relayCacheGet.RequestedBlock = replaceRequestedBlock(originalRequestedBlock, getLatestBlock)
	}

	utils.FormatDebug("Got Cache Get",
		utils.Attribute{Key: "request_hash", Value: string(relayCacheGet.RequestHash)},
		utils.Attribute{Key: "finalized", Value: relayCacheGet.Finalized},
		utils.Attribute{Key: "requested_block", Value: originalRequestedBlock},
		utils.Attribute{Key: "block_hash", Value: relayCacheGet.BlockHash},
		utils.Attribute{Key: "requested_block_parsed", Value: relayCacheGet.RequestedBlock},
		utils.Attribute{Key: "seen_block", Value: relayCacheGet.SeenBlock},
	)

	var blockHashes []*relaytypes.BlockHashToHeight
	if relayCacheGet.RequestedBlock >= 0 {
		waitGroup := sync.WaitGroup{}
		waitGroup.Add(3)

		go func() {
			defer waitGroup.Done()
			cacheReplyTmp, err = e.getRelayInner(ctx, relayCacheGet, chainId)
			if cacheReplyTmp != nil {
				cacheReply = cacheReplyTmp
			}
		}()

		go func() {
			defer waitGroup.Done()
			seenBlock = e.GetSharedTip(ctx, chainId, relayCacheGet.SharedStateId)
			if seenBlock > relayCacheGet.SeenBlock {
				relayCacheGet.SeenBlock = seenBlock
			}
		}()

		go func() {
			defer waitGroup.Done()
			blockHashes = e.getBlockHeightsFromHashes(ctx, chainId, relayCacheGet.BlocksHashesToHeights)
		}()

		waitGroup.Wait()

		if err == nil {
			if !EntryAnswersCaller(cacheReply.SeenBlock, relayCacheGet.SeenBlock, relayCacheGet.RequestedBlock) {
				err = utils.FormatDebug("reply seen block is smaller than our expectations",
					utils.LogAttr("cacheReply.SeenBlock", cacheReply.SeenBlock),
					utils.LogAttr("seenBlock", relayCacheGet.SeenBlock),
				)
			}
		}

		if relayCacheGet.SeenBlock > cacheReply.SeenBlock {
			cacheReply.SeenBlock = relayCacheGet.SeenBlock
		}
	} else {
		if relayCacheGet.RequestedBlock == tipReadFailed {
			// The backend, not the tip, failed: a store error like a failed entry
			// read, so the RESP backend's breaker and failure series see it. The
			// context's own error rides along, so a timeout is classified as one.
			return cacheReply, false, errors.Join(StoreError, errChainTipUnreadable, ctx.Err())
		}
		err = utils.FormatDebug("Requested block is invalid",
			utils.LogAttr("requested block", relayCacheGet.RequestedBlock),
			utils.LogAttr("request_hash", string(relayCacheGet.RequestHash)),
		)
		blockHashes = e.getBlockHeightsFromHashes(ctx, chainId, relayCacheGet.BlocksHashesToHeights)
	}

	cacheReply.BlocksHashesToHeights = blockHashes
	if blockHashes != nil {
		utils.FormatDebug("block hashes:", utils.LogAttr("hashes", blockHashes))
	}

	hit = cacheReply.Reply != nil
	return cacheReply, hit, err
}

// SetRelay stores a relay entry and performs the write-side bookkeeping: the
// shared-state tip publish, the chain-level tip advance, and block-hash→height
// scalars.
func (e *Engine) SetRelay(ctx context.Context, relayCacheSet *relaytypes.RelayCacheSet) error {
	if relayCacheSet.RequestedBlock < 0 {
		return utils.FormatError("invalid relay cache set data, request block is negative", nil, utils.Attribute{Key: "requestBlock", Value: relayCacheSet.RequestedBlock})
	}
	latestKnownBlock := EntrySeenBlock(relayCacheSet.Response.LatestBlock, relayCacheSet.SeenBlock)
	// Same scoping as GetRelay: the entry and all of its bookkeeping land in the
	// writer's keyspace, so a router's chain tip is advanced only by its own
	// writes and never by a co-tenant's.
	chainId := ScopedChainId(relayCacheSet.KeyPrefix, relayCacheSet.ChainId)

	cacheKey := RelayKey(relayCacheSet.Finalized, chainId, relayCacheSet.RequestHash, relayCacheSet.RequestedBlock)
	cacheValue := NewEnvelope(relayCacheSet.Response, relayCacheSet.BlockHash, relayCacheSet.Finalized, relayCacheSet.OptionalMetadata, latestKnownBlock, relayCacheSet.IsNodeError, relayCacheSet.StatusCode)
	utils.FormatDebug("Got Cache Set",
		utils.Attribute{Key: "cacheKey", Value: cacheKey},
		utils.Attribute{Key: "finalized", Value: relayCacheSet.Finalized},
		utils.Attribute{Key: "requested_block", Value: relayCacheSet.RequestedBlock},
		utils.Attribute{Key: "response_data", Value: parser.CapForDebugLine(relayCacheSet.Response.Data)},
		utils.Attribute{Key: "requestHash", Value: string(relayCacheSet.BlockHash)},
		utils.Attribute{Key: "latestKnownBlock", Value: latestKnownBlock},
		utils.Attribute{Key: "IsNodeError", Value: relayCacheSet.IsNodeError},
		utils.Attribute{Key: "BlocksHashesToHeights", Value: relayCacheSet.BlocksHashesToHeights},
	)

	ttl := e.Policy.ForRelayEntry(relayCacheSet.Finalized, relayCacheSet.IsNodeError, time.Duration(relayCacheSet.AverageBlockTime), relayCacheSet.BlockHash)
	if !relayCacheSet.IsNodeError {
		ttl = e.Policy.KeptFor(ttl, time.Duration(relayCacheSet.KeepFor))
	}
	var storeErr error
	if err := e.Store.SetEntry(ctx, cacheKey, &cacheValue, ttl); err != nil {
		utils.FormatWarning("failed storing cache entry", err, utils.LogAttr("cacheKey", cacheKey))
		storeErr = errors.Join(StoreError, err)
	}

	// Tip and height bookkeeping stays best-effort even when the entry write
	// failed — and its own failures don't fail the call.
	e.SetSharedTip(ctx, chainId, relayCacheSet.SharedStateId, latestKnownBlock, e.Policy.SharedStateTip(time.Duration(relayCacheSet.AverageBlockTime)))
	// A tip of zero says nothing about the chain — it is what a write carries when
	// neither the reply nor the writer knew a block — and since a stale tip now
	// yields to any write (MAG-3755) it must not be allowed to replace a real one.
	if latestKnownBlock > 0 {
		if err := e.Store.SetChainTipIfGreaterOrEqualOrStale(ctx, ChainTipKey(chainId), latestKnownBlock); err != nil {
			utils.FormatWarning("failed setting chain tip", err, utils.LogAttr("chainId", relayCacheSet.ChainId))
		}
	}
	e.setBlocksHashesToHeights(ctx, chainId, relayCacheSet.BlocksHashesToHeights)
	return storeErr
}

// Purge drops every entry in the underlying store.
func (e *Engine) Purge(ctx context.Context) error {
	return e.Store.Purge(ctx)
}

const (
	// MinStickyTTL / MaxStickyTTL clamp the TTL a router asks for on a sticky pin. The floor
	// guards a writer that computes a zero or negative TTL, which would publish a claim that is
	// dead on arrival and let every pod believe it won. The ceiling stops a claim outliving the
	// deployment that made it.
	//
	// Both are far wider than the endpoint-observation clamp on purpose: an observation is
	// judged against a sub-second freshness window, while a sticky pin is judged against the
	// router epoch (15 minutes by default). A five-minute ceiling would expire pins the epoch
	// rule still accepts, which is the silent split this feature exists to remove.
	MinStickyTTL = time.Minute
	// The ceiling has to clear the window READERS honour, which is two router epochs. A flat
	// hour did not: --epoch-duration is operator-settable and its own help text suggests 1h,
	// where readers trust a claim for two hours while the store dropped it after one. In that
	// gap a cold pod finds no claim and picks its own upstream — the split this feature exists
	// to remove, reachable from a documented setting. Six hours clears epochs up to three,
	// and the router warns at wiring time if its epoch would still exceed it.
	MaxStickyTTL = 6 * time.Hour
)

// ClampStickyTTL bounds a requested sticky TTL to [MinStickyTTL, MaxStickyTTL].
func ClampStickyTTL(requested time.Duration) time.Duration {
	return min(max(requested, MinStickyTTL), MaxStickyTTL)
}

// GetSticky reads the fleet's sticky pin for one session id.
//
// Unlike GetSharedTip, which reports a miss for a failed read because a missing chain tip only
// costs the caller a local poll, this surfaces the error. A sticky pin is authoritative: telling
// a caller "no upstream is claimed" when the truth is "we could not find out" invents a free
// claim and splits the session, which is the failure the feature exists to prevent.
func (e *Engine) GetSticky(ctx context.Context, chainId, apiInterface, service, stickyId string) (StickyPin, bool, error) {
	if stickyId == "" {
		return StickyPin{}, false, nil
	}
	pin, found, err := e.Store.GetSticky(ctx, StickyKey(chainId, apiInterface, service, stickyId))
	if err != nil {
		// A store failure, marked as one so the RESP backend's breaker counts it
		// like a failed entry read (Codex review of #406).
		return StickyPin{}, false, errors.Join(StoreError, err)
	}
	return pin, found, nil
}

// SetStickyIfAbsent claims an upstream for one sticky session id, first-writer-wins, and returns
// the EFFECTIVE pin — the claim just accepted, or the live claim that beat it. A caller that
// finds someone else's pin in the reply lost the race and should adopt what it was handed.
func (e *Engine) SetStickyIfAbsent(ctx context.Context, chainId, apiInterface, service, stickyId string, pin StickyPin, ttl time.Duration) (StickyPin, error) {
	if stickyId == "" {
		return StickyPin{}, ErrEmptyStickyId
	}
	effective, err := e.Store.SetStickyIfAbsent(ctx, StickyKey(chainId, apiInterface, service, stickyId), pin, ClampStickyTTL(ttl))
	if err != nil {
		return StickyPin{}, errors.Join(StoreError, err)
	}
	return effective, nil
}

const (
	// MinEndpointObservationTTL / MaxEndpointObservationTTL clamp the TTL a router asks for on a
	// published endpoint observation (the fleet tracker gate). The floor guards against a writer
	// that computes a zero or negative TTL, which would publish nothing useful; the ceiling
	// guards against a dead pod's observation outliving every peer's freshness window by hours.
	MinEndpointObservationTTL = 500 * time.Millisecond
	MaxEndpointObservationTTL = 5 * time.Minute
)

// ClampEndpointObservationTTL bounds a requested TTL to
// [MinEndpointObservationTTL, MaxEndpointObservationTTL].
func ClampEndpointObservationTTL(requested time.Duration) time.Duration {
	return min(max(requested, MinEndpointObservationTTL), MaxEndpointObservationTTL)
}

// PublishEndpointObservation records one pod's successful poll of an upstream endpoint so peer
// pods can borrow it instead of polling. Validation and the TTL clamp live here so both
// backends apply them identically; the store contributes the block-monotonic write and its own
// clock. Returns whether the write applied (false when a live entry holds a higher block).
func (e *Engine) PublishEndpointObservation(ctx context.Context, chainId, apiInterface, endpointId, podId string, block int64, ttl time.Duration) (bool, error) {
	if chainId == "" || endpointId == "" {
		return false, fmt.Errorf("%w: missing chain id or endpoint id", ErrInvalidEndpointObservation)
	}
	if block <= 0 {
		return false, fmt.Errorf("%w: block %d is not positive", ErrInvalidEndpointObservation, block)
	}
	applied, err := e.Store.PublishEndpointObservation(ctx,
		EndpointObservationKey(chainId, apiInterface, endpointId),
		EndpointObservation{Block: block, PodID: podId},
		ClampEndpointObservationTTL(ttl),
	)
	if err != nil {
		// StoreError, like the sticky calls: the RESP backend's write breaker counts it.
		// Validation failures above stay plain — the store was never asked.
		return false, errors.Join(StoreError, err)
	}
	return applied, nil
}

// GetEndpointObservation returns the fleet's live observation of an upstream endpoint with its
// age as the store measures it (see KVStore). found=false is a normal miss; an error means the store could not
// answer, which the caller treats the same way — poll locally — but counts separately.
func (e *Engine) GetEndpointObservation(ctx context.Context, chainId, apiInterface, endpointId string) (EndpointObservation, time.Duration, bool, error) {
	if chainId == "" || endpointId == "" {
		return EndpointObservation{}, 0, false, nil
	}
	obs, age, found, err := e.Store.GetEndpointObservation(ctx, EndpointObservationKey(chainId, apiInterface, endpointId))
	if err != nil {
		// StoreError, so the RESP backend's read breaker counts it; never a miss.
		return EndpointObservation{}, 0, false, errors.Join(StoreError, err)
	}
	return obs, age, found, nil
}
