package rpcsmartrouter

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/performance"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/magma-Devs/smart-router/utils"
)

// The in-flight merge across router processes (--inflight-merge store). The request that leads its
// key in this process takes a claim on the key in the cache store, in one call, before it goes to
// a provider. A leader that finds the claim held by another process waits for that process's entry
// instead of sending: it reads the claim again until its holder ends it, then makes one ordinary
// lookup. Only a leader talks to the store. The requests that wait on it wait in this process's
// table, and are answered with what it is answered with. Every failure sends the request to a
// provider, as a miss does without the merge.

const (
	// A claim whose holder stored no entry reads as "nothing stored" for this long, and until then
	// no process waits on the key or claims it: the store's form of the table's hold.
	mergeNothingStoredFor = mergeHold
	// A leader waiting on another process's claim reads it after mergeFirstPoll, then at doubling
	// gaps up to mergeMaxPoll.
	mergeFirstPoll = 2 * time.Millisecond
	mergeMaxPoll   = 10 * time.Millisecond
)

// storeMerge is the store layer of one router's merge.
type storeMerge struct {
	claims performance.MergeClaimBackend
	// instance names this router process in the claims it takes.
	instance string
	sequence atomic.Uint64
}

func newStoreMerge(claims performance.MergeClaimBackend) *storeMerge {
	name := make([]byte, 6)
	_, _ = rand.Read(name)
	return &storeMerge{claims: claims, instance: hex.EncodeToString(name)}
}

// ownerOf names one claim: this process, a number no other claim of it has, and the GUID of the
// request that takes it, which the request on another process that waits on the claim names as its
// leader.
func (s *storeMerge) ownerOf(guid string) string {
	return s.instance + "-" + strconv.FormatUint(s.sequence.Add(1), 10) + ":" + guid
}

// claimLeader is the GUID in a claim's name, "" when the request that took it has none.
func claimLeader(holder string) string {
	_, guid, _ := strings.Cut(holder, ":")
	return guid
}

// mergeClaim is the claim one leading request holds on its key.
type mergeClaim struct {
	layer   *storeMerge
	chainID string
	hash    []byte
	block   int64
	owner   string

	mu sync.Mutex
	// writes is the entry's writes that are out. A request that hedged can have two: each attempt
	// writes its own answer.
	writes      int
	requestOver bool
	ended       bool
}

// writeBegins says the entry the claim stands for is on its way to the store. From here the claim
// ends when a write of it returns, which is after the request has its answer.
func (c *mergeClaim) writeBegins() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.writes++
}

// writeReturned says one of the entry's writes has returned. The claim is removed as soon as the
// entry is stored, so a process that sees the claim gone finds the entry. A write that failed turns it
// into the "nothing stored" mark only when no other can still store the entry: none is out, and the
// request, whose other attempts could begin one, is over.
func (c *mergeClaim) writeReturned(stored bool) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.writes--
	nothing := c.writes == 0 && c.requestOver
	c.mu.Unlock()
	if stored || nothing {
		c.end(stored)
	}
}

// requestEnded ends a claim no write is carrying: the request stored nothing under its key. The
// store call runs off the request's path.
func (c *mergeClaim) requestEnded() {
	c.mu.Lock()
	c.requestOver = true
	writing := c.writes > 0
	c.mu.Unlock()
	if !writing {
		go c.end(false)
	}
}

func (c *mergeClaim) end(stored bool) {
	c.mu.Lock()
	if c.ended {
		c.mu.Unlock()
		return
	}
	c.ended = true
	c.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), common.CacheWriteTimeout)
	defer cancel()
	// A call that fails leaves the claim to expire on its own, within the wait's limit.
	if err := c.layer.claims.EndMergeClaim(ctx, c.chainID, c.hash, c.block, c.owner, stored, mergeNothingStoredFor); err != nil {
		utils.FormatDebug("in-flight merge: the claim was not ended and expires on its own",
			utils.LogAttr("error", err),
			utils.LogAttr("stored", stored),
		)
	}
}

// awaitRelease reads the claim on key until its holder ends it or deadline comes. "" says the
// claim is gone, so the entry is in the store or never will be; otherwise the wait's ending. seen
// says the claim was there on an earlier read. A claim is only ever removed once its entry is stored,
// and is marked when nothing was, so one that was seen and is gone with no entry ran out.
func (s *storeMerge) awaitRelease(ctx context.Context, claim *mergeClaim, deadline time.Time, now func() time.Time) (ending string, seen bool) {
	gap := mergeFirstPoll
	for {
		left := deadline.Sub(now())
		if left <= 0 {
			return common.CacheMergeWaitedOut, seen
		}
		timer := time.NewTimer(min(gap, left))
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return common.CacheMergeCancelled, seen
		}
		callCtx, cancel := context.WithTimeout(ctx, common.CacheTimeout)
		holder, err := s.claims.ReadMergeClaim(callCtx, claim.chainID, claim.hash, claim.block)
		cancel()
		switch {
		case err != nil && ctx.Err() != nil:
			return common.CacheMergeCancelled, seen
		case err != nil:
			return common.CacheMergeStoreError, seen
		case holder == "":
			return "", seen
		case holder == performance.MergeNothingStored:
			return common.CacheMergeNotShared, seen
		}
		seen = true
		gap = min(2*gap, mergeMaxPoll)
	}
}

// claimResult is what a call that takes a claim for owner found.
func claimResult(holder, owner string, err error) string {
	switch {
	case err != nil:
		return common.CacheMergeClaimError
	case holder == owner:
		return common.CacheMergeClaimTaken
	case holder == performance.MergeNothingStored:
		return common.CacheMergeClaimNothingStored
	default:
		return common.CacheMergeClaimHeld
	}
}

// storeMergeEnding is how a wait on another process ends, from the result of the lookup made once
// its claim was gone. ranOut says the claim was there while the request waited, so with no entry it
// ran out (awaitRelease). Its life is the longest a request may wait on its holder, so that is the
// wait's limit coming, as a flight's age is in the table.
func storeMergeEnding(lookup string, ranOut bool) string {
	switch lookup {
	case common.CacheLookupHit:
		return common.CacheMergeServed
	case common.CacheLookupNotFound, common.CacheLookupMiss:
		if ranOut {
			return common.CacheMergeWaitedOut
		}
		return common.CacheMergeNotShared
	case common.CacheLookupError, common.CacheLookupTimeout:
		return common.CacheMergeStoreError
	default:
		// An entry the lookup does not serve this request: stale for it, passed over, unusable.
		return common.CacheMergeFailedCheck
	}
}

// mergedEntryOf is a stored entry as a flight shares it. The lookup returns the newer of the
// entry's seen block and its caller's, not the entry's own. The entry passed the store's test for
// that caller, so its own is at least the lower of that value and the key's block, and that is
// what the requests waiting in the table are tested against: none is handed an entry the store
// would refuse it.
func mergedEntryOf(entry *pairingtypes.CacheRelayReply, keyBlock int64) *mergedEntry {
	reply := *entry.GetReply()
	reply.Metadata = slices.Clone(reply.Metadata)
	reply.Trailers = slices.Clone(reply.Trailers)
	return &mergedEntry{reply: &reply, seenBlock: min(entry.GetSeenBlock(), keyBlock), statusCode: entry.GetStatusCode()}
}

// mergeAcrossPods is the store layer's step for the request that leads flight. It takes the claim
// on the key, or waits for the process that holds it. True when the request was answered with the
// entry that process stored; false sends it on to a provider.
func (rpcss *RPCSmartRouterServer) mergeAcrossPods(ctx context.Context, step *cacheStep, report *common.CacheLookupReport, seat *mergeSeat, flight *mergeFlight, limit time.Duration) bool {
	merge := rpcss.inflightMerge
	layer := merge.store
	if layer == nil {
		return false
	}
	chainID, apiInterface := rpcss.GetChainIdAndApiInterface()
	claim := &mergeClaim{layer: layer, chainID: chainID, hash: step.hashKey, block: step.keyBlock, owner: layer.ownerOf(requestGUID(ctx))}
	// One call, within the lookup's budget, and the claim lives as long as a request may wait on
	// this one. A call that fails or is skipped is counted on the backend's own series, and the
	// request goes to a provider. The store may hold the claim of a call that failed, one that ran
	// over its budget above all, so the request ends that claim as it would one it was told of:
	// left to expire, it would hold another router's requests for its whole life. Ending a claim
	// the store does not hold changes nothing there.
	callCtx, cancel := context.WithTimeout(ctx, common.CacheTimeout)
	called := time.Now()
	holder, err := layer.claims.ClaimMerge(callCtx, chainID, step.hashKey, step.keyBlock, claim.owner, limit)
	took := time.Since(called)
	cancel()
	if errors.Is(err, performance.ErrCacheBreakerOpen) {
		return false // the store never saw the call
	}
	rpcss.smartRouterEndpointMetrics.RecordInflightMergeClaim(chainID, apiInterface, claimResult(holder, claim.owner, err), took)
	switch {
	case err != nil:
		seat.hold(claim)
		return false
	case holder == claim.owner:
		seat.hold(claim)
		return false
	case holder == performance.MergeNothingStored:
		rpcss.countNotMerged(step.protocolMessage, common.CacheMergeLayerStore, common.CacheMergeKeyHeld)
		return false
	}

	// Another process is out to a provider for this key. The wait is time spent on its provider's
	// answer, as a wait in the table is.
	onPeer := beginProviderCall(ctx)
	ending, seen := layer.awaitRelease(ctx, claim, flight.started.Add(limit), merge.now)
	waited := common.CacheMerge{Layer: common.CacheMergeLayerStore, Ending: ending, Wait: onPeer.end(), Leader: claimLeader(holder)}

	var entry *pairingtypes.CacheRelayReply
	var read cachedEntryRead
	if ending == "" {
		// The claim is gone. One lookup, with the lookup's own verdict and its own record.
		var lookup string
		var hit bool
		entry, read, lookup, hit = rpcss.lookUpPrimary(ctx, step, report)
		waited.Ending = storeMergeEnding(lookup, seen)
		if !hit {
			entry = nil
		}
	}
	report.Merge = waited
	seat.noteWait(waited)
	rpcss.countInflightMerge(step.protocolMessage, waited)
	if entry == nil {
		return false
	}
	// The requests waiting on this one in the table are answered with the same entry. It is in
	// the store, so the flight does not stay for new arrivals: a lookup finds it.
	merge.share(flight, mergedEntryOf(entry, step.keyBlock), 0)
	rpcss.servePrimaryEntry(ctx, step, entry, read, report.ServedBy(common.CacheTierPrimary))
	return true
}
