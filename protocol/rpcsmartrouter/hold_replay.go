package rpcsmartrouter

import (
	"hash/maphash"
	"sync"
	"time"

	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/chainlib/cacheformat"
	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// The hold replay says what --cache-latest-block-share would do before it is set: how many of the
// requests that go to a provider now a hold would answer, and how many of those would get another
// answer than the provider gives. Each answer about the newest block a provider gives is put to three
// holds side by side (common.CacheHoldShares). A hold that has an earlier answer to the same request,
// under the same newest block and young enough, would have served it, so the two answers are compared;
// otherwise the new answer becomes the one that hold keeps, as a cache write would.
//
// A longer hold also has requests the cache answers today go to a provider: the first one after the
// hold's time is up, which today finds an entry written meanwhile. So a hit is put to the holds too.
//
// It runs with --additional-cache-metrics, serves nothing and changes no entry. Answers are compared
// after the reply is on its way to the caller. A hit is put to the holds before it is served: a map
// read under the replay's lock, with no body hashed.
//
// What it counts is an estimate: it sees this router process's own answers alone, and it runs on the
// newest block as this router learns of it, which a router that asks its providers less learns of
// later.

// holdReplayMaxKeys bounds the requests one listener's replay follows at once. Past it an answer to a
// request it does not follow yet is not counted.
const holdReplayMaxKeys = 8192

// holdReplayShares are the holds, in the order of common.CacheHoldShares.
var holdReplayShares = [...]struct {
	share float64
	label string
}{
	{0.25, common.CacheHoldQuarterBlock},
	{0.5, common.CacheHoldHalfBlock},
	{1, common.CacheHoldWholeBlock},
}

// heldAnswer is the answer one hold keeps for a request.
type heldAnswer struct {
	since    time.Time // when the hold began
	written  int64     // the WrittenAt of the entry it is
	sum      uint64
	provider string
}

// heldAnswers is what each hold keeps for one request under one newest block.
type heldAnswers struct {
	block     int64
	blockTime time.Duration
	held      [len(holdReplayShares)]heldAnswer
	last      heldAnswer // the newest answer a provider gave
	until     time.Time  // from here on no hold has an answer young enough, and last is as old
}

type holdReplay struct {
	seed maphash.Seed

	mu        sync.Mutex
	requests  map[uint64]*heldAnswers // by the cache key's fingerprint, which names no block
	nextSweep time.Time
}

func newHoldReplay() *holdReplay {
	return &holdReplay{seed: maphash.MakeSeed(), requests: map[uint64]*heldAnswers{}}
}

// holdReplayAnswer is one provider's answer about the newest block, as the replay reads it.
type holdReplayAnswer struct {
	method    string
	key       uint64
	block     int64 // the newest block the answer is filed under
	blockTime time.Duration
	provider  string
	written   int64 // the entry's WrittenAt
	data      []byte
	askedAt   time.Time // when the request's own lookup found nothing to serve
	refused   bool      // the lookup failed, or refused the entry it found: a hold does not change that
}

// holdReplayAnswerOf is the replay's view of a reply about to be written, nil when it takes no part:
// the replay is off, the request asked no cache tier, it is not about the newest block, or the chain's
// spec states no block time. A copy of a secondary-tier hit is no provider's answer.
func (rpcss *RPCSmartRouterServer) holdReplayAnswerOf(method string, relayResult *common.RelayResult, write cacheWrite) *holdReplayAnswer {
	report := relayResult.CacheLookup
	if rpcss.holdReplay == nil || !report.HasKey || report.KeyKind != common.CacheKeyLatest || report.LookedUpAt.IsZero() ||
		write.set.WrittenAt == 0 || write.set.AverageBlockTime <= 0 {
		return nil
	}
	return &holdReplayAnswer{
		method:    method,
		key:       report.KeyFingerprint,
		block:     write.set.RequestedBlock,
		blockTime: time.Duration(write.set.AverageBlockTime),
		provider:  relayResult.GetProvider(),
		written:   write.set.WrittenAt,
		data:      write.set.Response.Data,
		askedAt:   report.LookedUpAt,
		refused:   report.PrimaryResult != common.CacheLookupNotFound && report.PrimaryResult != common.CacheLookupMiss,
	}
}

// replayHolds puts answer to the holds and counts what each would have done. It is called when the
// answer's cache write has returned, which is when a lookup could find it.
func (rpcss *RPCSmartRouterServer) replayHolds(answer *holdReplayAnswer) {
	if answer == nil {
		return
	}
	landed := time.Now()
	chainId, apiInterface := rpcss.GetChainIdAndApiInterface()
	sum, comparable := rpcss.holdReplay.sumOf(apiInterface, answer.data)
	if !comparable {
		return
	}
	results, followed := rpcss.holdReplay.replay(answer, sum, landed)
	if !followed {
		return
	}
	for i, hold := range holdReplayShares {
		rpcss.smartRouterEndpointMetrics.RecordCacheHoldReplay(chainId, apiInterface, answer.method, hold.label, results[i])
	}
}

// sumOf is a hash of what an answer says, equal for two answers that differ only in the request id a
// JSON-RPC reply repeats, in whitespace, or in the order of an object's members. false for a batch
// reply and for a JSON-RPC reply without a result, which are not compared.
func (r *holdReplay) sumOf(apiInterface string, data []byte) (uint64, bool) {
	switch apiInterface {
	case spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC:
		// A batch reply is an array, so it has no such member either.
		result := gjson.GetBytes(data, "result")
		if !result.Exists() {
			return 0, false
		}
		data = data[result.Index : result.Index+len(result.Raw)]
	}
	// Data that is not JSON, as a gRPC message, comes back as it is.
	canonical, _ := cacheformat.CanonicalJSON(data)
	return maphash.Bytes(r.seed, canonical), true
}

// replay is what each hold would have done with the request answer replies to. landed is when a
// lookup could first find the answer. followed is false when the replay is full and does not follow
// the request.
func (r *holdReplay) replay(answer *holdReplayAnswer, sum uint64, landed time.Time) (results [len(holdReplayShares)]string, followed bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sweep(landed, answer.blockTime)
	for i := range results {
		results[i] = common.CacheHoldAsked
	}
	request, known := r.requests[answer.key]
	switch {
	case !known:
		if len(r.requests) >= holdReplayMaxKeys {
			return results, false
		}
		request = &heldAnswers{block: answer.block, blockTime: answer.blockTime}
		r.requests[answer.key] = request
	case answer.block < request.block:
		// A slow answer, filed under a block the router has moved on from: no later request looks
		// there.
		return results, true
	case answer.block > request.block:
		// The router saw a newer block, so what the holds keep is not looked up any more.
		*request = heldAnswers{block: answer.block, blockTime: answer.blockTime}
	}
	request.last = heldAnswer{since: landed, written: answer.written, sum: sum, provider: answer.provider}
	request.until = landed.Add(answer.blockTime)
	for i, hold := range holdReplayShares {
		held := request.held[i]
		age := answer.askedAt.Sub(held.since)
		switch {
		case answer.refused || held.since.IsZero() || age < 0 || age >= latestAnswerHold(hold.share, answer.blockTime):
			request.held[i] = request.last
		case held.sum == sum:
			results[i] = common.CacheHoldSame
		case held.provider == answer.provider:
			results[i] = common.CacheHoldChanged
		default:
			results[i] = common.CacheHoldChangedAcrossProviders
		}
	}
	return results, true
}

// replayHoldsOnHit counts the holds under which a request the primary tier answered goes to a provider
// instead. keyBlock is the block the lookup's key holds, and writtenAt the entry's own time.
func (rpcss *RPCSmartRouterServer) replayHoldsOnHit(method string, report *common.CacheLookupReport, keyBlock, writtenAt int64) {
	if rpcss.holdReplay == nil || report.PrimaryResult != common.CacheLookupHit || !report.HasKey || report.KeyKind != common.CacheKeyLatest || writtenAt == 0 {
		return
	}
	asked := rpcss.holdReplay.hit(report.KeyFingerprint, keyBlock, writtenAt, report.LookedUpAt)
	for i, hold := range holdReplayShares {
		if asked[i] {
			chainId, apiInterface := rpcss.GetChainIdAndApiInterface()
			rpcss.smartRouterEndpointMetrics.RecordCacheHoldReplay(chainId, apiInterface, method, hold.label, common.CacheHoldAskedOnHit)
		}
	}
}

// hit says which holds have no answer for a request the cache answered at the time at. Such a hold
// goes to a provider and keeps what it says; the newest answer this process saw stands for it. A
// request this process has seen no provider answer under this block is not followed: the process that
// wrote the entry counts it.
func (r *holdReplay) hit(key uint64, block, writtenAt int64, at time.Time) (asked [len(holdReplayShares)]bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	request, known := r.requests[key]
	if !known || request.block != block {
		return asked
	}
	for i, hold := range holdReplayShares {
		held := &request.held[i]
		// The store still serves the very answer the hold keeps: a hold lengthens an entry's life and
		// never cuts it, so it is served under the hold too.
		if held.written == writtenAt || at.Sub(held.since) < latestAnswerHold(hold.share, request.blockTime) {
			continue
		}
		asked[i] = true
		*held = request.last
		held.since, held.written = at, writtenAt
	}
	if asked != [len(holdReplayShares)]bool{} {
		request.until = later(request.until, at.Add(request.blockTime))
	}
	return asked
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// sweep drops, at most once per block time, the requests no hold keeps an answer for. Called with mu
// held.
func (r *holdReplay) sweep(now time.Time, blockTime time.Duration) {
	if now.Before(r.nextSweep) {
		return
	}
	for key, request := range r.requests {
		if !now.Before(request.until) {
			delete(r.requests, key)
		}
	}
	r.nextSweep = now.Add(blockTime)
}
