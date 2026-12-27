package performance

import (
	"context"
	"errors"
	"time"

	"github.com/magma-Devs/smart-router/ecosystem/cache/core"
	"github.com/magma-Devs/smart-router/ecosystem/cache/redisstore"
)

// MergeNothingStored is what a merge claim reads as once its holder ended without writing the
// entry: nobody waits on it and nobody takes it until it expires.
const MergeNothingStored = redisstore.MergeNothingStored

// MergeClaimBackend is implemented by a cache backend that can hold the in-flight merge's claims
// (--inflight-merge store): one key beside a relay entry, held by the router that is out to a
// provider for that entry, so a router on another pod waits for the entry instead of sending.
//
// A capability interface, as StickySessionBackend is. The RESP backend implements it. On a
// backend that does not, the merge runs inside each pod and the router says so when it starts.
type MergeClaimBackend interface {
	// ClaimMerge takes the claim on one entry for owner when nobody holds it, for ttl, and
	// returns what the claim reads as after the call: owner when it was taken, another holder's
	// name or MergeNothingStored when it was not.
	ClaimMerge(ctx context.Context, chainId string, requestHash []byte, block int64, owner string, ttl time.Duration) (string, error)
	// ReadMergeClaim returns what the claim reads as, "" when there is none.
	ReadMergeClaim(ctx context.Context, chainId string, requestHash []byte, block int64) (string, error)
	// EndMergeClaim ends owner's claim: deleted when the entry was stored, turned into
	// MergeNothingStored for nothingFor when it was not. A claim owner does not hold is left
	// alone.
	EndMergeClaim(ctx context.Context, chainId string, requestHash []byte, block int64, owner string, stored bool, nothingFor time.Duration) error
}

var _ MergeClaimBackend = (*RespCache)(nil)

// The three claim calls go straight to the store, and are skipped with an error at once while the
// breaker on their side is open. Reading a claim is a lookup and counts as one. Taking a claim
// counts toward a breaker of its own (newMergeClaimBreaker) and ending one toward none, so claims
// never stop the entries from being written. The merge reads any error as "send to a provider",
// which is what the request does without a merge.

func (cache *RespCache) ClaimMerge(ctx context.Context, chainId string, requestHash []byte, block int64, owner string, ttl time.Duration) (string, error) {
	if cache == nil {
		return "", NotInitializedError
	}
	var holder string
	err := cache.takeClaim(respCacheOpMergeClaimSet, func() (err error) {
		holder, err = cache.store.ClaimMerge(ctx, core.MergeClaimKey(chainId, requestHash, block), owner, ttl)
		return storeFailure(err)
	})
	return holder, err
}

func (cache *RespCache) ReadMergeClaim(ctx context.Context, chainId string, requestHash []byte, block int64) (string, error) {
	if cache == nil {
		return "", NotInitializedError
	}
	var holder string
	err := cache.read(respCacheOpMergeClaimGet, func() (err error) {
		holder, err = cache.store.ReadMergeClaim(ctx, core.MergeClaimKey(chainId, requestHash, block))
		return storeFailure(err)
	})
	return holder, err
}

func (cache *RespCache) EndMergeClaim(ctx context.Context, chainId string, requestHash []byte, block int64, owner string, stored bool, nothingFor time.Duration) error {
	if cache == nil {
		return NotInitializedError
	}
	key := core.MergeClaimKey(chainId, requestHash, block)
	return cache.endClaim(respCacheOpMergeClaimEnd, func() error {
		if stored {
			return storeFailure(cache.store.ReleaseMerge(ctx, key, owner))
		}
		return storeFailure(cache.store.MarkMergeNothingStored(ctx, key, owner, nothingFor))
	})
}

// storeFailure marks a store call's error as a store failure, which is what the breakers and the
// failure counter read (core.StoreError), as the engine marks the errors of the calls it makes.
func storeFailure(err error) error {
	if err == nil {
		return nil
	}
	return errors.Join(core.StoreError, err)
}
