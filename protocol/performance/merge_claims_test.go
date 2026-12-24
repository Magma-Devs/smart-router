package performance

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/ecosystem/cache/core"
	"github.com/magma-Devs/smart-router/ecosystem/cache/redisstore"
	"github.com/magma-Devs/smart-router/protocol/common"
)

// The merge's claim through the backend: taken once, read back, ended by its holder alone, under
// the entry's own identity and the store's key prefix.
func TestRespCacheMergeClaim(t *testing.T) {
	server := miniredis.RunT(t)
	store, err := redisstore.New(redisstore.Config{Addresses: []string{server.Addr()}, KeyPrefix: "tenant"})
	require.NoError(t, err)
	cache := NewRespCache(store, core.DefaultPolicy())
	t.Cleanup(func() { _ = cache.Close() })
	ctx := context.Background()
	hash := []byte{0xab, 0xcd}

	holder, err := cache.ReadMergeClaim(ctx, "ETH1", hash, 100)
	require.NoError(t, err)
	require.Equal(t, "", holder)

	holder, err = cache.ClaimMerge(ctx, "ETH1", hash, 100, "pod-a-1:7", time.Minute)
	require.NoError(t, err)
	require.Equal(t, "pod-a-1:7", holder)
	require.True(t, server.Exists("tenant:"+core.MergeClaimKey("ETH1", hash, 100)), "beside the entry: tenant:mrg:ETH1:abcd:100")
	require.Equal(t, "tenant:mrg:ETH1:abcd:100", "tenant:"+core.MergeClaimKey("ETH1", hash, 100))

	holder, err = cache.ClaimMerge(ctx, "ETH1", hash, 100, "pod-b-1:8", time.Minute)
	require.NoError(t, err)
	require.Equal(t, "pod-a-1:7", holder, "a held claim names its holder")
	for _, other := range []struct {
		chain string
		block int64
	}{{"ETH1", 101}, {"BASE", 100}} {
		holder, err = cache.ReadMergeClaim(ctx, other.chain, hash, other.block)
		require.NoError(t, err)
		require.Equal(t, "", holder, "another block or chain is another claim")
	}

	// Not its holder: left alone, stored or not.
	require.NoError(t, cache.EndMergeClaim(ctx, "ETH1", hash, 100, "pod-b-1:8", true, time.Second))
	require.NoError(t, cache.EndMergeClaim(ctx, "ETH1", hash, 100, "pod-b-1:8", false, time.Second))
	holder, err = cache.ReadMergeClaim(ctx, "ETH1", hash, 100)
	require.NoError(t, err)
	require.Equal(t, "pod-a-1:7", holder)

	// Its holder, with nothing stored: the mark.
	require.NoError(t, cache.EndMergeClaim(ctx, "ETH1", hash, 100, "pod-a-1:7", false, time.Second))
	holder, err = cache.ReadMergeClaim(ctx, "ETH1", hash, 100)
	require.NoError(t, err)
	require.Equal(t, MergeNothingStored, holder)
	holder, err = cache.ClaimMerge(ctx, "ETH1", hash, 100, "pod-b-1:9", time.Minute)
	require.NoError(t, err)
	require.Equal(t, MergeNothingStored, holder, "nobody claims over the mark")

	// Its holder, with the entry stored: gone.
	holder, err = cache.ClaimMerge(ctx, "ETH1", hash, 200, "pod-a-2:7", time.Minute)
	require.NoError(t, err)
	require.Equal(t, "pod-a-2:7", holder)
	require.NoError(t, cache.EndMergeClaim(ctx, "ETH1", hash, 200, "pod-a-2:7", true, time.Second))
	holder, err = cache.ReadMergeClaim(ctx, "ETH1", hash, 200)
	require.NoError(t, err)
	require.Equal(t, "", holder)

	// The debug purge takes the claims with the entries.
	require.NoError(t, cache.Flush(ctx))
	holder, err = cache.ReadMergeClaim(ctx, "ETH1", hash, 100)
	require.NoError(t, err)
	require.Equal(t, "", holder)

	var missing *RespCache
	_, err = missing.ClaimMerge(ctx, "ETH1", hash, 100, "x", time.Second)
	require.ErrorIs(t, err, NotInitializedError)
	_, err = missing.ReadMergeClaim(ctx, "ETH1", hash, 100)
	require.ErrorIs(t, err, NotInitializedError)
	require.ErrorIs(t, missing.EndMergeClaim(ctx, "ETH1", hash, 100, "x", true, time.Second), NotInitializedError)
}

// The claim calls share the breakers with lookups and writes. Their failures count toward opening
// one, each under its own op, and while a breaker is open the calls on its side answer at once
// with an error and open no connection: the merge sends such a request to a provider.
func TestRespCacheBreakerGuardsMergeClaimCalls(t *testing.T) {
	blackholed := newBlackholedRespCache(t)
	cache := blackholed.cache
	hash := []byte("merge-claim")
	failedGets := failedDelta(respCacheOpMergeClaimGet, respCacheFailureKindTimeout)
	skippedGets, skippedSets, skippedEnds := skippedDelta(respCacheOpMergeClaimGet), skippedDelta(respCacheOpMergeClaimSet), skippedDelta(respCacheOpMergeClaimEnd)

	for i := 0; i < respCacheBreakerThreshold; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), common.DefaultCacheTimeout)
		_, err := cache.ReadMergeClaim(ctx, "ETH1", hash, 100)
		cancel()
		require.ErrorIs(t, err, core.StoreError)
	}
	require.True(t, cache.readBreaker.open.Load(), "consecutive failed claim reads open the breaker")
	require.Equal(t, float64(respCacheBreakerThreshold), failedGets())

	blackholed.requireSkippedCallsOpenNoConnection(t, func() {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		start := time.Now()
		_, err := cache.ReadMergeClaim(ctx, "ETH1", hash, 100)
		require.ErrorIs(t, err, ErrCacheBreakerOpen)
		holder, err := cache.ClaimMerge(ctx, "ETH1", hash, 100, "pod-a-1:7", time.Second)
		require.ErrorIs(t, err, ErrCacheBreakerOpen)
		require.Equal(t, "", holder, "an unreachable store hands out no claim")
		require.ErrorIs(t, cache.EndMergeClaim(ctx, "ETH1", hash, 100, "pod-a-1:7", true, time.Second), ErrCacheBreakerOpen)
		require.Less(t, time.Since(start), 50*time.Millisecond, "all three skipped at once, not at the caller's budget")
	}, "no skipped claim call opened a connection")
	require.Equal(t, float64(1), skippedGets())
	require.Equal(t, float64(1), skippedSets())
	require.Equal(t, float64(1), skippedEnds())
}
