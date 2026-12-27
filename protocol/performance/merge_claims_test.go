package performance

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/ecosystem/cache/core"
	"github.com/magma-Devs/smart-router/ecosystem/cache/redisstore"
	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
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

// A write endpoint in another region answers every write inside the write budget and no claim inside
// the lookup's. The claims stop, and every entry is still stored: on the write breaker the claims
// kept opening it, and most entries of a router with --inflight-merge store were skipped. The store
// is not reported down either, because it is not. Once the endpoint answers in time, claims resume.
func TestRespCacheMergeClaimsOnADistantWriterLeaveTheWritesAlone(t *testing.T) {
	mrWrite, mrRead := miniredis.RunT(t), miniredis.RunT(t)
	writer := newFreezableProxy(t, mrWrite.Addr())
	writer.delay.Store(int64(2 * common.CacheTimeout))
	store, err := redisstore.New(redisstore.Config{
		Addresses:     []string{writer.listener.Addr().String()},
		ReadAddresses: []string{mrRead.Addr()},
	})
	require.NoError(t, err)
	cache := newRespCacheWithHealthInterval(store, core.DefaultPolicy(), 50*time.Millisecond)
	t.Cleanup(func() { _ = cache.Close() })
	reachable := func() bool {
		state := cache.DebugCacheState()
		return state.Reachable != nil && *state.Reachable
	}
	require.Eventually(t, reachable, 5*time.Second, 10*time.Millisecond, "the distant writer answers its probe")

	claim := func(i int, budget time.Duration) (string, error) {
		ctx, cancel := context.WithTimeout(context.Background(), budget)
		defer cancel()
		return cache.ClaimMerge(ctx, "ETH1", []byte{0xaa, byte(i)}, 100, "pod-a-1:7", time.Minute)
	}
	failedClaims := failedDelta(respCacheOpMergeClaimSet, respCacheFailureKindTimeout)
	skippedClaims, skippedWrites := skippedDelta(respCacheOpMergeClaimSet), skippedDelta(respCacheOpSet)
	// Misses come a few at a time, so several claims fail before the first of their entries is written.
	const rounds, together = 4, respCacheBreakerThreshold
	m := getRespCacheMetrics()
	for round := 0; round < rounds; round++ {
		for i := 0; i < together; i++ {
			_, err := claim(round*together+i, common.CacheTimeout)
			require.ErrorIs(t, err, core.StoreError)
		}
		// Asked as soon as the claims stop, before another probe can answer for the store.
		require.True(t, reachable(), "a store too slow for a claim is not down")
		require.Equal(t, float64(1), testutil.ToFloat64(m.connected))
		require.Equal(t, float64(0), testutil.ToFloat64(m.breakerOpen.WithLabelValues(redisstore.EndpointRoleWrite)))
		require.Equal(t, float64(0), testutil.ToFloat64(m.breakerOpen.WithLabelValues(redisstore.EndpointRoleRead)))
		for i := 0; i < together; i++ {
			ctx, cancel := context.WithTimeout(context.Background(), common.CacheWriteTimeout)
			err := cache.SetEntry(ctx, &pairingtypes.RelayCacheSet{
				RequestHash: []byte{0xaa, byte(round*together + i)}, ChainId: "ETH1", RequestedBlock: 100, SeenBlock: 100, Finalized: true,
				AverageBlockTime: int64(12 * time.Second),
				Response:         &pairingtypes.RelayReply{Data: []byte(`x`), LatestBlock: 100},
			})
			cancel()
			require.NoError(t, err, "every miss's entry is stored")
		}
	}
	require.Equal(t, float64(0), skippedWrites())
	require.Equal(t, float64(respCacheBreakerThreshold), failedClaims(), "three misses paid the claim's budget")
	require.Equal(t, float64((rounds-1)*together), skippedClaims(), "and the rest paid nothing")

	writer.delay.Store(0)
	require.Eventually(t, func() bool {
		holder, err := claim(rounds*together, time.Second)
		return err == nil && holder == "pod-a-1:7"
	}, 10*time.Second, 20*time.Millisecond, "a probe within the lookup budget lets claims resume")
}

// Without a read split too: claims that cannot be taken or ended, as on a store whose user may not
// run scripts, stop claims and not the lookups and writes behind the one breaker of such a store.
func TestRespCacheFailedMergeClaimsLeaveLookupsAlone(t *testing.T) {
	cache, _ := newMiniRespCache(t)
	t.Cleanup(func() { _ = cache.Close() })
	hash := []byte("merge-claim")
	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	for i := 0; i < respCacheBreakerThreshold; i++ {
		_, err := cache.ClaimMerge(expired, "ETH1", hash, 100, "pod-a-1:7", time.Minute)
		require.ErrorIs(t, err, core.StoreError)
		require.NotErrorIs(t, err, ErrCacheBreakerOpen)
	}
	for i := 0; i < respCacheBreakerThreshold; i++ {
		err := cache.EndMergeClaim(expired, "ETH1", hash, 100, "pod-a-1:7", true, time.Second)
		require.ErrorIs(t, err, core.StoreError)
		require.NotErrorIs(t, err, ErrCacheBreakerOpen)
	}
	_, err := cache.ClaimMerge(context.Background(), "ETH1", hash, 100, "pod-a-1:7", time.Minute)
	require.ErrorIs(t, err, ErrCacheBreakerOpen, "claims are skipped")

	_, err = cache.ReadMergeClaim(context.Background(), "ETH1", hash, 100)
	require.NoError(t, err, "reads go on")
	require.NoError(t, cache.SetEntry(context.Background(), &pairingtypes.RelayCacheSet{
		RequestHash: hash, ChainId: "ETH1", RequestedBlock: 100, SeenBlock: 100, Finalized: true,
		AverageBlockTime: int64(12 * time.Second),
		Response:         &pairingtypes.RelayReply{Data: []byte(`x`), LatestBlock: 100},
	}), "writes go on")
}
