package performance

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/magma-Devs/smart-router/ecosystem/cache/core"
	"github.com/magma-Devs/smart-router/ecosystem/cache/redisstore"
	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

const lookupDetailChain = "ETH1"

func lookupDetailSet(t *testing.T, cache *RespCache, hash string, block, seenBlock int64, blockHash []byte, finalized bool, body []byte) {
	t.Helper()
	require.NoError(t, cache.SetEntry(context.Background(), &pairingtypes.RelayCacheSet{
		RequestHash:      []byte(hash),
		ChainId:          lookupDetailChain,
		RequestedBlock:   block,
		SeenBlock:        seenBlock,
		BlockHash:        blockHash,
		Finalized:        finalized,
		Response:         &pairingtypes.RelayReply{Data: body, LatestBlock: seenBlock},
		AverageBlockTime: int64(12 * time.Second),
	}))
}

func lookupDetailGet(hash string, block, seenBlock int64, blockHash []byte) *pairingtypes.RelayCacheGet {
	return &pairingtypes.RelayCacheGet{
		RequestHash:    []byte(hash),
		ChainId:        lookupDetailChain,
		RequestedBlock: block,
		SeenBlock:      seenBlock,
		BlockHash:      blockHash,
	}
}

// A lookup that serves nothing says which of the engine's three reasons applied, and GetEntry, which
// every other caller reads, answers as it did: the same reply and no error.
func TestRespCacheGetEntryDetailed(t *testing.T) {
	mr := miniredis.RunT(t)
	cache := respCacheOverAddr(t, mr.Addr())
	body := []byte(`{"jsonrpc":"2.0","id":1,"result":"0x1"}`)

	// Written when the router had seen block 150, asked for when it has seen block 200.
	lookupDetailSet(t, cache, "written-at-an-older-tip", 200, 150, nil, false, body)
	lookupDetailSet(t, cache, "bound-to-a-block-hash", 100, 100, []byte("hash-a"), false, body)
	lookupDetailSet(t, cache, "served", 100, 100, nil, false, body)

	cases := []struct {
		name      string
		get       func() *pairingtypes.RelayCacheGet
		wantFound string
		wantReply bool
	}{
		{"no entry under the key", func() *pairingtypes.RelayCacheGet { return lookupDetailGet("never-written", 100, 100, nil) }, common.CacheLookupNotFound, false},
		{"an entry written at an older tip", func() *pairingtypes.RelayCacheGet { return lookupDetailGet("written-at-an-older-tip", 200, 200, nil) }, common.CacheLookupStale, false},
		{"an entry bound to another block hash", func() *pairingtypes.RelayCacheGet {
			return lookupDetailGet("bound-to-a-block-hash", 100, 100, []byte("hash-b"))
		}, common.CacheLookupHashMismatch, false},
		{"an entry that is served", func() *pairingtypes.RelayCacheGet { return lookupDetailGet("served", 100, 100, nil) }, "", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reply, found, err := cache.GetEntryDetailed(context.Background(), tc.get())
			require.NoError(t, err)
			require.Equal(t, tc.wantFound, found)
			require.Equal(t, tc.wantReply, reply.GetReply() != nil)

			plain, err := cache.GetEntry(context.Background(), tc.get())
			require.NoError(t, err, "GetEntry reports a lookup that serves nothing without an error")
			require.Equal(t, tc.wantReply, plain.GetReply() != nil)
			if tc.wantReply {
				require.Equal(t, body, plain.GetReply().GetData())
			}
		})
	}

	t.Run("a backend that cannot be read says nothing of the entry", func(t *testing.T) {
		mr.Close()
		_, found, err := cache.GetEntryDetailed(context.Background(), lookupDetailGet("served", 100, 100, nil))
		require.ErrorIs(t, err, core.StoreError)
		require.Empty(t, found)
	})

	t.Run("no cache", func(t *testing.T) {
		var none *RespCache
		_, found, err := none.GetEntryDetailed(context.Background(), lookupDetailGet("served", 100, 100, nil))
		require.ErrorIs(t, err, NotInitializedError)
		require.Empty(t, found)
	})
}

// storedEntryBytes adds up the values the backend holds that are relay entries, told from the chain
// tips written beside them by the envelope's own field.
func storedEntryBytes(t *testing.T, mr *miniredis.Miniredis) int {
	t.Helper()
	total := 0
	for _, key := range mr.Keys() {
		value, err := mr.Get(key)
		if err != nil || !strings.Contains(value, `"is_compressed"`) {
			continue
		}
		total += len(value)
	}
	return total
}

// The two byte counters add, per store, the body the router handed over and the value the backend
// holds for it. A body gzip shrinks is held in less than its size, a short one in more.
func TestRespCacheCountsBodyAndStoredBytes(t *testing.T) {
	m := getRespCacheMetrics()
	bodyBytes := func(store string) float64 { return testutil.ToFloat64(m.entryBodyBytes.WithLabelValues(store)) }
	storedBytes := func(store string) float64 { return testutil.ToFloat64(m.entryStoredBytes.WithLabelValues(store)) }

	cases := []struct {
		name      string
		finalized bool
		store     string
		body      []byte
		shrinks   bool
	}{
		{"a recent answer gzip shrinks", false, common.CacheStoreNonFinalized, []byte(`{"jsonrpc":"2.0","id":1,"result":"` + strings.Repeat("ab", 50<<10) + `"}`), true},
		{"a settled answer gzip shrinks", true, common.CacheStoreFinalized, []byte(`{"jsonrpc":"2.0","id":1,"result":"` + strings.Repeat("cd", 50<<10) + `"}`), true},
		{"a short answer, stored as it is", false, common.CacheStoreNonFinalized, []byte(`{"jsonrpc":"2.0","id":1,"result":"0x1"}`), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mr := miniredis.RunT(t)
			cache := respCacheOverAddr(t, mr.Addr())
			other := common.CacheStoreFinalized
			if tc.finalized {
				other = common.CacheStoreNonFinalized
			}
			bodyBefore, storedBefore := bodyBytes(tc.store), storedBytes(tc.store)
			otherBodyBefore, otherStoredBefore := bodyBytes(other), storedBytes(other)
			size := len(tc.body)

			lookupDetailSet(t, cache, "entry", 100, 100, nil, tc.finalized, tc.body)

			held := storedEntryBytes(t, mr)
			require.Positive(t, held, "the backend holds the entry")
			require.Equal(t, float64(size), bodyBytes(tc.store)-bodyBefore, "the body counter adds the body the router handed over")
			require.Equal(t, float64(held), storedBytes(tc.store)-storedBefore, "the stored counter adds the value the backend holds")
			require.Equal(t, tc.shrinks, held < size)
			require.Equal(t, otherBodyBefore, bodyBytes(other), "the other store's series does not move")
			require.Equal(t, otherStoredBefore, storedBytes(other))
		})
	}

	t.Run("a write the backend did not take adds nothing", func(t *testing.T) {
		mr := miniredis.RunT(t)
		cache := respCacheOverAddr(t, mr.Addr())
		mr.Close()
		bodyBefore, storedBefore := bodyBytes(common.CacheStoreNonFinalized), storedBytes(common.CacheStoreNonFinalized)
		err := cache.SetEntry(context.Background(), &pairingtypes.RelayCacheSet{
			RequestHash: []byte("refused"), ChainId: lookupDetailChain, RequestedBlock: 100, SeenBlock: 100,
			Response: &pairingtypes.RelayReply{Data: []byte(`{"jsonrpc":"2.0","id":1,"result":"0x1"}`), LatestBlock: 100},
		})
		require.Error(t, err)
		require.Equal(t, bodyBefore, bodyBytes(common.CacheStoreNonFinalized))
		require.Equal(t, storedBefore, storedBytes(common.CacheStoreNonFinalized))
	})
}

// The lifetimes the backend applies are on a gauge from the moment it starts, the same three
// /debug/cache-state reports. A read-only second tier applies none and publishes none.
func TestRespCachePublishesItsLifetimes(t *testing.T) {
	mr := miniredis.RunT(t)
	store, err := redisstore.New(redisstore.Config{Addresses: []string{mr.Addr()}})
	require.NoError(t, err)
	policy := core.Policy{Finalized: 2 * time.Hour, NonFinalized: 1500 * time.Millisecond, NodeErrors: 45 * time.Second}
	cache := newRespCacheWithHealthInterval(store, policy, time.Hour)
	t.Cleanup(func() { _ = cache.Close() })

	lifetime := func(entry string) float64 {
		return testutil.ToFloat64(getRespCacheMetrics().entryLifetime.WithLabelValues(entry))
	}
	require.Equal(t, 7200.0, lifetime("finalized"))
	require.Equal(t, 1.5, lifetime("non_finalized"))
	require.Equal(t, 45.0, lifetime("node_errors"))
	reported := cache.lifetimes()
	require.Equal(t, reported.FinalizedSeconds, lifetime("finalized"), "the gauge is /debug/cache-state's value")
	require.Equal(t, reported.NonFinalizedSeconds, lifetime("non_finalized"))
	require.Equal(t, reported.NodeErrorsSeconds, lifetime("node_errors"))

	secondaryStore, err := redisstore.New(redisstore.Config{Addresses: []string{mr.Addr()}})
	require.NoError(t, err)
	secondary := NewSecondaryRespCache(secondaryStore, time.Second)
	t.Cleanup(func() { _ = secondary.Close() })
	require.Zero(t, testutil.CollectAndCount(secondary.metrics.entryLifetime), "a second tier publishes no lifetime")
}
