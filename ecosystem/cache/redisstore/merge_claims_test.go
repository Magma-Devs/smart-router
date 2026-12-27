package redisstore

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

// mergeClaimServer is the server the claim tests run on, an in-process one or the real one at
// RESP_CACHE_TEST_VALKEY_ADDR, and a key prefix that is this test's alone, removed when it ends.
// real says which server.
func mergeClaimServer(t *testing.T) (addr, prefix string, real bool) {
	t.Helper()
	name := make([]byte, 6)
	_, err := rand.Read(name)
	require.NoError(t, err)
	prefix = "claimtest-" + hex.EncodeToString(name)
	addr, real = os.Getenv("RESP_CACHE_TEST_VALKEY_ADDR"), true
	if addr == "" {
		addr, real = miniredis.RunT(t).Addr(), false
	}
	t.Cleanup(func() {
		store, err := New(Config{Addresses: []string{addr}, KeyPrefix: prefix})
		if err == nil {
			_ = store.Purge(context.Background())
			_ = store.Close()
		}
	})
	return addr, prefix, real
}

// The claim's four store calls: a free key is taken, a held key says who holds it, only its holder
// ends it, and a mark is nobody's to take.
func TestMergeClaim(t *testing.T) {
	ctx := context.Background()
	addr, prefix, real := mergeClaimServer(t)
	raw := redis.NewClient(&redis.Options{Addr: addr})
	defer raw.Close()
	store, err := New(Config{Addresses: []string{addr}, KeyPrefix: prefix})
	require.NoError(t, err)
	defer store.Close()
	const key = "mrg:ETH1:abc:100"

	value, err := store.ReadMergeClaim(ctx, key)
	require.NoError(t, err)
	require.Equal(t, "", value, "no claim")

	holder, err := store.ClaimMerge(ctx, key, "pod-a:1", time.Minute)
	require.NoError(t, err)
	require.Equal(t, "pod-a:1", holder, "a free key is taken")
	holder, err = store.ClaimMerge(ctx, key, "pod-b:1", time.Minute)
	require.NoError(t, err)
	require.Equal(t, "pod-a:1", holder, "a held key says who holds it and is left alone")
	left, err := raw.PTTL(ctx, prefix+":"+key).Result()
	require.NoError(t, err, "the claim is under the store's key prefix, which a flush covers")
	require.Greater(t, left, 50*time.Second, "the claim expires on its own")
	require.LessOrEqual(t, left, time.Minute)

	// Only its holder ends a claim.
	require.NoError(t, store.ReleaseMerge(ctx, key, "pod-b:1"))
	require.NoError(t, store.MarkMergeNothingStored(ctx, key, "pod-b:1", time.Second))
	value, err = store.ReadMergeClaim(ctx, key)
	require.NoError(t, err)
	require.Equal(t, "pod-a:1", value)

	require.NoError(t, store.MarkMergeNothingStored(ctx, key, "pod-a:1", 2*time.Second))
	value, err = store.ReadMergeClaim(ctx, key)
	require.NoError(t, err)
	require.Equal(t, MergeNothingStored, value)
	left, err = raw.PTTL(ctx, prefix+":"+key).Result()
	require.NoError(t, err)
	require.LessOrEqual(t, left, 2*time.Second)
	require.Greater(t, left, time.Second)

	// The mark is nobody's claim: a release that comes late leaves it, and nobody claims over it.
	require.NoError(t, store.ReleaseMerge(ctx, key, "pod-a:1"))
	holder, err = store.ClaimMerge(ctx, key, "pod-c:1", time.Minute)
	require.NoError(t, err)
	require.Equal(t, MergeNothingStored, holder)

	require.NoError(t, raw.Del(ctx, prefix+":"+key).Err())
	holder, err = store.ClaimMerge(ctx, key, "pod-c:2", 150*time.Millisecond)
	require.NoError(t, err)
	require.Equal(t, "pod-c:2", holder)
	require.NoError(t, store.ReleaseMerge(ctx, key, "pod-c:2"))
	value, err = store.ReadMergeClaim(ctx, key)
	require.NoError(t, err)
	require.Equal(t, "", value, "its holder's release deletes it")

	// A purge of the store's prefix takes the claims with the entries.
	holder, err = store.ClaimMerge(ctx, key, "pod-e:1", time.Minute)
	require.NoError(t, err)
	require.Equal(t, "pod-e:1", holder)
	require.NoError(t, store.Purge(ctx))
	value, err = store.ReadMergeClaim(ctx, key)
	require.NoError(t, err)
	require.Equal(t, "", value)

	if real {
		// On the real server a claim nobody ends goes when its lifetime does.
		holder, err = store.ClaimMerge(ctx, key, "pod-d:1", 150*time.Millisecond)
		require.NoError(t, err)
		require.Equal(t, "pod-d:1", holder)
		require.Eventually(t, func() bool {
			value, err := store.ReadMergeClaim(ctx, key)
			return err == nil && value == ""
		}, 2*time.Second, 10*time.Millisecond)
	}
}

// Many routers claim one key at once: exactly one takes it, and every other is told its name.
func TestMergeClaim_OneOfManyTakesIt(t *testing.T) {
	ctx := context.Background()
	addr, prefix, _ := mergeClaimServer(t)
	store, err := New(Config{Addresses: []string{addr}, KeyPrefix: prefix})
	require.NoError(t, err)
	defer store.Close()
	const key, routers = "mrg:ETH1:def:7", 32

	holders := make(chan string, routers)
	for i := range routers {
		go func() {
			holder, err := store.ClaimMerge(ctx, key, "pod-"+string(rune('a'+i%26))+":"+string(rune('0'+i/26)), time.Minute)
			if err != nil {
				holder = "error: " + err.Error()
			}
			holders <- holder
		}()
	}
	first := <-holders
	require.NotContains(t, first, "error")
	for range routers - 1 {
		require.Equal(t, first, <-holders, "every caller is told the one holder")
	}
	value, err := store.ReadMergeClaim(ctx, key)
	require.NoError(t, err)
	require.Equal(t, first, value)
}

// What one claim costs the store: taken and released, as a leading miss does.
//
//	RESP_CACHE_TEST_VALKEY_ADDR=127.0.0.1:6379 go test ./ecosystem/cache/redisstore -run xxx -bench MergeClaim
func BenchmarkMergeClaimTakenAndReleased(b *testing.B) {
	addr := os.Getenv("RESP_CACHE_TEST_VALKEY_ADDR")
	if addr == "" {
		addr = miniredis.RunT(b).Addr()
	}
	store, err := New(Config{Addresses: []string{addr}, KeyPrefix: "claimbench"})
	require.NoError(b, err)
	defer store.Close()
	ctx := context.Background()
	const key = "mrg:ETH1:bench:1"
	b.ResetTimer()
	for b.Loop() {
		if _, err := store.ClaimMerge(ctx, key, "pod-a-1:7", time.Second); err != nil {
			b.Fatal(err)
		}
		if err := store.ReleaseMerge(ctx, key, "pod-a-1:7"); err != nil {
			b.Fatal(err)
		}
	}
}
