package cache

import (
	"context"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/ecosystem/cache/core"
	relaytypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/stretchr/testify/require"
)

func TestStickyPinStore_FirstWriterWins(t *testing.T) {
	s := newStickyPinStore()
	first := s.setIfAbsent("k", core.StickyPin{Provider: "node-a", Epoch: 7}, time.Minute)
	require.Equal(t, "node-a", first.Provider)

	// The second claimant must be told who actually owns the session, not that it succeeded.
	// This is the whole contract: a loser adopts the winner instead of splitting the session.
	second := s.setIfAbsent("k", core.StickyPin{Provider: "node-b", Epoch: 8}, time.Minute)
	require.Equal(t, "node-a", second.Provider, "a live claim must not be overwritten")
	require.EqualValues(t, 7, second.Epoch)
}

func TestStickyPinStore_ExpiredClaimIsReplaced(t *testing.T) {
	now := time.Now()
	s := newStickyPinStore()
	s.now = func() time.Time { return now }

	s.setIfAbsent("k", core.StickyPin{Provider: "node-a", Epoch: 1}, time.Minute)
	now = now.Add(2 * time.Minute)

	_, found := s.get("k")
	require.False(t, found, "an expired claim must read as a miss")

	won := s.setIfAbsent("k", core.StickyPin{Provider: "node-b", Epoch: 2}, time.Minute)
	require.Equal(t, "node-b", won.Provider, "an expired claim must not block a new one")
}

func TestStickyPinStore_SweepDropsExpiredEntries(t *testing.T) {
	now := time.Now()
	s := newStickyPinStore()
	s.now = func() time.Time { return now }

	key := func(prefix string, i int) string { return prefix + string(rune('a'+i%26)) + string(rune('a'+i/26)) }

	for i := 0; i < expiringMapSweepEvery; i++ {
		s.setIfAbsent(key("old", i), core.StickyPin{Provider: "p", Epoch: 1}, time.Minute)
	}
	require.Equal(t, expiringMapSweepEvery, s.len())

	now = now.Add(2 * time.Minute)
	for i := 0; i < expiringMapSweepEvery; i++ {
		s.setIfAbsent(key("new", i), core.StickyPin{Provider: "p", Epoch: 2}, time.Minute)
	}
	require.Equal(t, expiringMapSweepEvery, s.len(), "the sweep should have collected every expired claim")
}

// Re-claiming a LIVE session id is refused, and a refusal is not a write — so it does not move
// the sweep counter. That is intended: the counter tracks growth of the keyspace, and a stable
// set of sticky ids does not grow it. Expired entries in that case are reclaimed lazily on read
// or when new ids are claimed, and the map stays bounded by the number of live ids either way.
func TestStickyPinStore_RefusedClaimDoesNotCountAsAWrite(t *testing.T) {
	s := newStickyPinStore()
	s.setIfAbsent("k", core.StickyPin{Provider: "node-a", Epoch: 1}, time.Minute)
	writesAfterFirst := s.writes
	for i := 0; i < 10; i++ {
		s.setIfAbsent("k", core.StickyPin{Provider: "node-b", Epoch: 1}, time.Minute)
	}
	require.Equal(t, writesAfterFirst, s.writes)
}

func TestStickyPinStore_Clear(t *testing.T) {
	s := newStickyPinStore()
	s.setIfAbsent("k", core.StickyPin{Provider: "node-a", Epoch: 1}, time.Minute)
	s.clear()
	require.Zero(t, s.len())
}

// The RPC pair over a real server, including the reset-all flush path.
func TestStickySessionRPCs_ClaimIsFleetWideAndFlushable(t *testing.T) {
	cs := &CacheServer{CacheMaxCost: 1 << 20}
	cs.InitCache(context.Background(), time.Hour, time.Second, time.Second, time.Hour, "disabled", 1, 1)
	srv := &RelayerCacheServer{CacheServer: cs}
	ctx := context.Background()

	claim, err := srv.SetStickySession(ctx, &relaytypes.StickySessionSet{
		ChainId: "ETH1", ApiInterface: "jsonrpc", StickyId: "digest-1",
		Provider: "node-a", Epoch: 5, TtlMs: time.Minute.Milliseconds(),
	})
	require.NoError(t, err)
	require.Equal(t, "node-a", claim.GetProvider())

	// A second router claiming the same session id is handed the winner.
	lost, err := srv.SetStickySession(ctx, &relaytypes.StickySessionSet{
		ChainId: "ETH1", ApiInterface: "jsonrpc", StickyId: "digest-1",
		Provider: "node-b", Epoch: 5, TtlMs: time.Minute.Milliseconds(),
	})
	require.NoError(t, err)
	require.Equal(t, "node-a", lost.GetProvider())

	got, err := srv.GetStickySession(ctx, &relaytypes.StickySessionGet{
		ChainId: "ETH1", ApiInterface: "jsonrpc", StickyId: "digest-1",
	})
	require.NoError(t, err)
	require.True(t, got.GetFound())
	require.Equal(t, "node-a", got.GetProvider())
	require.EqualValues(t, 5, got.GetEpoch())

	// Key isolation: same sticky id, different api interface, is a different session.
	other, err := srv.GetStickySession(ctx, &relaytypes.StickySessionGet{
		ChainId: "ETH1", ApiInterface: "rest", StickyId: "digest-1",
	})
	require.NoError(t, err)
	require.False(t, other.GetFound())

	// /debug/reset-all must genuinely drop claims, or a reset router keeps routing on them.
	_, err = srv.FlushCache(ctx, nil)
	require.NoError(t, err)
	afterFlush, err := srv.GetStickySession(ctx, &relaytypes.StickySessionGet{
		ChainId: "ETH1", ApiInterface: "jsonrpc", StickyId: "digest-1",
	})
	require.NoError(t, err)
	require.False(t, afterFlush.GetFound())
}

func TestStickySession_MissIsNotAnError(t *testing.T) {
	cs := &CacheServer{CacheMaxCost: 1 << 20}
	cs.InitCache(context.Background(), time.Hour, time.Second, time.Second, time.Hour, "disabled", 1, 1)
	srv := &RelayerCacheServer{CacheServer: cs}

	reply, err := srv.GetStickySession(context.Background(), &relaytypes.StickySessionGet{
		ChainId: "ETH1", ApiInterface: "jsonrpc", StickyId: "never-claimed",
	})
	require.NoError(t, err, "an unclaimed session is a normal miss, not a failure")
	require.False(t, reply.GetFound())
}

// The store says how long it still holds the claim it returns, and whether this call stored it
// (MAG-4128). A router trusts its copy of a claim for exactly that long, so the remaining life
// must be the claim's own: a later reader gets what is left of the first write, never the full
// lifetime again and never a value a writer sent in.
func TestStickyPinStore_ReportsTimeLeftAndWhoCreatedTheClaim(t *testing.T) {
	now := time.Now()
	s := newStickyPinStore()
	s.now = func() time.Time { return now }

	first := s.setIfAbsent("k", core.StickyPin{Provider: "node-a", Epoch: 7, TimeLeft: time.Hour, Created: false}, 30*time.Minute)
	require.True(t, first.Created, "this call stored the claim")
	require.Equal(t, 30*time.Minute, first.TimeLeft)

	now = now.Add(25 * time.Minute)

	// A second writer naming the SAME upstream did not create anything: the claim is the first writer's.
	second := s.setIfAbsent("k", core.StickyPin{Provider: "node-a", Epoch: 8}, 30*time.Minute)
	require.False(t, second.Created)
	require.EqualValues(t, 7, second.Epoch)
	require.Equal(t, 5*time.Minute, second.TimeLeft, "what is left of the live claim, not a new half hour")

	read, found := s.get("k")
	require.True(t, found)
	require.Equal(t, 5*time.Minute, read.TimeLeft)
	require.False(t, read.Created, "a read creates nothing")
}

// The same two answers on the RPC replies, which is where a router reads them. The remaining life
// is the one the store really holds: a lifetime asked for above the ceiling is clamped, and the
// reply says the clamped one.
func TestStickySessionRPCs_ReplySaysTimeLeftAndWhetherTheWriteCreatedTheClaim(t *testing.T) {
	cs := &CacheServer{CacheMaxCost: 1 << 20}
	cs.InitCache(context.Background(), time.Hour, time.Second, time.Second, time.Hour, "disabled", 1, 1)
	now := time.Now()
	cs.stickyPins.now = func() time.Time { return now }
	srv := &RelayerCacheServer{CacheServer: cs}
	ctx := context.Background()

	claim, err := srv.SetStickySession(ctx, &relaytypes.StickySessionSet{
		ChainId: "ETH1", ApiInterface: "jsonrpc", StickyId: "digest-1",
		Provider: "node-a", Epoch: 5, TtlMs: (30 * time.Minute).Milliseconds(),
	})
	require.NoError(t, err)
	require.True(t, claim.GetCreated())
	require.Equal(t, (30 * time.Minute).Milliseconds(), claim.GetTtlMs())

	now = now.Add(10 * time.Minute)

	lost, err := srv.SetStickySession(ctx, &relaytypes.StickySessionSet{
		ChainId: "ETH1", ApiInterface: "jsonrpc", StickyId: "digest-1",
		Provider: "node-b", Epoch: 5, TtlMs: (30 * time.Minute).Milliseconds(),
	})
	require.NoError(t, err)
	require.Equal(t, "node-a", lost.GetProvider())
	require.False(t, lost.GetCreated())
	require.Equal(t, (20 * time.Minute).Milliseconds(), lost.GetTtlMs())

	got, err := srv.GetStickySession(ctx, &relaytypes.StickySessionGet{
		ChainId: "ETH1", ApiInterface: "jsonrpc", StickyId: "digest-1",
	})
	require.NoError(t, err)
	require.True(t, got.GetFound())
	require.False(t, got.GetCreated())
	require.Equal(t, (20 * time.Minute).Milliseconds(), got.GetTtlMs())

	clamped, err := srv.SetStickySession(ctx, &relaytypes.StickySessionSet{
		ChainId: "ETH1", ApiInterface: "jsonrpc", StickyId: "digest-2",
		Provider: "node-a", Epoch: 5, TtlMs: (10 * time.Hour).Milliseconds(),
	})
	require.NoError(t, err)
	require.Equal(t, core.MaxStickyTTL.Milliseconds(), clamped.GetTtlMs(), "the lifetime the store holds, not the one asked for")
}

// A write that names the upstream it replaces takes the place of a live claim on that upstream, and of
// no other (MAG-6881). The claim it stores is a new one with its whole life ahead, and the condition of
// the write is not kept with it.
func TestStickyPinStore_ReplacesOnlyAClaimOnTheNamedUpstream(t *testing.T) {
	now := time.Now()
	s := newStickyPinStore()
	s.now = func() time.Time { return now }
	s.setIfAbsent("k", core.StickyPin{Provider: "dead", Epoch: 1}, 30*time.Minute)
	now = now.Add(20 * time.Minute)

	moved := s.setIfAbsent("k", core.StickyPin{Provider: "node-b", Epoch: 2, Replaces: "dead"}, 30*time.Minute)
	require.Equal(t, core.StickyPin{Provider: "node-b", Epoch: 2, TimeLeft: 30 * time.Minute, Created: true}, moved)

	late := s.setIfAbsent("k", core.StickyPin{Provider: "node-c", Epoch: 2, Replaces: "dead"}, 30*time.Minute)
	require.Equal(t, "node-b", late.Provider, "the second pod to move the session is handed the first one's choice")
	require.False(t, late.Created)

	read, found := s.get("k")
	require.True(t, found)
	require.Equal(t, core.StickyPin{Provider: "node-b", Epoch: 2, TimeLeft: 30 * time.Minute}, read)

	free := s.setIfAbsent("free", core.StickyPin{Provider: "node-b", Epoch: 2, Replaces: "dead"}, 30*time.Minute)
	require.True(t, free.Created, "a claim that expired in between leaves the session free to claim")
}
