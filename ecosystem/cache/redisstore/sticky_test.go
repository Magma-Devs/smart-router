package redisstore

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/ecosystem/cache/core"
	"github.com/stretchr/testify/require"
)

func TestSticky_FirstWriterWins(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()

	won, err := store.SetStickyIfAbsent(ctx, "sticky:ETH1:jsonrpc:id", core.StickyPin{Provider: "node-a", Epoch: 3}, time.Minute)
	require.NoError(t, err)
	require.Equal(t, "node-a", won.Provider)
	require.EqualValues(t, 3, won.Epoch)

	// The losing claimant is handed the winner, which is what lets it adopt instead of split.
	lost, err := store.SetStickyIfAbsent(ctx, "sticky:ETH1:jsonrpc:id", core.StickyPin{Provider: "node-b", Epoch: 4}, time.Minute)
	require.NoError(t, err)
	require.Equal(t, "node-a", lost.Provider)
	require.EqualValues(t, 3, lost.Epoch)
}

func TestSticky_RoundTripAndMiss(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()

	_, found, err := store.GetSticky(ctx, "sticky:ETH1:jsonrpc:absent")
	require.NoError(t, err, "an unclaimed session is a miss, not an error")
	require.False(t, found)

	_, err = store.SetStickyIfAbsent(ctx, "sticky:ETH1:jsonrpc:id", core.StickyPin{Provider: "node-a", Epoch: 9}, time.Minute)
	require.NoError(t, err)

	pin, found, err := store.GetSticky(ctx, "sticky:ETH1:jsonrpc:id")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "node-a", pin.Provider)
	require.EqualValues(t, 9, pin.Epoch)
}

// A provider name may contain any character a config allows, including the separators a
// delimiter-joined encoding would use.
func TestSticky_ProviderNameWithSeparators(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()
	name := `node:a|b"c,{}`

	_, err := store.SetStickyIfAbsent(ctx, "sticky:k", core.StickyPin{Provider: name, Epoch: 1}, time.Minute)
	require.NoError(t, err)

	pin, found, err := store.GetSticky(ctx, "sticky:k")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, name, pin.Provider)
}

func TestSticky_ClaimExpires(t *testing.T) {
	store, mr := newTestStore(t)
	ctx := context.Background()

	_, err := store.SetStickyIfAbsent(ctx, "sticky:k", core.StickyPin{Provider: "node-a", Epoch: 1}, time.Minute)
	require.NoError(t, err)

	mr.FastForward(2 * time.Minute)

	_, found, err := store.GetSticky(ctx, "sticky:k")
	require.NoError(t, err)
	require.False(t, found)

	won, err := store.SetStickyIfAbsent(ctx, "sticky:k", core.StickyPin{Provider: "node-b", Epoch: 2}, time.Minute)
	require.NoError(t, err)
	require.Equal(t, "node-b", won.Provider, "an expired claim must not block a new one")
}

// Corruption is surfaced rather than read as a miss. Reporting "unclaimed" for data we could
// not read would invent a free claim and split the session; failing the request is safer.
func TestSticky_CorruptValueIsAnErrorNotAMiss(t *testing.T) {
	store, mr := newTestStore(t)
	require.NoError(t, mr.Set("sr:sticky:k", "not-json"))

	_, found, err := store.GetSticky(context.Background(), "sticky:k")
	require.Error(t, err)
	require.False(t, found)
}

func TestSticky_PurgeDropsClaims(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()

	_, err := store.SetStickyIfAbsent(ctx, "sticky:k", core.StickyPin{Provider: "node-a", Epoch: 1}, time.Minute)
	require.NoError(t, err)
	require.NoError(t, store.Purge(ctx))

	_, found, err := store.GetSticky(ctx, "sticky:k")
	require.NoError(t, err)
	require.False(t, found, "/debug/reset-all must genuinely drop claims")
}

// The store says how long it still holds the claim it returns, and whether this call stored it
// (MAG-4128). A router trusts its copy of a claim for exactly that long, so the remaining life
// must be the claim's own: a later writer or reader gets what is left of the first write.
func TestSticky_ReportsTimeLeftAndWhoCreatedTheClaim(t *testing.T) {
	store, mr := newTestStore(t)
	ctx := context.Background()

	first, err := store.SetStickyIfAbsent(ctx, "sticky:k", core.StickyPin{Provider: "node-a", Epoch: 3}, 30*time.Minute)
	require.NoError(t, err)
	require.True(t, first.Created, "this call stored the claim")
	require.Equal(t, 30*time.Minute, first.TimeLeft)

	mr.FastForward(25 * time.Minute)

	// A second writer naming the SAME upstream did not create anything: the claim is the first writer's.
	second, err := store.SetStickyIfAbsent(ctx, "sticky:k", core.StickyPin{Provider: "node-a", Epoch: 4}, 30*time.Minute)
	require.NoError(t, err)
	require.False(t, second.Created)
	require.EqualValues(t, 3, second.Epoch)
	require.Equal(t, 5*time.Minute, second.TimeLeft, "what is left of the live claim, not a new half hour")

	read, found, err := store.GetSticky(ctx, "sticky:k")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "node-a", read.Provider)
	require.Equal(t, 5*time.Minute, read.TimeLeft)
	require.False(t, read.Created, "a read creates nothing")
}

// A claim the backend holds with no expiry has no remaining life to report. It reads as a live
// claim with zero time left, which a router takes as "not reported" and judges by the claim's
// epoch. It must not read as a negative or an endless life.
func TestSticky_ClaimWithNoExpiryReportsNoTimeLeft(t *testing.T) {
	store, mr := newTestStore(t)
	ctx := context.Background()
	require.NoError(t, mr.Set("sr:sticky:k", `{"provider":"node-a","epoch":1}`))

	read, found, err := store.GetSticky(ctx, "sticky:k")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "node-a", read.Provider)
	require.Zero(t, read.TimeLeft)

	lost, err := store.SetStickyIfAbsent(ctx, "sticky:k", core.StickyPin{Provider: "node-b", Epoch: 2}, time.Minute)
	require.NoError(t, err)
	require.Equal(t, "node-a", lost.Provider)
	require.False(t, lost.Created)
	require.Zero(t, lost.TimeLeft)
}

// TestSticky_ClaimLivesForItsClampedLifetime joins the two halves of a claim's lifetime: the engine
// clamps what a router asks for (core.ClampStickyTTL) and this store holds the claim for what it is
// handed, so only the two together say how long a claim lives on a RESP backend. A router asks for two
// epochs. Above the ceiling the store must drop the claim at the ceiling, and under it the claim must
// live for all of what was asked (MAG-6869).
func TestSticky_ClaimLivesForItsClampedLifetime(t *testing.T) {
	for _, tc := range []struct {
		name         string
		asked, holds time.Duration
	}{
		{"asked for more than the ceiling", 8 * time.Hour, 6 * time.Hour},
		{"asked for less than the ceiling", 2 * time.Hour, 2 * time.Hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, mr := newTestStore(t)
			engine := &core.Engine{Store: store}
			ctx := context.Background()
			claim := func(provider string) core.StickyPin {
				t.Helper()
				pin, err := engine.SetStickyIfAbsent(ctx, "ETH1", "jsonrpc", "base", "id", core.StickyPin{Provider: provider, Epoch: 1}, tc.asked)
				require.NoError(t, err)
				return pin
			}

			made := claim("node-a")
			require.True(t, made.Created)
			require.Equal(t, tc.holds, made.TimeLeft, "the lifetime the router is told")
			require.Equal(t, tc.holds, mr.TTL("sr:"+core.StickyKey("ETH1", "jsonrpc", "base", "id")), "the lifetime the backend holds the key for")

			mr.FastForward(tc.holds - time.Minute)
			held, found, err := engine.GetSticky(ctx, "ETH1", "jsonrpc", "base", "id")
			require.NoError(t, err)
			require.True(t, found, "a minute before its end the claim is still held")
			require.Equal(t, "node-a", held.Provider)
			require.Equal(t, time.Minute, held.TimeLeft)

			mr.FastForward(2 * time.Minute)
			_, found, err = engine.GetSticky(ctx, "ETH1", "jsonrpc", "base", "id")
			require.NoError(t, err)
			require.False(t, found, "past its end the claim is gone")
			require.Equal(t, "node-b", claim("node-b").Provider, "and the session can be claimed again")
		})
	}
}

// A write that names the upstream it replaces takes the place of a live claim on that upstream, and of
// no other (MAG-6881). The name is compared as stored, whatever characters it holds.
func TestSticky_ReplacesOnlyAClaimOnTheNamedUpstream(t *testing.T) {
	for _, dead := range []string{"node-a", `node:a|b"c,{}<&>é`} {
		store, mr := newTestStore(t)
		ctx := context.Background()
		_, err := store.SetStickyIfAbsent(ctx, "sticky:k", core.StickyPin{Provider: dead, Epoch: 1}, 30*time.Minute)
		require.NoError(t, err)
		mr.FastForward(20 * time.Minute)

		moved, err := store.SetStickyIfAbsent(ctx, "sticky:k", core.StickyPin{Provider: "node-b", Epoch: 2, Replaces: dead}, 30*time.Minute)
		require.NoError(t, err)
		require.Equal(t, core.StickyPin{Provider: "node-b", Epoch: 2, TimeLeft: 30 * time.Minute, Created: true}, moved)

		late, err := store.SetStickyIfAbsent(ctx, "sticky:k", core.StickyPin{Provider: "node-c", Epoch: 2, Replaces: dead}, 30*time.Minute)
		require.NoError(t, err)
		require.Equal(t, "node-b", late.Provider, "the second pod to move the session is handed the first one's choice")
		require.False(t, late.Created)

		read, found, err := store.GetSticky(ctx, "sticky:k")
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, core.StickyPin{Provider: "node-b", Epoch: 2, TimeLeft: 30 * time.Minute}, read, "a moved claim has its whole life ahead")

		free, err := store.SetStickyIfAbsent(ctx, "sticky:free", core.StickyPin{Provider: "node-b", Epoch: 2, Replaces: dead}, 30*time.Minute)
		require.NoError(t, err)
		require.True(t, free.Created, "a claim that expired in between leaves the session free to claim")
	}
}

// A claim the store cannot read is not one it may replace.
func TestSticky_ACorruptClaimIsNotReplaced(t *testing.T) {
	for _, corrupt := range []string{"not-json", `"dead"`, "7"} {
		store, mr := newTestStore(t)
		require.NoError(t, mr.Set("sr:sticky:k", corrupt))
		_, err := store.SetStickyIfAbsent(context.Background(), "sticky:k", core.StickyPin{Provider: "node-b", Epoch: 2, Replaces: "dead"}, time.Minute)
		require.Error(t, err)
		kept, err := mr.Get("sr:sticky:k")
		require.NoError(t, err)
		require.Equal(t, corrupt, kept)
	}
}

// The same replacement on the server at RESP_CACHE_TEST_VALKEY_ADDR when it is set: the script reads
// the stored claim with the server's own JSON decoder.
func TestSticky_ReplacesAClaimOnTheServer(t *testing.T) {
	addr, prefix, _ := mergeClaimServer(t)
	store, err := New(Config{Addresses: []string{addr}, KeyPrefix: prefix})
	require.NoError(t, err)
	defer store.Close()
	ctx := context.Background()
	for i, dead := range []string{"node-a", `node:a|b"c,{}<&>é`} {
		key := "sticky:" + strconv.Itoa(i)
		write := func(provider, replaces string) core.StickyPin {
			pin, err := store.SetStickyIfAbsent(ctx, key, core.StickyPin{Provider: provider, Epoch: 1, Replaces: replaces}, time.Minute)
			require.NoError(t, err)
			return pin
		}
		require.True(t, write(dead, "").Created)
		require.Equal(t, dead, write("node-b", "node-other").Provider)
		moved := write("node-b", dead)
		require.True(t, moved.Created)
		require.Equal(t, "node-b", moved.Provider)
		require.Equal(t, time.Minute, moved.TimeLeft)
		require.Equal(t, "node-b", write("node-c", dead).Provider)
	}
}
