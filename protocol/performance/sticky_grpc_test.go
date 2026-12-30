package performance_test

import (
	"context"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/ecosystem/cache/core"
	"github.com/magma-Devs/smart-router/internal/testutil/cachetest"
	"github.com/magma-Devs/smart-router/protocol/performance"
	relaytypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The sticky-session RPC pair over a real in-process gRPC hop: proves the new messages
// round-trip through the hand-written JSON wire codec end to end, and that a cache backend
// predating the RPCs is surfaced as an error rather than a fabricated "unclaimed".

func TestStickySession_RoundTripOverGRPC(t *testing.T) {
	client := cachetest.Serve(t, cachetest.NewServer(t, cachetest.TTLs{Finalized: time.Hour, NonFinalized: time.Second, NodeErrors: time.Second}))
	ctx := context.Background()

	_, found, err := client.GetStickySession(ctx, "ETH1", "jsonrpc", "base", "digest-1")
	require.NoError(t, err)
	require.False(t, found, "nothing claimed yet is a miss, not an error")

	won, err := client.SetStickySessionIfAbsent(ctx, "ETH1", "jsonrpc", "base", "digest-1",
		core.StickyPin{Provider: "node-a", Epoch: 11}, time.Minute)
	require.NoError(t, err)
	require.Equal(t, "node-a", won.Provider)
	require.EqualValues(t, 11, won.Epoch)

	pin, found, err := client.GetStickySession(ctx, "ETH1", "jsonrpc", "base", "digest-1")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "node-a", pin.Provider)
	require.EqualValues(t, 11, pin.Epoch)
}

// The requirement itself: two routers sharing one backend resolve a session id to one upstream.
func TestStickySession_TwoRoutersAgreeOnOneUpstream(t *testing.T) {
	srv := cachetest.NewServer(t, cachetest.TTLs{Finalized: time.Hour, NonFinalized: time.Second, NodeErrors: time.Second})
	podA := cachetest.Serve(t, srv)
	podB := cachetest.Serve(t, srv)
	ctx := context.Background()

	// Pod A sees the session first and claims its own optimizer pick.
	claimA, err := podA.SetStickySessionIfAbsent(ctx, "ETH1", "jsonrpc", "base", "digest-1",
		core.StickyPin{Provider: "node-a", Epoch: 1}, time.Minute)
	require.NoError(t, err)
	require.Equal(t, "node-a", claimA.Provider)

	// Pod B, which would have picked differently on its own, is handed the fleet's claim.
	pin, found, err := podB.GetStickySession(ctx, "ETH1", "jsonrpc", "base", "digest-1")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "node-a", pin.Provider, "both replicas must route this session to one upstream")

	// And if pod B raced instead of reading, its own write still returns pod A's winner.
	claimB, err := podB.SetStickySessionIfAbsent(ctx, "ETH1", "jsonrpc", "base", "digest-1",
		core.StickyPin{Provider: "node-b", Epoch: 1}, time.Minute)
	require.NoError(t, err)
	require.Equal(t, "node-a", claimB.Provider, "the loser of a race learns the winner from its own write")
}

// A cache backend older than these RPCs must produce Unimplemented, not a fabricated success.
// Under the fail-closed contract the caller turns that into a refused request; a silent
// fallback to per-pod affinity would be the split the feature exists to remove.
func TestStickySession_LegacyBackendIsUnimplementedNotSilent(t *testing.T) {
	client := cachetest.Serve(t, relaytypes.UnimplementedRelayerCacheServer{})
	ctx := context.Background()

	_, _, err := client.GetStickySession(ctx, "ETH1", "jsonrpc", "base", "digest-1")
	require.Error(t, err)
	require.Equal(t, codes.Unimplemented, status.Code(err))

	_, err = client.SetStickySessionIfAbsent(ctx, "ETH1", "jsonrpc", "base", "digest-1",
		core.StickyPin{Provider: "node-a", Epoch: 1}, time.Minute)
	require.Error(t, err)
	require.Equal(t, codes.Unimplemented, status.Code(err))
}

// An unconfigured cache travels as a typed-nil *Cache inside the interface; every method must
// stay safe on it rather than panicking on the relay path.
func TestStickySession_TypedNilCacheIsSafe(t *testing.T) {
	var nilCache *performance.Cache
	var backend performance.StickySessionBackend = nilCache

	_, _, err := backend.GetStickySession(context.Background(), "ETH1", "jsonrpc", "base", "id")
	require.ErrorIs(t, err, performance.NotInitializedError)

	_, err = backend.SetStickySessionIfAbsent(context.Background(), "ETH1", "jsonrpc", "base", "id",
		core.StickyPin{Provider: "node-a"}, time.Minute)
	require.ErrorIs(t, err, performance.NotInitializedError)
}

// How long the registry still holds a claim, and whether a write created it, reach the session
// manager's registry through the real hop: store, cache server, JSON wire, cache client, adapter
// (MAG-4128). A pod trusts its copy of a claim for the remaining life it is handed here.
func TestStickySession_TimeLeftAndCreatedReachTheRouter(t *testing.T) {
	srv := cachetest.NewServer(t, cachetest.TTLs{Finalized: time.Hour, NonFinalized: time.Second, NodeErrors: time.Second})
	podA := performance.NewCacheStickyStore(cachetest.Serve(t, srv))
	podB := performance.NewCacheStickyStore(cachetest.Serve(t, srv))
	ctx := context.Background()
	const lifetime = 30 * time.Minute

	winner, _, left, created, err := podA.PublishIfAbsent(ctx, "ETH1", "jsonrpc", "base", "digest-1", "node-a", 1, lifetime)
	require.NoError(t, err)
	require.Equal(t, "node-a", winner)
	require.True(t, created, "pod A's write stored the claim")
	require.Greater(t, left, lifetime-time.Minute)
	require.LessOrEqual(t, left, lifetime)

	// Pod B names the same upstream, and still created nothing.
	winner, _, left, created, err = podB.PublishIfAbsent(ctx, "ETH1", "jsonrpc", "base", "digest-1", "node-a", 1, lifetime)
	require.NoError(t, err)
	require.Equal(t, "node-a", winner)
	require.False(t, created)
	require.Greater(t, left, lifetime-time.Minute)
	require.LessOrEqual(t, left, lifetime)

	_, _, left, found, err := podB.Fetch(ctx, "ETH1", "jsonrpc", "base", "digest-1")
	require.NoError(t, err)
	require.True(t, found)
	require.Greater(t, left, lifetime-time.Minute)
	require.LessOrEqual(t, left, lifetime)
}

// olderStickyServer is a cache server built before MAG-4128: its sticky replies carry neither the
// remaining life nor whether the write created the claim.
type olderStickyServer struct {
	relaytypes.RelayerCacheServer
}

func (s olderStickyServer) GetStickySession(ctx context.Context, req *relaytypes.StickySessionGet) (*relaytypes.StickySessionReply, error) {
	reply, err := s.RelayerCacheServer.GetStickySession(ctx, req)
	if reply != nil {
		reply.TtlMs, reply.Created = 0, false
	}
	return reply, err
}

func (s olderStickyServer) SetStickySession(ctx context.Context, req *relaytypes.StickySessionSet) (*relaytypes.StickySessionReply, error) {
	reply, err := s.RelayerCacheServer.SetStickySession(ctx, req)
	if reply != nil {
		reply.TtlMs, reply.Created = 0, false
	}
	return reply, err
}

// During an upgrade a new router can sit in front of an older cache server. The claim itself
// still arrives, with no remaining life: the session manager reads zero as "not reported" and
// judges the claim by its epoch, as it did before the fields existed.
func TestStickySession_AnOlderCacheServerReportsNoTimeLeft(t *testing.T) {
	srv := cachetest.NewServer(t, cachetest.TTLs{Finalized: time.Hour, NonFinalized: time.Second, NodeErrors: time.Second})
	pod := performance.NewCacheStickyStore(cachetest.Serve(t, olderStickyServer{srv}))
	ctx := context.Background()

	winner, epoch, left, created, err := pod.PublishIfAbsent(ctx, "ETH1", "jsonrpc", "base", "digest-1", "node-a", 4, 30*time.Minute)
	require.NoError(t, err)
	require.Equal(t, "node-a", winner)
	require.EqualValues(t, 4, epoch)
	require.Zero(t, left)
	require.False(t, created)

	claimed, epoch, left, found, err := pod.Fetch(ctx, "ETH1", "jsonrpc", "base", "digest-1")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "node-a", claimed)
	require.EqualValues(t, 4, epoch)
	require.Zero(t, left)
}

// noReplaceServer is a cache server built before MAG-6881: it does not know the replaces field.
type noReplaceServer struct {
	relaytypes.RelayerCacheServer
}

func (s noReplaceServer) SetStickySession(ctx context.Context, req *relaytypes.StickySessionSet) (*relaytypes.StickySessionReply, error) {
	older := *req
	older.Replaces = ""
	return s.RelayerCacheServer.SetStickySession(ctx, &older)
}

// Moving a claim off a dead upstream reaches the cache server through the real hop: adapter, cache
// client, JSON wire, cache server, store (MAG-6881). An older cache server keeps the claim and says so,
// and the router then fails the session's request as it did before the field existed.
func TestStickySession_ReplaceMovesAClaimOffADeadUpstream(t *testing.T) {
	const lifetime = 30 * time.Minute
	for name, older := range map[string]bool{"current cache server": false, "older cache server": true} {
		t.Run(name, func(t *testing.T) {
			var srv relaytypes.RelayerCacheServer = cachetest.NewServer(t, cachetest.TTLs{Finalized: time.Hour, NonFinalized: time.Second, NodeErrors: time.Second})
			if older {
				srv = noReplaceServer{srv}
			}
			pod := performance.NewCacheStickyStore(cachetest.Serve(t, srv))
			ctx := context.Background()
			_, _, _, _, err := pod.PublishIfAbsent(ctx, "ETH1", "jsonrpc", "base", "digest-1", "dead", 1, lifetime)
			require.NoError(t, err)

			want := "node-b"
			if older {
				want = "dead"
			}
			winner, _, left, created, err := pod.Replace(ctx, "ETH1", "jsonrpc", "base", "digest-1", "dead", "node-b", 2, lifetime)
			require.NoError(t, err)
			require.Equal(t, want, winner)
			require.Equal(t, !older, created)
			require.Greater(t, left, lifetime-time.Minute)

			claimed, _, _, found, err := pod.Fetch(ctx, "ETH1", "jsonrpc", "base", "digest-1")
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, want, claimed)
		})
	}
}
