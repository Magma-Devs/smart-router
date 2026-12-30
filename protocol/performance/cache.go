package performance

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/magma-Devs/smart-router/ecosystem/cache/core"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/magma-Devs/smart-router/utils"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

type relayerCacheClientStore struct {
	client       pairingtypes.RelayerCacheClient
	conn         *grpc.ClientConn // stored so we can close it on reconnect or shutdown
	lock         sync.RWMutex
	ctx          context.Context
	address      string
	reconnecting atomic.Bool
	closed       atomic.Bool // set by close(); no reconnect may spawn afterwards
	// keyspaceEcho is the last thing the server behind the installed connection
	// said about this client's key prefix (one of the keyspaceEcho* values),
	// and keyspaceWarned whether a missing echo has been reported on this
	// connection. Both are reset when a connection is installed: a reconnect
	// can land on a different build of the cache server.
	keyspaceEcho   atomic.Int32
	keyspaceWarned atomic.Bool
}

const (
	reconnectInterval = 5 * time.Second
)

// What the server behind a connection has said about this client's key prefix.
const (
	keyspaceEchoUnknown   int32 = iota // no reply on this connection yet
	keyspaceEchoConfirmed              // a reply echoed the prefix the request carried
	keyspaceEchoMissing                // a reply came back without it: the server predates the field
)

func newRelayerCacheClientStore(ctx context.Context, address string) (*relayerCacheClientStore, error) {
	clientStore := &relayerCacheClientStore{
		client:  nil,
		ctx:     ctx,
		address: address,
	}
	return clientStore, clientStore.connectClient()
}

// peekConnState reports the live connectivity of the installed connection WITHOUT
// touching it. It exists because getClient() is not a read: it spawns
// `go reconnectClient()` whenever the client is nil, so an observer that called it
// to ask "is the cache up?" would dial the cache as a side effect of asking.
// /debug/cache-state is documented read-only and must not do that.
//
// The second return distinguishes "no connection installed" from a state reading.
// grpc.ClientConn.GetState() is a plain accessor — unlike Connect() and
// WaitForStateChange() it neither triggers nor waits on a transition.
func (r *relayerCacheClientStore) peekConnState() (connectivity.State, bool) {
	if r == nil {
		return connectivity.Shutdown, false
	}
	r.lock.RLock()
	defer r.lock.RUnlock()
	if r.client == nil || r.conn == nil {
		return connectivity.Shutdown, false
	}
	return r.conn.GetState(), true
}

func (r *relayerCacheClientStore) getClient() pairingtypes.RelayerCacheClient {
	if r == nil {
		return nil
	}

	r.lock.RLock()
	defer r.lock.RUnlock()

	if r.client == nil && !r.closed.Load() {
		go r.reconnectClient()
	}

	return r.client // might be nil
}

func (r *relayerCacheClientStore) connectGRPCConnectionToRelayerCacheService() (pairingtypes.RelayerCacheClient, *grpc.ClientConn, error) {
	connectCtx, cancel := context.WithTimeout(r.ctx, 3*time.Second)
	defer cancel()

	conn, err := routersession.ConnectGRPCClient(connectCtx, r.address, false, true)
	if err != nil {
		return nil, nil, err
	}

	c := pairingtypes.NewRelayerCacheClient(conn)
	return c, conn, nil
}

func (r *relayerCacheClientStore) connectClient() error {
	relayerCacheClient, conn, err := r.connectGRPCConnectionToRelayerCacheService()
	if err == nil {
		func() {
			r.lock.Lock()
			defer r.lock.Unlock()
			// A dial that was in flight when close() ran must not resurrect the
			// client — release the fresh connection instead of installing it.
			if r.closed.Load() {
				if closeErr := conn.Close(); closeErr != nil {
					utils.FormatWarning("failed closing cache gRPC connection dialed after close", closeErr, utils.LogAttr("address", r.address))
				}
				return
			}
			// Close the old connection before replacing it to prevent goroutine leaks.
			// Each *grpc.ClientConn spawns internal goroutines (reader, writer, callback serializers)
			// that only exit when conn.Close() is called.
			if r.conn != nil {
				utils.FormatDebug("closing previous cache gRPC connection before replacing", utils.LogAttr("address", r.address))
				if err := r.conn.Close(); err != nil {
					utils.FormatWarning("failed to close previous cache gRPC connection", err, utils.LogAttr("address", r.address))
				}
			}
			r.client = relayerCacheClient
			r.conn = conn
			// A fresh connection is a fresh server as far as the keyspace goes:
			// what the previous one echoed says nothing about this one.
			r.keyspaceEcho.Store(keyspaceEchoUnknown)
			r.keyspaceWarned.Store(false)
		}()

		r.reconnecting.Store(false)
		return nil // connected
	}

	utils.FormatDebug("cache service connection attempt failed", utils.LogAttr("address", r.address), utils.LogAttr("error", err))
	return err
}

func (r *relayerCacheClientStore) reconnectClient() {
	// This is a simple atomic operation to ensure that only one goroutine is reconnecting at a time.
	// reconnecting.CompareAndSwap(false, true):
	// if reconnecting == false {
	// 	reconnecting = true
	// 	return true -> reconnect
	// }
	// return false -> already reconnecting
	if !r.reconnecting.CompareAndSwap(false, true) {
		return
	}

	utils.FormatInfo("cache service reconnection loop started", utils.LogAttr("address", r.address))

	for {
		if r.closed.Load() {
			utils.FormatInfo("cache service reconnection loop exiting (client closed)", utils.LogAttr("address", r.address))
			return
		}
		// Dial first, sleep only between failed attempts. Otherwise a caller
		// that just discovered client == nil waits a full reconnectInterval
		// before any retry happens, leaving the cache silently skipped.
		if r.connectClient() == nil {
			utils.FormatInfo("cache service reconnection succeeded, exiting reconnect loop", utils.LogAttr("address", r.address))
			return
		}
		select {
		case <-r.ctx.Done():
			utils.FormatInfo("cache service reconnection loop exiting (context cancelled)", utils.LogAttr("address", r.address))
			return
		case <-time.After(reconnectInterval):
		}
	}
}

// close permanently shuts the store: no further reconnect attempts spawn, and
// the live gRPC connection (if any) is released. Safe to race an in-flight
// reconnect — connectClient re-checks closed under the same lock before
// installing a fresh connection. Idempotent and nil-safe.
func (r *relayerCacheClientStore) close() error {
	if r == nil || !r.closed.CompareAndSwap(false, true) {
		return nil
	}
	r.lock.Lock()
	defer r.lock.Unlock()
	var err error
	if r.conn != nil {
		err = r.conn.Close()
	}
	r.client = nil
	r.conn = nil
	return err
}

// resetOnConnectionError clears the client when a gRPC connection-level error is detected,
// allowing the next getClient() call to trigger reconnection.
func (r *relayerCacheClientStore) resetOnConnectionError(err error) {
	if err == nil {
		return
	}
	code := status.Code(err)
	if code != codes.Unavailable {
		return
	}
	utils.FormatWarning("cache service connection error detected, triggering reconnection", err, utils.LogAttr("address", r.address))
	r.lock.Lock()
	r.client = nil
	r.lock.Unlock()
	go r.reconnectClient()
}

type Cache struct {
	// The configured address deliberately lives in exactly ONE place —
	// clientStore.address, the string actually dialled — and is read back through
	// BackendEndpoint. Cache used to carry a second copy that InitCache kept in sync
	// by assigning the same argument to both; two accessors for one fact is how they
	// eventually disagree.
	clientStore *relayerCacheClientStore
	serviceCtx  context.Context
	// keyPrefix is the keyspace this client occupies on the cache server
	// (cache-be-key-prefix), stamped onto every message it sends; the server
	// folds it into every key it derives. Empty means the shared, unscoped
	// keyspace — what every router occupied before the setting existed. The
	// RESP backend has the same setting applied at its store layer instead
	// (resp-cache.key-prefix), which is why the call sites never see either.
	keyPrefix string
}

// InitCache builds a client on the shared, unscoped keyspace; see
// InitCacheWithKeyPrefix.
func InitCache(ctx context.Context, addr string) (*Cache, error) {
	return InitCacheWithKeyPrefix(ctx, addr, "")
}

// InitCacheWithKeyPrefix builds a client that occupies one keyspace on the
// cache server. The returned error is the initial dial's, never a
// configuration error: the client is usable either way and reconnects in the
// background, so a caller must not read a non-nil error as "no cache". The
// prefix is expected to have passed core.ValidateKeyPrefix — SelectCacheBackend
// does that before construction and aborts startup on a bad one, because
// failing here would be indistinguishable from a dial failure to the caller.
func InitCacheWithKeyPrefix(ctx context.Context, addr, keyPrefix string) (*Cache, error) {
	clientStore, err := newRelayerCacheClientStore(ctx, addr)
	cache := &Cache{
		clientStore: clientStore,
		serviceCtx:  ctx,
		keyPrefix:   keyPrefix,
	}
	if err != nil {
		// Initial dial failed. Start the reconnect loop eagerly so the
		// cache becomes live as soon as the backend is reachable, instead
		// of staying cold until the first relay triggers getClient().
		go clientStore.reconnectClient()
	}
	return cache, err
}

func (cache *Cache) GetEntry(ctx context.Context, relayCacheGet *pairingtypes.RelayCacheGet) (reply *pairingtypes.CacheRelayReply, err error) {
	err = cache.call(func(client pairingtypes.RelayerCacheClient) (err error) {
		reply, err = client.GetRelay(ctx, cache.scopedGet(relayCacheGet))
		return err
	})
	if err != nil {
		return reply, err
	}
	cache.noteKeyspaceEcho(reply.GetKeyPrefix())
	return reply, nil
}

// call runs one RPC on the live connection: NotInitializedError without a
// client, NotConnectedError while the connection is being re-established, and
// a connection-level failure resets it so the next call redials.
func (cache *Cache) call(rpc func(client pairingtypes.RelayerCacheClient) error) error {
	if cache == nil {
		return NotInitializedError
	}
	client := cache.clientStore.getClient()
	if client == nil {
		return NotConnectedError
	}
	err := rpc(client)
	if err != nil {
		cache.clientStore.resetOnConnectionError(err)
	}
	return err
}

// noteKeyspaceEcho reads the keyspace echo off a reply. A cache server from
// this version returns the prefix it scoped the request by; one that predates
// the field drops the prefix on the way in and echoes nothing, and from then on
// every entry this router reads and writes lives in the shared keyspace with no
// other sign of it — the operator set the one setting that must differ between
// deployments and got no isolation (MAG-3521 review). The verdict is kept per
// connection for /debug/cache-state, and a missing echo is reported once per
// connection: the reconnect loop resets both when it installs a connection, so
// a server upgraded behind a reconnect is judged afresh. Serving goes on either
// way; refusing would turn a missing upgrade into an outage.
func (cache *Cache) noteKeyspaceEcho(echo string) {
	if cache.keyPrefix == "" {
		return
	}
	store := cache.clientStore
	if echo == cache.keyPrefix {
		store.keyspaceEcho.Store(keyspaceEchoConfirmed)
		return
	}
	store.keyspaceEcho.Store(keyspaceEchoMissing)
	if !store.keyspaceWarned.CompareAndSwap(false, true) {
		return
	}
	utils.FormatWarning(CacheKeyPrefixFlagName+" is set but the cache server did not echo it: the server predates the field and isolates nothing, so this router reads and writes the shared keyspace (upgrade the cache server alongside the router; reported once per connection)", nil,
		utils.LogAttr("address", store.address),
		utils.LogAttr("key-prefix", cache.keyPrefix),
		utils.LogAttr("echoed", echo),
	)
}

// keyspaceEchoMarker qualifies the prefix on /debug/cache-state by what the
// server behind the current connection has said about it: nothing once a reply
// has echoed it, "(unconfirmed)" before the first reply on the connection, and
// "(ignored by the cache server)" once a reply came back without it.
func (cache *Cache) keyspaceEchoMarker() string {
	if cache.clientStore == nil {
		return " (unconfirmed)"
	}
	switch cache.clientStore.keyspaceEcho.Load() {
	case keyspaceEchoConfirmed:
		return ""
	case keyspaceEchoMissing:
		return " (ignored by the cache server)"
	default:
		return " (unconfirmed)"
	}
}

// scopedGet stamps this client's key prefix onto the request. On a shallow copy,
// because the caller owns the message — the secondary-cache path in particular
// reuses one request shape across tiers that may sit on different keyspaces —
// and a copy sharing the slices is all a send needs. A client without a prefix
// passes the request through untouched, including any prefix the caller set.
func (cache *Cache) scopedGet(req *pairingtypes.RelayCacheGet) *pairingtypes.RelayCacheGet {
	if cache.keyPrefix == "" || req == nil {
		return req
	}
	scoped := *req
	scoped.KeyPrefix = cache.keyPrefix
	return &scoped
}

// scopedSet is scopedGet for writes.
func (cache *Cache) scopedSet(req *pairingtypes.RelayCacheSet) *pairingtypes.RelayCacheSet {
	if cache.keyPrefix == "" || req == nil {
		return req
	}
	scoped := *req
	scoped.KeyPrefix = cache.keyPrefix
	return &scoped
}

// KeyPrefix reports the keyspace this client occupies; empty for the shared
// keyspace. Nil-safe, like every other accessor on the typed-nil wiring.
func (cache *Cache) KeyPrefix() string {
	if cache == nil {
		return ""
	}
	return cache.keyPrefix
}

func (cache *Cache) CacheActive() bool {
	return cache != nil && cache.clientStore.getClient() != nil
}

// DebugCacheState reports this tier for GET /debug/cache-state. Read-only: it
// reads the connection's state rather than asking for a client, so observing a
// down cache does not dial it.
//
// Reachability comes from the gRPC connectivity state, NOT from "a client pointer
// is installed" (what CacheActive answers). The installed pointer is a latch: it is
// cleared only by resetOnConnectionError, which returns early for every status code
// except Unavailable and fires only from a relay's own GetEntry/SetEntry/Flush. So
// on an idle router a cache-be killed an hour ago still reads as active, while the
// connection has long since left Ready.
//
// The remaining gap is deliberate and documented rather than papered over: a cache-be
// that ACCEPTS connections but hangs keeps its transport in Ready, so this reports
// reachable while every operation times out. That is the honest reading of a
// connectivity state — the backend is reachable and unresponsive, which are different
// faults — and distinguishing them needs an active probe this read-only endpoint
// must not perform.
func (cache *Cache) DebugCacheState() DebugCacheState {
	// A typed-nil *Cache is how an unconfigured cache travels inside the
	// CacheBackend interface (see the wiring convention on CacheBackend), and a
	// typed nil still satisfies this interface — so "configured" must be decided
	// here, on the receiver, and never by the caller's `!= nil` on the interface.
	//
	// Both the configured test and the reported value read BackendEndpoint, so
	// there is exactly one source for the address.
	address := cache.BackendEndpoint()
	if address == "" {
		return DebugCacheState{Engine: CacheEngineGRPC}
	}
	// The keyspace is rendered into the address the same way the RESP tier does
	// it ("prefix=..."): two routers on one cache server with different prefixes
	// share zero entries and are otherwise indistinguishable in this output.
	// Qualified until the server has echoed it, because a prefix the server
	// ignores isolates nothing (see keyspaceEchoMarker).
	if cache.keyPrefix != "" {
		address += " prefix=" + cache.keyPrefix + cache.keyspaceEchoMarker()
	}
	state := DebugCacheState{
		Configured: true,
		Engine:     CacheEngineGRPC,
		Address:    address,
		// A gRPC tier that is not reachable is SKIPPED, not attempted: GetEntry
		// returns NotConnectedError before any I/O, so an unreachable primary costs
		// nothing per relay. The RESP tier does the opposite, which is why this is
		// reported rather than assumed.
		WhenUnreachable: CacheWhenUnreachableSkipped,
	}
	connState, connected := cache.clientStore.peekConnState()
	if !connected {
		state.Reachable = boolPtr(false)
		state.Detail = "no connection installed"
		return state
	}
	state.Detail = connState.String()
	switch connState {
	case connectivity.Ready, connectivity.Idle:
		// Idle is a healthy connection with no active transport (gRPC drops one
		// after an idle period); it dials on the next call. Reporting it as
		// unreachable would make a quiet router look broken.
		state.Reachable = boolPtr(true)
	case connectivity.Connecting:
		// Genuinely undetermined — the dial is in flight. Left nil rather than
		// guessed either way.
	default: // TransientFailure, Shutdown
		state.Reachable = boolPtr(false)
	}
	return state
}

func (cache *Cache) SetEntry(ctx context.Context, cacheSet *pairingtypes.RelayCacheSet) error {
	return cache.call(func(client pairingtypes.RelayerCacheClient) error {
		_, err := client.SetRelay(ctx, cache.scopedSet(cacheSet))
		return err
	})
}

// Flush asks the cache-be server to drop every entry it holds. Reached only
// from the router's /debug/reset-all handler — never from the relay hot path.
// Returns NotInitializedError when --cache-be is not configured and
// NotConnectedError while the gRPC client is reconnecting; callers can treat
// both as "no external cache to flush" and proceed.
func (cache *Cache) Flush(ctx context.Context) error {
	return cache.call(func(client pairingtypes.RelayerCacheClient) error {
		_, err := client.FlushCache(ctx, &emptypb.Empty{})
		return err
	})
}

// BackendEndpoint returns the cache-be address this client is configured
// against. Unlike the RESP backend there is nothing dynamic to report — the
// cache sidecar is a single endpoint.
func (cache *Cache) BackendEndpoint() string {
	if cache == nil || cache.clientStore == nil {
		return ""
	}
	return cache.clientStore.address
}

// Close permanently shuts the client down: the background reconnect loop stops,
// the gRPC connection closes, and the cache reads as inactive (operations
// return NotConnectedError). Nil-safe and idempotent; reached from the router's
// graceful shutdown, never the relay hot path.
func (cache *Cache) Close() error {
	if cache == nil {
		return nil
	}
	return cache.clientStore.close()
}

// SetEndpointObservation publishes one successful poll of an upstream endpoint to the cache
// backend so peer pods can borrow it (the fleet tracker gate, MAG-2981). Fire-and-forget at the
// call site: a failed publish only costs a peer one real poll.
func (cache *Cache) SetEndpointObservation(ctx context.Context, set *pairingtypes.EndpointObservationSet) error {
	return cache.call(func(client pairingtypes.RelayerCacheClient) error {
		_, err := client.SetEndpointObservation(ctx, set)
		return err
	})
}

// GetEndpointObservation reads the freshest peer observation of an upstream endpoint. A miss
// is a reply with Found=false, not an error.
func (cache *Cache) GetEndpointObservation(ctx context.Context, get *pairingtypes.EndpointObservationGet) (reply *pairingtypes.EndpointObservationReply, err error) {
	err = cache.call(func(client pairingtypes.RelayerCacheClient) (err error) {
		reply, err = client.GetEndpointObservation(ctx, get)
		return err
	})
	return reply, err
}

// GetStickySession reads the fleet's sticky-session claim for one session id. A miss is a reply
// with Found=false, not an error; an error means the claim could not be determined, which callers
// must not treat as "unclaimed" — inventing a claim there is exactly the cross-pod split that
// sticky sessions exist to prevent.
func (cache *Cache) GetStickySession(ctx context.Context, chainId, apiInterface, service, stickyId string) (core.StickyPin, bool, error) {
	var reply *pairingtypes.StickySessionReply
	err := cache.call(func(client pairingtypes.RelayerCacheClient) (err error) {
		reply, err = client.GetStickySession(ctx, &pairingtypes.StickySessionGet{
			ChainId:      chainId,
			ApiInterface: apiInterface,
			Service:      service,
			StickyId:     stickyId,
			KeyPrefix:    cache.keyPrefix,
		})
		return err
	})
	if err != nil {
		return core.StickyPin{}, false, err
	}
	cache.noteKeyspaceEcho(reply.GetKeyPrefix())
	if !reply.GetFound() {
		return core.StickyPin{}, false, nil
	}
	return core.StickyPin{Provider: reply.GetProvider(), Epoch: reply.GetEpoch(), TimeLeft: stickyTimeLeft(reply)}, true, nil
}

// stickyTimeLeft is the remaining life a sticky reply reports, or zero when it reports none: a
// cache server older than MAG-4128 does not send the field, and a router must then judge the
// claim by its epoch instead of reading the missing value as "already over".
func stickyTimeLeft(reply *pairingtypes.StickySessionReply) time.Duration {
	if ms := reply.GetTtlMs(); ms > 0 {
		return time.Duration(ms) * time.Millisecond
	}
	return 0
}

// SetStickySessionIfAbsent claims an upstream for one sticky session id, first-writer-wins, and
// returns the EFFECTIVE claim: the one just accepted, or the live one that beat it. A live claim
// naming pin.Replaces does not beat it (core.StickyPin). Unlike the
// endpoint-observation publish this is NOT fire-and-forget — a lost publish would leave this pod
// routing on a claim no peer knows about, which is the split the guarantee rules out.
func (cache *Cache) SetStickySessionIfAbsent(ctx context.Context, chainId, apiInterface, service, stickyId string, pin core.StickyPin, ttl time.Duration) (core.StickyPin, error) {
	var reply *pairingtypes.StickySessionReply
	err := cache.call(func(client pairingtypes.RelayerCacheClient) (err error) {
		reply, err = client.SetStickySession(ctx, &pairingtypes.StickySessionSet{
			ChainId:      chainId,
			ApiInterface: apiInterface,
			Service:      service,
			StickyId:     stickyId,
			Provider:     pin.Provider,
			Epoch:        pin.Epoch,
			TtlMs:        ttl.Milliseconds(),
			Replaces:     pin.Replaces,
			KeyPrefix:    cache.keyPrefix,
		})
		return err
	})
	if err != nil {
		return core.StickyPin{}, err
	}
	cache.noteKeyspaceEcho(reply.GetKeyPrefix())
	return core.StickyPin{Provider: reply.GetProvider(), Epoch: reply.GetEpoch(), TimeLeft: stickyTimeLeft(reply), Created: reply.GetCreated()}, nil
}
