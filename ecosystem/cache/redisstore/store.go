// Package redisstore adapts a RESP-compatible backend (Redis/Valkey) onto
// core.KVStore, so the cache Engine — the same one the gRPC cache server
// runs over ristretto — executes against a remote, persistent, shareable
// store. The adapter owns representation and atomicity only; every cache
// semantic (lookup precedence, validity rules, TTL selection) stays in core.
package redisstore

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/magma-Devs/smart-router/ecosystem/cache/core"
	relaytypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/redis/go-redis/v9"
)

const (
	DefaultKeyPrefix = "sr"

	// chainTipRetention is how long the chain-tip KEY persists. Reader
	// freshness is the embedded deadline (core.DefaultExpirationForNonFinalized,
	// much shorter), and the write guard honours that same deadline: a stale
	// tip fences nothing (MAG-3755), so retention only bounds the key's
	// lifetime and never how long a lower write is refused. Bounded (instead
	// of no TTL) so every key stays volatile and maxmemory-policy volatile-*
	// strategies see the whole keyspace.
	chainTipRetention = 24 * time.Hour

	scanBatchSize = 512

	// envelopeVersion tags the stored JSON so future fields (or a binary
	// codec) can be introduced additively.
	envelopeVersion = 1
)

// Store implements core.KVStore over a RESP backend. Reads and writes may be
// routed to distinct clients (D8: reader endpoints in multi-region
// deployments — see warnIfReadSplitIsDiscoveryScoped for what that does and
// does not mean per topology); with no read addresses both fields hold the
// same client.
type Store struct {
	write  redis.UniversalClient
	read   redis.UniversalClient
	prefix string

	// readEndpoint/writeEndpoint record the address most recently DIALLED for
	// each client, so the store can name the node actually serving it. Static
	// configuration cannot answer this: under sentinel the serving node changes
	// on every failover, and under cluster it depends on the key's slot.
	//
	// The address half is observability only. The reachability half these also
	// carry IS read on the relay path, through OpWindow, to tell an endpoint that
	// is gone from one that is merely slow — recorded for standalone alone, which
	// is the only topology where one endpoint stands behind one tracker.
	readEndpoint  *endpointTracker
	writeEndpoint *endpointTracker

	// configuredEndpoints is the STATIC configuration the trackers above
	// deliberately do not answer — what an operator wrote down, so a debug reader
	// can compare it against the node actually serving. Kept separate from that
	// group precisely because their doc comment argues against static
	// configuration for THEIR purpose.
	//
	// New() sets it from the operator's Config, which is the authoritative source.
	// The NewWithClient/NewWithClients seams have no Config, so newStore derives
	// what it can from the clients themselves: those two constructors are what
	// every RESP test injects a miniredis client through, and leaving them empty
	// is what would make this field untestable without a live Redis.
	configuredEndpoints storeEndpoints

	// stopWatcher terminates the credential poll loop (nil when the
	// credentials are static); watcherDone is closed by the loop on its way
	// out, so Close can wait for it.
	stopWatcher chan struct{}
	watcherDone chan struct{}
	// credentials is the streaming provider behind the standalone and cluster
	// clients when the password is file-backed, nil otherwise: static
	// credentials go straight into the client options, and sentinel resolves
	// the file per connection attempt. Held so tests can read its subscriber
	// count.
	credentials *StreamingProvider
}

// endpointTracker holds the last successfully dialled address, and the last
// observation that the endpoint could not be reached at all. Written from dial
// callbacks on arbitrary goroutines, read from the relay path, so both are
// atomic; neither affects routing.
//
// The address is an answer about identity — which node served this — and a
// slightly stale one is fine for its purpose, naming a node in a debug header.
// The fault is an answer about reachability, read through OpWindow, and there
// staleness is the whole difficulty: see OpWindow for why it is timestamped.
type endpointTracker struct {
	addr  atomic.Value // string
	fault atomic.Pointer[endpointFault]
}

func (t *endpointTracker) note(addr string) {
	if t != nil {
		t.addr.Store(addr)
	}
}

func (t *endpointTracker) current() string {
	if t == nil {
		return ""
	}
	if addr, ok := t.addr.Load().(string); ok {
		return addr
	}
	return ""
}

// ReadEndpoint names the backend node that most recently served a read — the
// current master under sentinel, the last-touched shard under cluster, the
// configured node under standalone. Empty before the first dial.
func (s *Store) ReadEndpoint() string {
	if s == nil {
		return ""
	}
	if endpoint := s.readEndpoint.current(); endpoint != "" {
		return endpoint
	}
	return s.writeEndpoint.current()
}

// ReadSplit reports whether reads go to a separate endpoint from writes, so a
// caller can hold state per endpoint (a breaker per side) where the store has
// two, and one where it has one.
func (s *Store) ReadSplit() bool {
	return s != nil && s.read != s.write
}

var _ core.KVStore = (*Store)(nil)

// New validates the config and builds the client(s): topology-appropriate
// construction, TLS, streaming credentials (with a poll-driven rotation
// watcher for file-backed passwords), and the optional read/write split.
func New(cfg Config) (*Store, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	installClientLogger()
	tlsCfg, err := cfg.TLS.build(cfg.LogName())
	if err != nil {
		return nil, err
	}
	// One credential set for every client of this store (see clientCredentials);
	// the provider in it exists only for a file-backed credential on a client
	// that subscribes (MAG-3728, see resolveClientCredentials).
	creds, err := cfg.resolveClientCredentials()
	if err != nil {
		return nil, err
	}
	// Fail fast on an unreadable credential source (a missing file, one that
	// is empty once trimmed) before any client exists.
	if _, _, err := creds.source.Credentials(); err != nil {
		return nil, fmt.Errorf("%s: reading credentials: %w", cfg.LogName(), err)
	}
	provider := creds.provider

	warnIfCredentialsCrossPlaintext(cfg)
	warnIfTLSSkipsVerification(cfg)

	writeTracker := &endpointTracker{}
	readTracker := writeTracker
	writeClient := cfg.buildClient(cfg.Addresses, tlsCfg, creds, writeTracker)
	readClient := writeClient
	if len(cfg.ReadAddresses) > 0 {
		warnIfReadSplitIsDiscoveryScoped(cfg)
		readTracker = &endpointTracker{}
		readClient = cfg.buildClient(cfg.ReadAddresses, tlsCfg, creds, readTracker)
	}

	store, err := newStore(writeClient, readClient, cfg.KeyPrefix)
	if err != nil {
		_ = writeClient.Close()
		if readClient != writeClient {
			_ = readClient.Close()
		}
		return nil, err
	}
	store.credentials = provider
	// The operator's own configuration is authoritative, so it replaces whatever
	// newStore derived from the clients.
	store.configuredEndpoints = storeEndpoints{
		Addresses:     append([]string(nil), cfg.Addresses...),
		ReadAddresses: append([]string(nil), cfg.ReadAddresses...),
		Topology:      cfg.EffectiveTopology(),
		MasterName:    cfg.MasterName,
		KeyPrefix:     store.prefix,
		TLSInsecure:   cfg.TLS.Enabled && cfg.TLS.InsecureSkipVerify,
	}
	store.writeEndpoint = writeTracker
	store.readEndpoint = readTracker
	if cfg.PasswordFile != "" {
		if cfg.EffectiveTopology() == TopologySentinel {
			// Sentinel carries data-node credentials through
			// CredentialsProviderContext, not the streaming provider (see
			// failoverOptions), so the provider has no subscribers here. A
			// watcher would detect every rotation and re-authenticate nothing,
			// logging "connections=0" — which reads as "rotation applied in
			// place" to an operator, the one thing that did NOT happen. Say
			// once what actually holds instead of running a loop that cannot act.
			utils.FormatInfo(cfg.LogName()+" credential rotation under sentinel applies on the next reconnect or failover, not in place on live connections",
				utils.LogAttr("password-file", cfg.PasswordFile),
			)
		} else {
			store.stopWatcher = make(chan struct{})
			store.watcherDone = make(chan struct{})
			go watchCredentials(provider, cfg.refreshInterval(), store.stopWatcher, store.watcherDone)
		}
	}
	return store, nil
}

// storeEndpoints is the operator-facing identity of a RESP deployment: every
// address the store uses, plus the keyspace it uses them in.
//
// All three parts are load-bearing for a debug reader, and each was learnt by
// asking what an operator would do wrong without it:
//
//   - ReadAddresses, because Ping probes BOTH clients and returns the first
//     error. With reads split to another region, killing the reader reports the
//     store unreachable while naming only the healthy writer — the operator curls
//     the printed address, finds it fine, and blames the endpoint, while every
//     cache LOOKUP is failing against an address nothing ever showed them.
//   - KeyPrefix, because it decides which keyspace this router occupies. Two
//     routers on one Valkey with different prefixes share zero entries and are
//     otherwise indistinguishable in this output.
//   - Topology and MasterName, because they say which client was built from
//     those addresses: a sentinel quorum being asked for a master, or the first
//     address dialled as a data node. The startup line names the resolved
//     topology too, but it scrolls away; this endpoint does not (MAG-3671).
//     Always the RESOLVED topology, so an omitted line reads as the standalone
//     it became. Empty only for the NewWithClient seams, which see no Config.
type storeEndpoints struct {
	Addresses     []string
	ReadAddresses []string
	Topology      Topology
	MasterName    string
	KeyPrefix     string
	// TLSInsecure records that the connection is encrypted but the backend's
	// certificate is NOT verified (tls.insecure-skip-verify). Rendered so a
	// deployment running without that check is distinguishable from one running
	// with it — the setting is set once for a development environment and then
	// travels, and the person reading the deployment months later is not the
	// person who set it (MAG-3684).
	TLSInsecure bool
}

// String renders the endpoints for the debug payload's address field. Read
// addresses are named as such so the two roles are never confused for a list of
// interchangeable nodes.
func (e storeEndpoints) String() string {
	if len(e.Addresses) == 0 && len(e.ReadAddresses) == 0 {
		return ""
	}
	parts := make([]string, 0, 6)
	if len(e.Addresses) > 0 {
		parts = append(parts, strings.Join(e.Addresses, ","))
	}
	if len(e.ReadAddresses) > 0 {
		parts = append(parts, "read="+strings.Join(e.ReadAddresses, ","))
	}
	if e.Topology != "" {
		parts = append(parts, "topology="+string(e.Topology))
	}
	if e.MasterName != "" {
		parts = append(parts, "master="+e.MasterName)
	}
	if e.KeyPrefix != "" {
		parts = append(parts, "prefix="+e.KeyPrefix)
	}
	if e.TLSInsecure {
		parts = append(parts, "tls=insecure-skip-verify")
	}
	return strings.Join(parts, " ")
}

// ConfiguredEndpoints renders every address this store is configured to use and
// the key prefix it uses them under. Empty only when the store was built from
// clients whose addresses could not be determined.
func (s *Store) ConfiguredEndpoints() string {
	if s == nil {
		return ""
	}
	return s.configuredEndpoints.String()
}

// clientAddresses recovers the configured addresses from an already-constructed
// client, for the NewWithClient/NewWithClients seams that never see a Config.
// Unknown implementations (including test doubles) yield nothing rather than a
// guess.
func clientAddresses(client redis.UniversalClient) []string {
	switch c := client.(type) {
	case *redis.Client:
		return []string{c.Options().Addr}
	case *redis.ClusterClient:
		return append([]string(nil), c.Options().Addrs...)
	case *redis.Ring:
		addrs := make([]string, 0, len(c.Options().Addrs))
		for _, addr := range c.Options().Addrs {
			addrs = append(addrs, addr)
		}
		sort.Strings(addrs) // Ring addresses come from a map; keep the output stable
		return addrs
	default:
		return nil
	}
}

// warnIfReadSplitIsDiscoveryScoped flags the one read-split shape that does
// not do what its name suggests.
//
// read-addresses selects a separate ENDPOINT, not a replica ROLE. Under
// standalone that is the whole story — the addresses are dialled as given, so
// a managed reader endpoint really does serve the reads. Under sentinel and
// cluster the read client runs its OWN discovery from those seeds and lands on
// the master(s) of whatever topology they front: pointing it at the replicas
// of the same deployment routes the reads straight back to the primary. It is
// still meaningful when it points at a DIFFERENT replicated deployment (a
// regional cluster or sentinel set fed by the infrastructure's replication),
// which is why this warns rather than rejecting.
func warnIfReadSplitIsDiscoveryScoped(cfg Config) {
	if cfg.EffectiveTopology() == TopologyStandalone {
		return
	}
	utils.FormatWarning(cfg.LogName()+" read-addresses under a discovering topology: the read client performs its own discovery and resolves to the master(s) of the topology those addresses front — it yields replica reads only when it points at a separate replicated deployment (e.g. a regional cluster), not at replicas of the write topology", nil,
		utils.LogAttr("topology", cfg.EffectiveTopology()),
		utils.LogAttr("read-addresses", cfg.ReadAddresses),
	)
}

// warnIfCredentialsCrossPlaintext says, once at construction, that the
// configured credentials will be sent to the backend in the clear.
//
// Validate refuses the one shape that READS as encrypted and is not (a tls
// block without its switch). Every other plaintext shape — credentials with no
// tls block at all — is deliberate and stays allowed: a loopback or
// private-network backend is the ordinary case, and the gRPC upstreams take
// the same decision (TokenOverInsecureWarning in protocol/common). But the
// harm the refusal names is just as real here and used to be silent: the
// startup line said tls=false in one word among six, and the first write of
// every new connection carried the password readable. So it is said out loud,
// naming the endpoints and which credential keys are set — never their values.
func warnIfCredentialsCrossPlaintext(cfg Config) {
	if cfg.TLS.Enabled {
		return
	}
	keys := cfg.configuredCredentialKeys()
	if len(keys) == 0 {
		return
	}
	utils.FormatWarning(cfg.LogName()+" credentials are configured without tls: they cross the network readable on every new connection to the backend (set tls.enabled: true to protect them in transit; on a loopback or private-network backend this may be intended)", nil,
		utils.LogAttr("addresses", cfg.Addresses),
		utils.LogAttr("read-addresses", cfg.ReadAddresses),
		utils.LogAttr("credential-keys", keys),
	)
}

// warnIfTLSSkipsVerification says, once at construction, that the connection
// will be encrypted to a backend whose certificate is not checked.
//
// Skipping verification is legitimate on a development backend and serious
// anywhere else, and it is the kind of setting that is set once and then
// travels. It lives here, next to the plaintext-credential warning and in the
// package that honours the opt-in (TLSConfig.build), so every caller of New
// gets it and a production deployment running with it is not
// indistinguishable from one running without (MAG-3684). The debug endpoint
// carries the same fact as tls=insecure-skip-verify on the tier's address.
func warnIfTLSSkipsVerification(cfg Config) {
	if !cfg.TLS.Enabled || !cfg.TLS.InsecureSkipVerify {
		return
	}
	utils.FormatWarning(cfg.LogName()+" tls.insecure-skip-verify is set: the connection is encrypted but the backend's certificate is NOT verified, so the store's identity is unchecked — a development setting that must not travel to production", nil,
		utils.LogAttr("addresses", cfg.Addresses),
		utils.LogAttr("read-addresses", cfg.ReadAddresses),
	)
}

// NewWithClient wraps an externally constructed client for both reads and
// writes (any topology; tests inject miniredis-backed clients here).
func NewWithClient(client redis.UniversalClient, keyPrefix string) (*Store, error) {
	return newStore(client, client, keyPrefix)
}

// NewWithClients wraps externally constructed write and read clients.
func NewWithClients(writeClient, readClient redis.UniversalClient, keyPrefix string) (*Store, error) {
	return newStore(writeClient, readClient, keyPrefix)
}

func newStore(writeClient, readClient redis.UniversalClient, keyPrefix string) (*Store, error) {
	if keyPrefix == "" {
		keyPrefix = DefaultKeyPrefix
	}
	// The character set is core's (shared with the gRPC client's key prefix) so
	// one value works on either backend; Purge feeds this prefix into SCAN
	// MATCH, which is where a glob character would do damage.
	if err := core.ValidateKeyPrefix(keyPrefix); err != nil {
		return nil, fmt.Errorf("resp-cache: %w", err)
	}
	// Derived rather than left empty so the exported NewWithClient/NewWithClients
	// seams produce a usable address. New() overwrites this with the operator's
	// Config, which knows the read addresses too.
	endpoints := storeEndpoints{Addresses: clientAddresses(writeClient), KeyPrefix: keyPrefix}
	if readClient != writeClient {
		endpoints.ReadAddresses = clientAddresses(readClient)
	}
	return &Store{
		write:               writeClient,
		read:                readClient,
		prefix:              keyPrefix,
		readEndpoint:        &endpointTracker{},
		writeEndpoint:       &endpointTracker{},
		configuredEndpoints: endpoints,
	}, nil
}

func (s *Store) key(k string) string {
	return s.prefix + ":" + k
}

// PoolStats is a client-neutral snapshot of the connection pool(s); when
// reads are split the write and read pools are summed.
type PoolStats struct {
	TotalConns uint32
	IdleConns  uint32
	StaleConns uint32
}

func (s *Store) PoolStats() PoolStats {
	stats := s.write.PoolStats()
	out := PoolStats{TotalConns: stats.TotalConns, IdleConns: stats.IdleConns, StaleConns: stats.StaleConns}
	if s.read != s.write {
		readStats := s.read.PoolStats()
		out.TotalConns += readStats.TotalConns
		out.IdleConns += readStats.IdleConns
		out.StaleConns += readStats.StaleConns
	}
	return out
}

// Endpoint roles, as health reporting names the two halves of a split store.
const (
	EndpointRoleWrite = "write"
	EndpointRoleRead  = "read"
)

// ProbeResult is one endpoint's health probe: which half, the addresses the
// operator configured for it, the error when the probe failed, and the round
// trip it took — so a reader of the probe can tell an endpoint that answered
// from one that answered within the budget the relay path gives it.
type ProbeResult struct {
	Role      string
	Addresses string
	Err       error
	Latency   time.Duration
}

// Probe pings every endpoint the store uses and reports each one on its own.
// With no read split there is a single result, the write endpoint. Ping folds
// these into the first failure; the health loop reads them apart, because with
// reads split "the cache is unreachable" cannot say which half, and an alert
// that cannot say sends the operator to the healthy address half the time
// (MAG-3674).
//
// Every endpoint is pinged on its own goroutine, all within the caller's one
// deadline. Pinged one after the other with the same context, a writer that
// stalled until the deadline handed the reader a context already expired, and a
// healthy reader was reported down, with its error counted, for the writer's
// fault: the very diagnosis this split exists to give (Codex review of #404).
func (s *Store) Probe(ctx context.Context) []ProbeResult {
	results := []ProbeResult{{
		Role:      EndpointRoleWrite,
		Addresses: strings.Join(s.configuredEndpoints.Addresses, ","),
	}}
	clients := []redis.UniversalClient{s.write}
	if s.read != s.write {
		results = append(results, ProbeResult{
			Role:      EndpointRoleRead,
			Addresses: strings.Join(s.configuredEndpoints.ReadAddresses, ","),
		})
		clients = append(clients, s.read)
	}
	var probes sync.WaitGroup
	for i := range results {
		probes.Add(1)
		go func(i int, client redis.UniversalClient) {
			defer probes.Done()
			start := time.Now()
			results[i].Err = client.Ping(ctx).Err()
			results[i].Latency = time.Since(start)
		}(i, clients[i])
	}
	probes.Wait()
	return results
}

// Ping probes backend connectivity — both endpoints when reads are split —
// and returns the first failure.
func (s *Store) Ping(ctx context.Context) error {
	for _, result := range s.Probe(ctx) {
		if result.Err != nil {
			return result.Err
		}
	}
	return nil
}

// Close stops the credential watcher and releases both clients. It returns
// only once the watcher has returned: a tick in flight finishes first, so
// nothing owned by this store logs or pushes after Close. Waiting is safe
// because a tick is bounded work: a file read, and per live connection a
// go-redis OnNext that only marks the connection for a background re-auth.
func (s *Store) Close() error {
	if s.stopWatcher != nil {
		close(s.stopWatcher)
		s.stopWatcher = nil
		<-s.watcherDone
	}
	err := s.write.Close()
	if s.read != s.write {
		if readErr := s.read.Close(); err == nil {
			err = readErr
		}
	}
	return err
}

// ---------------------------------------------------------------------------
// Relay envelopes
// ---------------------------------------------------------------------------

// storedEnvelope is the versioned JSON wire form of core.Envelope. JSON keeps
// it consistent with the repo's cache wire codec and additive-fields
// compatibility rules; the version field leaves room for a binary codec.
type storedEnvelope struct {
	V                int                   `json:"v"`
	Response         relaytypes.RelayReply `json:"response"`
	Hash             []byte                `json:"hash,omitempty"`
	OptionalMetadata []relaytypes.Metadata `json:"optional_metadata,omitempty"`
	SeenBlock        int64                 `json:"seen_block"`
	// IsNodeError / StatusCode mirror core.Envelope's entry-kind contract
	// (MAG-2596): added as plain fields, no version bump — the repo's cache wire
	// convention is JSON-additive (absent decodes to the zero value, which both
	// fields define as "legacy unknown", and unknown fields are ignored), so
	// entries written before this field set read back exactly as before.
	IsNodeError  bool `json:"is_node_error,omitempty"`
	StatusCode   int  `json:"status_code,omitempty"`
	IsCompressed bool `json:"is_compressed"`
	// WrittenAt is an additive field like the two above: a reader that does not know it ignores it,
	// and an entry without it reads as written at an unknown time.
	WrittenAt int64 `json:"written_at,omitempty"`
}

func encodeEnvelope(env *core.Envelope) ([]byte, error) {
	return json.Marshal(storedEnvelope{
		V:                envelopeVersion,
		Response:         env.Response,
		Hash:             env.Hash,
		OptionalMetadata: env.OptionalMetadata,
		SeenBlock:        env.SeenBlock,
		IsNodeError:      env.IsNodeError,
		StatusCode:       env.StatusCode,
		IsCompressed:     env.IsCompressed,
		WrittenAt:        env.WrittenAt,
	})
}

func decodeEnvelope(data []byte) (*core.Envelope, error) {
	var stored storedEnvelope
	if err := json.Unmarshal(data, &stored); err != nil {
		return nil, err
	}
	return &core.Envelope{
		Response:         stored.Response,
		Hash:             stored.Hash,
		OptionalMetadata: stored.OptionalMetadata,
		SeenBlock:        stored.SeenBlock,
		IsNodeError:      stored.IsNodeError,
		StatusCode:       stored.StatusCode,
		IsCompressed:     stored.IsCompressed,
		WrittenAt:        stored.WrittenAt,
	}, nil
}

// GetEntries fetches all keys in one pipeline execution (in Cluster mode one
// round trip per involved shard, issued concurrently). A corrupt entry reads
// as a miss — on a shared backend foreign writers can never crash lookups.
func (s *Store) GetEntries(ctx context.Context, keys []string) ([]*core.Envelope, error) {
	out := make([]*core.Envelope, len(keys))
	pipe := s.read.Pipeline()
	cmds := make([]*redis.StringCmd, len(keys))
	for i, k := range keys {
		cmds[i] = pipe.Get(ctx, s.key(k))
	}
	if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
		return nil, err
	}
	for i, cmd := range cmds {
		data, err := cmd.Bytes()
		if err == redis.Nil {
			continue
		}
		if err != nil {
			return nil, err
		}
		env, decErr := decodeEnvelope(data)
		if decErr != nil {
			utils.FormatError("corrupt cache entry in RESP backend, treating as miss", decErr, utils.LogAttr("key", s.key(keys[i])))
			continue
		}
		out[i] = env
	}
	return out, nil
}

func (s *Store) SetEntry(ctx context.Context, key string, env *core.Envelope, ttl time.Duration) error {
	data, err := encodeEnvelope(env)
	if err != nil {
		return err
	}
	// ttl <= 0 means "never expires" in the ristretto adapter; mirror it with
	// a plain SET rather than erroring on a non-positive PX.
	if ttl < 0 {
		ttl = 0
	}
	if err := s.write.Set(ctx, s.key(key), data, ttl).Err(); err != nil {
		return err
	}
	if size, ok := ctx.Value(storedSizeKey{}).(*int); ok {
		*size = len(data)
	}
	return nil
}

type storedSizeKey struct{}

// WithStoredSize returns a context under which SetEntry writes, into size, the bytes of the value it
// stored: the encoded envelope, which is what the backend holds for the entry. size is left as it
// was when the write fails. It lets the caller that knows the entry's body size and store count the
// two side by side without the store interface carrying a size.
func WithStoredSize(ctx context.Context, size *int) context.Context {
	return context.WithValue(ctx, storedSizeKey{}, size)
}

// ---------------------------------------------------------------------------
// Monotonic int64 (shared-state tip)
// ---------------------------------------------------------------------------

// setInt64GEScript implements greater-OR-EQUAL compare-and-set on a single
// key: equal observations rewrite, refreshing the TTL — a stalled-but-alive
// chain must not lose its tip. Single-key scripts are Cluster-safe.
//
// A corrupt stored value must fall THROUGH to the write, not fence it. Guarding
// only on `cur` catches the missing key but not the non-numeric one: tonumber
// yields nil, the comparison raises, the SET below never runs — and since the
// key is never overwritten, the failure repeats for every subsequent write and
// cannot self-heal. That would make a foreign writer on a SHARED store able to
// wedge tip publishing permanently, which is exactly the invariant GetInt64
// states below.
//
// This is one of three compare-and-set scripts here, with
// setChainTipGuardedScript and publishEndpointObservationScript. They share
// the GET, compare, SET shape and stay three because each guards a different
// stored value with its own rule: a bare number, rewritten on an equal write
// and kept without expiry on a zero TTL; "block:deadline", which a lower block
// replaces once the deadline has passed; "block|stamp|pod", stamped with the
// server's TIME. One script would take a mode argument per difference, and
// each rule's corrupt-value handling would be read through the others'.
var setInt64GEScript = redis.NewScript(`
local cur = redis.call('GET', KEYS[1])
local curn = cur and tonumber(cur)
if curn and tonumber(ARGV[1]) < curn then
	return 0
end
if tonumber(ARGV[2]) > 0 then
	redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
else
	redis.call('SET', KEYS[1], ARGV[1])
end
return 1
`)

func (s *Store) GetInt64(ctx context.Context, key string) (int64, bool, error) {
	raw, err := s.read.Get(ctx, s.key(key)).Result()
	if err == redis.Nil {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	value, parseErr := strconv.ParseInt(raw, 10, 64)
	if parseErr != nil {
		// The in-memory adapter fatals on a corrupt shared-tip entry; a
		// router-embedded backend on a SHARED store must not be crashable by a
		// foreign writer, so corruption reads as a miss instead.
		utils.FormatError("corrupt int64 entry in RESP backend, treating as miss", parseErr, utils.LogAttr("key", s.key(key)), utils.LogAttr("value", raw))
		return 0, false, nil
	}
	return value, true, nil
}

func (s *Store) SetInt64IfGreaterOrEqual(ctx context.Context, key string, value int64, ttl time.Duration) error {
	if ttl < 0 {
		ttl = 0
	}
	return setInt64GEScript.Run(ctx, s.write, []string{s.key(key)}, value, ttl.Milliseconds()).Err()
}

// ---------------------------------------------------------------------------
// Chain tip
// ---------------------------------------------------------------------------

// The chain tip stores "block:freshnessDeadlineUnixMs". Readers honour the
// embedded deadline, and so does the write guard: a lower block is refused
// only while the stored tip is still fresh by that deadline. ARGV[4] is the
// writer's clock: the deadline was stamped by whichever replica wrote last and
// readers judge it by their own clock (GetChainTip), so the guard assumes the
// same clock alignment across replicas that readers already do, and the script
// never needs redis TIME. Leaving TIME out is a choice, not a limit: a script
// may read it and still write (after redis.replicate_commands() on a server
// that replicates scripts verbatim), but TIME against a deadline a router
// stamped still compares two clocks. Taking skew out of the guard would mean
// stamping the deadline from TIME in the script as well, and readers would
// still judge it by their own clocks. Once the deadline has passed the stored
// block fences nothing and any write replaces it: the downward path a false
// high tip needs in order to age out once nobody refreshes it (MAG-3755). An
// equal or higher block always writes, which moves the deadline.
//
// The match results are bound before tonumber rather than nested inside it,
// which is a TEST-INFRASTRUCTURE requirement, not a correctness one: on a
// corrupt value string.match returns nil, and real Redis (PUC Lua 5.1) returns
// nil from tonumber(nil) while miniredis (gopher-lua) raises "bad argument #1
// to tonumber (value expected)". Nesting it makes the corrupt-value path
// untestable under miniredis and invites someone to "fix" a script that is
// already correct against a real backend. A value that is not
// "block:deadline" fences nothing.
//
// It stays apart from the other two compare-and-set scripts here for the
// reason setInt64GEScript gives: the deadline is a rule only this value has.
var setChainTipGuardedScript = redis.NewScript(`
local cur = redis.call('GET', KEYS[1])
if cur then
	local b, d = string.match(cur, '^(-?%d+):(-?%d+)$')
	local curb = b and tonumber(b)
	local curd = d and tonumber(d)
	if curb and curd and tonumber(ARGV[1]) < curb and tonumber(ARGV[4]) < curd then
		return 0
	end
end
redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
return 1
`)

func encodeChainTip(block int64, deadlineUnixMs int64) string {
	return strconv.FormatInt(block, 10) + ":" + strconv.FormatInt(deadlineUnixMs, 10)
}

func decodeChainTip(raw string) (block int64, deadlineUnixMs int64, ok bool) {
	parts := strings.SplitN(raw, ":", 2)
	if len(parts) != 2 {
		return 0, 0, false
	}
	block, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return 0, 0, false
	}
	deadlineUnixMs, err = strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return 0, 0, false
	}
	return block, deadlineUnixMs, true
}

func (s *Store) GetChainTip(ctx context.Context, key string) (int64, bool, error) {
	raw, err := s.read.Get(ctx, s.key(key)).Result()
	if err == redis.Nil {
		return spectypes.NOT_APPLICABLE, false, nil
	}
	if err != nil {
		return spectypes.NOT_APPLICABLE, false, err
	}
	block, deadlineUnixMs, ok := decodeChainTip(raw)
	if !ok {
		utils.FormatError("corrupt chain-tip entry in RESP backend, treating as unknown", nil, utils.LogAttr("key", s.key(key)), utils.LogAttr("value", raw))
		return spectypes.NOT_APPLICABLE, false, nil
	}
	if time.Now().UnixMilli() < deadlineUnixMs {
		return block, true, nil
	}
	return spectypes.NOT_APPLICABLE, false, nil
}

func (s *Store) SetChainTipIfGreaterOrEqualOrStale(ctx context.Context, key string, block int64) error {
	now := time.Now()
	deadline := now.Add(core.DefaultExpirationForNonFinalized).UnixMilli()
	encoded := encodeChainTip(block, deadline)
	return setChainTipGuardedScript.Run(ctx, s.write, []string{s.key(key)}, block, encoded, chainTipRetention.Milliseconds(), now.UnixMilli()).Err()
}

// ---------------------------------------------------------------------------
// Block-hash → height
// ---------------------------------------------------------------------------

func (s *Store) GetHeight(ctx context.Context, key string) (int64, bool, error) {
	raw, err := s.read.Get(ctx, s.key(key)).Result()
	if err == redis.Nil {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	value, parseErr := strconv.ParseInt(raw, 10, 64)
	if parseErr != nil {
		return 0, false, nil //nolint:nilerr // a stored height that does not parse is a miss, not a failure; the next height write replaces it
	}
	return value, true, nil
}

// GetHeights collapses the per-hash lookups into a single pipeline execution.
// A relay carrying several block hashes would otherwise spend one round trip
// per hash inside the caller's 50ms cache budget — over a multi-region link
// that is enough to turn a warm cache into a miss. A corrupt or non-numeric
// value reads as a miss, matching GetHeight.
func (s *Store) GetHeights(ctx context.Context, keys []string) ([]int64, []bool, error) {
	heights := make([]int64, len(keys))
	found := make([]bool, len(keys))
	if len(keys) == 0 {
		return heights, found, nil
	}

	pipe := s.read.Pipeline()
	cmds := make([]*redis.StringCmd, len(keys))
	for i, key := range keys {
		cmds[i] = pipe.Get(ctx, s.key(key))
	}
	if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
		return nil, nil, err
	}
	for i, cmd := range cmds {
		raw, err := cmd.Result()
		if err == redis.Nil {
			continue
		}
		if err != nil {
			return nil, nil, err
		}
		value, parseErr := strconv.ParseInt(raw, 10, 64)
		if parseErr != nil {
			continue
		}
		heights[i], found[i] = value, true
	}
	return heights, found, nil
}

func (s *Store) SetHeight(ctx context.Context, key string, height int64, ttl time.Duration) error {
	if ttl < 0 {
		ttl = 0
	}
	return s.write.Set(ctx, s.key(key), height, ttl).Err()
}

// ---------------------------------------------------------------------------
// Purge
// ---------------------------------------------------------------------------

// Purge drops every key under this store's prefix — never FLUSHDB, the
// backend may be shared. UNLINK is issued as pipelined SINGLE-KEY commands: a
// multi-key UNLINK over a scan page would fail with CROSSSLOT in Cluster,
// where multi-key operations require all keys in one hash slot. In Cluster
// mode each master is scanned individually.
// ---------------------------------------------------------------------------
// Sticky-session pins
// ---------------------------------------------------------------------------

// A pin is stored as a JSON object so an upstream name may contain any character a config
// allows — a delimiter-joined encoding would be ambiguous for a name containing the delimiter.
type stickyPinValue struct {
	Provider string `json:"provider"`
	Epoch    uint64 `json:"epoch"`
}

// setStickyIfAbsentScript claims a key only when no live claim exists, or when the live claim
// names the upstream in ARGV[3] (empty for none), and returns the EFFECTIVE claim either way, as
// {claim, milliseconds it still has to live, 1 if this call stored it or 0}. It must stay a script
// rather than a GET-then-SET pair in the adapter: resolving the race between two pods is the entire purpose, and two round trips reintroduce
// the window the claim exists to close. The remaining life is read inside the script for the
// same reason: it belongs to the claim returned, never to one that replaced it a moment later.
//
// Deliberately not `SET ... NX GET`, which would do this in one command: that form needs
// Redis 6.2 or newer, and a script keeps the adapter working against the same backend range
// as the rest of this file (and stays testable under miniredis).
var setStickyIfAbsentScript = redis.NewScript(`
local cur = redis.call('GET', KEYS[1])
if cur then
  local replace = false
  if ARGV[3] ~= '' then
    local ok, claim = pcall(cjson.decode, cur)
    replace = ok and type(claim) == 'table' and claim['provider'] == ARGV[3]
  end
  if not replace then
    return {cur, redis.call('PTTL', KEYS[1]), 0}
  end
end
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
return {ARGV[1], tonumber(ARGV[2]), 1}
`)

// GetSticky reads the claim and how long the backend will still hold it, in one round trip.
//
// PTTL is queued BEFORE GET on purpose. The two are not atomic, so a claim can expire and be
// re-made between them. In this order the remaining life can only belong to the same claim or
// to the one before it, which is the shorter of the two: a router that trusts a claim for too
// short a time just asks again, while one that trusts it for too long routes a session to an
// upstream the fleet has already left. A remaining life the backend did not report (the claim
// appeared between the two commands, or the key carries no expiry) is left at zero, and the
// router then judges the claim by its epoch.
func (s *Store) GetSticky(ctx context.Context, key string) (core.StickyPin, bool, error) {
	pipe := s.read.Pipeline()
	leftCmd := pipe.PTTL(ctx, s.key(key))
	getCmd := pipe.Get(ctx, s.key(key))
	if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
		return core.StickyPin{}, false, err
	}
	raw, err := getCmd.Result()
	if err == redis.Nil {
		return core.StickyPin{}, false, nil
	}
	if err != nil {
		return core.StickyPin{}, false, err
	}
	pin, decodeErr := decodeStickyPin(raw)
	if decodeErr != nil {
		// Unlike the int64 tip — where a corrupt value reads as a miss so a foreign writer
		// cannot disturb a backend shared with other tenants — a corrupt pin is surfaced. A
		// miss here would tell the caller "no upstream is claimed for this session", which
		// invents a free claim and splits the session: exactly the failure sticky sessions
		// exist to prevent. Better to fail the request than to answer it from the wrong node.
		return core.StickyPin{}, false, decodeErr
	}
	if left, leftErr := leftCmd.Result(); leftErr == nil && left > 0 {
		pin.TimeLeft = left
	}
	return pin, true, nil
}

func (s *Store) SetStickyIfAbsent(ctx context.Context, key string, pin core.StickyPin, ttl time.Duration) (core.StickyPin, error) {
	if ttl < 0 {
		ttl = 0
	}
	encoded, err := json.Marshal(stickyPinValue{Provider: pin.Provider, Epoch: pin.Epoch})
	if err != nil {
		return core.StickyPin{}, err
	}
	reply, err := setStickyIfAbsentScript.Run(ctx, s.write, []string{s.key(key)}, string(encoded), ttl.Milliseconds(), pin.Replaces).Slice()
	if err != nil {
		return core.StickyPin{}, err
	}
	if len(reply) != 3 {
		return core.StickyPin{}, fmt.Errorf("sticky pin claim: unexpected reply of %d fields", len(reply))
	}
	raw, _ := reply[0].(string)
	leftMs, _ := reply[1].(int64)
	created, _ := reply[2].(int64)
	// The reply is whichever claim is now authoritative: ours, or the one that beat us.
	effective, err := decodeStickyPin(raw)
	if err != nil {
		return core.StickyPin{}, err
	}
	if leftMs > 0 {
		effective.TimeLeft = time.Duration(leftMs) * time.Millisecond
	}
	effective.Created = created == 1
	return effective, nil
}

func decodeStickyPin(raw string) (core.StickyPin, error) {
	var value stickyPinValue
	if err := json.Unmarshal([]byte(raw), &value); err != nil {
		utils.FormatError("corrupt sticky pin in RESP backend", err, utils.LogAttr("value", raw))
		return core.StickyPin{}, err
	}
	return core.StickyPin{Provider: value.Provider, Epoch: value.Epoch}, nil
}

// ---------------------------------------------------------------------------
// Endpoint observations (the fleet tracker gate)
// ---------------------------------------------------------------------------

// An observation is stored as "block|storedAtUnixMs|podID". The stamp is the TIME of the
// server that owns the key — the primary the write client reaches (under Cluster, the key's
// shard) — taken inside the script, so no writing pod's wall clock reaches a peer's freshness
// decision. The read's TIME, though, comes from the server the READ client reaches: the same
// primary only without read-addresses and outside Cluster. With read-addresses it is a different
// server (a replica, or a separate store); under Cluster the TIME in the read pipeline goes to
// an arbitrary shard, not necessarily the key's. So age is "reader server's TIME minus key
// primary's TIME" and carries the skew between them; nothing cancels it, but the entry's TTL
// (2× the freshness window) bounds how stale a served observation can be. The cache server's
// in-memory store, by contrast, stamps and measures on one clock. The pod id goes last because
// it is the one field with no character restriction; the first two are digits.
//
// The compare-and-set stays a script for the same reason the sticky claim does: a GET-then-SET
// pair from the adapter reopens the race between two pods the monotonic rule exists to close.
// The corrupt-value handling mirrors setInt64GEScript — a stored value that does not parse
// falls THROUGH to the write rather than fencing it forever. "Parse" means the same shape the
// read decodes (block AND stamp): a value the read treats as a miss must not fence the write
// either, or a foreign value with a numeric head and no TTL would read as a miss and refuse
// every lower publish for good.
//
// TIME inside a writing script needs effects replication, which every Redis from 5.0 and every
// Valkey uses by default; on the 3.x/4.x line it would need redis.replicate_commands(), which
// this adapter does not target.
//
// It stays apart from the other two compare-and-set scripts here for the reason setInt64GEScript
// gives: the stamp from the server's TIME is a rule only this value has.
var publishEndpointObservationScript = redis.NewScript(`
local cur = redis.call('GET', KEYS[1])
if cur then
	local curBlock = string.match(cur, '^(%d+)|%d+|')
	local curn = curBlock and tonumber(curBlock)
	if curn and tonumber(ARGV[1]) < curn then
		return 0
	end
end
local t = redis.call('TIME')
local atMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
redis.call('SET', KEYS[1], ARGV[1] .. '|' .. string.format('%.0f', atMs) .. '|' .. ARGV[2], 'PX', ARGV[3])
return 1
`)

func (s *Store) PublishEndpointObservation(ctx context.Context, key string, obs core.EndpointObservation, ttl time.Duration) (bool, error) {
	// The engine clamps to a sub-second floor; this guard only keeps a direct caller from
	// issuing SET PX 0, which the backend rejects.
	if ttl < time.Millisecond {
		ttl = time.Millisecond
	}
	applied, err := publishEndpointObservationScript.Run(ctx, s.write, []string{s.key(key)}, obs.Block, obs.PodID, ttl.Milliseconds()).Int()
	if err != nil {
		return false, err
	}
	return applied == 1, nil
}

// GetEndpointObservation reads the entry and the read client's server TIME in ONE pipelined
// round trip (that server need not be the one whose TIME stamped the entry — see above),
// no script: the read may be served by a reader endpoint (read-addresses), and plain commands
// run there without question. The two commands are not atomic, and need not be — the time
// between them is microseconds against a freshness window of a block time or more (the clock skew
// between servers, when they differ, is the larger term; the TTL bounds it).
func (s *Store) GetEndpointObservation(ctx context.Context, key string) (core.EndpointObservation, time.Duration, bool, error) {
	pipe := s.read.Pipeline()
	getCmd := pipe.Get(ctx, s.key(key))
	timeCmd := pipe.Time(ctx)
	if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
		return core.EndpointObservation{}, 0, false, err
	}
	if getCmd.Err() == redis.Nil {
		return core.EndpointObservation{}, 0, false, nil
	}
	if err := getCmd.Err(); err != nil {
		return core.EndpointObservation{}, 0, false, err
	}
	now, err := timeCmd.Result()
	if err != nil {
		return core.EndpointObservation{}, 0, false, err
	}
	obs, storedAtMs, ok := decodeEndpointObservation(getCmd.Val())
	if !ok {
		// Same policy as the int64 tip: a router-embedded backend on a SHARED store must not
		// be derailed by a foreign writer, so corruption reads as a miss (and the next publish
		// overwrites it — see the script's fall-through).
		utils.FormatError("corrupt endpoint observation in RESP backend, treating as miss", nil, utils.LogAttr("key", s.key(key)), utils.LogAttr("value", getCmd.Val()))
		return core.EndpointObservation{}, 0, false, nil
	}
	age := time.Duration(now.UnixMilli()-storedAtMs) * time.Millisecond
	if age < 0 {
		age = 0
	}
	return obs, age, true, nil
}

func decodeEndpointObservation(raw string) (obs core.EndpointObservation, storedAtMs int64, ok bool) {
	parts := strings.SplitN(raw, "|", 3)
	if len(parts) != 3 {
		return core.EndpointObservation{}, 0, false
	}
	block, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return core.EndpointObservation{}, 0, false
	}
	storedAtMs, err = strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return core.EndpointObservation{}, 0, false
	}
	return core.EndpointObservation{Block: block, PodID: parts[2]}, storedAtMs, true
}

// Purge drops every key under this store's prefix from every endpoint the
// store reads from. The write endpoint is scanned and unlinked; when reads are
// split, the read endpoint is scanned and unlinked the same way, because it may
// be a separate store the write endpoint never feeds — the shape read-addresses
// is documented for — and a purge that left it alone kept serving the entries
// it was meant to remove, reset after reset (MAG-3673). Ping, PoolStats and
// Close already touch both clients; this was the one operation that did not.
//
// A read endpoint that is a read-only REPLICA of the write endpoint is not
// scanned at all when it says so (readEndpointReplicaOf): the write-side
// unlinks reach it through replication, and a scan there would walk its whole
// keyspace to queue unlinks it answers READONLY. One that answers READONLY
// without having said so is treated the same way, noted at debug level, and
// the purge succeeds. Any other failure on the read side is a failed purge and
// says so, naming the read side, because a reset that silently did half the
// job is the defect this exists to close.
func (s *Store) Purge(ctx context.Context) error {
	match := s.prefix + ":*"
	if err := purgeClient(ctx, s.write, match); err != nil {
		return err
	}
	if s.read == s.write {
		return nil
	}
	if master, isReplica := s.readEndpointReplicaOf(ctx); isReplica {
		utils.FormatDebug("resp-cache purge: the read endpoint reports itself a replica, so it is not scanned; the write-side purge reaches it through replication",
			utils.LogAttr("read-endpoint", s.readEndpoint.current()),
			utils.LogAttr("replica-of", master),
			// A textual match: a hostname and the IP it resolves to differ, so this is a hint.
			utils.LogAttr("replica-of-write-endpoint", slices.Contains(s.configuredEndpoints.Addresses, master)))
		return nil
	}
	if err := purgeClient(ctx, s.read, match); err != nil {
		if redis.HasErrorPrefix(err, "READONLY") {
			utils.FormatDebug("resp-cache purge: the read endpoint is a read-only replica, so the write-side purge reaches it through replication",
				utils.LogAttr("read-endpoint", s.readEndpoint.current()))
			return nil
		}
		return fmt.Errorf("resp-cache: purging the read endpoint: %w", err)
	}
	return nil
}

// readEndpointReplicaOf asks the read endpoint what it is before Purge scans
// it, and reports whether it calls itself a replica and of which master
// ("host:port", empty when it did not say).
//
// A replica answers READONLY to every unlink, so scanning it is a walk of its
// whole keyspace for no effect: SCAN visits every key on the node whatever the
// MATCH, so on a shared managed reader — the shape read-addresses is
// documented for — every reset cost one round trip per scanBatchSize keys of
// everything stored there, on the read path (review of #403). ROLE is asked
// first; a backend that does not answer it (a proxy, a managed service that
// hides it) is asked INFO replication; one that answers neither is scanned as
// before, with READONLY still tolerated at the unlink. A cluster read client
// resolves to writable masters and is scanned per master, so it is not asked.
//
// Whether the named master is the configured write endpoint is logged, not
// acted on: a replica of some other deployment would keep its entries, but
// it would also have answered READONLY to every unlink, so the outcome is the
// same as before this check and the attribute is what makes it visible. The
// comparison is textual, and a replica names its master by IP where the
// operator may have written a hostname, so a false there is a hint, not a
// finding.
func (s *Store) readEndpointReplicaOf(ctx context.Context) (master string, isReplica bool) {
	if _, isCluster := s.read.(*redis.ClusterClient); isCluster {
		return "", false
	}
	if reply, err := s.read.Do(ctx, "ROLE").Slice(); err == nil {
		return replicaOfFromRole(reply)
	}
	if info, err := s.read.Info(ctx, "replication").Result(); err == nil {
		return replicaOfFromInfo(info)
	}
	return "", false
}

// replicaOfFromRole reads a ROLE reply: ["master", ...], ["sentinel", ...] or
// ["slave", host, port, link-state, offset], "slave" being the wire word for
// a replica.
func replicaOfFromRole(reply []interface{}) (master string, isReplica bool) {
	if len(reply) == 0 {
		return "", false
	}
	if role, _ := reply[0].(string); role != "slave" {
		return "", false
	}
	if len(reply) < 3 {
		return "", true
	}
	host, _ := reply[1].(string)
	port, _ := reply[2].(int64)
	if host == "" {
		return "", true
	}
	return net.JoinHostPort(host, strconv.FormatInt(port, 10)), true
}

// replicaOfFromInfo reads the replication section of INFO: role:slave names
// a replica, master_host and master_port name its master.
func replicaOfFromInfo(info string) (master string, isReplica bool) {
	fields := map[string]string{}
	for _, line := range strings.Split(info, "\n") {
		key, value, found := strings.Cut(strings.TrimSpace(line), ":")
		if found {
			fields[key] = value
		}
	}
	if fields["role"] != "slave" {
		return "", false
	}
	if fields["master_host"] == "" {
		return "", true
	}
	return net.JoinHostPort(fields["master_host"], fields["master_port"]), true
}

// purgeClient scans and unlinks under match on one client — per master when
// the client is a cluster, since SCAN is per node.
func purgeClient(ctx context.Context, client redis.UniversalClient, match string) error {
	if clusterClient, ok := client.(*redis.ClusterClient); ok {
		return clusterClient.ForEachMaster(ctx, func(ctx context.Context, master *redis.Client) error {
			return purgeByScan(ctx, master, match)
		})
	}
	return purgeByScan(ctx, client, match)
}

func purgeByScan(ctx context.Context, client redis.UniversalClient, match string) error {
	iter := client.Scan(ctx, 0, match, scanBatchSize).Iterator()
	pipe := client.Pipeline()
	queued := 0
	for iter.Next(ctx) {
		pipe.Unlink(ctx, iter.Val())
		queued++
		if queued%scanBatchSize == 0 {
			if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
				return err
			}
		}
	}
	if err := iter.Err(); err != nil {
		return err
	}
	if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
		return err
	}
	return nil
}
