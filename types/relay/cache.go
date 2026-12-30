package relay

// BlockHashToHeight maps a block hash to its height, used in cache entries.
type BlockHashToHeight struct {
	Hash   string `json:"hash"`
	Height int64  `json:"height"`
}

func (b *BlockHashToHeight) GetHash() string {
	if b != nil {
		return b.Hash
	}
	return ""
}

func (b *BlockHashToHeight) GetHeight() int64 {
	if b != nil {
		return b.Height
	}
	return 0
}

// CacheRelayReply is the value stored in the relay cache for a given request.
type CacheRelayReply struct {
	Reply                 *RelayReply          `json:"reply"`
	OptionalMetadata      []Metadata           `json:"optional_metadata"`
	SeenBlock             int64                `json:"seen_block"`
	BlocksHashesToHeights []*BlockHashToHeight `json:"blocks_hashes_to_heights"`
	// IsNodeError marks entries whose payload is a cached node error rather than a
	// normal successful response. Absent on the wire from older cache servers, which
	// decodes to false — consumers that must not treat a node error as a success
	// (e.g. secondary-cache backfill) combine this with the legacy placeholder check
	// (common.CachedErrorGUIDPlaceholder).
	IsNodeError bool `json:"is_node_error"`
	// StatusCode is the upstream HTTP status recorded when the entry was written.
	// Zero means "unknown" (entry written by an older writer that did not record
	// status) and retains the legacy assume-success semantics; readers that gate on
	// status (e.g. the caching populator's 429/504/non-2xx checks) treat zero as
	// no-signal rather than as a failure.
	StatusCode int `json:"status_code"`
	// KeyPrefix echoes the keyspace the server scoped this lookup by: the
	// request's KeyPrefix as the server read it. A cache server that predates
	// the field drops the prefix on the way in and echoes nothing, and an empty
	// echo against a non-empty request is how a router learns that it is
	// unisolated — the only sign there is, since the server is otherwise
	// silent about it (see performance.Cache).
	KeyPrefix string `json:"key_prefix"`
	// WrittenAt is when the router that wrote the entry took the answer from a provider
	// (RelayCacheSet.WrittenAt). Zero means the entry does not say.
	WrittenAt int64 `json:"written_at,omitempty"`
}

func (c *CacheRelayReply) GetWrittenAt() int64 {
	if c != nil {
		return c.WrittenAt
	}
	return 0
}

func (c *CacheRelayReply) GetKeyPrefix() string {
	if c != nil {
		return c.KeyPrefix
	}
	return ""
}

func (c *CacheRelayReply) GetReply() *RelayReply {
	if c != nil {
		return c.Reply
	}
	return nil
}

func (c *CacheRelayReply) GetOptionalMetadata() []Metadata {
	if c != nil {
		return c.OptionalMetadata
	}
	return nil
}

func (c *CacheRelayReply) GetSeenBlock() int64 {
	if c != nil {
		return c.SeenBlock
	}
	return 0
}

func (c *CacheRelayReply) GetBlocksHashesToHeights() []*BlockHashToHeight {
	if c != nil {
		return c.BlocksHashesToHeights
	}
	return nil
}

func (c *CacheRelayReply) GetIsNodeError() bool {
	if c != nil {
		return c.IsNodeError
	}
	return false
}

func (c *CacheRelayReply) GetStatusCode() int {
	if c != nil {
		return c.StatusCode
	}
	return 0
}

// RelayCacheGet is the request message sent to the relay cache service.
type RelayCacheGet struct {
	RequestHash           []byte               `json:"request_hash"`
	BlockHash             []byte               `json:"block_hash"`
	Finalized             bool                 `json:"finalized"`
	RequestedBlock        int64                `json:"requested_block"`
	SharedStateId         string               `json:"shared_state_id"`
	ChainId               string               `json:"chain_id"`
	SeenBlock             int64                `json:"seen_block"`
	BlocksHashesToHeights []*BlockHashToHeight `json:"blocks_hashes_to_heights"`
	// KeyPrefix names the keyspace this router occupies on a shared cache server
	// (the cache-be-key-prefix setting). The server folds it into every key it
	// derives for the request — the relay entry, the chain tip that resolves
	// LATEST, block-hash heights, the shared-state tip — so two routers on one
	// chain with different prefixes share nothing. Empty is the unscoped keyspace
	// every router occupied before the field existed. A cache server predating
	// the field drops it on the wire without a word, so isolation needs the
	// server upgraded alongside the router.
	KeyPrefix string `json:"key_prefix"`
}

func (r *RelayCacheGet) GetKeyPrefix() string {
	if r != nil {
		return r.KeyPrefix
	}
	return ""
}

func (r *RelayCacheGet) GetRequestHash() []byte {
	if r != nil {
		return r.RequestHash
	}
	return nil
}

func (r *RelayCacheGet) GetBlockHash() []byte {
	if r != nil {
		return r.BlockHash
	}
	return nil
}

func (r *RelayCacheGet) GetFinalized() bool {
	if r != nil {
		return r.Finalized
	}
	return false
}

func (r *RelayCacheGet) GetRequestedBlock() int64 {
	if r != nil {
		return r.RequestedBlock
	}
	return 0
}

func (r *RelayCacheGet) GetSharedStateId() string {
	if r != nil {
		return r.SharedStateId
	}
	return ""
}

func (r *RelayCacheGet) GetChainId() string {
	if r != nil {
		return r.ChainId
	}
	return ""
}

func (r *RelayCacheGet) GetSeenBlock() int64 {
	if r != nil {
		return r.SeenBlock
	}
	return 0
}

func (r *RelayCacheGet) GetBlocksHashesToHeights() []*BlockHashToHeight {
	if r != nil {
		return r.BlocksHashesToHeights
	}
	return nil
}

// RelayCacheSet is the request message sent to the relay cache service to store an entry.
type RelayCacheSet struct {
	RequestHash           []byte               `json:"request_hash"`
	BlockHash             []byte               `json:"block_hash"`
	Response              *RelayReply          `json:"response"`
	Finalized             bool                 `json:"finalized"`
	OptionalMetadata      []Metadata           `json:"optional_metadata"`
	SharedStateId         string               `json:"shared_state_id"`
	RequestedBlock        int64                `json:"requested_block"`
	ChainId               string               `json:"chain_id"`
	SeenBlock             int64                `json:"seen_block"`
	AverageBlockTime      int64                `json:"average_block_time"`
	IsNodeError           bool                 `json:"is_node_error"`
	BlocksHashesToHeights []*BlockHashToHeight `json:"blocks_hashes_to_heights"`
	// StatusCode is the upstream HTTP status of the response being cached; zero when
	// the writer does not know it (legacy writers, non-HTTP flows). See
	// CacheRelayReply.StatusCode for reader semantics.
	StatusCode int `json:"status_code"`
	// KeyPrefix scopes every key this write derives; see RelayCacheGet.KeyPrefix.
	KeyPrefix string `json:"key_prefix"`
	// KeepFor, in nanoseconds, is how long the writer asks the store to keep an entry that is not
	// final, when that is longer than the chain's short lifetime (core.Policy.KeptFor). Zero asks
	// for nothing. A cache server that does not know the field keeps the entry for the short
	// lifetime.
	KeepFor int64 `json:"keep_for,omitempty"`
	// WrittenAt is when the writer took the answer from a provider, in Unix milliseconds on its own
	// clock. Zero says the writer does not know, as for a copy of another cache's entry. It is stored
	// with the entry and decides nothing: not the lifetime, not whether a lookup is answered.
	WrittenAt int64 `json:"written_at,omitempty"`
}

func (r *RelayCacheSet) GetWrittenAt() int64 {
	if r != nil {
		return r.WrittenAt
	}
	return 0
}

func (r *RelayCacheSet) GetKeyPrefix() string {
	if r != nil {
		return r.KeyPrefix
	}
	return ""
}

func (r *RelayCacheSet) GetKeepFor() int64 {
	if r != nil {
		return r.KeepFor
	}
	return 0
}

func (r *RelayCacheSet) GetRequestHash() []byte {
	if r != nil {
		return r.RequestHash
	}
	return nil
}

func (r *RelayCacheSet) GetBlockHash() []byte {
	if r != nil {
		return r.BlockHash
	}
	return nil
}

func (r *RelayCacheSet) GetResponse() *RelayReply {
	if r != nil {
		return r.Response
	}
	return nil
}

func (r *RelayCacheSet) GetFinalized() bool {
	if r != nil {
		return r.Finalized
	}
	return false
}

func (r *RelayCacheSet) GetOptionalMetadata() []Metadata {
	if r != nil {
		return r.OptionalMetadata
	}
	return nil
}

func (r *RelayCacheSet) GetSharedStateId() string {
	if r != nil {
		return r.SharedStateId
	}
	return ""
}

func (r *RelayCacheSet) GetRequestedBlock() int64 {
	if r != nil {
		return r.RequestedBlock
	}
	return 0
}

func (r *RelayCacheSet) GetChainId() string {
	if r != nil {
		return r.ChainId
	}
	return ""
}

func (r *RelayCacheSet) GetSeenBlock() int64 {
	if r != nil {
		return r.SeenBlock
	}
	return 0
}

func (r *RelayCacheSet) GetAverageBlockTime() int64 {
	if r != nil {
		return r.AverageBlockTime
	}
	return 0
}

func (r *RelayCacheSet) GetIsNodeError() bool {
	if r != nil {
		return r.IsNodeError
	}
	return false
}

func (r *RelayCacheSet) GetStatusCode() int {
	if r != nil {
		return r.StatusCode
	}
	return 0
}

func (r *RelayCacheSet) GetBlocksHashesToHeights() []*BlockHashToHeight {
	if r != nil {
		return r.BlocksHashesToHeights
	}
	return nil
}

// CacheUsage reports hit and miss statistics for the relay cache.
type CacheUsage struct{}

// CacheHash is a composite key used when computing the cache lookup hash.
type CacheHash struct {
	Request *RelayPrivateData `json:"request"`
	ChainId string            `json:"chain_id"`
}

func (c *CacheHash) GetRequest() *RelayPrivateData {
	if c != nil {
		return c.Request
	}
	return nil
}

func (c *CacheHash) GetChainId() string {
	if c != nil {
		return c.ChainId
	}
	return ""
}

// EndpointObservationSet publishes one pod's successful poll of one upstream endpoint to the
// cache backend so peer pods can borrow it (the fleet tracker gate, MAG-2981). EndpointId is an
// opaque, stable digest of the endpoint URL computed by the router — the raw URL carries the
// provider API key and never crosses this wire. PodId names the publishing router instance so
// a reader can ignore its own observation (a pod's own poll must never suppress its next poll).
// Ttl bounds how long the server keeps the observation; the server stamps its own receipt time
// and never trusts a writer clock.
type EndpointObservationSet struct {
	ChainId      string `json:"chain_id"`
	ApiInterface string `json:"api_interface"`
	EndpointId   string `json:"endpoint_id"`
	PodId        string `json:"pod_id"`
	Block        int64  `json:"block"`
	TtlMs        int64  `json:"ttl_ms"`
}

// EndpointObservationGet asks the cache backend for the freshest peer observation of one endpoint.
type EndpointObservationGet struct {
	ChainId      string `json:"chain_id"`
	ApiInterface string `json:"api_interface"`
	EndpointId   string `json:"endpoint_id"`
}

// EndpointObservationReply carries a peer observation back to a router. Found=false means no
// live observation exists (never published, or expired). AgeMs is measured on the SERVER clock
// between the stored receipt stamp and this read, so two pods with skewed clocks still agree on
// how old the observation is.
type EndpointObservationReply struct {
	Found bool   `json:"found"`
	Block int64  `json:"block"`
	AgeMs int64  `json:"age_ms"`
	PodId string `json:"pod_id"`
}

func (r *EndpointObservationReply) GetPodId() string {
	if r != nil {
		return r.PodId
	}
	return ""
}

func (r *EndpointObservationReply) GetFound() bool {
	if r != nil {
		return r.Found
	}
	return false
}

func (r *EndpointObservationReply) GetBlock() int64 {
	if r != nil {
		return r.Block
	}
	return 0
}

func (r *EndpointObservationReply) GetAgeMs() int64 {
	if r != nil {
		return r.AgeMs
	}
	return 0
}

// StickySessionSet claims an upstream for one sticky session id so every router replica
// resolves that id to the same node (cross-pod stickiness). The claim is FIRST-WRITER-WINS:
// the server refuses to overwrite a live entry and replies with whatever is actually stored,
// so a pod that lost the race learns the winner from its own write and can adopt it without a
// second round trip. Last-write-wins was rejected deliberately — pods judge node health
// locally, so pods with different health views would otherwise overwrite each other in a loop.
//
// Replaces names the one upstream whose claim this write may take the place of: the router sets it
// when that upstream is gone from its config or out of rotation, and the server overwrites the live
// claim only if it still names it (MAG-6881). A cache server older than the field ignores it and
// replies with the claim it holds, which the router reads as a refusal.
//
// StickyId is an opaque digest of the client's session id computed by the router. The raw id is
// customer-supplied and may carry a user identifier, and the fleet only needs a stable key to
// agree on, so the plaintext never crosses this wire.
//
// Provider is the provider NAME — the router's routing identity for an upstream, validated
// unique per chain + api interface and identical on every pod running the same config. It is
// never a node URL: those carry credentials.
//
// Epoch is the router epoch the claim was made in. Epochs are derived from wall clock, so every
// pod computes the same number without coordinating. TtlMs is how long the store holds the claim,
// and it is the claim's lifetime: the reply reports how much of it is left, and a router trusts
// its local copy for exactly that long (MAG-4128). A router that gets no remaining time, from a
// cache server older than the field, falls back to judging the claim by its Epoch.
type StickySessionSet struct {
	ChainId      string `json:"chain_id"`
	ApiInterface string `json:"api_interface"`
	// Service is the add-on / extension class this claim belongs to. Selection is filtered by
	// it, so a claim that spanned classes could pin a session to an upstream unable to serve
	// half of it. Empty means the base collection.
	Service  string `json:"service"`
	StickyId string `json:"sticky_id"`
	Provider string `json:"provider"`
	Epoch    uint64 `json:"epoch"`
	TtlMs    int64  `json:"ttl_ms"`
	Replaces string `json:"replaces"`
	// KeyPrefix scopes the claim to the router's keyspace, like every other key
	// (see RelayCacheGet.KeyPrefix): a claim names an upstream by NAME, and a
	// router on a different node set has no upstream by that name to route to.
	KeyPrefix string `json:"key_prefix"`
}

// StickySessionGet asks the cache backend which upstream the fleet has pinned for one sticky
// session id.
type StickySessionGet struct {
	ChainId      string `json:"chain_id"`
	ApiInterface string `json:"api_interface"`
	Service      string `json:"service"`
	StickyId     string `json:"sticky_id"`
	// KeyPrefix scopes the read to the router's keyspace; see StickySessionSet.
	KeyPrefix string `json:"key_prefix"`
}

// StickySessionReply carries the EFFECTIVE pin — the entry the store actually holds after the
// call. On a read, Found=false means no live claim exists (never made, or expired). On a write
// it is never a miss: it is either the claim just accepted or the live claim that beat it, which
// is what makes a lost race resolvable inside the request that caused it.
//
// TtlMs is how long the store will still hold that entry, on the store's clock. Created is true
// only on the write that stored it. Both are absent from a cache server older than MAG-4128,
// where they read as zero and false: a router takes TtlMs == 0 as "not reported" and then
// ignores Created too.
//
// Known limit: TtlMs is whole milliseconds, rounded down, so a live claim with less than one
// millisecond left also reports zero. For that last millisecond a router reads the reply as an
// older server's and falls back to the claim's epoch. It is left so on purpose: reporting such a
// claim as one millisecond would let a router trust its copy after the store dropped the claim.
type StickySessionReply struct {
	Found    bool   `json:"found"`
	Provider string `json:"provider"`
	Epoch    uint64 `json:"epoch"`
	TtlMs    int64  `json:"ttl_ms"`
	Created  bool   `json:"created"`
	// KeyPrefix echoes the keyspace the server scoped the claim by; see
	// CacheRelayReply.KeyPrefix.
	KeyPrefix string `json:"key_prefix"`
}

func (r *StickySessionReply) GetKeyPrefix() string {
	if r != nil {
		return r.KeyPrefix
	}
	return ""
}

func (r *StickySessionReply) GetFound() bool {
	if r != nil {
		return r.Found
	}
	return false
}

func (r *StickySessionReply) GetProvider() string {
	if r != nil {
		return r.Provider
	}
	return ""
}

func (r *StickySessionReply) GetEpoch() uint64 {
	if r != nil {
		return r.Epoch
	}
	return 0
}

func (r *StickySessionReply) GetTtlMs() int64 {
	if r != nil {
		return r.TtlMs
	}
	return 0
}

func (r *StickySessionReply) GetCreated() bool {
	if r != nil {
		return r.Created
	}
	return false
}
