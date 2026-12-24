package chaintracker

import (
	"time"

	"github.com/magma-Devs/smart-router/protocol/holdoff"
)

const (
	DefaultAssumedBlockMemory      = 20
	DefaultBlockCheckpointDistance = 100
)

type ChainTrackerConfig struct {
	ForkCallback             func(block int64)                                 // a function to be called when a fork is detected
	NewLatestCallback        func(blockFrom int64, blockTo int64, hash string) // a function to be called when a new block is detected
	ConsistencyCallback      func(oldBlock int64, block int64)
	FetchErrorCallback       func() // a function to be called when the latest-block fetch fails
	BlocksToSave             uint64
	AverageBlockTime         time.Duration // how often to query latest block
	ServerBlockMemory        uint64
	BlocksCheckpointDistance uint64 // this causes the chainTracker to trigger it's checkpoint every X blocks
	ChainId                  string
	ParseDirectiveEnabled    bool

	// HeadOnlyTracking selects head-only mode (MAG-2218): track the chain head, keep no block
	// hashes, do no fork detection. Set it for a spec that defines GET_BLOCKNUM but has no viable
	// GET_BLOCK_BY_NUM mapping — Canton is the case that forced it, because its Ledger API reads
	// are party-scoped and not addressable by block number, so a generic "get block N" cannot
	// exist and every hash fetch returns PERMISSION_DENIED.
	//
	// Without it such a chain still "works", by accident and badly: start() fails on the hash
	// step, startTrackerWithRetry retries forever (a warning per cycle, the endpoint parked in
	// EndpointChainTrackerRetryingStart), and the only reason a tip reaches ChainState at all is
	// that each retry's FetchLatestBlockNum fires its poll observation on the way past — at the
	// start-retry backoff, capped at 30s, rather than the intended poll cadence.
	//
	// This is NOT ParseDirectiveEnabled=false: that yields a DummyChainTracker, which has no poll
	// loop at all (StartAndServe returns nil, CurrentPollInterval 0) and reports the MaxInt64
	// sentinel, so it never calls FetchLatestBlockNum and the tip feed dies with it. That mode is
	// for chains with no block concept whatsoever; this one is for "has a head, has no hashes".
	//
	// No block hash is fetched or stored in this mode.
	HeadOnlyTracking bool

	// FlatPollInterval is this tracker's cadence (MAG-2159 / Topic B): the dedicated poll runs
	// at this interval capped at BACKOFF_MAX_TIME (HealthyPollInterval), slowed only by failure
	// backoff. Per-endpoint trackers set it to avgBlockTime/divisor (default 2,
	// operator-tunable — see endpointstate.PollDivisorFlagName) because relay harvest is the
	// primary block signal, so the dedicated poll is a sparse fallback.
	//
	// Left 0, NewChainTracker floors it to AverageBlockTime and says so in a log line. A 0 used
	// to select a second scheduler instead — the adaptive /4, /2, /16 tiers driven by a
	// block-gap sweep — which was removed in MAG-4398 once its last caller was gone and
	// PR #522 had removed its only test.
	FlatPollInterval time.Duration

	// PollIntervalFloor, when set, is the shortest wait before the next poll. It is read each time a
	// poll is scheduled, so a url can move between two cadences while its tracker runs; the wait
	// already scheduled is not cut short. Failure backoff grows from the longer of the two, up to
	// BACKOFF_MAX_TIME. The first fetch's retries (retryInitFetch) do not read it.
	PollIntervalFloor func() time.Duration

	// RelayTipFresh, when set, is the traffic gate (MAG-2159 / Topic B): it reports whether a
	// FRESH observation already covers this endpoint — a relay-harvested tip, or a peer pod's
	// poll borrowed through the cache backend (MAG-2981). When it returns true the dedicated
	// poll skips the ENTIRE cycle — no FetchLatestBlockNum and no fork-check FetchBlockHashByNum
	// — because something else is keeping the tip current. The gate lives here, ABOVE the
	// generic/SVM iChainFetcherWrapper split, so it suppresses both EVM and Solana polls (the
	// per-poller hook could only ever see the generic path). A skip touches nothing: no upstream
	// call, no poll-health write, and no SVM cache mutation. Per-endpoint trackers set this; the
	// global tracker leaves it nil (not harvest-fed). Bounded by MaxRelaySkipsBeforePoll.
	RelayTipFresh func(now time.Time) bool

	// MaxRelaySkipsBeforePoll bounds consecutive gate skips: after this many skipped cycles the
	// tracker forces one real poll for independent fork/liveness verification, so relay traffic
	// (or a peer pod) reporting a stable-but-wrong tip cannot suppress the dedicated poll
	// forever — and every pod keeps proving its OWN path to the upstream. 0 selects
	// DefaultMaxRelaySkipsBeforePoll. Only meaningful when RelayTipFresh is set.
	MaxRelaySkipsBeforePoll int

	// IdleGate, when set, is the idle gate: it reports whether this poll cycle must be skipped
	// because the chain this endpoint serves has had no client relay for longer than the
	// operator's idle window (endpointstate.IdleAfterFlagName). It is consulted FIRST — before
	// RelayTipFresh, which also skips without contacting upstream but may read the fleet store to
	// decide — and a skip is UNBOUNDED: MaxRelaySkipsBeforePoll does not apply, because with
	// nobody to route there is nothing a verifying poll would protect. sinceLastRealPoll is how
	// long ago this tracker last reached upstream (the init fetch counts), which lets the monitor
	// let a slow idle heartbeat through (endpointstate.IdlePollIntervalFlagName). A skip touches
	// nothing, exactly like a relay-gate skip: no upstream call, no poll-health write, fetchFails
	// preserved. PollNow (force) bypasses it — the wake burst that ends an idle period is a forced
	// poll on every endpoint. Per-endpoint trackers set this when idle mode is on; nil is off.
	IdleGate func(now time.Time, sinceLastRealPoll time.Duration) bool

	// RateLimitHoldoff is the registry a rate-limited fetch records into and the first fetch
	// consults before each attempt (docs/RATE-LIMIT-HOLDOFF.md). nil selects the process-wide
	// holdoff.Shared; tests inject their own. RateLimitURL is the node URL; the tracker records
	// its own 429s under the URL alone, the key the WS and gRPC subscription paths use, so a
	// limited poll steers subscriptions off that URL without touching relay selection, which
	// holds off whole providers. RateLimitProvider is the provider key the relay path records
	// under (holdoff.ProviderKey): read only, so a relay's hold-off (and the provider escalation)
	// slows the poll too.
	// An empty provider reads the URL key alone; an empty URL falls back to the fetcher's
	// endpoint URL (MAG-4165).
	RateLimitHoldoff  *holdoff.Registry
	RateLimitProvider string
	RateLimitURL      string
}

func (cnf *ChainTrackerConfig) validate() error {
	if cnf.BlocksToSave == 0 {
		return InvalidConfigErrorBlocksToSave
	}
	if cnf.AverageBlockTime == 0 {
		return InvalidConfigBlockTime
	}

	if cnf.ServerBlockMemory == 0 {
		cnf.ServerBlockMemory = DefaultAssumedBlockMemory
	}
	if cnf.BlocksCheckpointDistance == 0 {
		cnf.BlocksCheckpointDistance = DefaultBlockCheckpointDistance
	}
	// TODO: validate address is in the right format if not empty
	return nil
}
