package endpointstate

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainstate"
	"github.com/magma-Devs/smart-router/protocol/chaintracker"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointtip"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/backoff"
)

const (
	// DefaultBlocksToSave is the number of finalized blocks to keep in memory for fork detection
	DefaultBlocksToSave = 10

	// DefaultAverageBlockTime is the fallback block time when a chain spec omits average_block_time.
	// It is the single source of truth for that default: the poll cadence here AND any peer component
	// that must agree with this cadence (e.g. chainstate's freshness window) must floor through it, or
	// the consensus window can end up shorter than the poll interval and drop every observation.
	DefaultAverageBlockTime = 12 * time.Second // Ethereum-like timing

	defaultTrackerStartRetryMin = time.Second
	defaultTrackerStartRetryMax = 30 * time.Second
	trackerStartRetryJitterDiv  = 5

	// pollNowUnstartedGrace bounds how long PollNow waits for a tracker that is not yet Polling to
	// TAKE the trigger (MAG-2649). Such a tracker has no poll goroutine to receive it, so waiting out
	// the caller's full budget only delays a verdict that will not change. Comfortably longer than
	// the microseconds a live goroutine needs to take the send, so it never cuts short a tracker
	// whose state merely lagged.
	//
	// Delivery only. It deliberately does NOT bound the poll cycle that follows: that is bounded by
	// the tracker's own fetch timeout, chaintracker.FetchTimeout(), which is several times
	// this grace. Capping both with this value would abandon healthy polls mid-flight and leave the
	// caller reading a pre-poll record.
	pollNowUnstartedGrace = 2 * time.Second
)

type EndpointChainTrackerState string

const (
	EndpointChainTrackerMissing       EndpointChainTrackerState = "missing"
	EndpointChainTrackerNoBlockYet    EndpointChainTrackerState = "no_block_yet"
	EndpointChainTrackerStarting      EndpointChainTrackerState = "starting"
	EndpointChainTrackerPolling       EndpointChainTrackerState = "polling"
	EndpointChainTrackerRetryingStart EndpointChainTrackerState = "retrying_start"
	EndpointChainTrackerStopped       EndpointChainTrackerState = "stopped"
	// EndpointChainTrackerNotTrackedByDesign is the state of a url that has no tracker on
	// purpose: its add-on-only or explicit subscription-only collection has no way
	// to read the head, its internal path's collections declare none of their own, or its
	// methods list leaves out the method the head is read with. See EndpointMonitor.untracked.
	EndpointChainTrackerNotTrackedByDesign EndpointChainTrackerState = "not_tracked_by_design"
)

// EndpointMonitor manages per-endpoint ChainTrackers for the Smart Router.
// Each endpoint gets its own ChainTracker that continuously polls for block data,
// enabling accurate pre-request consistency validation and sync scoring.
type EndpointMonitor struct {
	mu sync.RWMutex

	// Map from endpoint URL to ChainTracker
	trackers map[string]chaintracker.IChainTracker

	// Map from endpoint URL to ChainFetcher (needed to access fetcher methods)
	fetchers map[string]*EndpointPoller

	// Map from endpoint URL to cancel function for per-tracker context cancellation
	// This enables stopping individual trackers without affecting others
	cancelFuncs map[string]context.CancelFunc

	// Map from endpoint URL to ChainTracker lifecycle state and last startup error.
	trackerStates     map[string]EndpointChainTrackerState
	trackerLastErrors map[string]string

	// untracked holds the urls this monitor decided NOT to track (MAG-5349): a url that
	// serves only its add-on collections (standalone-addons) where none of them declares
	// GET_BLOCKNUM. Such a url has no head to read — a transaction-submit service is the
	// case that forced this — and the base collection's head request is the very probe
	// standalone-addons opted out of. A tracker for it could only fail its start and retry
	// for the life of the url, so none is created.
	// An explicit WS-ONLY connection on a custom-head chain is also held here: the
	// fixed unary head request is outside its subscription-only surface (MAG-5934).
	// So is a url whose `methods` list leaves out the method the head is read with, while another
	// url of its provider entry reads the head: the router sends such a url only the methods the
	// list names, and the entry's head comes from that url (MAG-5861). And a url on an internal
	// path whose collections declare no head while another path's do (Avalanche's /C/avax, P and
	// X): the head request it would borrow is a method of that other path (MAG-6533).
	// The decision (and its one log line) happens once per url instead of once per relay. Guarded by mu;
	// a url is in at most one of trackers and untracked.
	//
	// The key is the url alone, and two providers can list one url. The entry then stands only
	// while every endpoint on the url has no head: the first one that can read it (a provider
	// that lists the url as a base url) moves the url to trackers. See GetOrCreateTracker.
	//
	// The value is the set of endpoint shapes (headlessShape) already found to have no head on
	// the url, so a repeated call for the same endpoint costs no spec lookup.
	untracked map[string]map[string]struct{}

	// slowPolled holds the WebSocket urls polled every WebSocketPollInterval, since another url of
	// their provider reads the head (ws_poll.go). ReviewWebSocketPolls replaces the whole set; the
	// trackers, the probe loop and the consensus tick read it without a lock.
	slowPolled atomic.Pointer[map[string]struct{}]

	// outOfRotation holds the urls selection cannot route to, while the gate's window is wider than a
	// block time (peer_observations.go): the traffic gate skips no poll of them. ReviewRotation
	// replaces the whole set; the trackers read it without a lock.
	outOfRotation atomic.Pointer[map[string]struct{}]

	// Per-endpoint observation records (MAG-2158 / Topic A): the side-effect-free
	// telemetry the probing layer (Topic D) and the per-chain ChainState (Topic C)
	// read. Written by the poll path (RecordPollObservation) and the relay-harvest
	// path (RecordRelayObservation, call site wired by Topic B); read as a consistent
	// snapshot via GetObservation. Guarded by its own mutex so the hot observation
	// path does not contend on mu (which serializes tracker lifecycle). Lock ordering:
	// never acquire mu while holding obsMu.
	obsMu        sync.RWMutex
	observations map[string]EndpointObservation
	// generations tracks the live observation generation per endpoint URL. Each tracker
	// created by GetOrCreateTracker is stamped with a fresh generation (nextObsGen), and
	// its poll callback captures that generation. recordPollObservation accepts a write
	// only if the callback's generation still matches the live one, so a late poll from a
	// removed or replaced tracker cannot recreate a deleted record or clobber a new
	// tracker's record for the same URL. Guarded by obsMu alongside observations.
	generations map[string]uint64
	nextObsGen  uint64
	// lastPublished throttles what this pod publishes to the fleet store, per endpoint. Both
	// first-hand record paths would otherwise publish on every observation, and a busy endpoint
	// observes far more often than the fleet needs. See shouldPublishLocked. Guarded by obsMu.
	lastPublished map[string]time.Time
	// stopped is set by Stop. Once set, no further observation writes are accepted, so a
	// late in-flight poll cannot resurrect an observation after shutdown.
	stopped bool

	// Shared configuration
	chainParser  chainlib.ChainParser
	chainID      string
	apiInterface string

	// Chain-specific timing
	averageBlockTime time.Duration
	// flatPollInterval is the FIXED dedicated-poll cadence handed to every tracker this
	// monitor creates (chaintracker.ChainTrackerConfig.FlatPollInterval):
	// averageBlockTime/divisor, never under MinPollInterval, resolved ONCE at construction from
	// the operator's PollIntervalDivisor. See poll_cadence.go for the knob and the bounds on it.
	flatPollInterval time.Duration
	// stallCycles is how many tracker cycles without a new highest block mark an endpoint
	// head-stalled (MAG-3986). Computed once at construction from the same block time and validated
	// divisor that produced flatPollInterval (stallCyclesFor), never from the rounded interval.
	stallCycles int
	// tipStaleAfter is the per-endpoint tip staleness horizon (T4/C-D): the shared
	// chainstate.StalenessWindow, derived once and passed to every endpointtip.Store.Set to
	// gate downward (reorg) moves.
	tipStaleAfter time.Duration
	blocksToSave  uint64
	retryMinDelay time.Duration
	retryMaxDelay time.Duration

	// hashPolling is resolved ONCE at construction (it depends only on the chain spec and
	// the operator flag, both fixed by then) and reused for every tracker this monitor
	// creates, so all endpoints of a chain agree and /debug can report a stable reason.
	hashPolling HashPollingReason

	// relayGateFreshness is the maximum age of a relay-harvested tip that still suppresses
	// a dedicated poll (MAG-2159 Topic B / Pass 2 — the "gate freshness threshold"), and of a
	// peer pod's reading (freshPeerTip). A younger reading makes this tick's dedicated poll
	// redundant, so it is borrowed instead of sent upstream (see freshRelayTip). The interval at
	// which a pod publishes its own readings and their TTL are derived from it.
	//
	// One averageBlockTime, or the poll interval where that is longer and the operator asked for it
	// (resolveGateWindow, GateFullIntervalFlagName). At the default divisor one block time is 2x
	// the poll interval, ample margin to suppress consecutive ticks; at divisor 0.25 it is a
	// quarter of the interval, so an endpoint is skipped only when a reading happens to land
	// in the last quarter. That costs polls, never correctness.
	relayGateFreshness time.Duration

	// peerObservations is the fleet half of the traffic gate (MAG-2981): nil disables it. podID
	// is what this pod publishes under and refuses to borrow from. See peer_observations.go.
	peerObservations PeerObservationStore
	podID            string

	// Idle mode (idle.go). idleAfter 0 = off; idlePollInterval 0 = poll nothing while idle.
	idleAfter        time.Duration
	idlePollInterval time.Duration
	// lastClientRelayNanos is the unix-nano stamp of the last CLIENT relay this chain+interface
	// served — crafted health relays never reach the stamping call site — seeded with the
	// monitor's construction time, so a freshly started process is "active" for one idle window
	// before it can go idle. Written by NoteClientRelay on the relay hot path (one atomic swap),
	// read by every tracker's idle gate, the probe loop and the debug view.
	lastClientRelayNanos atomic.Int64
	// idleAnnounced is log state only (the "chain idle" line, once per idle period); decisions
	// read the stamp. The first idle skip sets it, the wake clears it.
	idleAnnounced atomic.Bool
	// wakeDone is non-nil while a wake burst is in flight and is closed once the first endpoint
	// poll of the burst has recorded a fresh tip (or every poll has finished). Guarded by wakeMu.
	wakeMu   sync.Mutex
	wakeDone chan struct{}
	// wakeBursts counts the wake bursts started, one per idle period a relay ended.
	wakeBursts atomic.Uint64

	// park is the state of parked backups (park.go); its after is 0 when parking is off.
	park parkState

	// Callbacks for events (optional)
	onFork       func(endpointURL string, blockNum int64)
	onNewBlock   func(endpointURL string, fromBlock, toBlock int64)
	onFetchError func(endpointURL string)
	// onPollOutcome, if set, is invoked after every latest-block poll round-trip with its error,
	// nil on a clean poll. The refusal path reads a poll the url refused, and a clean poll that
	// answers an open refusal (MAG-6269). Set once at construction; immutable.
	onPollOutcome func(endpointURL string, err error)
	// onTipObservation, if set, is invoked with every positive block observed by EITHER the
	// poll path or the relay-harvest path (MAG-2160 / Topic C): it feeds the cheap monotonic
	// per-chain ChainState tip (SetLatestBlock). Fired AFTER obsMu is released so the tip lock
	// is never taken while holding the observation lock. Set once at construction; immutable.
	// It carries the endpoint url and whether the block REPEATS that endpoint's stored tip, so
	// the router can refuse a repeat vote from an endpoint it holds as head-stalled (MAG-3986):
	// a frozen node repeating its block is what kept a wrong tip fresh in the Plasma incident.
	onTipObservation TipObservationFunc
	// onPollBlock, if set, is invoked with the url and the block of every ANSWERED poll
	// recordPollObservation records for a live tracker, fired AFTER obsMu is released like
	// onTipObservation. See EndpointChainTrackerConfig.OnPollBlock. Set once at construction;
	// immutable.
	onPollBlock func(endpointURL string, block int64)
	// onAnswer, if set, is invoked with the url and the block of every answer this pod got from a
	// live tracker's endpoint itself, poll or relay, fired AFTER obsMu is released and after
	// onTipObservation for the same block. See EndpointChainTrackerConfig.OnAnswer. Set once at
	// construction; immutable.
	onAnswer func(endpointURL string, block int64)
	// answerCeiling, if set, gives the highest block that can be a head of the chain now. Called
	// BEFORE obsMu is taken, for the reason onTipObservation is called after it is released. See
	// EndpointChainTrackerConfig.AnswerCeiling. Set once at construction; immutable.
	answerCeiling func() (int64, bool)
	// onGateSkip, if set, is invoked once per poll cycle the traffic gate suppressed, with the
	// source that made the poll redundant (metrics.TrackerGateSkipSource*).
	onGateSkip func(endpointURL, source string)
	// onGateError, if set, is invoked whenever a fleet-store call fails, with the operation
	// (metrics.TrackerGateOp*). Without it a broken cache backend and a fleet with nothing to
	// share look identical: both report zero peer skips.
	onGateError func(endpointURL, op string)
	// onTrackerRequest counts upstream tracker requests. Deliberately NOT generation-gated
	// the way observations are: a late request from a replaced tracker still reached the
	// node, so dropping it would under-report real load.
	onTrackerRequest func(endpointURL, kind string, err error)
	// onBlockFetch reports the outcome of each block-by-number fetch a tracker makes. Not
	// generation-gated either: a replaced tracker's fetch still asked the node.
	onBlockFetch func(endpointURL string, success bool)

	// Context for managing goroutines (parent context for all trackers)
	ctx    context.Context
	cancel context.CancelFunc
}

// EndpointChainTrackerConfig holds configuration for the manager.
type EndpointChainTrackerConfig struct {
	ChainParser      chainlib.ChainParser
	ChainID          string
	ApiInterface     string
	AverageBlockTime time.Duration
	BlocksToSave     uint64

	// PollIntervalDivisor sets the dedicated-poll cadence to AverageBlockTime/divisor.
	// Fractional values are meaningful and are the point of the low end: 0.25 is one poll per
	// four block times. 0 selects DefaultPollDivisor; see poll_cadence.go for the bounds and
	// for what actually constrains the slow end.
	PollIntervalDivisor float64
	// GateFullInterval lets a relay's or another pod's reading replace a poll for a full poll
	// interval instead of one block time (GateFullIntervalFlagName).
	GateFullInterval bool

	// EnableForkDetection turns block-hash polling on. Off by default: the tracker then
	// asks each endpoint only "what is your latest block?" and never fetches a hash. See
	// EnableForkDetectionFlagName for why that is the default, and resolveHashPolling for
	// how this combines with a spec that cannot serve hashes at all.
	EnableForkDetection bool

	// IdleAfter turns idle mode on (idle.go): after this long without a client relay the
	// chain's dedicated polls pause until the next client relay wakes it. 0 = off (the default);
	// below MinIdleAfter reverts to off with a warning. See IdleAfterFlagName.
	IdleAfter time.Duration
	// IdlePollInterval is the idle heartbeat: while idle each endpoint is still polled once per
	// this interval. 0 = poll nothing while idle. Ignored unless IdleAfter is set; a value below
	// the normal cadence is raised to it. See IdlePollIntervalFlagName.
	IdlePollInterval time.Duration

	// ParkBackupsAfter parks a backup whose provider has gone unused this long (park.go): its urls
	// are polled once per ParkPollInterval until a request uses it. 0 = off (the default); below
	// MinIdleAfter reverts to off with a warning. See ParkBackupsAfterFlagName.
	ParkBackupsAfter time.Duration
	// ParkPollInterval is the heartbeat of a parked backup. 0 = DefaultParkPollInterval; a value
	// below the normal cadence is raised to it.
	ParkPollInterval time.Duration

	// Optional callbacks
	OnFork       func(endpointURL string, blockNum int64)
	OnNewBlock   func(endpointURL string, fromBlock, toBlock int64)
	OnFetchError func(endpointURL string)
	// OnPollOutcome, if set, gets every latest-block poll's error, nil on a clean poll
	// (EndpointMonitor.onPollOutcome).
	OnPollOutcome func(endpointURL string, err error)
	// OnTipObservation, if set, feeds every positive poll/relay block into the per-chain
	// ChainState tip (MAG-2160). See EndpointMonitor.onTipObservation.
	OnTipObservation TipObservationFunc
	// OnPollBlock, if set, is invoked with the url and block of every latest-block poll a live
	// tracker records — including the tracker's first poll and a poll that returns the same
	// block again, neither of which OnNewBlock reports. Every ANSWERED poll is reported, with
	// the block the url answered, whatever the endpoint's tip store then did with it: a
	// straggler below a still-fresh stored tip is reported too, because the url answered
	// (MAG-4347). A failed poll reports nothing. A poll from a removed or replaced tracker is
	// not reported (the observation's own generation gate), but the call runs after that
	// gate's lock is released, so it can land just after the tracker is removed.
	OnPollBlock func(endpointURL string, block int64)
	// OnAnswer, if set, is invoked with the url and block of every answer this pod got first-hand
	// from a live tracker's endpoint: each answered poll (what OnPollBlock reports) and each relay
	// block RecordRelayObservation takes past the generation gate, whatever the endpoint's tip
	// store then did with it — a straggler below a still-fresh stored tip is reported too. A peer
	// pod's observation (the fleet gate) is not an answer and is never reported. It fires after
	// OnTipObservation for the same block, so the per-chain tip has already judged it. The
	// per-chain tip reads it to stay fresh past a url whose stored tip sits above the chain, and to
	// tell a url that keeps answering a head from one that also answers the tip (MAG-5080).
	OnAnswer func(endpointURL string, block int64)
	// AnswerCeiling, if set, gives the highest block that can be a head of the chain now, and false
	// when nothing says. An answer above it is not taken as the highest block of the endpoint that
	// gave it, which is what the head-stall rule judges the endpoint by (NoteAnsweredBlock,
	// MAG-6848). Left nil, every answer is taken.
	AnswerCeiling func() (int64, bool)

	// PeerObservations, when set, enables the fleet half of the traffic gate (MAG-2981): this
	// pod publishes its successful polls to the store and borrows fresh observations from
	// other pods instead of polling. Leave nil on a single-replica deployment.
	PeerObservations PeerObservationStore

	// OnGateSkip, if set, is invoked once per poll cycle the traffic gate suppressed, with
	// the source (metrics.TrackerGateSkipSource*). Backs rpc_endpoint_tracker_gate_skips_total.
	OnGateSkip func(endpointURL, source string)

	// OnGateError, if set, is invoked on every failed fleet-store call, with the operation
	// ("fetch" or "publish"). Backs rpc_endpoint_tracker_gate_errors_total.
	OnGateError func(endpointURL, op string)

	// OnTrackerRequest, if set, is invoked once per upstream request a tracker actually sends,
	// with the endpoint URL, the request kind (metrics.TrackerRequestKind*) and how the send
	// ended (nil on success). It backs the metrics that measure tracker REQUEST VOLUME — see
	// RecordTrackerRequest and RecordInternalOperation.
	OnTrackerRequest func(endpointURL, kind string, err error)

	// OnBlockFetch, if set, is invoked once per block-by-number fetch a tracker makes (fork
	// detection's block hashes), with whether it got the block's hash. Backs
	// rpc_endpoint_fetch_block_{success,fails}.
	OnBlockFetch func(endpointURL string, success bool)
}

// NewEndpointMonitor creates a new manager for per-endpoint ChainTrackers.
func NewEndpointMonitor(ctx context.Context, config EndpointChainTrackerConfig) *EndpointMonitor {
	blocksToSave := config.BlocksToSave
	if blocksToSave == 0 {
		blocksToSave = DefaultBlocksToSave
	}

	// SVMChainTracker (chaintracker/svm_chain_tracker.go) maintains a blockNum→slot
	// cache that's only populated for the latest block each poll — it has no path to
	// backfill slots for historical blocks. When blocksToSave > 1, the ChainTracker
	// init loop (chain_tracker.go readHashes) calls FetchBlockHashByNum for the last
	// N blocks, every call after the first fails with "slot not found in cache", and
	// the tracker dies with "ChainTracker stopped with error".
	//
	// History isn't useful for per-endpoint tracking anyway: each tracker watches a
	// single URL, so there's no cross-endpoint fork detection to do — we only need
	// the latest block to populate per-endpoint metrics and validate relay sync.
	// Forcing blocksToSave=1 for Solana-family chains sidesteps the SVMChainTracker
	// limitation entirely without losing any capability the manager actually uses.
	if common.IsSolanaFamily(config.ChainID) {
		blocksToSave = 1
	}

	avgBlockTime := config.AverageBlockTime
	if avgBlockTime == 0 {
		avgBlockTime = DefaultAverageBlockTime
	}

	// Dedicated-poll cadence (poll_cadence.go). Validated and derived ONCE here so every
	// tracker this monitor creates shares one interval, and so a rejected out-of-range value
	// is reported once per chain rather than per tracker.
	pollDivisor := resolvePollDivisor(config.PollIntervalDivisor, config.ChainID, config.ApiInterface)
	flatPollInterval := resolveFlatPollInterval(avgBlockTime, pollDivisor)
	// The warning judges the interval the trackers actually wait, which they cap at a minute
	// (chaintracker.HealthyPollInterval): a slow chain at a low divisor still polls every minute.
	warnIfCadenceOutrunsStaleness(chaintracker.HealthyPollInterval(flatPollInterval), avgBlockTime, config.ChainID, config.ApiInterface)
	// Idle mode knobs (idle.go), validated once per chain like the cadence above.
	idleAfter, idlePollInterval := resolveIdleConfig(config.IdleAfter, config.IdlePollInterval, flatPollInterval, config.ChainID, config.ApiInterface)
	parkAfter, parkPollInterval := resolveParkConfig(config.ParkBackupsAfter, config.ParkPollInterval, flatPollInterval, config.ChainID, config.ApiInterface)

	ctxWithCancel, cancel := context.WithCancel(ctx)

	manager := &EndpointMonitor{
		trackers:          make(map[string]chaintracker.IChainTracker),
		fetchers:          make(map[string]*EndpointPoller),
		cancelFuncs:       make(map[string]context.CancelFunc),
		trackerStates:     make(map[string]EndpointChainTrackerState),
		untracked:         make(map[string]map[string]struct{}),
		trackerLastErrors: make(map[string]string),
		observations:      make(map[string]EndpointObservation),
		generations:       make(map[string]uint64),
		lastPublished:     make(map[string]time.Time),
		chainParser:       config.ChainParser,
		chainID:           config.ChainID,
		apiInterface:      config.ApiInterface,
		averageBlockTime:  avgBlockTime,
		flatPollInterval:  flatPollInterval,
		stallCycles:       stallCyclesFor(avgBlockTime, pollDivisor),
		tipStaleAfter:     chainstate.StalenessWindow(avgBlockTime),
		blocksToSave:      blocksToSave,
		retryMinDelay:     defaultTrackerStartRetryMin,
		retryMaxDelay:     defaultTrackerStartRetryMax,
		// How old a relay's or a peer's reading may be and still suppress a poll (see field doc).
		relayGateFreshness: resolveGateWindow(avgBlockTime, chaintracker.HealthyPollInterval(flatPollInterval), config.GateFullInterval),
		onFork:             config.OnFork,
		onNewBlock:         config.OnNewBlock,
		onFetchError:       config.OnFetchError,
		onPollOutcome:      config.OnPollOutcome,
		onTipObservation:   config.OnTipObservation,
		onPollBlock:        config.OnPollBlock,
		onAnswer:           config.OnAnswer,
		answerCeiling:      config.AnswerCeiling,
		onGateSkip:         config.OnGateSkip,
		onGateError:        config.OnGateError,
		onTrackerRequest:   config.OnTrackerRequest,
		onBlockFetch:       config.OnBlockFetch,
		peerObservations:   config.PeerObservations,
		podID:              LocalPodID(),
		idleAfter:          idleAfter,
		idlePollInterval:   idlePollInterval,
		ctx:                ctxWithCancel,
		cancel:             cancel,
	}
	// A new process starts "active": it may go idle only after a full idle window with no
	// client relay, so a rollout never boots straight into paused polls.
	manager.lastClientRelayNanos.Store(time.Now().UnixNano())
	manager.park.after, manager.park.pollInterval = parkAfter, parkPollInterval
	if parkAfter > 0 {
		utils.FormatInfo("parking of quiet backups enabled: a backup nobody uses is polled on a slow heartbeat, and polled again before the request that picks it",
			utils.LogAttr("chainID", config.ChainID),
			utils.LogAttr("apiInterface", config.ApiInterface),
			utils.LogAttr("parkBackupsAfter", parkAfter),
			utils.LogAttr("parkPollInterval", parkPollInterval),
		)
	}
	if idleAfter > 0 {
		utils.FormatInfo("chain tracker idle mode enabled: polls pause after a quiet window and resume on the next client relay",
			utils.LogAttr("chainID", config.ChainID),
			utils.LogAttr("apiInterface", config.ApiInterface),
			utils.LogAttr("idleAfter", idleAfter),
			utils.LogAttr("idlePollInterval", idlePollInterval),
		)
	}

	// Resolved after the struct exists because it reads manager.chainParser. Both inputs are
	// immutable from here on, so one resolution serves every tracker this monitor creates.
	manager.hashPolling = manager.resolveHashPolling(config.EnableForkDetection)
	// Logged in BOTH directions. An operator who passes --enable-fork-detection needs to be
	// able to confirm from the log that it took effect on this chain — a line that only ever
	// appears when the answer is "off" leaves them with nothing to read when it is "on", and
	// the spec reason can override the flag on some chains of a multichain process but not
	// others. The reason attribute distinguishes the two ways it can be off.
	utils.FormatInfo("block-hash polling (fork detection) resolved",
		utils.LogAttr("chainID", config.ChainID),
		utils.LogAttr("apiInterface", config.ApiInterface),
		utils.LogAttr("enabled", !manager.hashPolling.HeadOnly()),
		utils.LogAttr("reason", manager.hashPolling.String()),
	)

	if manager.peerObservations != nil {
		utils.FormatInfo("fleet tracker gate enabled: borrowing peer poll observations from the cache backend",
			utils.LogAttr("chainID", config.ChainID),
			utils.LogAttr("apiInterface", config.ApiInterface),
			utils.LogAttr("podID", manager.podID),
			utils.LogAttr("freshness", manager.relayGateFreshness),
		)
	}

	// Log only the non-default cadence: an operator who tuned polling has to be able to
	// confirm from the logs that the value survived validation, while the default needs no
	// line of its own (it is already visible as PollIntervalMs on /debug/endpoint-state).
	// Logged unconditionally, once per chain+interface, the same way the fork-detection
	// decision above is. Reporting only the overridden case left the default silent, so an
	// operator reading a log could not tell "the flag did nothing" from "the flag never
	// arrived" — and the failure mode this knob actually has is a value that silently reverts
	// (out of range, or truncated to the unset sentinel by an older binary). The resolved
	// interval, not the requested divisor, is the thing worth stating.
	utils.FormatInfo("per-endpoint chain tracker poll cadence resolved",
		utils.LogAttr("chainID", config.ChainID),
		utils.LogAttr("apiInterface", config.ApiInterface),
		utils.LogAttr("averageBlockTime", avgBlockTime),
		utils.LogAttr("divisor", pollDivisor),
		utils.LogAttr("pollInterval", chaintracker.HealthyPollInterval(flatPollInterval)),
		utils.LogAttr("flatPollInterval", flatPollInterval),
		utils.LogAttr("overridden", pollDivisor != DefaultPollDivisor),
		// How old a relay's or another pod's reading may be and still replace a poll.
		utils.LogAttr("gateWindow", manager.relayGateFreshness),
		// The block time and divisor alone ask for a shorter interval than MinPollInterval.
		utils.LogAttr("floored", float64(avgBlockTime)/pollDivisor < float64(MinPollInterval)),
	)

	return manager
}

// GetOrCreateTracker returns an existing ChainTracker for the endpoint or creates a new one.
// Thread-safe - uses lazy initialization to avoid creating trackers for unused endpoints.
//
// It returns (nil, nil) for a url that is not tracked by design (see untracked): no tracker
// exists and none is missing. IsUntrackedByDesign tells that case from a tracked url.
//
// providerName is the name the relay path records rate-limit hold-offs under (the provider's
// public address). The tracker reads the relay path's (provider, url) entry, so a relay's
// hold-off or the provider escalation slows its poll; it records its own 429s under the url
// alone, so a limited poll never holds the provider off for relay selection. Callers with no
// provider in hand pass "" and the tracker reads the url key alone (MAG-4165).
func (m *EndpointMonitor) GetOrCreateTracker(
	providerName string,
	endpoint *routersession.Endpoint,
	directConnection routersession.DirectRPCConnection,
) (chaintracker.IChainTracker, error) {
	endpointURL := endpoint.NetworkAddress

	// Fast path: check if already exists
	m.mu.RLock()
	if tracker, exists := m.trackers[endpointURL]; exists {
		m.mu.RUnlock()
		return tracker, nil
	}
	// A url held as not tracked stays so only for an endpoint already found to have no head.
	// Any other endpoint on the url (another provider lists it as a base url) falls through:
	// if it can read the head, the url gets its tracker.
	_, settled := m.untracked[endpointURL][headlessShape(endpoint)]
	m.mu.RUnlock()
	if settled {
		return nil, nil
	}

	// Slow path: create new tracker
	m.mu.Lock()
	defer m.mu.Unlock()

	// Double-check after acquiring write lock
	if tracker, exists := m.trackers[endpointURL]; exists {
		return tracker, nil
	}
	shapes, untracked := m.untracked[endpointURL]
	if _, settled := shapes[headlessShape(endpoint)]; settled {
		return nil, nil
	}
	noHead := m.hasNoHeadByDesign(endpoint)
	leftOutMethod, leftOut := "", false
	if !noHead {
		leftOutMethod, leftOut = m.headMethodLeftOut(endpoint)
		// With no other url of the provider entry reading the head, the url is polled as any
		// url is: the provider's head comes from nowhere else.
		leftOut = leftOut && m.headReadBySibling(endpoint)
	}
	if noHead || leftOut {
		if untracked {
			// Another endpoint on a url already held as not tracked: same decision, no new line.
			shapes[headlessShape(endpoint)] = struct{}{}
			return nil, nil
		}
		m.untracked[endpointURL] = map[string]struct{}{headlessShape(endpoint): {}}
		m.trackerStates[endpointURL] = EndpointChainTrackerNotTrackedByDesign
		delete(m.trackerLastErrors, endpointURL)
		if leftOut {
			utils.FormatInfo("no ChainTracker for endpoint: its methods list leaves out the method the head is read with, and another url of its provider reads the head",
				utils.LogAttr("endpoint", metrics.NodeLogName("", endpointURL)),
				utils.LogAttr("chainID", m.chainID),
				utils.LogAttr("apiInterface", m.apiInterface),
				utils.LogAttr("method", leftOutMethod),
			)
		} else {
			utils.FormatInfo("no ChainTracker for endpoint: its served collections declare no way to read the head",
				utils.LogAttr("endpoint", metrics.NodeLogName("", endpointURL)),
				utils.LogAttr("chainID", m.chainID),
				utils.LogAttr("apiInterface", m.apiInterface),
				utils.LogAttr("addons", sortedAddons(endpoint)),
				utils.LogAttr("internalPath", endpoint.InternalPath),
			)
		}
		return nil, nil
	}
	// untracked here means: the url was held as not tracked for an endpoint that serves only
	// add-on collections, and this endpoint can read the head on the same url (two providers
	// list one url, one of them as a base url). The decision is per url, so it follows the
	// endpoint that has a head; otherwise the base provider would lose its block height to the
	// other's opt-out. The "not tracked" entry is dropped below, once the tracker is stored: if
	// creating it fails, the url must keep the decision it has rather than be left with neither.

	// Create the chain fetcher
	fetcher := NewEndpointPoller(
		endpoint,
		directConnection,
		m.chainParser,
		m.chainID,
		m.apiInterface,
	)

	// Assign a fresh observation generation for this tracker instance and wire the poll
	// callback to it. The callback captures gen by value, so recordPollObservation can
	// reject a late poll from this instance once it has been removed or replaced (the
	// live generation for the URL will no longer match). We already hold m.mu here; take
	// obsMu only for the generation write, preserving the m.mu → obsMu lock order.
	m.obsMu.Lock()
	m.nextObsGen++
	gen := m.nextObsGen
	m.generations[endpointURL] = gen
	m.obsMu.Unlock()

	// Record a per-endpoint observation on every poll (Topic A). This fires on every
	// latest-block poll round-trip — success or failure, block-changed or not — and is
	// side-effect-free (it only writes the observation record, never QoS/Enabled). Both
	// the default path (EndpointPoller.FetchLatestBlockNum) and the SVM path
	// (SVMChainTracker.FetchLatestBlockNum via the PollObserver hook) funnel through here.
	fetcher.onPollObservation = func(block int64, latency time.Duration, pollErr error, at time.Time) {
		m.recordPollObservation(endpointURL, gen, block, latency, pollErr, at)
		if m.onPollOutcome != nil {
			m.onPollOutcome(endpointURL, pollErr)
		}
	}

	// Count every upstream request this tracker sends. Set only when a consumer is wired, so
	// the transport pays nothing (a nil check) otherwise.
	if m.onTrackerRequest != nil {
		fetcher.onTrackerRequest = func(kind string, err error) {
			m.onTrackerRequest(endpointURL, kind, err)
		}
	}
	if m.onBlockFetch != nil {
		fetcher.onBlockFetch = func(success bool) {
			m.onBlockFetch(endpointURL, success)
		}
	}

	// Configure the ChainTracker
	config := chaintracker.ChainTrackerConfig{
		BlocksToSave:             m.blocksToSave,
		AverageBlockTime:         m.averageBlockTime,
		ServerBlockMemory:        chaintracker.DefaultAssumedBlockMemory,
		BlocksCheckpointDistance: chaintracker.DefaultBlockCheckpointDistance,
		ChainId:                  m.chainID,
		ParseDirectiveEnabled:    true, // Always enabled for direct RPC
		// Head-only drops every block-hash fetch, so the tracker asks only for the latest
		// block. Two reasons lead here (see resolveHashPolling): the operator left fork
		// detection off (the default), or the spec has a head but no usable GET_BLOCK_BY_NUM
		// and hashes are impossible anyway (MAG-2218). ParseDirectiveEnabled stays true —
		// turning it off would swap in a DummyChainTracker, which polls nothing at all.
		HeadOnlyTracking: m.hashPolling.HeadOnly(),
		// MAG-2159 (Topic B): per-endpoint trackers use a FIXED flat cadence — the
		// dedicated poll runs at avgBlockTime/divisor capped at chaintracker.BACKOFF_MAX_TIME
		// (slowed only by failure backoff), because relay harvest is the primary block signal
		// and the poll is a sparse fallback. The divisor defaults to DefaultPollDivisor and is
		// operator-tunable (PollDivisorFlagName), resolved once in NewEndpointMonitor. It is the
		// tracker's only cadence: the global tracker that once ran an adaptive one went with
		// MAG-2160 / Topic C, and the adaptive scheduler itself with MAG-4398.
		FlatPollInterval: m.flatPollInterval,
		// A WebSocket url beside a url that reads the head is polled more slowly (ws_poll.go).
		PollIntervalFloor: func() time.Duration { return m.pollIntervalFloor(endpointURL) },
		// Rate-limit hold-off keys: the relay path's provider name (read only) and this url,
		// which the tracker's own 429s are recorded under (MAG-4165).
		RateLimitProvider: holdoff.ProviderKey(m.chainID, m.apiInterface, providerName),
		RateLimitURL:      endpointURL,
		// Traffic gate (Topic B): the dedicated poll skips its ENTIRE cycle when a fresh
		// relay-harvested tip already covers the endpoint. The gate lives on the ChainTracker
		// (above the generic/SVM wrapper split) so it suppresses Solana polls too — the old
		// per-poller hook could only ever see the generic path. The gate fires on a fresh
		// RELAY observation (freshRelayTip) or, when the fleet gate is wired, on a fresh PEER
		// observation (freshPeerTip, MAG-2981) — never on this pod's own poll, so an idle
		// endpoint on a single pod still polls; a bounded number of consecutive skips then
		// forces a verifying real poll. Relay is checked first: it is a local read, and a
		// busy endpoint's relay tip is fresher than any peer poll.
		RelayTipFresh: func(now time.Time) bool {
			if tip, ok := m.freshRelayTip(endpointURL, now); ok {
				m.noteGateSkip(endpointURL, metrics.TrackerGateSkipSourceRelay)
				// The skipped cycle is still a cycle of evidence: the relay answered it
				// (MAG-3986). A peer-covered skip below is not — it is another pod's view.
				m.countRelayCoveredCycle(endpointURL, gen, tip)
				return true
			}
			if _, ok := m.freshPeerTip(endpointURL, gen, now); ok {
				m.noteGateSkip(endpointURL, metrics.TrackerGateSkipSourcePeer)
				return true
			}
			return false
		},
	}
	// Idle gate (idle.go) and park gate (park.go): consulted before the traffic gate, unbounded,
	// bypassed by PollNow. Wired only when one of them is on, so an unconfigured tracker pays
	// nothing per tick. An idle chain is idle mode's to pace, parked backups included.
	if m.idleAfter > 0 || m.ParkingEnabled() {
		config.IdleGate = func(now time.Time, sinceLastRealPoll time.Duration) bool {
			if m.IsIdle(now) {
				return m.idleGate(endpointURL, now, sinceLastRealPoll)
			}
			return m.parkGate(endpointURL, now, sinceLastRealPoll)
		}
	}

	// Set up callbacks with endpoint context
	if m.onFork != nil {
		config.ForkCallback = func(blockNum int64) {
			m.onFork(endpointURL, blockNum)
		}
	}

	if m.onNewBlock != nil {
		config.NewLatestCallback = func(fromBlock, toBlock int64, hash string) {
			m.onNewBlock(endpointURL, fromBlock, toBlock)
			// The endpoint tip is owned by the endpointtip store and written through the
			// gated recordPollObservation (which fires on every poll) — this callback no
			// longer writes a second, ungated copy. It only advances the tracker state.
			m.setTrackerState(endpointURL, EndpointChainTrackerPolling, nil)
		}
	} else {
		// Default: just advance the tracker state (tip is written via recordPollObservation).
		config.NewLatestCallback = func(fromBlock, toBlock int64, hash string) {
			m.setTrackerState(endpointURL, EndpointChainTrackerPolling, nil)
		}
	}

	if m.onFetchError != nil {
		config.FetchErrorCallback = func() {
			m.onFetchError(endpointURL)
		}
	}

	// Create a child context for this specific tracker
	// This enables stopping individual trackers without affecting others
	trackerCtx, trackerCancel := context.WithCancel(m.ctx)

	// Create the ChainTracker with its own context
	tracker, err := chaintracker.NewChainTracker(trackerCtx, fetcher, config)
	if err != nil {
		trackerCancel() // Clean up on failure
		// No tracker was created, so drop the generation we just registered to keep the
		// map tidy. (Leaving it is harmless — nothing can write through it — but a clean
		// failure path is easier to reason about.)
		m.obsMu.Lock()
		delete(m.generations, endpointURL)
		m.obsMu.Unlock()
		return nil, utils.FormatError("failed to create ChainTracker for endpoint", metrics.NodeError(err, "", endpointURL),
			utils.LogAttr("endpoint", metrics.NodeLogName("", endpointURL)),
			utils.LogAttr("chainID", m.chainID),
		)
	}

	// Store tracker, fetcher, and cancel function
	m.trackers[endpointURL] = tracker
	m.fetchers[endpointURL] = fetcher
	m.cancelFuncs[endpointURL] = trackerCancel
	m.trackerStates[endpointURL] = EndpointChainTrackerNoBlockYet
	delete(m.trackerLastErrors, endpointURL)
	if untracked {
		delete(m.untracked, endpointURL)
		utils.FormatInfo("created ChainTracker for a url that was held as not tracked: another provider on the same url serves a collection with a head",
			utils.LogAttr("endpoint", metrics.NodeLogName("", endpointURL)),
			utils.LogAttr("chainID", m.chainID),
			utils.LogAttr("apiInterface", m.apiInterface),
		)
	}

	// Start the tracker after registration. If startup probing fails, keep retrying
	// until the endpoint recovers or this tracker is removed/stopped.
	go m.startTrackerWithRetry(tracker, trackerCtx, endpointURL)

	utils.FormatDebug("created ChainTracker for endpoint",
		utils.LogAttr("endpoint", metrics.NodeLogName("", endpointURL)),
		utils.LogAttr("chainID", m.chainID),
		utils.LogAttr("avgBlockTime", m.averageBlockTime),
	)

	return tracker, nil
}

// hasNoHeadByDesign reports whether a url must not get a tracker: it serves only its add-on
// collections (standalone-addons) and none of them declares GET_BLOCKNUM, or it is pinned to an
// internal path whose head request would be another path's (headOnlyAtAnotherPath). It asks the
// same lookup the poller would (EndpointPoller.FetchLatestBlockNum), so the answer is exactly
// "this url's tracker could never start".
//
// Narrow on purpose. A url that serves the base collection and finds no GET_BLOCKNUM anywhere is
// a broken spec, not a design, and keeps failing loudly through the tracker's start. A chain
// with a custom wrapper (Solana) does not read the head through the directive at all, so the
// directive's absence says nothing about an ordinary RPC url. An explicit WS-ONLY
// connection is different: its subscription ingredient can exclude that unary request.
func (m *EndpointMonitor) hasNoHeadByDesign(endpoint *routersession.Endpoint) bool {
	if endpoint == nil || m.chainParser == nil {
		return false
	}
	if !chaintracker.PollsHeadBySpecDirective(m.chainID) && m.apiInterface == spectypes.APIInterfaceJsonRPC &&
		endpoint.InternalPath == "WS-ONLY" && len(endpoint.Addons) == 0 &&
		(strings.HasPrefix(endpoint.NetworkAddress, "ws://") || strings.HasPrefix(endpoint.NetworkAddress, "wss://")) {
		// WS-ONLY may be a disabled inheritance ingredient, not an active API
		// collection. Its SUBSCRIBE directive is inherited by the enabled root.
		// Do not borrow the root's unary GET_BLOCKNUM for this explicit opt-out.
		_, subscriptions, ok := m.chainParser.GetParsingByTag(spectypes.FUNCTION_TAG_SUBSCRIBE)
		if ok && subscriptions != nil {
			key := chainlib.CollectionKey{ConnectionType: subscriptions.CollectionData.Type, InternalPath: endpoint.InternalPath}
			return !m.chainParser.IsTagInCollection(spectypes.FUNCTION_TAG_GET_BLOCKNUM, key)
		}
	}
	if endpoint.ServesBaseCollection() {
		return m.headOnlyAtAnotherPath(endpoint)
	}
	if !chaintracker.PollsHeadBySpecDirective(m.chainID) {
		return false
	}
	_, _, ok := m.chainParser.GetParsingByTagForCollection(spectypes.FUNCTION_TAG_GET_BLOCKNUM, sortedAddons(endpoint), endpoint.InternalPath, false)
	return !ok
}

// headOnlyAtAnotherPath reports whether a url on one of the spec's internal paths would be polled
// with another path's head request: nothing it serves at its path declares GET_BLOCKNUM, so the
// lookup falls back to a collection elsewhere (Avalanche's /C/avax gets /C/rpc's eth_blockNumber).
// A path the spec does not list, a spec with no head request, or a root-serving path keeps it.
func (m *EndpointMonitor) headOnlyAtAnotherPath(endpoint *routersession.Endpoint) bool {
	if endpoint.InternalPath == "" || !chaintracker.PollsHeadBySpecDirective(m.chainID) ||
		!m.chainParser.IsInternalPathEnabled(endpoint.InternalPath, m.apiInterface, "") ||
		m.chainParser.ServesRootCollection(endpoint.InternalPath) {
		return false
	}
	_, collection, ok := m.chainParser.GetParsingByTagForCollection(spectypes.FUNCTION_TAG_GET_BLOCKNUM, sortedAddons(endpoint), endpoint.InternalPath, true)
	return ok && collection != nil && collection.CollectionData.InternalPath != endpoint.InternalPath
}

// headMethodLeftOut is the method the url's tracker would read the head with, when the url's
// `methods` list leaves it out (MAG-5861). The router sends such a url only the methods its list
// names, so a tracker would send it a method it was told the url does not take, and the url's
// node, answering only those, would fail every poll. The url gets no tracker, as a url whose
// collections declare no head request gets none.
//
// The method is the one the poller asks: a custom wrapper's own request (CustomHeadMethod), else
// the GET_BLOCKNUM directive of the collections the url serves (EndpointPoller.FetchLatestBlockNum).
// A url with no list, or a spec with no head request, is left to the tracker as before.
func (m *EndpointMonitor) headMethodLeftOut(endpoint *routersession.Endpoint) (string, bool) {
	if endpoint == nil || len(endpoint.Methods) == 0 || m.chainParser == nil {
		return "", false
	}
	method, custom := chaintracker.CustomHeadMethod(m.chainID)
	if !custom {
		parsing, _, ok := m.chainParser.GetParsingByTagForCollection(spectypes.FUNCTION_TAG_GET_BLOCKNUM, sortedAddons(endpoint), endpoint.InternalPath, endpoint.ServesBaseCollection())
		if !ok || parsing == nil || parsing.ApiName == "" {
			return "", false
		}
		method = parsing.ApiName
	}
	if _, listed := endpoint.Methods[method]; listed {
		return "", false
	}
	return method, true
}

// headReadBySibling reports whether another url of the endpoint's provider entry reads the head
// (routersession.LinkProviderSiblings): one the monitor tracks, or one it would track, since it has
// a head and its methods list, if it has one, takes the head method. When every url of the entry
// that has a head leaves the head method out, the first of them in configured order reads it for
// the rest (EntryPosition), whichever of them the monitor is asked about first. Called with mu held.
func (m *EndpointMonitor) headReadBySibling(endpoint *routersession.Endpoint) bool {
	return slices.ContainsFunc(endpoint.Siblings(), func(sibling *routersession.Endpoint) bool {
		if sibling == nil || sibling.NetworkAddress == endpoint.NetworkAddress {
			return false
		}
		if _, tracked := m.trackers[sibling.NetworkAddress]; tracked {
			return true
		}
		if m.hasNoHeadByDesign(sibling) {
			return false
		}
		if _, leftOut := m.headMethodLeftOut(sibling); !leftOut {
			return true
		}
		return sibling.EntryPosition() < endpoint.EntryPosition()
	})
}

// IsUntrackedByDesign reports whether the url has no tracker on purpose (see untracked).
// The probe loop reads it to leave such a url out of its provider's sample: it has no polls
// to be judged by, and "never polled" must not read as "dead".
func (m *EndpointMonitor) IsUntrackedByDesign(endpointURL string) bool {
	if m == nil {
		return false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, untracked := m.untracked[endpointURL]
	return untracked
}

// IsSettledUntracked reports whether a call for this endpoint has nothing to do: its url is
// held as not tracked by design, and this endpoint is one already found to have no head.
// False for any other endpoint on such a url — GetOrCreateTracker must still run for it, and
// gives the url its tracker if the endpoint can read the head (two providers on one url, one
// of them as a base url).
func (m *EndpointMonitor) IsSettledUntracked(endpoint *routersession.Endpoint) bool {
	if m == nil || endpoint == nil {
		return false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, settled := m.untracked[endpoint.NetworkAddress][headlessShape(endpoint)]
	return settled
}

// headlessShape is what hasNoHeadByDesign's and headMethodLeftOut's answers depend on, beside the
// url: whether the endpoint serves the base collection, its add-ons, its internal path, its
// methods list and, with a list, the urls of its provider entry and its place among them
// (headReadBySibling). Two endpoints
// on one url with the same shape get the same answer; an entry rebuilt without the url that read
// its head is another shape, and is decided again.
func headlessShape(endpoint *routersession.Endpoint) string {
	if endpoint == nil {
		return ""
	}
	base := "addons-only"
	if endpoint.ServesBaseCollection() {
		base = "base"
	}
	methods := slices.Sorted(maps.Keys(endpoint.Methods))
	siblings := make([]string, 0, len(endpoint.Siblings()))
	for _, sibling := range endpoint.Siblings() {
		if sibling != nil {
			siblings = append(siblings, sibling.NetworkAddress)
		}
	}
	slices.Sort(siblings)
	return base + "|" + strings.Join(sortedAddons(endpoint), ",") + "|" + endpoint.InternalPath + "|" + strings.Join(methods, ",") + "|" + strings.Join(siblings, ",") + "|" + strconv.Itoa(endpoint.EntryPosition())
}

func (m *EndpointMonitor) startTrackerWithRetry(tracker chaintracker.IChainTracker, trackerCtx context.Context, endpointURL string) {
	for attempt := 0; ; attempt++ {
		m.setTrackerState(endpointURL, EndpointChainTrackerStarting, nil)

		err := tracker.StartAndServe(trackerCtx)
		if err == nil {
			m.setTrackerState(endpointURL, EndpointChainTrackerPolling, nil)
			return
		}

		select {
		case <-trackerCtx.Done():
			m.setTrackerState(endpointURL, EndpointChainTrackerStopped, nil)
			return
		default:
		}

		retryDelay := m.trackerStartRetryDelayAfter(attempt, err)
		m.setTrackerState(endpointURL, EndpointChainTrackerRetryingStart, err)
		attrs := []utils.Attribute{
			utils.LogAttr("endpoint", metrics.NodeLogName("", endpointURL)),
			utils.LogAttr("chainID", m.chainID),
			utils.LogAttr("attempt", attempt+1),
			utils.LogAttr("retryDelay", retryDelay),
		}
		// A start that fails for want of a gRPC method definition repeats for as long as the url is
		// held for it (MAG-5134): the url's height is unknown, not the url down. It is logged once,
		// on the first failed attempt; later ones are debug.
		if attempt > 0 && errors.Is(err, routersession.ErrNoMethodDescriptor) {
			utils.FormatDebug("ChainTracker startup failed; retrying", append(attrs, utils.LogAttr("error", metrics.NodeError(err, "", endpointURL).Error()))...)
		} else {
			utils.FormatWarning("ChainTracker startup failed; retrying", metrics.NodeError(err, "", endpointURL), attrs...)
		}

		timer := time.NewTimer(retryDelay)
		select {
		case <-trackerCtx.Done():
			timer.Stop()
			m.setTrackerState(endpointURL, EndpointChainTrackerStopped, nil)
			return
		case <-timer.C:
		}
	}
}

// resolveHashPolling decides whether this monitor's trackers do block-hash work, and records
// WHY. Two independent causes disable it and they must stay distinguishable (see
// HashPollingReason): a spec that cannot serve hashes at all, and the operator's flag.
//
// The spec reason wins when both apply. It is the immutable one — turning the flag on would
// not give a Canton-shaped chain hashes — so reporting it is what stops an operator chasing
// a flag that cannot help.
func (m *EndpointMonitor) resolveHashPolling(enableForkDetection bool) HashPollingReason {
	if m.specRequiresHeadOnly() {
		return HashPollingOffSpecUnsupported
	}
	if !enableForkDetection {
		return HashPollingOffOperatorChoice
	}
	return HashPollingOn
}

// HashPollingMode reports why block-hash polling is or is not running for this chain. Read
// by /debug/endpoint-state; the value is fixed at construction.
func (m *EndpointMonitor) HashPollingMode() HashPollingReason {
	return m.hashPolling
}

// specRequiresHeadOnly reports whether this chain can ONLY be tracked by head: it exposes a
// current block/offset (GET_BLOCKNUM) but has no usable "fetch block N" (GET_BLOCK_BY_NUM).
// Canton is the case that forced this (MAG-2218) — its Ledger API reads are party-scoped and
// not addressable by block number, so a generic per-block fetch cannot be expressed.
//
// Deliberately keyed on the directives the spec actually declares rather than on a chain
// allowlist, and it mirrors the graceful degradation resolveTipApiNames already does for the
// same tag. A chain declaring both tags returns false here — as of MAG-2218 every shipped spec
// declares both — which is why this is only HALF the decision: such a chain still ends up
// head-only unless the operator turns fork detection on. See resolveHashPolling.
func (m *EndpointMonitor) specRequiresHeadOnly() bool {
	if m.chainParser == nil {
		return false
	}
	// GetParsingByTag returns (val.Parsing, _, true) straight from the map, so a tag present
	// with a nil directive yields ok==true and an unusable parsing. Treat that as absent on
	// both tags — the same `ok && parsing != nil` guard resolveTipApiNames uses. Checking only
	// ok would let a malformed GET_BLOCK_BY_NUM entry keep a head-only chain in the hash-
	// fetching path, which is the exact failure this mode exists to avoid.
	latest, _, hasLatest := m.chainParser.GetParsingByTag(spectypes.FUNCTION_TAG_GET_BLOCKNUM)
	if !hasLatest || latest == nil {
		// No way to read the head either — not a head-only chain, just an unusable one.
		// Leave the existing failure path to report it.
		return false
	}
	byNum, _, hasByNum := m.chainParser.GetParsingByTag(spectypes.FUNCTION_TAG_GET_BLOCK_BY_NUM)
	return !hasByNum || byNum == nil
}

// trackerStartRetryDelayAfter is the wait before the next start attempt: the ladder below,
// floored with the hold-off a rate-limited first fetch applied. The tracker hands that hold-off
// back as the start error's Retry-After (chaintracker.fetchInitDataWithRetry) rather than
// sleeping it out inside StartAndServe, so the wait happens HERE, with the tracker in
// retrying_start and the 429 as its last error for the whole of it — where
// /debug/endpoint-state and PollNow read it. A hold-off never shortens the ladder (MAG-4165).
func (m *EndpointMonitor) trackerStartRetryDelayAfter(attempt int, err error) time.Duration {
	delay := m.trackerStartRetryDelay(attempt)
	if heldFor, ok := common.RetryAfterFrom(err); ok && heldFor > delay {
		return heldFor
	}
	return delay
}

func (m *EndpointMonitor) trackerStartRetryDelay(attempt int) time.Duration {
	delay := m.averageBlockTime
	if delay < m.retryMinDelay {
		delay = m.retryMinDelay
	}
	// Delay caps the floored block time at retryMaxDelay too, before any doubling.
	delay = backoff.Delay(attempt, backoff.Config{Initial: delay, Max: m.retryMaxDelay, Multiplier: 2})

	jitterRange := delay / trackerStartRetryJitterDiv
	if jitterRange <= 0 {
		return delay
	}
	return delay + time.Duration(time.Now().UnixNano()%int64(jitterRange))
}

func (m *EndpointMonitor) setTrackerState(endpointURL string, state EndpointChainTrackerState, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Drop the write if the tracker has been removed. Without this, late writes from
	// the retry goroutine or chaintracker callbacks can re-introduce a state entry
	// (causing GetTrackerState to report a live state for an absent tracker, and
	// growing trackerStates monotonically as endpoints churn).
	if _, ok := m.trackers[endpointURL]; !ok {
		return
	}

	m.trackerStates[endpointURL] = state
	if err != nil {
		m.trackerLastErrors[endpointURL] = err.Error()
		return
	}
	if state == EndpointChainTrackerPolling || state == EndpointChainTrackerNoBlockYet {
		delete(m.trackerLastErrors, endpointURL)
	}
}

// GetTracker returns the ChainTracker for an endpoint if it exists.
func (m *EndpointMonitor) GetTracker(endpointURL string) (chaintracker.IChainTracker, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	tracker, exists := m.trackers[endpointURL]
	return tracker, exists
}

func (m *EndpointMonitor) GetTrackerState(endpointURL string) (state EndpointChainTrackerState, lastError string, exists bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if _, exists = m.trackers[endpointURL]; !exists {
		if state = m.trackerStates[endpointURL]; state != "" {
			return state, m.trackerLastErrors[endpointURL], false
		}
		return EndpointChainTrackerMissing, "", false
	}
	state = m.trackerStates[endpointURL]
	if state == "" {
		state = EndpointChainTrackerNoBlockYet
	}
	return state, m.trackerLastErrors[endpointURL], true
}

// GetLatestBlockNum returns the latest block number for an endpoint.
// Returns 0 if no tracker exists for the endpoint.
func (m *EndpointMonitor) GetLatestBlockNum(endpointURL string) int64 {
	m.mu.RLock()
	tracker, exists := m.trackers[endpointURL]
	m.mu.RUnlock()

	if !exists {
		return 0
	}

	return tracker.GetAtomicLatestBlockNum()
}

// ResetAllLatestBlocks clears BOTH per-endpoint tip sources so the next consistency
// pre-validation skips the lag check until the poll loop repopulates them. Used by
// /debug/reset-scores to clear per-endpoint chain-tracker pollution without restarting
// the tracker goroutines. Returns the number of trackers that were reset.
//
// ResetLatestBlock alone only zeroes the tracker's poll atomic; the consistency reader
// prefers the shared endpointtip store over that atomic (endpointTipPreferStore
// in rpcsmartrouter). Leaving the store populated would resurrect the pre-reset block —
// a stale value the atomic's 0 was meant to override — so the check would keep gating
// against exactly the value the reset asked to discard, defeating ResetLatestBlock's
// "consistency sees <= 0 and skips" contract until the next poll happens to overwrite it.
// We Remove the store entry (not Set 0): the store ignores non-positive writes and its
// block-monotonic guard cannot represent "cleared", so removal is the only way to zero it.
// endpointtip's lock is a leaf that never calls back into the monitor, so taking it under
// m.mu (read) introduces no lock-order inversion — same idiom as RemoveTracker/Stop.
func (m *EndpointMonitor) ResetAllLatestBlocks() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	count := 0
	for url, t := range m.trackers {
		t.ResetLatestBlock()
		endpointtip.Default().Remove(m.tipKey(url))
		count++
	}
	return count
}

// ResetAllBackoff clears the failure backoff on every registered tracker so each endpoint returns
// to its base poll cadence, without restarting the poll goroutines. Debug recovery for
// /debug/reset-probe-backoff (MAG-2395): probe back-off is otherwise unreachable by any reset, so a
// provider that failed before a reset keeps its stretched schedule (up to BACKOFF_MAX_TIME) after
// it. Returns the number of trackers signalled. Same RLock idiom as ResetAllLatestBlocks.
func (m *EndpointMonitor) ResetAllBackoff() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	count := 0
	for _, t := range m.trackers {
		t.ResetBackoff()
		count++
	}
	return count
}

// BackoffSnapshot returns the current dedicated-poll interval per endpoint URL, so
// /debug/endpoint-state can surface the live backoff as PollIntervalMs — base cadence when healthy,
// exponentialBackoff-stretched when failing (MAG-2395). Read-only telemetry.
func (m *EndpointMonitor) BackoffSnapshot() map[string]time.Duration {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]time.Duration, len(m.trackers))
	for url, t := range m.trackers {
		out[url] = t.CurrentPollInterval()
	}
	return out
}

// PollNow forces ONE endpoint's ChainTracker to run its dedicated poll immediately and returns
// that endpoint's observation record once the poll's result has been written (MAG-2649, behind
// /debug/poll-now). It exists so a test can set a provider's state, trigger the poll, and read the
// result — instead of waiting out the per-endpoint cadence (avgBlockTime/divisor).
//
// polled reports whether THE RETURNED OBSERVATION IS THIS POLL'S. It is the caller's licence to
// trust the record, and it separates outcomes that must never be conflated:
//   - polled=true with a non-nil err — a real poll reached (or tried to reach) upstream and
//     failed. The observation records that failure, exactly as a timer-driven failure would:
//     ConsecutivePollFailures incremented, LastSuccessfulPoll untouched.
//   - polled=false — the observation predates this call and says nothing about now. Either no poll
//     happened at all (no tracker for this URL, the tracker is still starting/retrying its init, or
//     it is a non-polling dummy), or one was started and outlived the caller's budget. err
//     distinguishes them; both mean the same thing about the record.
//
// That second case is why polled is phrased around the RECORD rather than around the cycle. A poll
// whose result was not awaited did run — it finishes and writes on its own — but this call cannot
// say what it wrote, and the record available now is the one from before it. Reporting that as
// polled=true would hand a harness a pre-poll block and a pre-poll failure streak while telling it
// both were fresh, which is precisely the confusion this endpoint exists to remove.
//
// The tracker's poll goroutine takes m.mu during a block-advancing cycle (newLatestCallback →
// setTrackerState), so the lock is released BEFORE the trigger — holding it across the wait would
// deadlock the monitor against its own poll loop the first time a poll observed a new block.
func (m *EndpointMonitor) PollNow(ctx context.Context, endpointURL string) (observation EndpointObservation, polled bool, err error) {
	// The trigger itself — tracker lookup, the delivery grace for a tracker that is not yet
	// Polling, and the sentinel classification — is triggerPoll, shared with the idle wake
	// burst. This wrapper adds what the debug caller needs: the record, and a diagnostic error
	// naming the tracker's lifecycle state when no poll can be vouched for.
	ran, pollErr := m.triggerPoll(ctx, endpointURL, false)
	if errors.Is(pollErr, errNoTrackerForEndpoint) {
		return EndpointObservation{}, false, utils.FormatError("poll-now: no ChainTracker for endpoint", nil,
			utils.LogAttr("endpoint", metrics.NodeLogName("", endpointURL)),
			utils.LogAttr("chainID", m.chainID),
		)
	}
	// Report the record either way: on a failed poll it carries the failure the caller came to
	// observe, and otherwise it is the prior state, flagged as such by polled=false.
	observation, _ = m.GetObservation(endpointURL)

	// Three ways to end up holding a record this call cannot vouch for. Undelivered/unsupported mean
	// no cycle ran; not-awaited means one is running but wrote after we read. All three must report
	// polled=false — the caller's question is "may I trust this record", not "did a goroutine move".
	// Name the tracker's lifecycle state in the error: "retrying_start" is a diagnosis, a bare
	// timeout is not.
	if !ran {
		// Read the state HERE, not before the attempt: what matters to whoever is diagnosing is the
		// tracker's state at the moment the attempt gave out.
		state, _, _ := m.GetTrackerState(endpointURL)
		message := "poll-now: no poll ran"
		if errors.Is(pollErr, chaintracker.ErrorPollNowResultNotAwaited) {
			// Distinct message because the operator response is distinct: nothing is wrong with the
			// tracker, the budget was too short for this upstream.
			message = "poll-now: a poll is running but its result was not awaited; the record below predates it"
		}
		return observation, false, utils.FormatError(message, metrics.NodeError(pollErr, "", endpointURL),
			utils.LogAttr("endpoint", metrics.NodeLogName("", endpointURL)),
			utils.LogAttr("chainID", m.chainID),
			utils.LogAttr("trackerState", string(state)),
		)
	}
	return observation, true, pollErr
}

// RemoveTracker removes and stops a ChainTracker for an endpoint.
// It cancels the tracker's context first, which signals the goroutine to exit cleanly.
func (m *EndpointMonitor) RemoveTracker(endpointURL string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	// A url that was never tracked (see untracked) has only its entry and its state to drop.
	if _, untracked := m.untracked[endpointURL]; untracked {
		delete(m.untracked, endpointURL)
		delete(m.trackerStates, endpointURL)
		utils.FormatInfo("forgot endpoint that had no ChainTracker by design",
			utils.LogAttr("endpoint", metrics.NodeLogName("", endpointURL)),
			utils.LogAttr("chainID", m.chainID),
		)
		return
	}

	// Cancel the tracker's context first - this signals the goroutine to exit
	if cancel, exists := m.cancelFuncs[endpointURL]; exists {
		cancel()
		delete(m.cancelFuncs, endpointURL)
	}

	// Remove from maps. Deleting the trackerStates entry (rather than writing
	// EndpointChainTrackerStopped) keeps the map bounded as endpoints churn —
	// GetTrackerState already returns EndpointChainTrackerMissing for absent
	// entries, so the Stopped sentinel was redundant.
	delete(m.trackers, endpointURL)
	delete(m.fetchers, endpointURL)
	delete(m.trackerLastErrors, endpointURL)
	delete(m.trackerStates, endpointURL)

	// Drop the observation record too, so it stays bounded as endpoints churn. Clearing
	// the generation also disarms any in-flight poll callback from this instance: the URL
	// now has no live generation, so a late recordPollObservation cannot recreate the
	// record we just deleted.
	m.obsMu.Lock()
	delete(m.observations, endpointURL)
	delete(m.generations, endpointURL)
	delete(m.lastPublished, endpointURL)
	m.obsMu.Unlock()

	// Drop this endpoint's tip from the shared store too, so a removed endpoint leaves no
	// stale entry in the process-global map.
	endpointtip.Default().Remove(m.tipKey(endpointURL))

	utils.FormatDebug("stopped and removed ChainTracker for endpoint",
		utils.LogAttr("endpoint", metrics.NodeLogName("", endpointURL)),
		utils.LogAttr("chainID", m.chainID),
	)
}

// ObservationGeneration returns the live observation generation for an endpoint URL and
// whether one is active. The relay-harvest path (MAG-2159) captures this after ensuring
// the tracker and passes it to RecordRelayObservation, so a relay from a removed/replaced
// tracker is rejected by the generation gate. Returns (0, false) for an unknown URL.
func (m *EndpointMonitor) ObservationGeneration(endpointURL string) (uint64, bool) {
	m.obsMu.RLock()
	defer m.obsMu.RUnlock()
	gen, ok := m.generations[endpointURL]
	return gen, ok
}

// PollInterval is how long each tracker of this monitor waits between two polls of its endpoint
// while they succeed: the chain's block time over the poll divisor, capped at
// chaintracker.BACKOFF_MAX_TIME the way the tracker's scheduler caps it
// (chaintracker.HealthyPollInterval). So a 10-minute chain polls every minute, not every 5.
// Failures back off from it, and the traffic gate may skip polls (WorstCaseGapBetweenPolls).
func (m *EndpointMonitor) PollInterval() time.Duration {
	if m == nil {
		return 0
	}
	return chaintracker.HealthyPollInterval(m.flatPollInterval)
}

// GateWindow is how old a relay's or another pod's reading may be and still replace a poll.
func (m *EndpointMonitor) GateWindow() time.Duration {
	if m == nil {
		return 0
	}
	return m.relayGateFreshness
}

// WorstCaseGapBetweenPolls is the longest a tracker of this monitor can go between two real polls
// while they succeed. The traffic gate skips a poll while a relay or another pod's poll keeps the
// endpoint's tip fresh, up to chaintracker.DefaultMaxRelaySkipsBeforePoll in a row, so the next
// real poll can come that many PollIntervals plus one after the last.
//
// It does not shrink to one gate window (GateWindow) after the last relay, where the relay half of
// the gate stops skipping. A skip on another pod's poll (MAG-2981) writes nothing on this pod, and a
// relay writes the url's series only for the provider it went through, so for a url two providers
// share, only the skip budget bounds the gap between this pod's writes.
func (m *EndpointMonitor) WorstCaseGapBetweenPolls() time.Duration {
	if m == nil {
		return 0
	}
	return worstCaseGapBetweenPolls(m.PollInterval())
}

// GetAllEndpoints returns every endpoint URL this monitor knows: those with an active
// ChainTracker, and those it holds as not tracked by design (see untracked). The second
// kind is listed so the callers that drop a url which left the config (RemoveTracker)
// drop it too.
func (m *EndpointMonitor) GetAllEndpoints() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	urls := make([]string, 0, len(m.trackers)+len(m.untracked))
	urls = slices.AppendSeq(urls, maps.Keys(m.trackers))
	return slices.AppendSeq(urls, maps.Keys(m.untracked))
}

// GetEndpointCount returns the number of active ChainTrackers.
func (m *EndpointMonitor) GetEndpointCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.trackers)
}

// Stop stops all ChainTrackers and cleans up resources.
// It cancels all individual tracker contexts first, then the parent context.
func (m *EndpointMonitor) Stop() {
	m.mu.Lock()
	defer m.mu.Unlock()

	trackerCount := len(m.trackers)

	// Cancel all individual tracker contexts first
	for url, cancel := range m.cancelFuncs {
		cancel()
		delete(m.cancelFuncs, url)
	}

	// Then cancel parent context (redundant but ensures cleanup)
	m.cancel()

	// Clear maps
	m.trackers = make(map[string]chaintracker.IChainTracker)
	m.fetchers = make(map[string]*EndpointPoller)
	m.cancelFuncs = make(map[string]context.CancelFunc)
	m.trackerStates = make(map[string]EndpointChainTrackerState)
	m.trackerLastErrors = make(map[string]string)
	m.untracked = make(map[string]map[string]struct{})

	// Mark stopped and clear observation state. stopped is sticky: recordPollObservation
	// and RecordRelayObservation both bail when it is set, so an in-flight poll that
	// completes after Stop cannot resurrect an observation.
	m.obsMu.Lock()
	m.stopped = true
	// Drop this chain's tips from the shared store before clearing the local maps, so a
	// stopped monitor leaves no stale entries behind in the process-global store.
	for url := range m.observations {
		endpointtip.Default().Remove(m.tipKey(url))
	}
	m.observations = make(map[string]EndpointObservation)
	m.generations = make(map[string]uint64)
	m.lastPublished = make(map[string]time.Time)
	m.obsMu.Unlock()

	utils.FormatInfo("stopped EndpointMonitor",
		utils.LogAttr("chainID", m.chainID),
		utils.LogAttr("trackersStopped", trackerCount),
	)
}
