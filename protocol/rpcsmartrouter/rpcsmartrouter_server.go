package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainstate"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointstate"
	"github.com/magma-Devs/smart-router/protocol/endpointtip"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/internal/chainqueries"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/performance"
	"github.com/magma-Devs/smart-router/protocol/probing"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/relaypolicy"
	"github.com/magma-Devs/smart-router/protocol/relayprotocol"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/protocol/tracing"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/version"

	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/spf13/viper"
	"google.golang.org/grpc/codes"
	grpcmetadata "google.golang.org/grpc/metadata"
)

const (
	// maximum number of retries to send due to the ticker, if we didn't get a response after 10 different attempts then just wait.
	MaximumNumberOfTickerRelayRetries = 10
	MaxRelayRetries                   = 6
	SendRelayAttempts                 = 3
	initRelaysDappId                  = "-init-"
	initRelaysSmartRouterIp           = ""

	PairingInitializationTimeout = 30 * time.Second
	PairingCheckInterval         = 1 * time.Second
	RelayRetryBackoffDuration    = 2 * time.Millisecond

	// internalRelayTryTimeout bounds ONE try of a relay the ROUTER sends for itself — the startup
	// check and the recurring health monitor. It never applies to a customer request.
	//
	// Not to be confused with the endpoint prober (ProbeLoopInterval, runProbeLoop), which is a
	// separate mechanism with its own cadence; this is the timeout for the crafted GET_BLOCKNUM relay
	// that sendCraftedRelays sends through the ordinary relay path.
	//
	// These relays ask a single question — "is this endpoint answering?" — so they have no business
	// waiting a client-sized budget. They used to be bounded by the attempt WINDOW (about a second),
	// because the window and the attempt lifetime were the same value. Separating those two clocks
	// left them inheriting the request budget instead: 30s per try, and sendCraftedRelays runs up to
	// MaxRelayRetries of them, so one hung endpoint could hold a health cycle for three minutes.
	//
	// Deliberately more generous than the window it replaces, so a slow chain's boot check is not cut
	// shorter than before, and deliberately far below the 30s budget. Fixed rather than configurable:
	// the right value does not vary by deployment, and a setting here is one more thing to
	// misconfigure on a path no customer request touches.
	internalRelayTryTimeout = 5 * time.Second
)

// implements Relay Sender interfaced and uses an ChainListener to get it called
type RPCSmartRouterServer struct {
	// relayErrors is the router's own count of node and protocol errors for GET
	// /debug/relay-errors (MAG-4718), shared by every endpoint of the router. Nil records nothing.
	relayErrors *relaycore.RelayErrorTally
	// warnedUnavailableExtensions holds the extension names already logged as "requested but no
	// node offers it", so the WARN fires once per extension per endpoint rather than per request.
	warnedUnavailableExtensions sync.Map

	// serveCtx is the context ServeRPCRequests runs under: it ends with the router. A read's
	// deciding attempt, detached from the read (decidingAttemptContext), ends with it.
	serveCtx context.Context
	// decidingSlots holds, per provider, the one read's deciding attempt that may run on after its
	// read at a time.
	decidingSlots decidingAttemptSlots

	chainParser          chainlib.ChainParser
	chainState           *chainstate.ChainState // MAG-2160 (Topic C): per-chain consensus tip — replaces the global ChainTracker, the estimator, and the atomic
	sessionManager       *routersession.SessionManager
	listenEndpoint       *routersession.RPCEndpoint
	rpcSmartRouterLogs   *metrics.RPCLogs
	cache                performance.CacheBackend
	consistencyConfig    *relaycore.ConsistencyValidationConfig // Configuration for consistency validation
	sharedState          bool                                   // using the cache backend to sync the latest seen block
	relaysMonitor        *metrics.RelaysMonitor
	debugRelays          bool
	chainListener        chainlib.ChainListener
	initialized          atomic.Bool
	enableSelectionStats bool // feature flag to enable selection stats header

	// openRelays counts the client relays in SendParsedRelay, for router_shutdown.
	openRelays atomic.Int64

	// Optional read-only secondary cache tier (docs/SECONDARY-CACHE.md);
	// nil when unconfigured. Typed as the narrow CacheReader so SetEntry/Flush are
	// compile-time errors — read-only is structural, not conventional.
	secondaryCache        performance.CacheReader
	secondaryCacheTimeout time.Duration

	// Largest reply body tryCacheWriteResolved writes (--cache-max-entry-bytes); 0 = no cap.
	cacheMaxEntryBytes int64
	// Share of a block an answer filed under the newest block is kept for
	// (--cache-latest-block-share); 0 = the chain's short lifetime.
	cacheLatestBlockShare float64
	// True with --additional-cache-metrics: the server records what the cache step decided for each
	// request (cache_decisions.go). Set with cacheFlights and holdReplay by setAdditionalCacheMetrics.
	additionalCacheMetrics bool
	// The client requests that missed the primary cache and have not ended, by cache key
	// (smartrouter_cache_misses_in_flight_total). Nil, as it is without --additional-cache-metrics,
	// tracks nothing.
	cacheFlights *cacheFlights
	// What a longer hold on answers about the newest block would do (hold_replay.go,
	// smartrouter_cache_hold_replay_total). Nil without --additional-cache-metrics.
	holdReplay *holdReplay
	// The provider calls other requests for the same cache key may wait on (--inflight-merge,
	// inflight_merge.go). Nil, as it is with the merge off, merges nothing.
	inflightMerge *inflightMerge

	// Read-your-writes pins (MAG-4032, --read-your-writes-window). Nil — off — unless this
	// listener is JSON-RPC and the window is positive.
	readYourWrites *readYourWrites

	// Per-endpoint ChainTracker manager for continuous block polling
	endpointChainTrackerManager *endpointstate.EndpointMonitor

	// Direct WS subscription manager (nil if not configured); retained so
	// graceful shutdown can call Close() to drain upstream WS pools.
	wsSubscriptionManager chainlib.WSSubscriptionManager

	// gRPC streaming subscription manager (nil if not configured)
	grpcSubscriptionManager *DirectGRPCSubscriptionManager

	// Endpoint-scoped metrics manager (new spec)
	smartRouterEndpointMetrics *metrics.SmartRouterMetricsManager

	// Per-method cross-validation policy resolver (nil/empty => header-driven CV only).
	crossValidationResolver *CrossValidationPolicyResolver
	// crossValidationGroupSizes is each provider group's size at startup, the layout the SPOF warning in
	// validateCrossValidationStartup reads. The dispatcher derives a request's under-staffed groups from
	// it with the warning's own groupsBelowThreshold and the request's threshold. At a policy's own
	// threshold those are the groups the warning names; a caller that raises the threshold can make
	// more groups under-staffed for its request (MAG-3993).
	//
	// Nil without cross-validation policies, deliberately: the early stop covers only fleets the
	// SPOF warning has been able to name. Header-driven cross-validation on a router with no
	// policies sees no under-staffed group, so a quiet provider still counts as able to complete
	// the quorum and the request keeps the full-budget wait; it stops at the window only when no
	// provider in flight could complete a quorum at all, which cannot change the outcome.
	// Written once in ServeRPCRequests before the listener starts; read-only after that.
	crossValidationGroupSizes map[string]int
	// configuredPrimaryGroups is how many primaries the operator configured for this endpoint, by group,
	// whether or not they have passed their verification: the session manager holds only the ones that
	// have. The capacity guard counts a configured primary it does not hold as able to take any
	// request, so that a primary down since startup never makes a refusal read as the caller's
	// (validateCrossValidationCapacity, MAG-6223). Set for every endpoint, with or without
	// cross-validation policies. Written once in ServeRPCRequests before the listener starts; read-only
	// after that.
	configuredPrimaryGroups map[string]int

	// probeStats holds the most-recent runProbeLoop cycle telemetry for /debug/probe-loop
	// (MAG-2202 endpoint 4). Written off the data plane by runProbeCycle; read by the debug handler.
	probeStats probeLoopStats

	// headStall is the head-stalled step's state (MAG-3986): which urls hold head-stalled, read by
	// onTipObservation on every tip vote, and which stuck endpoints never-empty is keeping.
	headStall headStallState
	// unverifiedVoters is the urls verification holds out of rotation, which do not vote on the
	// chain tip (MAG-5134), cached per pairing generation.
	unverifiedVoters unverifiedVoters
	// urlOutSeen is what the probe loop's last cycle saw of the urls out of rotation (MAG-5244,
	// url_out_of_rotation.go). Touched only by the probe loop.
	urlOutSeen urlOutSeen
	// configuredRoutes is the routes this listener's node urls are configured to serve, whose urls
	// the probe loop counts (MAG-6837, route_urls.go). Set before ServeRPCRequests, read-only after.
	configuredRoutes map[routeKey]configuredRoute
	// refusals is the refusal path (MAG-6269, refusal_path.go): a url that refuses the router is
	// probed at once and leaves rotation when the probe is refused too. Nil — off — on a server
	// ServeRPCRequests did not start, as in tests that build one by hand.
	refusals *refusalPath
	// checkRefusals carries the refusals the listener's verification passes meet to refusals,
	// the boot pass's held until ServeRPCRequests builds it (check_refusals.go). Nil on a server
	// built by hand.
	checkRefusals *checkRefusalSink

	// Cached API names of the two tip-defining spec methods (GET_BLOCKNUM / GET_BLOCK_BY_NUM), resolved
	// once on the first relay via tipApiNamesOnce. tipBlockFromRelay runs on every successful relay;
	// resolving the tag→ApiName mapping per call took the shared chainParser RWLock twice
	// (GetParsingByTag) on the hot path. The mapping is immutable after parser construction, so the
	// first relay resolves it and the rest do lock-free string compares. Empty string = tag not
	// configured for this chain (never a tip).
	tipApiNamesOnce      sync.Once
	getBlockNumApiName   string
	getBlockByNumApiName string
}

func (rpcss *RPCSmartRouterServer) ServeRPCRequests(
	ctx context.Context,
	listenEndpoint *routersession.RPCEndpoint,
	chainParser chainlib.ChainParser,
	sessionManager *routersession.SessionManager,
	configuredProviderGroups map[string][]string,
	cache performance.CacheBackend,
	secondaryCache performance.CacheReader,
	secondaryCacheTimeout time.Duration,
	cacheMaxEntryBytes int64,
	additionalCacheMetrics bool,
	rpcSmartRouterLogs *metrics.RPCLogs,
	relaysMonitor *metrics.RelaysMonitor,
	cmdFlags common.CmdFlags,
	sharedState bool,
	wsSubscriptionManager chainlib.WSSubscriptionManager,
	smartRouterEndpointMetrics *metrics.SmartRouterMetricsManager,
) (err error) {
	rpcss.serveCtx = ctx
	rpcss.sessionManager = sessionManager
	rpcss.listenEndpoint = listenEndpoint
	rpcss.cache = cache
	rpcss.secondaryCache = secondaryCache
	rpcss.secondaryCacheTimeout = secondaryCacheTimeout
	rpcss.cacheMaxEntryBytes = cacheMaxEntryBytes
	rpcss.cacheLatestBlockShare = cmdFlags.CacheLatestBlockShare
	rpcss.setAdditionalCacheMetrics(additionalCacheMetrics)
	rpcss.setInflightMerge(cmdFlags.InflightMerge, cmdFlags.InflightMergeWait)
	if listenEndpoint.ApiInterface == spectypes.APIInterfaceJsonRPC {
		rpcss.readYourWrites = newReadYourWrites(cmdFlags.ReadYourWritesWindow)
	}
	rpcss.rpcSmartRouterLogs = rpcSmartRouterLogs
	rpcss.chainParser = chainParser
	rpcss.sharedState = sharedState
	rpcss.setWSSubscriptionManager(wsSubscriptionManager)
	rpcss.debugRelays = cmdFlags.DebugRelays
	rpcss.enableSelectionStats = cmdFlags.EnableSelectionStats

	// Load optional per-method cross-validation policies (empty => header-driven CV only, fully
	// backwards compatible). Fail fast on invalid config.
	cvConfig, cvErr := ParseCrossValidationConfig(viper.GetViper())
	if cvErr != nil {
		return cvErr
	}
	cvResolver, cvErr := NewCrossValidationPolicyResolver(cvConfig)
	if cvErr != nil {
		return cvErr
	}
	rpcss.crossValidationResolver = cvResolver
	// Resolve any max-participants: primary/all sentinel (MAG-2783) against this endpoint's actual
	// provider counts before anything reads it — the boot-time advisory right below included.
	// configuredProviderGroups is the same configured-primaries layout that advisory already counts
	// from; backups are otherwise invisible to cross-validation entirely (BackupProviderCount).
	primaryCount := 0
	for _, group := range configuredProviderGroups {
		primaryCount += len(group)
	}
	cvResolver.SetParticipantCounts(primaryCount, primaryCount+sessionManager.BackupProviderCount())
	// The capacity guard counts a configured primary that has not passed its verification yet as able to
	// take any request, when it tells the caller's refusal from the fleet's (MAG-6223).
	rpcss.configuredPrimaryGroups = groupSizesOf(configuredProviderGroups)
	// A provider whose node urls' methods lists keep a method off is left out of "primary"/"all" for
	// that method, as the request-time guard leaves it out of the method's candidates (MAG-5857).
	cvResolver.SetMethodGaps(sessionManager.ProvidersLackingURLForMethod)
	// Scoped to this endpoint: a policy for another chain or interface is not this endpoint's to check or
	// to report (MAG-3604).
	if len(cvResolver.PolicyRefs(listenEndpoint.ChainID, listenEndpoint.ApiInterface)) > 0 {
		// The session manager holds only the primaries that passed boot verification, so the configured
		// layout comes from the caller: judging the policy by the verified ones turned one node that was
		// down at boot into an exit (MAG-3751).
		advisory, cvStartupErr := validateCrossValidationFleet(cvResolver, chainParser, listenEndpoint.ChainID, listenEndpoint.ApiInterface, configuredProviderGroups, sessionManager.ProviderGroupAssignments())
		if cvStartupErr != nil {
			return cvStartupErr
		}
		advisory.log()
		// The advisory judges the base collection; each add-on and extension the primaries serve is a
		// route of its own, counted by the request-time guard's rule (MAG-5857).
		for _, shortfall := range crossValidationRouteShortfalls(cvResolver, listenEndpoint.ChainID, listenEndpoint.ApiInterface, sessionManager.ServedCollections(),
			func(method, addon string, extensions []string) (map[string]int, int) {
				return sessionManager.GroupCountsForRequest(addon, extensions, method, ctx), sessionManager.BackupCountForRequest(addon, extensions, method, ctx)
			}) {
			shortfall.log(listenEndpoint.ChainID, listenEndpoint.ApiInterface)
		}
		// Recorded only here, beside the SPOF warning, so the attempt-window stop (MAG-3993) is
		// scoped to policy-driven cross-validation; see the field comment for the header-only case.
		// The configured layout, as the SPOF warning reads it: a group is under-staffed by its
		// configuration, not because one of its primaries was down at boot.
		rpcss.crossValidationGroupSizes = groupSizesOf(configuredProviderGroups)
	}

	// Initialize consistency validation config from chain spec values. The finalization distance
	// bounds cache-write finalization, not endpoint staleness — see NewConsistencyValidationConfig.
	blockLagForQosSync, averageBlockTime, _, _ := chainParser.ChainBlockStats()
	rpcss.consistencyConfig = relaycore.NewConsistencyValidationConfig(
		blockLagForQosSync,
		averageBlockTime,
		relaycore.ConsistencyBlockGapFactorOverride, // polling-relief: 0 = default x2
	)

	// Assign before creating the manager so that goroutines spawned by
	// initializeChainTrackers always observe the field on their first callback.
	rpcss.smartRouterEndpointMetrics = smartRouterEndpointMetrics

	// Floor the spec block time to the monitor's default ONCE, here, and feed the SAME value to both
	// ChainState and the EndpointMonitor below. They must agree: ChainState derives its freshness/TTL
	// window from this (DefaultConfig), the monitor derives its poll cadence from it. If ChainState saw
	// the raw 0 (→ 2s window) while the monitor floored to 12s (→ ~6s poll cadence), the consensus
	// window would be shorter than the poll interval and drop every observation as stale (sync scoring
	// disabled + getLatestBlock==0) on any chain whose spec omits average_block_time.
	effectiveBlockTime := averageBlockTime
	if effectiveBlockTime == 0 {
		effectiveBlockTime = endpointstate.DefaultAverageBlockTime
	}

	// Per-chain ChainState tip (MAG-2160 / Topic C). Constructed BEFORE the monitor so the
	// monitor's OnTipObservation hook can feed it. Phase 2 wires the writes (relay+poll
	// observations → SetLatestBlock) and the internal consensus recompute tick; the read sites
	// still use the legacy sources until phase 3.
	rpcss.chainState = rpcss.newChainState(effectiveBlockTime)

	// Topic E (MAG-2160 Finding 2 / F4): point the relay sync dimension at THIS chain+interface's
	// tip, so relay sync lag is measured against the agreed head rather than
	// max-block-across-providers (which one fast/lying reporter could inflate, dinging the whole pod).
	// The getter is installed on the per-interface CSM (NOT the shared per-chain optimizer, whose
	// single getter slot the last interface to start would overwrite — the F4 bug). It is read-only
	// toward the data plane.
	//
	// Topic C T1/D4: this read the CONSENSUS BASELINE until the single-reader decision. It now reads
	// the tip, which Recompute keeps inside [baseline, baseline+OutlierThreshold] — so a lone
	// reporter still cannot inflate it, but sync no longer goes blind on pods that never form a
	// majority (1-2 endpoints). The F5 "omit rather than fall back" contract is preserved against
	// the tip: no fresh tip → no sync update.
	if rpcss.sessionManager != nil {
		rpcss.sessionManager.SetConsensusBaselineGetter(func() (uint64, time.Time, bool) {
			block, at, fresh := rpcss.chainState.GetLatestBlockWithTime()
			if !fresh || block <= 0 {
				return 0, time.Time{}, false
			}
			return uint64(block), at, true
		})
	}

	// The refusal path (MAG-6269): a refused url is probed with the read its tracker polls with, and
	// its polls' refusals and answers reach it through OnPollOutcome below.
	rpcss.refusals = newRefusalPath(listenEndpoint.ChainID, listenEndpoint.ApiInterface, rpcss.smartRouterEndpointMetrics,
		rpcss.refusalProbe, rpcss.directRPCEndpoints, cmdFlags.RefusalEpisodeQuietWindow)
	// A probe in flight ends with the listener.
	rpcss.refusals.listenerCtx = ctx
	// The refusals the boot checks met, and from now on every verification pass's (MAG-6269).
	rpcss.checkRefusals.attach(rpcss.refusals)
	// A gRPC stream the node refused is a refusal of the router too (the WebSocket manager is
	// wired in setWSSubscriptionManager).
	rpcss.wireGRPCSubscriptionRefusals()

	// Initialize per-endpoint ChainTracker manager for continuous block polling
	rpcss.endpointChainTrackerManager = endpointstate.NewEndpointMonitor(ctx, endpointstate.EndpointChainTrackerConfig{
		ChainParser:      chainParser,
		ChainID:          listenEndpoint.ChainID,
		ApiInterface:     listenEndpoint.ApiInterface,
		AverageBlockTime: effectiveBlockTime,
		BlocksToSave:     endpointstate.DefaultBlocksToSave,
		// Block-hash polling / fork detection is OFF unless the operator turns it on. Read
		// straight from viper (flags are bound in the command's RunE) rather than through a
		// package global, so an embedded server with no flags set gets the same default.
		// The key is absent in that case and GetBool returns false, which IS the default.
		EnableForkDetection: viper.GetBool(endpointstate.EnableForkDetectionFlagName),
		// Dedicated-poll cadence, read from viper for the same reason as the flag above (an
		// embedded server with no flags bound gets 0, which IS the default). endpointstate
		// validates the value and reverts an out-of-range one.
		// GetFloat64, not GetInt: the divisor is fractional at the low end, and GetInt would
		// truncate 0.25 to 0 — which is the "unset" sentinel, so an operator asking for the
		// largest relief would silently receive the default instead.
		PollIntervalDivisor: viper.GetFloat64(endpointstate.PollDivisorFlagName),
		// How long a relay's or another pod's reading replaces a poll; absent is false, one block time.
		GateFullInterval: viper.GetBool(endpointstate.GateFullIntervalFlagName),
		// Idle mode (endpointstate/idle.go): pause this chain+interface's dedicated polls once it
		// has served no client relay for IdleAfter, optionally keeping a slow heartbeat. Both read
		// from viper for the same reason as the flags above; 0 (absent) is off, the default.
		IdleAfter:        viper.GetDuration(endpointstate.IdleAfterFlagName),
		IdlePollInterval: viper.GetDuration(endpointstate.IdlePollIntervalFlagName),
		// Parked backups (endpointstate/park.go): poll a backup nobody uses on a slow heartbeat.
		ParkBackupsAfter: viper.GetDuration(endpointstate.ParkBackupsAfterFlagName),
		ParkPollInterval: viper.GetDuration(endpointstate.ParkPollIntervalFlagName),
		// Feed every positive poll/relay block into the per-chain tip (cheap monotonic write)
		// and mirror the resulting guarded tip into the router-wide latest-block gauge (MAG-2629).
		OnTipObservation: rpcss.onTipObservation,
		// Every block a url answered this pod with, polls and relays, into the per-chain tip's
		// freshness and its bound on a sole voter's jump (MAG-5080).
		OnAnswer: rpcss.onEndpointAnswer,
		// The highest block an answer can hold and still count for the head-stall rule (MAG-6848).
		AnswerCeiling: rpcss.chainState.GetAnswerCeiling,
		// Each url's head on rpc_endpoint_url_latest_block, on every answered poll (MAG-4204).
		OnPollBlock: rpcss.onEndpointPollBlock,
		// Every poll's outcome, for the refusal path: a refused poll is a refusal, a clean one
		// answers the url's open refusals (MAG-6269).
		OnPollOutcome: rpcss.refusals.observePoll,
		// Fleet tracker gate (MAG-2981): with --shared-state AND a cache backend, pods share
		// their poll observations so an endpoint is polled about once per interval fleet-wide.
		// Gated on the same flag as the chain-level shared tip — it is the operator's "this
		// chain runs on several replicas behind one cache" signal, already set by the helm
		// chart when maxReplicas > 1. nil (single replica or no cache) leaves the gate off.
		PeerObservations: rpcss.peerObservationStore(),
		OnGateSkip: func(endpointURL, source string) {
			rpcss.smartRouterEndpointMetrics.RecordTrackerGateSkip(listenEndpoint.ChainID, listenEndpoint.ApiInterface, endpointURL, source)
		},
		OnGateError: func(endpointURL, op string) {
			rpcss.smartRouterEndpointMetrics.RecordTrackerGateError(listenEndpoint.ChainID, listenEndpoint.ApiInterface, endpointURL, op)
		},
		// Count the tracker's upstream requests by kind. This is the series that makes the
		// effect of --enable-fork-detection visible: rpc_endpoint_fetch_latest_{success,fails}
		// count EVENTS (new block detected / latest-block fetch failed), not requests, so
		// neither of them moves when request volume changes.
		// rpc_endpoint_internal_operations_total counts the same requests by outcome, and replaces
		// the tracker metric after a release of both (MAG-4563).
		OnTrackerRequest: func(endpointURL, kind string, err error) {
			rpcss.smartRouterEndpointMetrics.RecordTrackerRequest(listenEndpoint.ChainID, listenEndpoint.ApiInterface, endpointURL, kind)
			rpcss.smartRouterEndpointMetrics.RecordInternalOperation(listenEndpoint.ChainID, listenEndpoint.ApiInterface, endpointURL, kind, err)
		},
		// Each block-by-number fetch (fork detection's block hashes) and whether it got the hash:
		// rpc_endpoint_fetch_block_{success,fails}. A failed one fails the poll cycle without
		// reaching OnFetchError, which is the latest-block fetch's.
		OnBlockFetch: func(endpointURL string, success bool) {
			rpcss.smartRouterEndpointMetrics.RecordBlockFetch(listenEndpoint.ChainID, listenEndpoint.ApiInterface, endpointURL, false, success)
		},
		OnNewBlock: func(endpointURL string, fromBlock, toBlock int64) {
			utils.FormatTrace("endpoint ChainTracker detected new block",
				utils.LogAttr("endpoint", metrics.NodeLogName("", endpointURL)),
				utils.LogAttr("fromBlock", fromBlock),
				utils.LogAttr("toBlock", toBlock),
			)
			rpcss.smartRouterEndpointMetrics.RecordBlockFetch(listenEndpoint.ChainID, listenEndpoint.ApiInterface, endpointURL, true, true)
			rpcss.smartRouterEndpointMetrics.SetEndpointLatestBlock(listenEndpoint.ChainID, listenEndpoint.ApiInterface, endpointURL, toBlock)
		},
		OnFork: func(endpointURL string, blockNum int64) {
			utils.FormatWarning("endpoint ChainTracker detected fork", nil,
				utils.LogAttr("endpoint", metrics.NodeLogName("", endpointURL)),
				utils.LogAttr("blockNum", blockNum),
			)
		},
		OnFetchError: func(endpointURL string) {
			rpcss.smartRouterEndpointMetrics.RecordBlockFetch(listenEndpoint.ChainID, listenEndpoint.ApiInterface, endpointURL, true, false)
		},
	})
	// A url the monitor does not track by design has no polls: the refusal path never probes it,
	// and ends its part of an episode on the quiet window alone (MAG-6269).
	rpcss.refusals.setUntrackedByDesign(rpcss.endpointChainTrackerManager.IsUntrackedByDesign)
	if rpcss.sessionManager != nil && rpcss.endpointChainTrackerManager.ParkingEnabled() {
		rpcss.sessionManager.SetTipNotCurrent(rpcss.endpointChainTrackerManager.ReadingPredatesPark)
	}

	// Consensus recompute tick (MAG-2160 / Topic C): periodically pull all per-endpoint
	// observation snapshots and let ChainState recompute its strict-majority baseline +
	// realign down. Off the hot path (relays/polls only do the cheap SetLatestBlock write via
	// OnTipObservation). The snapshot is taken under the monitor lock and released before
	// Recompute touches the ChainState lock — the two locks never nest.
	// effectiveBlockTime, NOT the raw spec value: the recompute cadence must pace the same
	// observation stream the monitor produces (see the floor comment above).
	go rpcss.runChainStateConsensusLoop(ctx, effectiveBlockTime)

	// Proactive health prober (MAG-2160 / Topic D): on its own cadence, score EVERY direct-RPC
	// endpoint from stored telemetry + the consensus baseline (zero upstream calls), proactively
	// re-enable recovered endpoints, and feed one QoS sample per provider. It is the single source of
	// truth for direct-RPC endpoint health and probe-fed QoS.
	// effectiveBlockTime, NOT the raw spec value (see probeVerdictConfigFor): the verdict's alive
	// horizon must share the SAME staleness horizon as ChainState and the monitor's poll cadence,
	// and the "keeping up" tolerance must match consistency pre-validation's per-chain threshold.
	go rpcss.runProbeLoop(ctx, validatedProbeCadence(routersession.ProbeLoopInterval), probeVerdictConfigFor(effectiveBlockTime, rpcss.consistencyConfig))

	// wsSubscriptionManager is DirectWSSubscriptionManager, or the NoOp one when the
	// chain has no WebSocket endpoint configured.
	rpcss.chainListener, err = chainlib.NewChainListener(ctx, listenEndpoint, rpcss, rpcss, rpcSmartRouterLogs, chainParser, nil, wsSubscriptionManager)
	if err != nil {
		return err
	}

	go rpcss.chainListener.Serve(ctx, cmdFlags)

	initialRelays := true
	rpcss.relaysMonitor = relaysMonitor

	// we trigger a latest block call to get some more information on our RPC endpoints, using the relays monitor
	if cmdFlags.RelaysHealthEnableFlag {
		rpcss.relaysMonitor.SetRelaySender(func() metrics.ProbeVerdict {
			verdict, _ := rpcss.sendCraftedRelaysWrapper(ctx, initialRelays)
			if verdict == metrics.ProbeHealthy {
				initialRelays = false
			}
			return verdict
		})
		rpcss.relaysMonitor.Start(ctx)
	} else {
		rpcss.sendCraftedRelaysWrapper(ctx, true)
	}

	// Initialize ChainTrackers for all direct RPC endpoints in the background
	// This ensures fresh block data is available from startup, avoiding stale data issues
	go rpcss.initializeChainTrackers(ctx)

	return nil
}

func (rpcss *RPCSmartRouterServer) GetListeningAddress() string {
	return rpcss.chainListener.GetListeningAddress()
}

// GetGRPCSubscriptionManager implements chainlib.GRPCSubscriptionProvider, which is how
// the gRPC listener picks up server-streaming support (MAG-2643).
func (rpcss *RPCSmartRouterServer) GetGRPCSubscriptionManager() chainlib.GRPCSubscriptionManager {
	if rpcss.grpcSubscriptionManager == nil {
		// Untyped nil on purpose: returning the nil *DirectGRPCSubscriptionManager
		// would box into a non-nil interface and defeat the listener's nil check.
		return nil
	}
	return rpcss.grpcSubscriptionManager
}

func (rpcss *RPCSmartRouterServer) sendCraftedRelaysWrapper(ctx context.Context, initialRelays bool) (metrics.ProbeVerdict, error) {
	if initialRelays {
		// Only start after everything is initialized - check consumer session manager
		rpcss.waitForPairing(ctx)
	}
	verdict, err := rpcss.sendCraftedRelays(MaxRelayRetries, initialRelays)
	if verdict == metrics.ProbeHealthy {
		rpcss.initialized.Store(true)
	}
	return verdict, err
}

func (rpcss *RPCSmartRouterServer) waitForPairing(ctx context.Context) {
	reinitializedChan := make(chan bool, 1) // Buffered channel to prevent deadlock

	go func() {
		ticker := time.NewTicker(PairingCheckInterval)
		defer ticker.Stop() // Ensure ticker is cleaned up

		for {
			select {
			case <-ctx.Done():
				// Context cancelled, exit goroutine
				return
			case <-ticker.C:
				if rpcss.sessionManager.Initialized() {
					// Non-blocking send to prevent deadlock
					select {
					case reinitializedChan <- true:
					default:
						// Channel already has value or receiver gone, but we can exit
					}
					return
				}
			}
		}
	}()

	numberOfTimesChecked := 0
	for {
		select {
		case <-reinitializedChan:
			return
		case <-ctx.Done():
			// Context cancelled, exit function
			return
		case <-time.After(PairingInitializationTimeout):
			numberOfTimesChecked += 1
			utils.FormatWarning("failed initial relays, csm was not initialized after timeout, or pairing list is empty for that chain", nil,
				utils.LogAttr("times_checked", numberOfTimesChecked),
				utils.LogAttr("chainID", rpcss.listenEndpoint.ChainID),
				utils.LogAttr("APIInterface", rpcss.listenEndpoint.ApiInterface),
			)
		}
	}
}

func (rpcss *RPCSmartRouterServer) craftRelay(ctx context.Context) (ok bool, relay *pairingtypes.RelayPrivateData, chainMessage chainlib.ChainMessage, err error) {
	parsing, apiCollection, ok := rpcss.chainParser.GetParsingByTag(spectypes.FUNCTION_TAG_GET_BLOCKNUM)
	if !ok {
		return false, nil, nil, utils.FormatWarning("did not send initial relays because the spec does not contain required tag", nil,
			utils.LogAttr("tag", spectypes.FUNCTION_TAG_GET_BLOCKNUM),
			utils.LogAttr("chainID", rpcss.listenEndpoint.ChainID),
			utils.LogAttr("APIInterface", rpcss.listenEndpoint.ApiInterface),
		)
	}
	collectionData := apiCollection.CollectionData

	path := parsing.ApiName
	data := []byte(parsing.FunctionTemplate)
	// A REST template is the request URL, query string included, unless the collection's method
	// carries a body, whose template is that body — the rule RestChainParser.CraftMessage applies
	// for the chain fetcher, which also keeps the api name as the URL when the template is empty.
	// Sent as the body of a GET, the query never reaches the node, and a node that refuses a GET
	// with a body fails every health check.
	if rpcss.listenEndpoint.ApiInterface == spectypes.APIInterfaceRest && !chainlib.RestMethodCarriesBody(collectionData.Type) {
		data = nil
		if parsing.FunctionTemplate != "" {
			path = parsing.FunctionTemplate
		}
	}
	chainMessage, err = rpcss.chainParser.ParseMsg(path, data, collectionData.Type, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	if err != nil {
		return false, nil, nil, utils.FormatError("failed creating chain message in rpc consumer init relays", err,
			utils.LogAttr("chainID", rpcss.listenEndpoint.ChainID),
			utils.LogAttr("APIInterface", rpcss.listenEndpoint.ApiInterface))
	}

	reqBlock, _ := chainMessage.RequestedBlock()
	seenBlock := int64(0)
	relay = relayprotocol.NewRelayData(ctx, collectionData.Type, path, data, seenBlock, reqBlock, rpcss.listenEndpoint.ApiInterface, chainMessage.GetRPCMessage().GetHeaders(), chainlib.GetAddon(chainMessage), nil)
	return true, relay, chainMessage, nil
}

// validateCrossValidationStartup enforces, at startup, the cross-validation policy guards that need
// spec/provider context:
//   - The spec-only guards (the stateful-write guard and the method guard, see
//     validateCrossValidationSpecGuards). On the boot path they already ran in CreateSmartRouterEndpoint
//     as soon as the spec was loaded, before any provider was dialed and behind the boot configuration
//     barrier, so a failure here is unreachable there; the re-check is cheap and keeps this function a
//     complete guard for a caller that reaches it directly.
//   - The min-groups capacity bound: an enabled min-groups policy that requires more distinct groups than
//     the endpoint has configured can never be satisfied.
//
// configuredGroups is the total distinct provider-group count for the endpoint (the per-request check
// tightens it to the addon/extension candidate set). groupSizes maps each group label to its provider
// count, used by the per-group-quorum capacity check (a per-group policy needs MinGroups groups that EACH
// have >= Threshold providers). Both are passed in to keep this function testable. Both describe the
// CONFIGURED primaries, not the verified ones — validateCrossValidationFleet explains why.
func validateCrossValidationStartup(resolver *CrossValidationPolicyResolver, chainParser chainlib.ChainParser, chainID, apiInterface string, configuredGroups int, groupSizes map[string]int) error {
	if !resolver.HasPolicies() {
		return nil
	}
	if guardErr := validateCrossValidationSpecGuards(resolver, chainParser, chainID, apiInterface); guardErr != nil {
		return guardErr
	}
	// Every capacity check below is skipped when no primary is configured: the endpoint serves from backup
	// providers only, cross-validation never draws on backups, and validateCrossValidationFleet warns about
	// the endpoint as a whole (MAG-3751). The input is the static config, so an empty layout is that shape,
	// not missing data.
	if requiredGroups := resolver.MaxResolvedMinGroups(chainID, apiInterface); requiredGroups > 1 && configuredGroups > 0 && configuredGroups < requiredGroups {
		return utils.FormatError("cross-validation min-groups policy cannot be satisfied: configured provider groups are fewer than required", nil,
			utils.LogAttr("requiredGroups", requiredGroups),
			utils.LogAttr("configuredGroups", configuredGroups),
			utils.LogAttr("chainID", chainID),
			utils.LogAttr("apiInterface", apiInterface))
	}
	// Per-group-quorum capacity: each per-group policy needs MinGroups groups that EACH have >= Threshold
	// providers. Without enough adequately-staffed groups the policy can never succeed (every request would
	// fail group-quorum-unmet), so reject it at startup rather than at runtime. Skipped when groupSizes is
	// empty (no configured primary, see above).
	if len(groupSizes) > 0 {
		for _, req := range resolver.PerGroupRequirements(chainID, apiInterface) {
			adequateGroups := 0
			for _, size := range groupSizes {
				if size >= req.Threshold {
					adequateGroups++
				}
			}
			if adequateGroups < req.MinGroups {
				return utils.FormatError("cross-validation per-group-quorum policy cannot be satisfied: too few provider groups have enough providers to each reach the agreement threshold", nil,
					utils.LogAttr("requiredGroups", req.MinGroups),
					utils.LogAttr("agreementThreshold", req.Threshold),
					utils.LogAttr("groupsWithEnoughProviders", adequateGroups),
					utils.LogAttr("groupSizes", groupSizes),
					utils.LogAttr("chainID", chainID),
					utils.LogAttr("apiInterface", apiInterface))
			}
		}
	}
	// SPOF advisory for DEFAULT min-groups mode (per-group mode is hard-failed on the stronger shape above).
	// When a diversity policy (MinGroups > 1) is active but some groups are smaller than the agreement
	// threshold, a diverse quorum can be carried by groups too small to corroborate a value on their own — so
	// the diversity guarantee rests on single points of failure (two such groups colluding, or both wrong at a
	// block boundary, outvote a larger honest group). This is still a SATISFIABLE config (default mode counts
	// agreement across groups, not within them), so it is a WARNING, not a startup error. Skipped when
	// groupSizes is empty (no configured primary, see above).
	//
	// The same shape costs availability too (MAG-3993): cross-validation neither retries nor draws on
	// backups, so when every member of a required group goes quiet no request can reach the quorum, and
	// each one fails diversity-unmet at the attempt window. The warning names both halves.
	if len(groupSizes) > 0 {
		for _, req := range resolver.MinGroupsRequirements(chainID, apiInterface) {
			if req.MinGroups <= 1 {
				continue // no diversity requirement, so nothing rests on under-staffed groups
			}
			if below := groupsBelowThreshold(groupSizes, req.Threshold); len(below) > 0 {
				utils.FormatWarning("cross-validation group-diversity may rest on single points of failure: some provider groups are smaller than the agreement threshold and cannot corroborate a response on their own, yet can still carry the required group diversity. Each such group is also an availability single point of failure: cross-validation does not retry or use backups, so while its members are quiet every request fails diversity-unmet at the attempt window", nil,
					utils.LogAttr("groupsBelowThreshold", below),
					utils.LogAttr("agreementThreshold", req.Threshold),
					utils.LogAttr("minGroups", req.MinGroups),
					utils.LogAttr("groupSizes", groupSizes),
					utils.LogAttr("chainID", chainID),
					utils.LogAttr("apiInterface", apiInterface))
			}
		}
	}
	return nil
}

// groupsBelowThreshold returns, sorted for stable logging, the labels of provider groups whose size is below
// the agreement threshold. It is a pure function so the startup SPOF advisory can be unit-tested directly.
//
// Such a group can still contribute to the distinct-group count that default-mode min-groups quorum requires
// (default mode counts agreement ACROSS groups, so a single-node group is a valid corroborator), yet it
// cannot reach the agreement threshold on its own — so a diverse quorum can end up carried by groups too
// small to corroborate a value internally. This is the SPOF condition the startup warning reports; it is
// advisory only (the config is still satisfiable), never a startup error.
func groupsBelowThreshold(groupSizes map[string]int, threshold int) []string {
	var below []string
	for label, size := range groupSizes {
		if size < threshold {
			below = append(below, label)
		}
	}
	sort.Strings(below)
	return below
}

// validateCrossValidationFleet runs the startup cross-validation checks for an endpoint that has per-method
// policies. configured maps each group label to the primaries the operator configured for the endpoint;
// verified is the same map for the primaries that passed boot verification. Both fold an empty label into
// common.DefaultProviderGroup.
//
// Whether a policy can EVER be met is a question about the configuration, so the guards in
// validateCrossValidationStartup run against the configured layout, and an error from them stops the
// endpoint from starting. A primary that failed boot verification is a runtime condition: it is retried in
// the background and re-admitted when it recovers (MAG-2525). A shortfall among the verified primaries is
// therefore reported, not returned: the endpoint starts and serves what it can, and
// validateCrossValidationCapacity refuses only the cross-validated requests the verified primaries cannot
// meet. Judging the policy by the verified primaries turned one node that was down at boot into a crash
// loop (MAG-3751).
//
// The report is the returned advisory, nil when every enabled policy is met; the caller logs it. It also
// covers the two shortfalls the guards do not refuse: a max-participants above the configured primaries,
// which has never been a startup error, and an endpoint with no configured primary at all, which serves from
// backups that cross-validation never draws on.
func validateCrossValidationFleet(resolver *CrossValidationPolicyResolver, chainParser chainlib.ChainParser, chainID, apiInterface string, configured, verified map[string][]string) (*crossValidationFleetAdvisory, error) {
	configuredSizes := groupSizesOf(configured)
	if err := validateCrossValidationStartup(resolver, chainParser, chainID, apiInterface, len(configured), configuredSizes); err != nil {
		return nil, err
	}
	verifiedSizes := groupSizesOf(verified)
	// Log the provider->group layout once at startup so operators can confirm the diversity their config
	// yields (a min-groups policy is only as good as the group spread of the fleet). distinctGroups,
	// groupSizes and groupAssignments describe the primaries that passed verification and are serving, as
	// they did before MAG-3751 (scripts/pre_setups/init_smartrouter_cv_demo.sh reads distinctGroups to prove
	// its fleet verified); the configured* fields describe the layout the startup guards judged.
	//
	// policies and methods count only this endpoint's own policies (PolicyRefs). Each method is named with its
	// position in cross-validation.policies: the log redactor mistakes a gRPC method name for a url and prints
	// "cosmos.bank.v1beta1.Query/[redacted]", and the position is what still tells two policies on one
	// service apart (MAG-3604).
	endpointPolicies := resolver.PolicyRefs(chainID, apiInterface)
	utils.FormatInfo("cross-validation per-method policies loaded",
		utils.LogAttr("policies", len(endpointPolicies)),
		utils.LogAttr("methods", policyRefStrings(endpointPolicies)),
		utils.LogAttr("chainID", chainID),
		utils.LogAttr("apiInterface", apiInterface),
		utils.LogAttr("distinctGroups", len(verified)),
		utils.LogAttr("groupSizes", verifiedSizes),
		utils.LogAttr("groupAssignments", verified),
		utils.LogAttr("configuredGroups", len(configured)),
		utils.LogAttr("configuredGroupSizes", configuredSizes),
		utils.LogAttr("configuredGroupAssignments", configured))
	requiredProviders, requiredGroups := crossValidationShortfall(resolver, chainID, apiInterface, verifiedSizes)
	// With no configured primary, only a max-participants: all policy can be met: it is the one whose
	// fan-out reaches the backup tier (MAG-2783), and crossValidationShortfall already judged its count.
	backupOnly := len(configured) == 0 && slices.ContainsFunc(resolver.headerlessParams(chainID, apiInterface), func(params common.CrossValidationParams) bool {
		return !params.IncludeBackups
	})
	if requiredProviders == 0 && requiredGroups == 0 && !backupOnly {
		return nil, nil //nolint:nilnil // nil means there is no shortfall to report for this endpoint; the error is for a malformed layout
	}
	configuredProviders, configuredGroups := crossValidationShortfall(resolver, chainID, apiInterface, configuredSizes)
	return &crossValidationFleetAdvisory{
		chainID:           chainID,
		apiInterface:      apiInterface,
		requiredProviders: requiredProviders,
		requiredGroups:    requiredGroups,
		configuredShort:   backupOnly || configuredProviders > 0 || configuredGroups > 0,
		unavailable:       providersMissingFrom(configured, verified),
		configuredSizes:   configuredSizes,
		verifiedSizes:     verifiedSizes,
	}, nil
}

// crossValidationFleetAdvisory is what validateCrossValidationFleet found worth an ATTENTION line: an
// enabled policy of the endpoint that the primaries serving now cannot meet. It is a value, logged by log,
// so the boot path can be tested without capturing the log.
type crossValidationFleetAdvisory struct {
	chainID, apiInterface string
	// requiredProviders and requiredGroups are the largest max-participants and min-groups the VERIFIED
	// primaries cannot reach, each 0 when met: the shortfall the request-time guard refuses on now.
	requiredProviders, requiredGroups int
	// configuredShort is true when the CONFIGURED primaries fall short as well, so re-admitting the
	// unavailable ones cannot close the gap: the policy or the fleet has to change.
	configuredShort bool
	// unavailable names the configured primaries that failed boot verification, sorted; empty when every
	// primary verified.
	unavailable                    []string
	configuredSizes, verifiedSizes map[string]int
}

// log writes the ATTENTION line for the advisory, worded by what closes the gap: a provider recovering, a
// change to the policy or the fleet, or primaries for an endpoint that has none. A nil advisory logs nothing.
func (a *crossValidationFleetAdvisory) log() {
	if a == nil {
		return
	}
	attrs := []utils.Attribute{
		utils.LogAttr("chainID", a.chainID),
		utils.LogAttr("apiInterface", a.apiInterface),
	}
	if a.requiredProviders > 0 {
		attrs = append(attrs, utils.LogAttr("requiredProviders", a.requiredProviders))
	}
	if a.requiredGroups > 0 {
		attrs = append(attrs, utils.LogAttr("requiredGroups", a.requiredGroups))
	}
	attrs = append(attrs,
		utils.LogAttr("verifiedGroupSizes", a.verifiedSizes),
		utils.LogAttr("configuredGroupSizes", a.configuredSizes))
	if len(a.unavailable) > 0 {
		attrs = append(attrs, utils.LogAttr("unavailableProviders", a.unavailable))
	}
	// crossValidationShortfall counts every verified primary with a url for the policy's method; the
	// request-time guard counts only the candidates that also serve the request's addon and extensions,
	// so it can refuse with fewer.
	const scope = "the count covers every verified primary that has a url for the policy's method (node url methods lists); a request that needs an addon or extension draws only on the primaries serving it and can be refused with fewer"
	switch {
	case len(a.configuredSizes) == 0:
		utils.FormatWarning("ATTENTION: this endpoint has no configured primary, and cross-validation never draws on backup providers — the requests its cross-validation policies govern can never be met", nil,
			append(attrs, utils.LogAttr("hint", "add primaries to the endpoint or remove its policies; requests without cross-validation are served from the backups"))...)
	case a.configuredShort:
		utils.FormatWarning("ATTENTION: the configured primaries cannot meet a cross-validation policy — the requests it governs are refused until the policy or the fleet changes", nil,
			append(attrs, utils.LogAttr("hint", "a max-participants above the configured primaries that can take the policy's method is not a startup error: lower it, add primaries, or give more primaries a node url for the method; "+scope))...)
	default:
		utils.FormatWarning("ATTENTION: the providers that passed startup verification cannot meet a cross-validation policy — the requests it governs are refused until the failed providers recover", nil,
			append(attrs, utils.LogAttr("hint", "providers that failed verification are retried in the background; requests without cross-validation are served meanwhile; "+scope))...)
	}
}

// crossValidationShortfall predicts what the request-time guard (validateCrossValidationCapacity) will do
// with a request that sends no cross-validation headers when the candidates are the given primaries, plus,
// for a max-participants: all policy, the backups SetParticipantCounts counted. It returns the largest
// max-participants and the largest min-groups among the enabled policies it would refuse for that reason,
// each 0 when none. Groups are judged by crossValidationGroupShortfall, the guards' own test.
//
// Each policy is judged by its own method's candidates, as the guard counts them: a provider whose node
// urls' methods lists keep the method off is left out (SetMethodGaps, MAG-5857), so a numeric
// max-participants or a min-groups that only the providers with a url for the method cannot meet is
// predicted. Those providers are counted among the ones that passed verification; a configured primary
// that failed it is counted as able to take every method until it is admitted.
//
// The prediction is for a request of the base collection. groupSizes counts every primary, while the guard
// counts only the candidates that support the request's addon and extensions
// (ProviderAndGroupCountsForRequest), a subset. A request scoped to an addon or extension can therefore be
// refused when this predicts nothing; never the other way round.
func crossValidationShortfall(resolver *CrossValidationPolicyResolver, chainID, apiInterface string, groupSizes map[string]int) (requiredProviders, requiredGroups int) {
	for _, shape := range resolver.headerlessShapes(chainID, apiInterface) {
		params := shape.params
		gapsByGroup, gapBackups := resolver.methodGapCounts(shape.method, "", nil)
		methodGroups := make(map[string]int, len(groupSizes))
		providers := 0
		for label, size := range groupSizes {
			if size -= gapsByGroup[label]; size > 0 {
				methodGroups[label] = size
				providers += size
			}
		}
		candidates := providers
		if params.IncludeBackups {
			// max-participants: all counts the backups as well, the way the request-time guard does (MAG-2783).
			candidates += max(resolver.participantBackups()-gapBackups, 0)
		}
		if params.MaxParticipants > candidates {
			requiredProviders = max(requiredProviders, params.MaxParticipants)
		}
		if _, reason := crossValidationGroupShortfall(methodGroups, &params); reason != "" {
			requiredGroups = max(requiredGroups, params.MinGroups)
		}
	}
	return requiredProviders, requiredGroups
}

// crossValidationRouteShortfall is one enabled policy that the providers able to take its method on one
// add-on or extension cannot meet, as the request-time guard counts them: its primaries by group, and
// for max-participants: all its backups, serving the route with a url for the method.
type crossValidationRouteShortfall struct {
	method                       string
	collection                   routersession.ServedCollection
	requiredProviders, available int // the policy's max-participants and the candidates, when they fall short
	requiredGroups, groups       int // the policy's min-groups and the candidate groups, when they fall short
}

// crossValidationRouteShortfalls predicts what the request-time guard (validateCrossValidationCapacity)
// does with a request that sends no cross-validation headers, for each enabled policy's method on each
// add-on and extension in collections: the routes crossValidationShortfall, which judges the base
// collection, does not count. A policy's max-participants: primary or all is resolved for the route
// (ResolveForRequest), and candidates is the guard's own count for it, so the two count the same
// providers. A route no primary with a url for the method serves is reported too: its requests are
// refused.
func crossValidationRouteShortfalls(resolver *CrossValidationPolicyResolver, chainID, apiInterface string, collections []routersession.ServedCollection, candidates func(method, addon string, extensions []string) (groupCounts map[string]int, backups int)) []crossValidationRouteShortfall {
	var shortfalls []crossValidationRouteShortfall
	for _, shape := range resolver.headerlessShapes(chainID, apiInterface) {
		for _, collection := range collections {
			params, applies := resolver.ResolveForRequest(chainID, apiInterface, shape.method, collection.Addon, collection.Extensions, common.CrossValidationParams{}, false)
			if !applies {
				continue
			}
			groupCounts, backups := candidates(shape.method, collection.Addon, collection.Extensions)
			available := 0
			for _, n := range groupCounts {
				available += n
			}
			if params.IncludeBackups {
				available += backups
			}
			shortfall := crossValidationRouteShortfall{method: shape.method, collection: collection}
			if params.MaxParticipants > available {
				shortfall.requiredProviders, shortfall.available = params.MaxParticipants, available
			}
			if qualifying, reason := crossValidationGroupShortfall(groupCounts, &params); reason != "" {
				shortfall.requiredGroups, shortfall.groups = params.MinGroups, qualifying
			}
			if shortfall.requiredProviders > 0 || shortfall.requiredGroups > 0 {
				shortfalls = append(shortfalls, shortfall)
			}
		}
	}
	sort.Slice(shortfalls, func(i, j int) bool {
		a, b := shortfalls[i], shortfalls[j]
		if a.method != b.method {
			return a.method < b.method
		}
		if a.collection.Addon != b.collection.Addon {
			return a.collection.Addon < b.collection.Addon
		}
		return strings.Join(a.collection.Extensions, ",") < strings.Join(b.collection.Extensions, ",")
	})
	return shortfalls
}

// log writes the ATTENTION line for one route the providers serving it cannot meet.
func (s crossValidationRouteShortfall) log(chainID, apiInterface string) {
	attrs := []utils.Attribute{
		utils.LogAttr("chainID", chainID),
		utils.LogAttr("apiInterface", apiInterface),
		utils.LogAttr("method", s.method),
		utils.LogAttr("addon", s.collection.Addon),
		utils.LogAttr("extensions", s.collection.Extensions),
	}
	if s.requiredProviders > 0 {
		attrs = append(attrs, utils.LogAttr("requiredProviders", s.requiredProviders), utils.LogAttr("candidateEndpoints", s.available))
	}
	if s.requiredGroups > 0 {
		attrs = append(attrs, utils.LogAttr("requiredGroups", s.requiredGroups), utils.LogAttr("candidateProviderGroups", s.groups))
	}
	utils.FormatWarning("ATTENTION: the verified primaries that can take a cross-validation policy's method on this add-on or extension cannot meet the policy — such requests are refused", nil,
		append(attrs, utils.LogAttr("hint", "only the primaries serving the add-on or extension with a url for the method count (node url addons and methods lists): lower the policy, or give more primaries such a url"))...)
}

// staticProviderGroupAssignments maps configured providers onto their cross-validation groups (label ->
// sorted provider names). It folds an empty label into common.DefaultProviderGroup the way the session
// manager's ProviderGroupAssignments does, so the configured and verified layouts compare label for label.
func staticProviderGroupAssignments(providers []*routersession.RPCStaticProviderEndpoint) map[string][]string {
	assignments := make(map[string][]string)
	for _, provider := range providers {
		label := common.DefaultProviderGroup
		if provider.GroupLabel != "" {
			label = provider.GroupLabel
		}
		assignments[label] = append(assignments[label], provider.Name)
	}
	for label := range assignments {
		sort.Strings(assignments[label])
	}
	return assignments
}

// groupSizesOf returns the provider count of each group in a provider->group layout.
func groupSizesOf(assignments map[string][]string) map[string]int {
	sizes := make(map[string]int, len(assignments))
	for label, providers := range assignments {
		sizes[label] = len(providers)
	}
	return sizes
}

// providersMissingFrom returns, sorted, the providers of the configured layout that the verified layout
// does not hold.
func providersMissingFrom(configured, verified map[string][]string) []string {
	held := make(map[string]struct{})
	for _, providers := range verified {
		for _, provider := range providers {
			held[provider] = struct{}{}
		}
	}
	var missing []string
	for _, providers := range configured {
		for _, provider := range providers {
			if _, ok := held[provider]; !ok {
				missing = append(missing, provider)
			}
		}
	}
	sort.Strings(missing)
	return missing
}

// crossValidationMismatchEligible is the single admission rule for the mismatch alerting surface,
// shared by the reply-time outlier path (crossValidationSuccessOutliers) and the async straggler
// path so the two cannot drift: a content dissent only qualifies on a DETERMINISTIC method
// (non-deterministic methods legitimately differ) and against a REAL consensus — the nil/empty-reply
// fallback keeps the zero-hash sentinel, and there is no real content consensus to diverge FROM
// (comparing substantive responses against it would flag every real responder as an outlier when
// the empty-reply majority is the anomaly).
//
// Whether one reply's dissent qualifies also depends on that reply: see crossValidationLacksComparedField.
func crossValidationMismatchEligible(deterministic bool, consensusHash [32]byte) bool {
	return deterministic && consensusHash != ([32]byte{})
}

// crossValidationLacksComparedField reports whether a request compared one field and this reply does not
// carry it (a zero hash, relaycore's comparedHash). Such a reply is not among the agreeing, and it is not a
// mismatch either: it shows no other value, and a caller may name a field some honest providers leave out
// (MAG-6645). The reply-time outlier path and the straggler path both ask this.
func crossValidationLacksComparedField(compareField string, responseHash [32]byte) bool {
	return compareField != "" && responseHash == ([32]byte{})
}

// crossValidationResultAgrees holds one successful result to the consensus: by agrees when the
// caller has the request's processor, else by the response hash.
func crossValidationResultAgrees(agrees func(common.RelayResult) bool, consensusHash [32]byte, result common.RelayResult) bool {
	if agrees != nil {
		return agrees(result)
	}
	return result.ResponseHash == consensusHash
}

// crossValidationAgreesWith binds the processor's agreement rule to one consensus hash.
func crossValidationAgreesWith(relayProcessor interface {
	CrossValidationAgrees(consensusHash [32]byte, result common.RelayResult) bool
}, consensusHash [32]byte,
) func(common.RelayResult) bool {
	return func(result common.RelayResult) bool {
		return relayProcessor.CrossValidationAgrees(consensusHash, result)
	}
}

// crossValidationSuccessOutliers returns the successful responses whose content diverged from the reached
// consensus — the ONLY inputs to the mismatch metric (1.3). It returns nil unless quorum was reached
// (cvSuccess) and the method is deterministic; node/protocol errors and quorum failures are not content
// outliers, and non-deterministic methods legitimately differ. A response with no provider address is
// skipped.
//
// agrees is the rule a result is held to against the consensus (RelayProcessor.CrossValidationAgrees);
// nil compares the response hashes. compareField is the request's (CrossValidationParams.CompareField).
func crossValidationSuccessOutliers(successResults []common.RelayResult, consensusHash [32]byte, compareField string, cvSuccess, deterministic bool, agrees func(common.RelayResult) bool) []common.RelayResult {
	if !cvSuccess || !crossValidationMismatchEligible(deterministic, consensusHash) {
		return nil
	}
	var outliers []common.RelayResult
	for _, result := range successResults {
		if crossValidationLacksComparedField(compareField, result.ResponseHash) {
			continue
		}
		if result.ProviderInfo.ProviderAddress != "" && !crossValidationResultAgrees(agrees, consensusHash, result) {
			outliers = append(outliers, result)
		}
	}
	return outliers
}

// crossValidationPendingProviders returns the queried providers with no response of any kind at reply
// time: allProviders minus every provider present in the success / node-error / protocol-error results.
// With the quorum early-exit these are exactly the in-flight stragglers (MAG-2187). Order follows
// allProviders (already sorted by the caller); empty addresses are skipped like everywhere else in the
// header path.
func crossValidationPendingProviders(allProviders []string, successResults, nodeErrorResults []common.RelayResult, protocolErrorResults []relaycore.RelayError) []string {
	received := make(map[string]struct{}, len(successResults)+len(nodeErrorResults)+len(protocolErrorResults))
	for _, result := range successResults {
		received[result.ProviderInfo.ProviderAddress] = struct{}{}
	}
	for _, result := range nodeErrorResults {
		received[result.ProviderInfo.ProviderAddress] = struct{}{}
	}
	for _, result := range protocolErrorResults {
		received[result.ProviderInfo.ProviderAddress] = struct{}{}
	}
	pending := make([]string, 0)
	for _, addr := range allProviders {
		if addr == "" {
			continue
		}
		if _, ok := received[addr]; !ok {
			pending = append(pending, addr)
		}
	}
	return pending
}

// attemptsWithoutResult returns the dispatched attempts that have no recorded result, in dispatch
// order: dispatched minus one entry for each result that carries the same provider. It is the
// non-cross-validation counterpart of crossValidationPendingProviders, which works on a set. This
// one subtracts per attempt, because a retry path may ask the same provider twice, and a provider
// asked twice but answered once still has an attempt out.
//
// A cache hit is recorded without being dispatched and carries no provider, so it never settles
// a dispatched attempt.
func attemptsWithoutResult(dispatched []string, successResults, nodeErrorResults []common.RelayResult, protocolErrorResults []relaycore.RelayError) []string {
	if len(dispatched) == 0 {
		return nil
	}
	recorded := make(map[string]int, len(successResults)+len(nodeErrorResults)+len(protocolErrorResults))
	for _, result := range successResults {
		recorded[result.ProviderInfo.ProviderAddress]++
	}
	for _, result := range nodeErrorResults {
		recorded[result.ProviderInfo.ProviderAddress]++
	}
	for _, result := range protocolErrorResults {
		recorded[result.ProviderInfo.ProviderAddress]++
	}
	var withoutResult []string
	for _, addr := range dispatched {
		if recorded[addr] > 0 {
			recorded[addr]--
			continue
		}
		withoutResult = append(withoutResult, addr)
	}
	return withoutResult
}

// sentNothingTo names the providers a relay dispatched attempts to without sending any: each of
// their attempts is one the router gave up on before sending the request (requestNeverSent), which
// relay_end reads not_sent (MAG-5134). notSent counts those attempts. Such an attempt asked no node,
// so the reply's headers count it as no retry and name its provider neither among the attempts nor
// among a write's participants. A provider with an attempt still out, or any other result, was sent
// something.
func sentNothingTo(dispatched []string, successResults, nodeErrorResults []common.RelayResult, protocolErrorResults []relaycore.RelayError) (providers map[string]struct{}, notSent int) {
	sent := make(map[string]struct{}, len(dispatched))
	for _, result := range successResults {
		sent[result.ProviderInfo.ProviderAddress] = struct{}{}
	}
	for _, result := range nodeErrorResults {
		sent[result.ProviderInfo.ProviderAddress] = struct{}{}
	}
	for _, addr := range attemptsWithoutResult(dispatched, successResults, nodeErrorResults, protocolErrorResults) {
		sent[addr] = struct{}{}
	}
	providers = map[string]struct{}{}
	for _, protocolError := range protocolErrorResults {
		addr := protocolError.ProviderInfo.ProviderAddress
		if !requestNeverSent(protocolError.Err) {
			sent[addr] = struct{}{}
			continue
		}
		notSent++
		providers[addr] = struct{}{}
	}
	for addr := range sent {
		delete(providers, addr)
	}
	return providers, notSent
}

// preferStructuralFailureReason overwrites a cross-validation FAILURE result's reason with a structural
// request-time fail-fast reason (insufficient-capacity / insufficient-groups) when one was set. The
// structural reason means the fleet cannot satisfy the policy at all — strictly more actionable for the
// client than the final-eval reason (no-agreement / diversity-unmet, i.e. "the providers disagreed"). A
// no-op when there is no result or no fail-fast reason. Callers gate this on failure (err != nil) so a
// successful relay never inherits a stale reason.
func preferStructuralFailureReason(result *common.RelayResult, failFastReason string) {
	if result != nil && failFastReason != "" {
		result.CrossValidationFailureReason = failFastReason
	}
}

// crossValidationFinalityLabel returns the tri-state finality label (finalized / not_finalized / unknown)
// for the request, used by the mismatch metric so alerts can prioritise post-finality divergence over
// natural pre-finality propagation lag. "unknown" covers sentinel requested blocks (latest/pending/
// not-applicable) and the case where the latest block is not yet known.
func (rpcss *RPCSmartRouterServer) crossValidationFinalityLabel(protocolMessage chainlib.ProtocolMessage) string {
	if rpcss.chainParser == nil {
		return "unknown"
	}
	requestedBlock, _ := protocolMessage.RequestedBlock()
	// The GATED tip (fresh ChainState tip, else 0) — deliberately the same read cache finalization
	// uses, so this label agrees with the finalized/temp cache split rather than describing a
	// different "latest". A 0 yields the "unknown" label instead of a guess.
	latestBlock := int64(rpcss.getLatestBlock())
	_, _, blockDistanceForFinalizedData, _ := rpcss.chainParser.ChainBlockStats()
	return crossValidationFinality(requestedBlock, latestBlock, int64(blockDistanceForFinalizedData))
}

// crossValidationFinality is the pure tri-state finality classifier (finalized / not_finalized / unknown).
// "unknown" covers a sentinel requested block (latest/pending/not-applicable, all < 0) and an unknown
// latest block (<= 0).
func crossValidationFinality(requestedBlock, latestBlock, finalizationDistance int64) string {
	if requestedBlock < 0 || latestBlock <= 0 {
		return "unknown"
	}
	if spectypes.IsFinalizedBlock(requestedBlock, latestBlock, finalizationDistance) {
		return "finalized"
	}
	return "not_finalized"
}

// validateCrossValidationCapacity returns an error when CrossValidation mode is active but the request's
// concrete candidate set (providers that support the request's addon + extensions) cannot satisfy the
// requested shape: either MaxParticipants exceeds the number of candidate endpoints, or MinGroups exceeds
// the number of distinct candidate provider groups (empty GroupLabel counts as common.DefaultProviderGroup).
// Counting against the addon/extension-filtered candidate set — not all valid providers — avoids passing a
// request that is actually satisfiable only by a narrower, under-grouped set. The MinGroups check is the
// Phase 1.1 capacity guard; full group-aware quorum selection lands in Phase 1.2.
// The returned string is the structured cross-validation failure reason (one of the
// CrossValidationReasonInsufficient* request-time values), so the caller can surface it to the client via
// the failure-reason header; it is "" when there is no error. Each refusal's description is also the
// whole sentence a gRPC caller is answered with (common.WithRouterSentence), without the counts logged
// after it; its text and errors.Is on PairingListEmptyError are unchanged.
//
// A refusal only the caller's own cross-validation headers cause is also a
// chainlib.ErrCrossValidationHeadersAskTooMuch (MAG-6223), which every listener refuses as the caller's
// to fix: 400 REQUEST_REFUSED, INVALID_ARGUMENT on gRPC. It is a refusal of a request those headers
// shaped (common.CrossValidationParams.FromCallerHeaders) when both hold:
//
//   - the providers the router holds for the request could not staff it even with every one of them in
//     rotation (crossValidationCandidates.held): a provider that is blocked, or out of rotation for
//     another reason, is the fleet's state, and a configured primary that has not passed its
//     verification yet counts as able to take the request (configuredPrimaryGroups);
//   - the providers in rotation could serve it now without the caller's headers
//     (crossValidationCandidates.servableWithoutCallerHeaders): some provider, primary or backup, can
//     take it, and what the operator's policy gives the request alone (WithoutCallerHeaders) passes the
//     guard, or no policy cross-validates the request at all.
//
// Any other refusal is the fleet's, whatever the headers asked, and keeps 503 NO_PROVIDERS: a fleet
// short of providers right now, a policy the providers cannot staff, and a request no provider can take.
// Every count is read from the session manager under one lock (CrossValidationCountsForRequest), so a
// provider that leaves rotation between two reads cannot make the fleet's refusal read as the caller's.
// Either way the reason, the text and the sentence are the same.
func (rpcss *RPCSmartRouterServer) validateCrossValidationCapacity(ctx context.Context, selection relaycore.Selection, params *common.CrossValidationParams, addon string, extensions []string, method string) (string, error) {
	if selection != relaycore.CrossValidation || params == nil {
		return "", nil
	}
	counts := rpcss.sessionManager.CrossValidationCountsForRequest(addon, extensions, method, ctx)
	inRotation := crossValidationCandidates{ctx: ctx, addon: addon, extensions: extensions, method: method, byGroup: counts.PrimariesByGroup, backups: counts.Backups}
	refusal := inRotation.refusal(params)
	if refusal == nil {
		return "", nil
	}
	err := common.WithRouterSentence(refusal.sentence, utils.FormatError(refusal.sentence, routersession.PairingListEmptyError, refusal.attrs...))
	if params.FromCallerHeaders && inRotation.held(counts, rpcss.configuredPrimaryGroups).refusal(params) != nil && inRotation.servableWithoutCallerHeaders(params.WithoutCallerHeaders) {
		err = chainlib.CrossValidationHeadersAskTooMuch(err)
	}
	return refusal.reason, err
}

// capacityRefusal is why the capacity guard refuses a cross-validated request
// (crossValidationCandidates.refusal): the structured reason, the router's sentence for the caller, and
// the counts its log line carries after it.
type capacityRefusal struct {
	reason   string
	sentence string
	attrs    []utils.Attribute
}

// crossValidationCandidates is one count of what the capacity guard counts for a request: the primaries
// that can take the request's route by group, and the backups that can take it
// (routersession.CrossValidationCounts), beside the request's identity the guard's log line names.
type crossValidationCandidates struct {
	ctx        context.Context
	addon      string
	extensions []string
	method     string

	byGroup map[string]int
	backups int
}

// providersAndGroups is the primaries that can take the request's route and their distinct groups.
func (c crossValidationCandidates) providersAndGroups() (providers, groups int) {
	for _, n := range c.byGroup {
		providers += n
	}
	return providers, len(c.byGroup)
}

// held is c counted over every provider the router holds for the request, in rotation or not
// (routersession.CrossValidationCounts' Held counts), with each configured primary that has not passed
// its verification yet counted as able to take the request: configured is the primaries the operator
// configured by group (configuredPrimaryGroups), and a group holding fewer of them than configured
// gains the difference. A shape these can staff fails now only for the fleet's state (MAG-6223).
func (c crossValidationCandidates) held(counts routersession.CrossValidationCounts, configured map[string]int) crossValidationCandidates {
	byGroup := make(map[string]int, len(counts.HeldPrimariesByGroup)+len(configured))
	for group, n := range counts.HeldPrimariesByGroup {
		byGroup[group] = n
	}
	for group, n := range configured {
		if missing := n - counts.PairedPrimariesByGroup[group]; missing > 0 {
			byGroup[group] += missing
		}
	}
	c.byGroup, c.backups = byGroup, counts.HeldBackups
	return c
}

// servableWithoutCallerHeaders reports whether the candidates could serve the request without the
// caller's cross-validation headers (validateCrossValidationCapacity): some provider, primary or backup,
// can take it, and the shape the operator's policy gives it alone (without) passes the guard, or no
// policy cross-validates it (without nil), when a backup serves it if no primary can. A request no
// provider can take would fail without the headers too, so its refusal is the fleet's (MAG-6223).
func (c crossValidationCandidates) servableWithoutCallerHeaders(without *common.CrossValidationParams) bool {
	if providers, _ := c.providersAndGroups(); providers+c.backups == 0 {
		return false
	}
	return without == nil || c.refusal(without) == nil
}

// refusal is why the candidates cannot staff params, or nil when they can (validateCrossValidationCapacity).
func (c crossValidationCandidates) refusal(params *common.CrossValidationParams) *capacityRefusal {
	ctx, addon, extensions, method := c.ctx, c.addon, c.extensions, c.method
	// narrowed is the per-group candidate count of the groups the caller named with
	// router-cross-validation-groups (MAG-6214), nil when it named none. The request can ask the
	// providers of those groups alone, so they are all the guard counts: a group with no candidate,
	// or a name no provider carries, adds nothing, and the request is refused below when what is
	// left cannot fill max-participants.
	var narrowed map[string]int
	var candidateProviders, candidateGroups int
	if len(params.Groups) > 0 {
		all := c.byGroup
		narrowed = make(map[string]int, len(params.Groups))
		for _, group := range params.Groups {
			if count := all[group]; count > 0 {
				narrowed[group] = count
				candidateProviders += count
				candidateGroups++
			}
		}
	} else {
		candidateProviders, candidateGroups = c.providersAndGroups()
	}
	// A refusal of a request that named its groups says which, so its count of candidates reads as
	// the named groups' and not the router's. A request that named none logs as before.
	refused := func(reason, sentence string, attrs ...utils.Attribute) *capacityRefusal {
		if narrowed != nil {
			attrs = append(attrs, utils.LogAttr("groups", params.Groups))
		}
		return &capacityRefusal{reason: reason, sentence: sentence, attrs: attrs}
	}
	// A request that names its groups is not topped up from the backup tier here: max-participants: all
	// resolves to every upstream, which the named groups cannot fill, so it is refused below either way.
	if params.IncludeBackups && narrowed == nil {
		// max-participants: all (MAG-2783) fans out to the backup tier too, so a backup that can serve the
		// request is a candidate as well. The group check below still counts the primaries' groups alone,
		// as the selection does, although the quorum counts a backup's answer under its group-label.
		candidateProviders += c.backups
	}
	if params.MaxParticipants > candidateProviders {
		return refused(common.CrossValidationReasonInsufficientCapacity, "requested cross-validation maxParticipants exceeds available candidate endpoints",
			utils.LogAttr("maxParticipants", params.MaxParticipants),
			utils.LogAttr("candidateEndpoints", candidateProviders),
			utils.LogAttr("method", method),
			utils.LogAttr("addon", addon),
			utils.LogAttr("extensions", extensions),
			utils.LogAttr("GUID", ctx))
	}
	if params.MinGroups > candidateGroups {
		return refused(common.CrossValidationReasonInsufficientGroups, "cross-validation minGroups exceeds available distinct candidate provider groups",
			utils.LogAttr("minGroups", params.MinGroups),
			utils.LogAttr("candidateProviderGroups", candidateGroups),
			utils.LogAttr("method", method),
			utils.LogAttr("addon", addon),
			utils.LogAttr("extensions", extensions),
			utils.LogAttr("GUID", ctx))
	}
	// Per-group quorum (2.3) is stricter than MinGroups diversity: each of MinGroups groups must
	// independently reach AgreementThreshold matching responses. Two extra request-time guards:
	//   1. The shape must be self-consistent — MaxParticipants >= MinGroups * AgreementThreshold — so a
	//      caller-loosened max (or any effective params) can physically fit a quorum per group. This catches
	//      a caller-raised threshold, which config-time Validate cannot see, and a policy whose
	//      max-participants is primary or all and resolves too low here, which Validate skips.
	//   2. At least MinGroups candidate groups must EACH have >= AgreementThreshold providers; distinct-group
	//      count alone (checked above) is insufficient when a group has too few providers to ever corroborate.
	if params.PerGroupQuorum {
		if needed := params.MinGroups * params.AgreementThreshold; params.MaxParticipants < needed {
			return refused(common.CrossValidationReasonInsufficientCapacity, "per-group cross-validation requires maxParticipants >= minGroups * agreementThreshold",
				utils.LogAttr("maxParticipants", params.MaxParticipants),
				utils.LogAttr("minGroups", params.MinGroups),
				utils.LogAttr("agreementThreshold", params.AgreementThreshold),
				utils.LogAttr("needed", needed),
				utils.LogAttr("method", method),
				utils.LogAttr("GUID", ctx))
		}
		groupCounts := narrowed
		if groupCounts == nil {
			groupCounts = c.byGroup
		}
		adequateGroups := relaycore.QualifyingGroupCount(groupCounts, params.AgreementThreshold)
		if adequateGroups < params.MinGroups {
			return refused(common.CrossValidationReasonInsufficientGroups, "per-group cross-validation: too few candidate groups have enough providers to each reach the agreement threshold",
				utils.LogAttr("minGroups", params.MinGroups),
				utils.LogAttr("agreementThreshold", params.AgreementThreshold),
				utils.LogAttr("groupsWithEnoughProviders", adequateGroups),
				utils.LogAttr("candidateGroupCounts", groupCounts),
				utils.LogAttr("method", method),
				utils.LogAttr("addon", addon),
				utils.LogAttr("extensions", extensions),
				utils.LogAttr("GUID", ctx))
		}
	}
	return nil
}

// crossValidationGroupShortfall evaluates whether a set of per-group counts can still satisfy the group
// requirement of a cross-validation policy, returning the qualifying-group count and a non-empty structured
// fail reason when it cannot. For PerGroupQuorum a group qualifies only with >= AgreementThreshold members
// (so MinGroups groups can each reach their internal quorum); otherwise any non-empty group qualifies
// (MinGroups diversity). Used by the post-consistency-filter guard so per-group failures are caught before
// relays launch. Returns ("", 0-ok) shape: failReason == "" means the requirement is still satisfiable.
func crossValidationGroupShortfall(groupCounts map[string]int, params *common.CrossValidationParams) (qualifying int, failReason string) {
	if params == nil || params.MinGroups <= 1 {
		return len(groupCounts), ""
	}
	if params.PerGroupQuorum {
		qualifying = relaycore.QualifyingGroupCount(groupCounts, params.AgreementThreshold)
		if qualifying < params.MinGroups {
			return qualifying, common.CrossValidationReasonInsufficientGroups
		}
		return qualifying, ""
	}
	qualifying = len(groupCounts)
	if qualifying < params.MinGroups {
		return qualifying, common.CrossValidationReasonInsufficientGroups
	}
	return qualifying, ""
}

// crossValidationFailFastResult builds the minimal RelayResult returned on a request-time cross-validation
// fail-fast: no relay completed, so there is no upstream reply, but the cross-validation status and the
// structured failure reason are carried as response-header metadata. The interface listeners write this
// metadata onto the HTTP error response (alongside the JSON-RPC error body), so the client can distinguish
// a capacity/diversity failure from a generic upstream error without a parallel signalling mechanism.
func crossValidationFailFastResult(reason string) *common.RelayResult {
	return &common.RelayResult{
		StatusCode:                   http.StatusInternalServerError,
		CrossValidationFailureReason: reason,
		Reply: &pairingtypes.RelayReply{
			Metadata: []pairingtypes.Metadata{
				{Name: common.CROSS_VALIDATION_STATUS_HEADER_NAME, Value: "failed"},
				{Name: common.CROSS_VALIDATION_FAILURE_REASON_HEADER, Value: reason},
			},
		},
	}
}

// crossValidationFailFast records the request/failed cross-validation metrics for a request-time
// structural fail-fast and returns the minimal failure result. This path returns from SendParsedRelay
// BEFORE appendHeadersToRelayResult — where requests_total / failed_total are normally emitted — so without
// this a structural failure (insufficient-capacity / insufficient-groups) would never be counted. The
// fail-fast and normal return paths are mutually exclusive, so this never double-counts a quorum-time
// failure. No agreeing/disagreeing providers are reported because no relay completed. Emitted synchronously
// (a cheap counter increment on an already-failing path) so the count is deterministic for callers/tests.
//
// callersOwn is a refusal only the caller's own cross-validation headers made
// (chainlib.ErrCrossValidationHeadersAskTooMuch, MAG-6223). It counts nowhere here: a caller's error is
// never a failure in any metric, dashboard or alert (Part I R-0.3), and an alert on insufficient-capacity
// would otherwise fire on a caller whose headers ask too much. relay_end counts it, under its error_code.
func (rpcss *RPCSmartRouterServer) crossValidationFailFast(reason string, callersOwn bool, protocolMessage chainlib.ProtocolMessage) *common.RelayResult {
	if !callersOwn && rpcss.rpcSmartRouterLogs != nil && rpcss.listenEndpoint != nil {
		chainID, apiInterface, method := rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface, protocolMessage.GetApi().GetName()
		rpcss.rpcSmartRouterLogs.SetCrossValidationMetric(chainID, apiInterface, method, false, nil, nil)
		// Bounded by-reason breakdown for the structural fail-fast (insufficient-capacity / insufficient-groups).
		rpcss.rpcSmartRouterLogs.SetCrossValidationFailureMetric(chainID, apiInterface, method, reason)
	}
	return crossValidationFailFastResult(reason)
}

// internalRelayStateMachine builds the state machine for a relay the ROUTER crafted for itself —
// today the readiness/init health check's latest-block request, which sendCraftedRelays is the only
// producer of. It cross-validates nothing, and says so twice: no policy resolver, and
// forbidCallerCrossValidation set outright.
//
// A health check asks one question: can a provider answer? So it takes one session, and it takes
// whichever latest block that provider returns. Passing the resolver made an operator's
// cross-validation policy on the latest-block method apply to this request too, and then the two
// halves could not both be satisfied: the consensus check refuses before sending anything when
// len(sessions) < AgreementThreshold, so one session against a threshold of two failed every
// health check, for as long as the policy stood. The chain's health flag stayed false, /readyz
// answered 503, and under the published chart's readiness probe the pod never became Ready — so a
// router whose providers were all healthy, and whose client requests were succeeding with the
// agreement the policy asked for, received no traffic at all (MAG-3746).
//
// The forbid flag is not redundant with the nil resolver. Without it the machine falls through to
// its caller-header branch, so the seal would rest entirely on craftRelay happening to parse with
// nil metadata three frames away — give a crafted relay a directive header later, or reuse this
// path for another internal probe, and MAG-3746 returns with the suite green. The flag makes it
// structural instead of incidental.
//
// Asking for AgreementThreshold sessions instead would be the wrong repair, for a reason that does
// not depend on how often real nodes agree on a tip: a health check exists to report reachability,
// and readiness gated on a quorum reporting the SAME tip would fail on any disagreement between
// healthy nodes — while multiplying health-check traffic by the threshold every interval, to
// corroborate an answer no caller is ever given. (How often real nodes do disagree here is listed
// as unmeasured on the ticket, and nothing in this fix rests on it.)
//
// What this deliberately does NOT do is make readiness attest that a cross-validated method has
// quorum capacity right now. Readiness is per chain and interface, and the documented contract is
// that a chain "can serve relays" — a method whose policy is temporarily short of participants does
// not stop the chain serving every other method, and gating the whole chain on one method's policy
// would re-create the over-coupling this bug was. Capacity is still enforced per client request, by
// validateCrossValidationCapacity on the client path, which is where a caller learns of it.
//
// A client request is unaffected: it goes through SendParsedRelay, and an operator policy on the
// latest-block method still cross-validates what the caller is actually given.
func (rpcss *RPCSmartRouterServer) internalRelayStateMachine(ctx context.Context, usedProviders *routersession.UsedProviders, protocolMessage chainlib.ProtocolMessage) (RelayStateMachine, error) {
	config := SmartRouterStateMachineConfig()
	// The forbid flag below takes the machine's forbid-caller-cv branch, whose debug line would
	// otherwise name a per-method policy — one nobody wrote — on every health tick under
	// --debug-relays. Say what is actually happening instead.
	config.CallerCVIgnoredReason = "internal relay: the router's own health check is never cross-validated"
	return relaycore.NewUnifiedRelayStateMachine(
		ctx,
		usedProviders,
		rpcss,
		protocolMessage,
		nil, // no analytics: this relay is not a client request
		rpcss.debugRelays,
		config,
		relaypolicy.NewPolicy(SmartRouterPolicyConfig()),
		nil,  // no policy override: an operator policy must not reach a health check
		true, // and no caller headers either, whatever a future craftRelay puts on one
	)
}

// sendRelayWithRetries is the health probe: up to retries tries of the latest-block request, each at
// an endpoint the earlier tries did not use. Its verdict is ProbeHealthy once a try gets a result,
// ProbeInconclusive when an upstream answered but never with a result, and ProbeUnreachable when no
// upstream answered at all (see upstreamAnswerFrom for what counts as an answer).
func (rpcss *RPCSmartRouterServer) sendRelayWithRetries(ctx context.Context, retries int, initialRelays bool, protocolMessage chainlib.ProtocolMessage) (metrics.ProbeVerdict, error) {
	verdict := metrics.ProbeUnreachable
	var err error
	usedProviders := routersession.NewUsedProviders(nil)
	usedProviders.SetChainID(rpcss.listenEndpoint.ChainID)
	// This is the router's own health check, not a client: when the last chance lends it a disabled
	// endpoint, its answer must not switch that endpoint back on (MAG-4790, see relayInnerDirect).
	usedProviders.MarkRouterHealthCheck()

	// Selection comes from the method's own category only — see internalRelayStateMachine for why
	// an operator cross-validation policy must not reach a health check.
	stateMachine, err := rpcss.internalRelayStateMachine(ctx, usedProviders, protocolMessage)
	if err != nil {
		return metrics.ProbeUnreachable, err
	}

	// Get cross-validation parameters from the state machine (nil for Stateless/Stateful)
	crossValidationParams := stateMachine.GetCrossValidationParams()

	// Retained as a guard rail, not as a live check: internalRelayStateMachine can no longer
	// produce a CrossValidation selection, and validateCrossValidationCapacity returns nothing
	// for any other, so this cannot fail today. It stays because the alternative is a silent
	// hole if this path ever gains a selection that does cross-validate. Readiness deliberately
	// does not attest a policied method's quorum capacity — see internalRelayStateMachine.
	if _, err := rpcss.validateCrossValidationCapacity(ctx, stateMachine.GetSelection(), crossValidationParams, chainlib.GetAddon(protocolMessage), common.GetExtensionNames(protocolMessage.GetExtensions()), protocolMessage.GetApi().GetName()); err != nil {
		return metrics.ProbeUnreachable, err
	}

	usedEndpointsResets := 1
	for i := 0; i < retries; i++ {
		// Check if we even have enough endpoints to communicate with them all.
		// If we have 1 endpoint we will reset the used endpoints always.
		// Instead of spamming no pairing available on bootstrap
		if ((i + 1) * usedEndpointsResets) > rpcss.sessionManager.GetNumberOfValidProviders() {
			usedEndpointsResets++
			usedProviders.ClearUnwanted()
		}
		// One try, one short deadline. Bounding the try rather than the whole loop keeps the point of
		// the loop — up to `retries` attempts at different endpoints — while stopping any single hung
		// endpoint from consuming a client-sized budget. Cancelled on both exits below rather than
		// deferred, so a hung attempt from this try does not outlive it.
		tryCtx, cancelTry := context.WithTimeout(ctx, internalRelayTryTimeout)
		// One processor per try, built on the try's context (MAG-4639). An attempt cut off at its
		// try's deadline still delivers its response, late. A processor shared with the next try
		// would hand that response to it as its answer, and the next try would then cut off its own
		// attempt, so one stall would fail every try. On its own processor the late response lands
		// where nothing reads it. The state machine and its used providers stay shared, so each try
		// still goes to an endpoint the earlier ones did not use.
		//
		// Direct RPC flow: pass nil for availabilityDegrader since there are no provider-relay sessions.
		// QoS punishment for node errors is handled by the optimizer via AppendRelayFailure in OnSessionFailure.
		relayProcessor := relaycore.NewRelayProcessor(
			tryCtx,
			crossValidationParams,
			rpcss.rpcSmartRouterLogs,
			rpcss,
			stateMachine,
		)
		err = rpcss.sendRelayToEndpoint(tryCtx, 1, relaycore.GetEmptyRelayState(protocolMessage), relayProcessor, nil, nil)
		if errors.Is(err, routersession.PairingListEmptyError) {
			// we don't have pairings anymore, could be related to unwanted endpoints
			relayProcessor.GetUsedProviders().ClearUnwanted()
			err = rpcss.sendRelayToEndpoint(tryCtx, 1, relaycore.GetEmptyRelayState(protocolMessage), relayProcessor, nil, nil)
		}
		if err != nil {
			utils.FormatError("[-] failed sending init relay", err, []utils.Attribute{{Key: "GUID", Value: ctx}, {Key: "chainID", Value: rpcss.listenEndpoint.ChainID}, {Key: "APIInterface", Value: rpcss.listenEndpoint.ApiInterface}, {Key: "relayProcessor", Value: relayProcessor}}...)
		} else {
			err := relayProcessor.WaitForResults(tryCtx)
			if err != nil {
				utils.FormatError("[-] failed sending init relay", err, []utils.Attribute{{Key: "GUID", Value: ctx}, {Key: "chainID", Value: rpcss.listenEndpoint.ChainID}, {Key: "APIInterface", Value: rpcss.listenEndpoint.ApiInterface}, {Key: "relayProcessor", Value: relayProcessor}}...)
			} else {
				relayResult, err := relayProcessor.ProcessingResult()
				// ProcessingResult hands back a node error with err == nil when nothing succeeded. Only
				// a result is health; an error answer makes the probe inconclusive, below.
				if err == nil && relayResult != nil && relayResult.Reply != nil && relayProvesEndpointHealthy(relayResult) {
					utils.FormatDebug("[+] init relay succeeded",
						utils.LogAttr("GUID", ctx),
						utils.LogAttr("chainID", rpcss.listenEndpoint.ChainID),
						utils.LogAttr("APIInterface", rpcss.listenEndpoint.ApiInterface),
						utils.LogAttr("latestBlock", relayResult.Reply.LatestBlock),
						utils.LogAttr("endpoint", relayResult.ProviderInfo.ProviderAddress),
					)
					// Do NOT write tip state here. This crafted GET_BLOCKNUM relay already flowed
					// through sendRelayToEndpoint → sendRelayToDirectEndpoints →
					// harvestAndUpdateTipFromRelay, which drives ChainState.SetLatestBlock through the
					// anti-lie guard. A direct tip write here would bypass that guard, letting a
					// lying-high health-relay response ChainState rejected still move the router-wide
					// tip. The gated harvest is the single tip-update path.
					rpcss.relaysMonitor.LogRelay()
					verdict = metrics.ProbeHealthy
					// If this is the first time we send relays, we want to send all of them, instead of break on first successful relay
					// That way, we populate the endpoints with the latest blocks with successful relays
					if !initialRelays {
						cancelTry()
						break
					}
				} else if err != nil {
					utils.FormatError("[-] failed sending init relay", err, []utils.Attribute{{Key: "GUID", Value: ctx}, {Key: "chainID", Value: rpcss.listenEndpoint.ChainID}, {Key: "APIInterface", Value: rpcss.listenEndpoint.ApiInterface}, {Key: "relayProcessor", Value: relayProcessor}}...)
				} else if relayResult != nil && relayResult.Reply != nil {
					utils.FormatError("[-] init relay answered with an error", nil,
						utils.LogAttr("GUID", ctx),
						utils.LogAttr("chainID", rpcss.listenEndpoint.ChainID),
						utils.LogAttr("APIInterface", rpcss.listenEndpoint.ApiInterface),
						utils.LogAttr("endpoint", relayResult.ProviderInfo.ProviderAddress),
						utils.LogAttr("statusCode", relayResult.StatusCode),
						utils.LogAttr("reply", relayEndText(string(relayResult.Reply.Data))),
					)
				} else {
					utils.FormatError("[-] failed sending init relay - nil result", nil, []utils.Attribute{{Key: "GUID", Value: ctx}, {Key: "chainID", Value: rpcss.listenEndpoint.ChainID}, {Key: "APIInterface", Value: rpcss.listenEndpoint.ApiInterface}, {Key: "relayProcessor", Value: relayProcessor}}...)
				}
			}
		}
		// Read from this try's processor only: what reached it before the try's deadline. A try
		// that timed out holds nothing, which is no answer.
		if verdict == metrics.ProbeUnreachable && upstreamAnswerOf(relayProcessor) != upstreamAnswerNone {
			verdict = metrics.ProbeInconclusive
		}
		cancelTry()
		select {
		case <-ctx.Done():
			// The caller is gone; another attempt would only fail on the dead context.
			return verdict, ctx.Err()
		case <-time.After(RelayRetryBackoffDuration):
		}
	}

	return verdict, err
}

// sending a few latest blocks relays to RPC endpoints in order to have data for endpoint selection when relays start arriving
func (rpcss *RPCSmartRouterServer) sendCraftedRelays(retries int, initialRelays bool) (metrics.ProbeVerdict, error) {
	utils.FormatDebug("Sending crafted relays",
		utils.LogAttr("chainId", rpcss.listenEndpoint.ChainID),
		utils.LogAttr("apiInterface", rpcss.listenEndpoint.ApiInterface),
	)

	// Cancellable, so the RelayProcessor built from it has a Done to give up on. Without one, an
	// attempt that finishes after this function returns can park forever in SetResponse — the
	// internal path has no client to disconnect and no deadline of its own to close the context.
	// The router's own relays: the ones until the relays monitor's first healthy verdict are
	// boot's, the later ones probes (MAG-5598).
	source := common.ErrorSourceProbe
	if initialRelays {
		source = common.ErrorSourceBoot
	}
	ctx, cancel := context.WithCancel(common.WithErrorSource(utils.WithUniqueIdentifier(context.Background(), utils.GenerateUniqueIdentifier()), source))
	defer cancel()
	ok, relay, chainMessage, _ := rpcss.craftRelay(ctx)
	if !ok {
		return metrics.ProbeHealthy, nil
	}
	protocolMessage := chainlib.NewProtocolMessage(chainMessage, nil, relay, initRelaysDappId, initRelaysSmartRouterIp)
	return rpcss.sendRelayWithRetries(ctx, retries, initialRelays, protocolMessage)
}

// getLatestBlock is the GATED router-wide tip read: the per-chain ChainState OBSERVED tip when
// TTL-fresh, else 0 (never a stale value). It is shared by the request seenBlock / cache key,
// finality labels, AND cache finalization — a stale or too-high value must not reach finalization,
// which would falsely finalize a still-mutable block into the long-TTL store, globally and durably.
//
// It reads the guarded tip, not the strict consensus baseline (Topic C T1/D4): Recompute caps the
// tip at baseline+OutlierThreshold, a deliberate bounded loosening. The named residual is a 1-2
// endpoint pod with no majority to cap against, where a sub-threshold lie heals only after TTL. A 0
// merely UNDER-finalizes — the safe direction: isFinalizedForCacheWrite then falls back to the
// provider's own Reply.LatestBlock (self-scoped), so a no-tip pod degrades to per-reply finalization
// rather than trusting an unvetted global value.
//
// Archive ROUTING instead uses getLatestBlockAllowStale, which tolerates a slightly-stale tip.
// Cold-start (ChainState never initialized, or aged past TTL) returns 0 — the retired bootstrap
// atomic (T3) could never heal; the tip is re-seeded by the next observation.
func (rpcss *RPCSmartRouterServer) getLatestBlock() uint64 {
	if rpcss.chainState != nil {
		if block, ok := rpcss.chainState.GetLatestBlock(); ok && block > 0 {
			return uint64(block)
		}
	}
	return 0
}

// getLatestBlockAllowStale returns the last-known ChainState tip for archive ROUTING — the raw
// self-healing value (TTL-ignored, via GetLatestBlockAllowStale), 0 only before any tip has ever been
// observed. It deliberately diverges from getLatestBlock's strict-0-on-stale contract: archive
// routing only needs a recent-enough head to decide old-vs-recent, and a slightly-stale head
// mis-classifies at worst a handful of near-head blocks — whereas a strict 0 forces EVERY
// concrete-block request to the archive pool (archive_parser_rule.go:33). The tip self-heals both
// directions (SetLatestBlock grows it under the outlier guard and re-adopts a lower block once
// stale), so a stale value here cannot stay stuck on a lie the way the retired bootstrap atomic
// could. Cache FINALIZATION must NOT use this — it keeps the gated getLatestBlock (a stale or
// optimistic-high value there can falsely finalize).
func (rpcss *RPCSmartRouterServer) getLatestBlockAllowStale() uint64 {
	if rpcss.chainState != nil {
		if raw := rpcss.chainState.GetLatestBlockAllowStale(); raw > 0 {
			return uint64(raw)
		}
	}
	return 0
}

func (rpcss *RPCSmartRouterServer) SendRelay(
	ctx context.Context,
	url string,
	req string,
	connectionType string,
	dappID string,
	clientIp string,
	analytics *metrics.RelayMetrics,
	metadata []pairingtypes.Metadata,
) (relayResult *common.RelayResult, errRet error) {
	start := time.Now()
	// Inject client IP into context so IP forwarding (X-Forwarded-For) works when using HTTP listener.
	// GetIpFromGrpcContext reads from gRPC peer or from incoming metadata.
	if clientIp != "" {
		md := grpcmetadata.Pairs(common.IP_FORWARDING_HEADER_NAME, clientIp)
		ctx = grpcmetadata.NewIncomingContext(ctx, md)
	}

	// Extract W3C TraceContext (traceparent/tracestate) from incoming request headers
	// so that the relay span becomes a child of the caller's trace when present.
	ctx = tracing.ExtractHTTP(ctx, metadata)

	// Start the inbound SERVER span. It covers the full relay lifecycle
	// including parsing — all downstream helpers create child spans from
	// the resulting context. We also pin the span on the context via
	// WithRelaySpan so deeply nested helpers (e.g. cache lookup) can decorate
	// it directly without plumbing the span through every signature.
	ctx, span := tracing.StartServerSpan(ctx, tracing.SpanSendRelay)
	defer span.End()
	ctx = tracing.WithRelaySpan(ctx, span)

	chainId, apiInterface := rpcss.GetChainIdAndApiInterface()
	guid, _ := utils.GetUniqueIdentifier(ctx)
	tracing.RecordRelayAttributes(span, guid, chainId, apiInterface)
	if tracing.IsTraceBodyEnabled() {
		tracing.RecordBody(span, tracing.AttrRelayRequestBody, []byte(traceableRequestBody(apiInterface, req, metadata)))
	}

	protocolMessage, err := rpcss.ParseRelay(ctx, url, req, connectionType, dappID, clientIp, metadata)
	if err != nil {
		tracing.RecordError(span, err)
		// SendParsedRelay writes the event for every request that parses; this one never reaches it.
		// A request the parser refused is counted router:REQUEST_REFUSED (MAG-5250), under the method
		// the spec switches off when that is why it was refused, and as unparsed otherwise.
		rpcss.writeRelayEnd(ctx, relayEndInput{err: err, cause: err, start: start, dappID: dappID, parseRefused: true}).stamp(analytics)
		if analytics != nil {
			analytics.RefusedMethod = disabledMethodOf(err)
		}
		return nil, err
	}

	if api := protocolMessage.GetApi(); api != nil {
		tracing.RecordRelayMethod(span, api.Name)
	}

	// A subscription method over HTTP is refused before any provider is asked, and so is a batch that
	// holds one, whole (MAG-5279; rulebook Part I R-C, Part IV check J9): its notifications have no
	// connection to arrive on. Only the HTTP listeners call SendRelay; the WebSocket listener parses a
	// frame and serves a subscription itself.
	if err := subscriptionOverHTTPRefusal(apiInterface, protocolMessage); err != nil {
		tracing.RecordError(span, err)
		// A subscription method alone, or a batch of nothing else, is not counted (Part I R-D). A batch
		// that mixes one with other requests is counted as any batch, by the reply the client gets: the
		// router's refusal, router:REQUEST_REFUSED, under the batch's method, which the parser read.
		// ApiMethod stays empty, so the customer families count the request no more than before
		// (MAG-5250).
		rpcss.writeRelayEnd(ctx, relayEndInput{protocolMessage: protocolMessage, err: err, cause: err, start: start, dappID: dappID}).stamp(analytics)
		if analytics != nil {
			analytics.RefusedMethod = protocolMessage.GetApi().GetName()
		}
		return nil, err
	}

	return rpcss.SendParsedRelay(ctx, analytics, protocolMessage)
}

// subscriptionOverHTTPRefusal is why protocolMessage, a request an HTTP listener received, is refused
// as a JSON-RPC or Tendermint RPC subscription over HTTP (chainlib.SubscriptionOverHTTPRefusal): a
// subscription method, or a batch that holds one (MAG-5279). nil for any other request, and on any
// other interface. Subscriptions over WebSocket stay as they are.
func subscriptionOverHTTPRefusal(apiInterface string, protocolMessage chainlib.ProtocolMessage) error {
	if apiInterface != spectypes.APIInterfaceJsonRPC && apiInterface != spectypes.APIInterfaceTendermintRPC {
		return nil
	}
	return chainlib.SubscriptionOverHTTPRefusal(protocolMessage)
}

// ParseRelay gets the relay request data from the ChainListener,
// parses the request into an APIMessage, validates it against the spec,
// and constructs the relay request data for sending to RPC endpoints.
func (rpcss *RPCSmartRouterServer) ParseRelay(
	ctx context.Context,
	url string,
	req string,
	connectionType string,
	dappID string,
	clientIp string,
	metadata []pairingtypes.Metadata,
) (protocolMessage chainlib.ProtocolMessage, err error) {
	ctx, span := tracing.StartInternalSpan(ctx, tracing.SpanParseRelay)
	defer span.End()

	// The request's headers as the listener handed them over, directives included: the parts of a
	// batch that holds a write are parsed from them (SetPartParser below).
	requestMetadata := metadata
	// remove directive headers
	metadata, directiveHeaders := rpcss.DirectiveHeaders(metadata)
	extensions := rpcss.getExtensionsFromDirectiveHeaders(directiveHeaders)
	utils.FormatTrace("[Archive Debug] ParseRelay extensions",
		utils.LogAttr("extensions", extensions),
		utils.LogAttr("GUID", ctx))
	utils.FormatTrace("[Archive Debug] Calling chainParser.ParseMsg", utils.LogAttr("url", url), utils.LogAttr("req", req), utils.LogAttr("extensions", extensions), utils.LogAttr("chainParserType", rpcss.chainParser), utils.LogAttr("GUID", ctx))
	chainMessage, err := rpcss.chainParser.ParseMsg(url, []byte(req), connectionType, metadata, extensions)
	if err != nil {
		tracing.RecordError(span, err)
		return nil, err
	}
	// A request that holds a write takes no extension, one its router-extension names or one the
	// router would add (takesNoExtension), and its reply names every one it would have taken
	// (extensionsNotTaken).
	var notTaken []string
	if takesNoExtension(chainMessage) && (len(extensions.AdditionalExtensions) > 0 || extensions.ExtensionOverride != nil || len(chainMessage.GetExtensions()) > 0) {
		for _, name := range slices.Concat(common.GetExtensionNames(chainMessage.GetExtensions()), chainMessage.GetUnavailableExtensions()) {
			if !slices.Contains(notTaken, name) {
				notTaken = append(notTaken, name)
			}
		}
		// An empty override sets no extension: with no latest block, the archive rule would add one.
		chainMessage, err = rpcss.chainParser.ParseMsg(url, []byte(req), connectionType, metadata, extensionslib.ExtensionInfo{ExtensionOverride: []string{}})
		if err != nil {
			tracing.RecordError(span, err)
			return nil, err
		}
	}

	rpcss.HandleDirectiveHeadersForMessage(chainMessage, directiveHeaders)

	// A REST HEAD is parsed on the GET collection unless the spec has a HEAD one (MAG-3525): the relay
	// carries the method of the collection it was parsed on, the one the node is sent, so a HEAD sent as
	// a GET has the GET's cache key, and only the listener's reply drops the body.
	if connectionType == http.MethodHead && rpcss.listenEndpoint != nil && rpcss.listenEndpoint.ApiInterface == spectypes.APIInterfaceRest {
		if collection := chainMessage.GetApiCollection(); collection != nil && collection.CollectionData.Type != "" {
			connectionType = collection.CollectionData.Type
		}
	}

	// do this in a loop with retry attempts, configurable via a flag, limited by the number of endpoints
	reqBlock, _ := chainMessage.RequestedBlock()
	// RelayPrivateData.SeenBlock is the "highest block known to have existed" carried with the
	// request. It is the SINGLE producer of that field on this path, and every downstream consumer
	// reads it from there: LATEST_BLOCK resolution (resolveRequestedBlock), the cache key /
	// requested-block-for-cache, and the extension/archive rules. Topic C C-G repoints it from the
	// per-user consistency seenBlock to the one chain tip, which migrates all of those readers at
	// the source. getLatestBlock reports 0 when no fresh tip is known, which downstream treats
	// exactly as the absent-seenBlock case did.
	seenBlock := int64(rpcss.getLatestBlock())

	relayRequestData := relayprotocol.NewRelayData(ctx, connectionType, url, []byte(req), seenBlock, reqBlock, rpcss.listenEndpoint.ApiInterface, chainMessage.GetRPCMessage().GetHeaders(), chainlib.GetAddon(chainMessage), common.GetExtensionNames(chainMessage.GetExtensions()))
	protocolMessage = chainlib.NewProtocolMessage(chainMessage, directiveHeaders, relayRequestData, dappID, clientIp)
	chainlib.SetExtensionsNotTaken(protocolMessage, notTaken)
	// A batch that holds a write and a read is sent as two requests, its reads and its writes, each
	// parsed as this one was (MAG-5279 item 3, sendWriteBatchSplit).
	if holdsAWriteAndARead(protocolMessage) {
		chainlib.SetPartParser(protocolMessage, func(ctx context.Context, body []byte) (chainlib.ProtocolMessage, error) {
			return rpcss.ParseRelay(ctx, url, string(body), connectionType, dappID, clientIp, requestMetadata)
		})
	}
	return protocolMessage, nil
}

// takesNoExtension reports whether a request takes no extension, named by its router-extension or
// added by the router: one that holds a write. Extensions describe the blocks a request reads, and a
// write reads none.
func takesNoExtension(chainMessage chainlib.ChainMessage) bool {
	return chainlib.GetStateful(chainMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS
}

// extensionsNotTaken lists the extensions a request that holds a write was served without that it
// would have taken, named by its router-extension or added by the router, as ParseRelay recorded
// them. The reply names them in Router-Extension-Unavailable, as it names an extension no node
// offers, so a write's reply never reads as if it had taken them.
func (rpcss *RPCSmartRouterServer) extensionsNotTaken(protocolMessage chainlib.ProtocolMessage) []string {
	return chainlib.ExtensionsNotTaken(protocolMessage)
}

// unclearWriteError is what a write whose outcome we do not know ends with. "Failed" would be a
// claim we cannot support: our deadline cannot un-send a transaction, and reporting a failure
// invites a resubmit of one that may already be on chain.
//
// The message reads the same around its reason — "transaction status unclear: <reason>; the
// transaction may already have been submitted — verify on-chain before resubmitting" — so a client
// keying on the opening words or acting on the advice is unaffected by which reason it carries. The
// reason says why the outcome is unknown, and it has to be the true one (MAG-4380): every unclear
// write used to say "timeout reached before any node responded", including one where both nodes
// executed the transfer and both answers became a proxy's 502 within 0.3 s.
type unclearWriteError struct {
	reason string
}

func (e *unclearWriteError) Error() string {
	return "transaction status unclear: " + e.reason + "; the transaction may already have been submitted — verify on-chain before resubmitting"
}

// WriteOutcomeUnknownMessage makes an unclear write a common.WriteOutcomeUnknown: a listener that
// states no write verdict of its own (REST, MAG-5255) answers it with OUTCOME_UNKNOWN and Part I's
// sentence, the one JSON-RPC, Tendermint RPC and gRPC's transaction methods send for a write whose
// outcome is unknown. The reason is the router's own account: it stays in the error, which the
// router's log lines and relay_end carry, and out of the client's reply. No hash here: REST computes
// none yet (ticket 5257). The gRPC listener reads RouterSentence instead.
func (e *unclearWriteError) WriteOutcomeUnknownMessage() string {
	return unknownWriteMessage("")
}

var _ common.WriteOutcomeUnknown = (*unclearWriteError)(nil)

// RouterSentence is the whole message: the router wrote it from fixed words, so the gRPC listener
// answers the caller with it (common.RouterSentence).
func (e *unclearWriteError) RouterSentence() string { return e.Error() }

var _ common.RouterSentence = (*unclearWriteError)(nil)

// The reasons, in the order unclearWriteReason tries them. A timeout covers every deadline: the
// request's budget, the attempt's own, a dial or a response that timed out, and a gateway's 504.
var (
	// errUnknownWriteOutcome: no endpoint answered before a deadline.
	errUnknownWriteOutcome = &unclearWriteError{reason: "timeout reached before any node responded"}
	// errUnclearWriteNodeSilent: an endpoint answered, with a failure, but another one the write was
	// sent to did not answer before a deadline, and it may hold the transaction.
	errUnclearWriteNodeSilent = &unclearWriteError{reason: "timeout reached before every node responded"}
	// errUnclearWriteAnswerLost: every endpoint came back before a deadline, none with an answer, and
	// at least one connection broke after it was established (a reset, an EOF, a gateway's 502), so
	// that node may have executed the transaction and its answer was lost. Nothing timed out.
	errUnclearWriteAnswerLost = &unclearWriteError{reason: "a node's answer was lost after the transaction was sent"}
	// errUnclearWriteMayHaveRun: every endpoint came back before a deadline, none with an answer,
	// and at least one answered with an error that the chain's write rows read as "may have run"
	// (MAG-4909): the network refused it after submission, two transactions competed for an object,
	// or the node failed after it may have sent it. A REST write's redirect the router did not follow
	// is one too (MAG-6236). Nothing timed out and no connection broke.
	errUnclearWriteMayHaveRun = &unclearWriteError{reason: "a node's answer does not show whether the transaction ran"}
	// errUnclearWriteNoAnswer: every endpoint came back before a deadline, none with an answer, and
	// what leaves the outcome open is neither a timeout nor a broken connection: a cancellation, or
	// an error nothing classifies. It claims neither a timeout nor a delivery.
	errUnclearWriteNoAnswer = &unclearWriteError{reason: "a request to a node ended without an answer"}
)

// errUnclearWriteWatchStopped is the reason of a write subscription (a submit-and-watch) the router
// ended on purpose because the url it was open on left rotation and stayed out
// (EndSubscriptionsOutOfRotation, MAG-5868). The write was sent and nothing broke: the router stopped
// watching it, so the status the node would have pushed will not reach the client. Only an ended
// write subscription's final frame carries it (writeEndedReason); unclearWriteReason never returns
// it.
var errUnclearWriteWatchStopped = &unclearWriteError{reason: "the router stopped watching it after its node left rotation"}

// conversionRefusal returns the error of an attempt whose JSON gRPC request the method's message
// could not read, when no attempt got an answer; nil otherwise. That refusal is the caller's mistake
// and ends the relay (MAG-5676), so it is the reply: the listener answers it INVALID_ARGUMENT. The
// error the processor picks among failed attempts is not ordered, and another attempt can sit beside
// the refusal, such as one on a node that gave no definition of the method (MAG-5675), which is
// retried and so comes first. Picked, that error reached the client as Unknown.
func conversionRefusal(relayProcessor *relaycore.RelayProcessor) error {
	if relayProcessor == nil {
		return nil
	}
	successResults, nodeErrors, protocolErrors := relayProcessor.GetResultsData()
	if len(successResults) > 0 || len(nodeErrors) > 0 {
		return nil
	}
	for _, protocolError := range protocolErrors {
		if errors.Is(protocolError.Err, routersession.ErrGRPCRequestNotValidJSON) {
			return protocolError.Err
		}
	}
	return nil
}

// attemptsSent is how many of the attempts relayProcessor dispatched went out to a node: every one
// but those the router gave up on before sending the request (requestNeverSent), which relay_end
// reads not_sent (MAG-5134). An attempt still out counts as sent.
func attemptsSent(relayProcessor *relaycore.RelayProcessor) int {
	_, _, protocolErrors := relayProcessor.GetResultsData()
	notSent := 0
	for _, protocolError := range protocolErrors {
		if requestNeverSent(protocolError.Err) {
			notSent++
		}
	}
	return max(0, relayProcessor.GetUsedProviders().SessionsDispatched()-notSent)
}

// everyAttemptNotDescribed reports whether every attempt of relayProcessor was not sent because its
// node's descriptor source answered that it does not describe the method
// (routersession.NodeSaysNotDescribed): an answer, so another lookup would answer the same
// (MAG-5134). A node that serves no reflection gave no such answer: it may serve the method, and a
// binary call to it may succeed, so its attempt is a lookup that failed without an answer.
func everyAttemptNotDescribed(relayProcessor *relaycore.RelayProcessor) bool {
	_, _, protocolErrors := relayProcessor.GetResultsData()
	if len(protocolErrors) == 0 {
		return false
	}
	for _, protocolError := range protocolErrors {
		if !requestNeverSent(protocolError.Err) || !routersession.NodeSaysNotDescribed(protocolError.Err) {
			return false
		}
	}
	return true
}

// isGRPCWrite reports whether protocolMessage is a write on gRPC, sent to every provider. Of its
// outcomes the router states one, not_sent (refusedBeforeDispatch); the others are MAG-5128's.
func isGRPCWrite(protocolMessage chainlib.ProtocolMessage) bool {
	if chainlib.GetStateful(protocolMessage) != common.CONSISTENCY_SELECT_ALL_PROVIDERS {
		return false
	}
	collection := protocolMessage.GetApiCollection()
	return collection != nil && collection.CollectionData.ApiInterface == spectypes.APIInterfaceGrpc
}

// unclearWriteOutcomeFor reports whether a failed request was a write whose outcome we do not know:
// nil when the outcome is known, otherwise the unclearWriteError that names why it is not (see
// unclearWriteReason).
//
// The rule is silence: nothing succeeded, and some endpoint we asked did not answer at all — it may
// be holding the transaction. A hung endpoint records no error, so any rule inspecting only the
// error list misses it.
//
// Silence is not the whole of it. An endpoint whose connection died after the request went out has
// come back without answering, so when everyone came back we still ask whether any of them was cut
// off mid-delivery. A node error is a real reply and settles its endpoint, unless the chain's write
// rows read it as "may have run" (MAG-4909: Sui's GraphQL write).
//
// No record at all means either an attempt still in flight (unknown) or a request that never
// dispatched one (no pairings, everything filtered out, or a deadline before dispatch). An expired
// deadline alone does not prove delivery; uncertainty requires at least one dispatched endpoint.
//
// Evaluated here rather than in the results manager because a failed request reaches the client
// through either of two branches in SendParsedRelay; deciding once keeps that invisible.
func unclearWriteOutcomeFor(protocolMessage chainlib.ProtocolMessage, relayProcessor *relaycore.RelayProcessor) *unclearWriteError {
	return unclearWriteOutcome(protocolMessage, relayProcessor, true)
}

// unclearWriteOutcome is unclearWriteOutcomeFor's rule. redirectLeavesItOpen says whether a REST copy
// that met a redirect the router did not follow leaves the outcome open by itself (MAG-6236).
// mainsHandling asks with false and so keeps main's reading: beside a node's answer under a 2xx, such
// a copy does not make the write unknown by itself, as a sibling's 503 does not. Either way, when the
// outcome is open the copy counts as "may have run" in the reason.
func unclearWriteOutcome(protocolMessage chainlib.ProtocolMessage, relayProcessor *relaycore.RelayProcessor, redirectLeavesItOpen bool) *unclearWriteError {
	if chainlib.GetStateful(protocolMessage) != common.CONSISTENCY_SELECT_ALL_PROVIDERS {
		return nil
	}
	if relayProcessor == nil {
		// The request failed before a processor existed, so nothing was ever dispatched.
		return nil
	}
	if message, ok := protocolMessage.GetRPCMessage().(*rpcInterfaceMessages.GraphQLMessage); ok && message.IsNoopMutation() {
		return nil
	}

	successResults, nodeErrors, protocolErrors := relayProcessor.GetResultsData()
	answered := len(successResults) + len(nodeErrors) + len(protocolErrors)
	// Both sides of this comparison must count the same thing. answered is cumulative, so dispatched
	// is too. A write is one batch today (relaypolicy never sends one again, MAG-5232), but
	// SessionsLatestBatch resets on each new batch, and a per-batch count read against a cumulative
	// answered count would flip the verdict to "failed" while an endpoint is still silent.
	dispatched := relayProcessor.GetUsedProviders().SessionsDispatched()

	ranOutOfRoad := requestRanOutOfRoad(relayProcessor.GetStopReason())

	// A node error is a reply, so it settles that endpoint unless the chain's write rows read it as
	// "may have run" (the node-error loop below). A transport error may not: an unclassified one
	// proves nothing, and a reset, EOF or timeout can arrive after the request was already on the
	// wire.
	cutOffMidDelivery := false
	var cutOffs writeCutOffs
	for _, protocolError := range protocolErrors {
		protocolError = writeCopyReading(protocolError)
		// A request the router gave up on before it reached the node settles that endpoint: it
		// cannot hold the transaction (MAG-5676). Read by the error itself, since the text it is
		// classified by below names no cause and would read UNKNOWN_ERROR.
		if requestNeverSent(protocolError.Err) {
			continue
		}
		// A redirect the REST sender did not follow (MAG-5254: a same-site 301, 302 or 303, or any
		// redirect off the url's own site): the write reached the url, and a redirect, whatever its
		// status, does not prove the node behind it did not run the transaction first, so the copy may
		// have run (MAG-6236). It leaves the outcome open unless the caller keeps main's reading
		// (redirectLeavesItOpen).
		if errors.Is(protocolError.Err, routersession.ErrRedirectNotFollowed) {
			if redirectLeavesItOpen {
				cutOffMidDelivery = true
			}
			cutOffs.mayHaveRun++
		}
		var httpErr *routersession.HTTPStatusError
		isStatus := errors.As(protocolError.Err, &httpErr)
		if isStatus {
			outcome, known := graphQLWriteCopyOutcome(protocolMessage, httpErr.Body, httpErr.StatusCode)
			if known && outcome == rpcInterfaceMessages.GraphQLWriteRejected {
				continue // an explicit refusal settles this copy even under a gateway error status
			}
			if (known && outcome == rpcInterfaceMessages.GraphQLWriteMayHaveRun) || graphQLWriteCopyThrottled(protocolMessage, httpErr.StatusCode) {
				cutOffMidDelivery = true
				cutOffs.mayHaveRun++
			}
		}
		// Unmatched errors classify as UNKNOWN_ERROR, which carries the flag for the same reason,
		// so a nil check here would be dead code rather than a safety net.
		if protocolError.RouterError != nil && protocolError.RouterError.MayHaveReachedNode {
			cutOffMidDelivery = true
		}
		cutOffs.add(protocolError, ranOutOfRoad)
		// On a chain whose write rows decide (MAG-4909), a copy's verdict is its own, never the
		// read-side MayHaveReachedNode flag (Part I R-L): a failure with no status is the
		// transport's, and only its proof that nothing left makes the copy not sent
		// (writeCopyNotSent). Any other failure may have run, flag or not: a refused connection
		// known only from text, an unreachable network on a connection that was already open, a
		// failed TLS handshake.
		if !isStatus && graphQLWriteHasRows(protocolMessage) && !writeCopyNotSent(protocolError.Err) {
			cutOffMidDelivery = true
		}
	}
	// A node error settles its endpoint unless the chain's write rows say the transaction may have
	// run through that copy (MAG-4909): a reply came back, but it does not say whether it ran.
	for _, nodeError := range nodeErrors {
		if (nodeError.Reply != nil && writeCopyMayHaveRun(protocolMessage, nodeError.Reply.Data, nodeError.StatusCode)) || graphQLWriteCopyThrottled(protocolMessage, nodeError.StatusCode) {
			cutOffMidDelivery = true
			cutOffs.mayHaveRun++
		}
	}

	if !unknownWriteOutcome(len(successResults), answered, dispatched, ranOutOfRoad, cutOffMidDelivery) {
		return nil
	}
	return unclearWriteReason(answered, dispatched, cutOffs)
}

// withUnclearWriteStatus forces the HTTP status of an unclear-write reply to 500.
//
// Two statuses could otherwise reach the client, and both are wrong. buildFailureResult stamps 503
// when every recorded failure was a rate limit, and 503 is the status clients treat as "safe to
// retry" — precisely the wrong advice for a transaction that may already be broadcast, and it also
// points the blame at the router rather than at an upstream. And a node error carries the node's own
// status, typically 200, so an unclear write could go out looking like a success.
//
// Copied rather than mutated: returnedResult aliases a stored RelayResult, and the reply path is not
// the owner of it.
func withUnclearWriteStatus(result *common.RelayResult) *common.RelayResult {
	if result == nil {
		return nil
	}
	stamped := *result
	stamped.StatusCode = http.StatusInternalServerError
	// MAG-4218: an unclear write outcome is the one case where the router must speak instead of
	// the node. Drop the forwarded upstream answer so the listener renders the unclearWriteError and
	// its reason.
	stamped.ClientFacing = nil
	return &stamped
}

// relayFailureLogAttrs adds to a failed attempt's log line its classification and, when an
// upstream answered, the upstream's own status line and body (MAG-4481). The classification is
// the one the results manager records for the attempt: the sender's own when it wrapped one,
// otherwise the same message-based fallback. logged rewrites the upstream's body before its cut (a
// GraphQL write's signed bytes, MAG-5122); nil leaves it as is.
func relayFailureLogAttrs(err error, logged func(string) string, attrs ...utils.Attribute) []utils.Attribute {
	classified := common.AsRouterError(err)
	if classified == nil {
		classified = common.ClassifyError(common.DetectConnectionError(err), common.ChainFamilyUnknown, common.TransportGRPC, 0, err.Error())
	}
	attrs = append(attrs,
		utils.LogAttr("error_code", classified.Code),
		utils.LogAttr("error_name", classified.Name),
	)
	return append(attrs, routersession.UpstreamAnswerLogAttrsLogged(err, logged)...)
}

// withNoAnswerTimeout names the request's processing timeout in a 504 reply, which the relay
// processor builds without knowing it. It is the request's budget, not the time the failed attempt
// took: a connect timeout (1001) that gave up early still reads "within <processing timeout>".
// Copied rather than mutated, as in withUnclearWriteStatus.
func (rpcss *RPCSmartRouterServer) withNoAnswerTimeout(result *common.RelayResult, protocolMessage chainlib.ProtocolMessage) *common.RelayResult {
	cf := result.GetClientFacing()
	if cf == nil || !cf.TimedOut || cf.Timeout > 0 {
		return result
	}
	named := *cf
	named.Timeout, _ = rpcss.GetProcessingTimeout(protocolMessage)
	stamped := *result
	stamped.ClientFacing = &named
	return &stamped
}

// unknownWriteOutcome is the judgement, split out so it can be tested directly. Assumes the caller
// has established that this is a failed write.
func unknownWriteOutcome(successes, answered, dispatched int, ranOutOfRoad, cutOffMidDelivery bool) bool {
	if dispatched == 0 {
		return false // no endpoint was asked, so none can hold the transaction
	}
	if successes > 0 {
		return false // an endpoint served the write; that answer is the result
	}
	if answered == 0 {
		return ranOutOfRoad // nothing recorded: in flight only if the budget was spent
	}
	if answered < dispatched {
		return true // someone we asked is still silent, however loudly the others failed
	}
	// Everyone came back — but "came back" is not the same as answered. A connection that died
	// after the request went out settles nothing about whether the node received it, and neither
	// does a reply the chain's write rows read as "may have run".
	return cutOffMidDelivery
}

// writeCopyMayHaveRun reports whether one copy's reply to a write is one the chain's write rows read
// as "may have run" (MAG-4909). A write on a chain with no write rows, and every other interface's
// write, keep today's rule: a reply settles its endpoint.
func writeCopyMayHaveRun(message chainlib.ChainMessageForSend, body []byte, statusCode int) bool {
	outcome, known := graphQLWriteCopyOutcome(message, body, statusCode)
	return known && outcome == rpcInterfaceMessages.GraphQLWriteMayHaveRun
}

// graphQLWriteCopyOutcome is one copy's outcome by the chain's write rows. known is false for a
// read, a write on a chain without write rows, and every other interface.
func graphQLWriteCopyOutcome(message chainlib.ChainMessageForSend, body []byte, statusCode int) (rpcInterfaceMessages.GraphQLWriteOutcome, bool) {
	if message == nil {
		return 0, false
	}
	graphQLMessage, ok := message.GetRPCMessage().(*rpcInterfaceMessages.GraphQLMessage)
	if !ok || graphQLMessage == nil {
		return 0, false
	}
	return graphQLMessage.WriteOutcome(body, statusCode)
}

// graphQLWriteHasRows reports whether message is a GraphQL write on a chain whose write rows read its
// copies (MAG-4909).
func graphQLWriteHasRows(message chainlib.ChainMessageForSend) bool {
	if message == nil {
		return false
	}
	graphQLMessage, ok := message.GetRPCMessage().(*rpcInterfaceMessages.GraphQLMessage)
	return ok && graphQLMessage != nil && graphQLMessage.HasWriteRows()
}

// graphQLWriteCopyRefused reports whether one copy's reply refused a GraphQL write (Part I R-L
// "refused it"): by the chain's write rows where they exist (on Sui, W3-W8 and W12), and otherwise
// by status alone, the vendor speaking about our access: 401, 402, 403.
func graphQLWriteCopyRefused(message chainlib.ChainMessageForSend, body []byte, statusCode int) bool {
	if outcome, known := graphQLWriteCopyOutcome(message, body, statusCode); known {
		return outcome == rpcInterfaceMessages.GraphQLWriteRejected
	}
	switch statusCode {
	case http.StatusUnauthorized, http.StatusPaymentRequired, http.StatusForbidden:
		return true
	}
	return false
}

// graphQLWriteCopyThrottled reports whether a copy of a GraphQL write on a chain whose write rows have
// not shipped was answered 429. A gateway can throttle after it passed the write on, so a 429 does
// not prove the node did not run it: the copy may have run (MAG-5122, as JSON-RPC and Tendermint RPC
// read a 429). A chain with write rows reads its 429 by them (Sui: W3).
func graphQLWriteCopyThrottled(message chainlib.ChainMessageForSend, statusCode int) bool {
	if statusCode != http.StatusTooManyRequests || message == nil {
		return false
	}
	graphQLMessage, ok := message.GetRPCMessage().(*rpcInterfaceMessages.GraphQLMessage)
	return ok && graphQLMessage != nil && !graphQLMessage.HasWriteRows()
}

// traceableRequestBody is req as a span records it, metadata the request's headers. The request is
// not parsed yet, so the interface decides: a GraphQL or REST write's signed bytes never leave the
// router in a span, so any long base64 or hex run is taken out of those bodies (MAG-5122, MAG-5256),
// a REST form's too, and a REST body that is neither JSON nor a form (Aptos's BCS, raw CBOR:
// rpcInterfaceMessages.RESTBodyIsOpaque) is recorded as its length only.
func traceableRequestBody(apiInterface, req string, metadata []pairingtypes.Metadata) string {
	switch apiInterface {
	case spectypes.APIInterfaceGraphQL:
		return rpcInterfaceMessages.RedactGraphQLSignedBytes(req)
	case spectypes.APIInterfaceRest:
		if rpcInterfaceMessages.RESTBodyIsOpaque(rpcInterfaceMessages.RESTContentType(metadata), []byte(req)) {
			return rpcInterfaceMessages.OpaqueBodyForLog(len(req))
		}
		return rpcInterfaceMessages.RedactRESTSignedBytes(req)
	default:
		return req
	}
}

// writeCopyNotSent reports whether the router's own transport proves that no byte of a write copy
// left it (Part I R-L "not sent"): its dialer failed before a connection opened. The name did not
// resolve, the connection was refused, the network or the host was unreachable, or a proxy's dial
// failed. Never a timeout, since a timed-out dial and a timed-out reply read the same, never reply
// text, since a node's body can say anything, and never a dial after a redirect
// (routersession.ErrFailedAfterRedirect): the server that sent the redirect had the write.
func writeCopyNotSent(err error) bool {
	var netErr net.Error
	if err == nil || errors.Is(err, routersession.ErrFailedAfterRedirect) || (errors.As(err, &netErr) && netErr.Timeout()) {
		return false
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) && (opErr.Op == "dial" || opErr.Op == "proxyconnect") {
		return true
	}
	var dnsErr *net.DNSError
	return errors.As(err, &dnsErr)
}

// settledGraphQLWriteOutcome is the outcome of a GraphQL write that no copy took and none may have
// run (unclearWriteOutcomeFor found none), across its copies (Part I R-L):
//   - rejected: a copy refused it, and every other copy refused it too or was not sent;
//   - not_sent: every copy was not sent, or none was sent at all.
//
// It is "" when a copy's reply is forwarded as today, without a verdict: on a chain whose write rows
// have not shipped, a node's reply other than a refusal by status (GraphQL interface chapter, section
// 5, "No write rows yet").
func settledGraphQLWriteOutcome(protocolMessage chainlib.ProtocolMessage, relayProcessor *relaycore.RelayProcessor) string {
	if relayProcessor == nil || relayProcessor.GetUsedProviders().SessionsDispatched() == 0 {
		return writeOutcomeNotSent
	}
	successResults, nodeErrors, protocolErrors := relayProcessor.GetResultsData()
	if len(successResults) > 0 {
		// A served write on a chain with write rows took it; one on a chain without rows is a
		// node's reply forwarded as is.
		return ""
	}
	refused := false
	for _, nodeError := range nodeErrors {
		var body []byte
		if nodeError.Reply != nil {
			body = nodeError.Reply.Data
		}
		if !graphQLWriteCopyRefused(protocolMessage, body, nodeError.StatusCode) {
			return ""
		}
		refused = true
	}
	for _, protocolError := range protocolErrors {
		var httpErr *routersession.HTTPStatusError
		switch {
		case errors.As(protocolError.Err, &httpErr):
			if !graphQLWriteCopyRefused(protocolMessage, httpErr.Body, httpErr.StatusCode) {
				return ""
			}
			refused = true
		case !writeCopyNotSent(protocolError.Err):
			return ""
		}
	}
	if refused {
		return writeOutcomeRejected
	}
	return writeOutcomeNotSent
}

// writeCutOffs counts the failures of a write that its unclear reason tells apart.
type writeCutOffs struct {
	// timedOut: the endpoint did not answer before a deadline, whichever one ended it. That is what
	// relay_end calls a timeout (the budget, the attempt's deadline, a dial or a response that timed
	// out), plus a gateway's timeout (504), which is the same thing one hop further out.
	timedOut int
	// lost: the connection broke after it was established — a reset, an EOF, a gateway's 502 — so
	// the node may hold the transaction and its answer did not come back.
	lost int
	// mayHaveRun: the endpoint answered with an error the chain's write rows read as "may have run"
	// (writeCopyMayHaveRun), or a REST write's redirect the router did not follow (MAG-6236).
	mayHaveRun int
}

func (c *writeCutOffs) add(protocolError relaycore.RelayError, ranOutOfRoad bool) {
	switch {
	case protocolErrorOutcome(protocolError, ranOutOfRoad) == attemptOutcomeTimeout,
		protocolError.RouterError == common.RouterErrorNodeGatewayTimeout:
		c.timedOut++
	case protocolError.RouterError == common.RouterErrorConnectionReset,
		protocolError.RouterError == common.RouterErrorConnectionClosed,
		protocolError.RouterError == common.RouterErrorNodeBadGateway,
		// The server reset the stream or closed the connection to slow us down (ENHANCE_YOUR_CALM),
		// after it had taken the request (MAG-5487).
		protocolError.RouterError == common.RouterErrorNodeHTTP2RateLimited:
		c.lost++
	}
}

// writeCopyReading is a failed copy as the unclear-write check reads it. A copy the JSON-RPC sender
// failed on an upstream's 5xx is filed by its sender's verdict, which reads the body where the
// rulebook says the body decides (ClassifyAttemptError, MAG-6556): a 504 carrying the node's -32603
// is NODE_INTERNAL_ERROR. Whether such a copy may have reached the node, and how it was cut off, is
// its status's to say, whatever its body: a gateway's 502 or 504 may have passed the transaction on
// before it failed, and readJSONRPCAnswer reads a copy under such a status by its status too. So the
// check reads it by the status's own verdict (rpcInterfaceMessages.ServerStatusMayHaveReachedNode's
// reading), the verdict it read such a copy by before the sender's was filed. Any other copy is read
// by the verdict it was filed under.
func writeCopyReading(protocolError relaycore.RelayError) relaycore.RelayError {
	if sender := common.SenderRouterError(protocolError.Err); sender == nil || sender == common.RouterErrorUnknown {
		return protocolError
	}
	var httpErr *routersession.HTTPStatusError
	if !errors.As(protocolError.Err, &httpErr) || httpErr == nil || httpErr.StatusCode < http.StatusInternalServerError {
		return protocolError
	}
	protocolError.RouterError = common.ClassifyError(nil, common.ChainFamilyUnknown, common.TransportREST, httpErr.StatusCode, "")
	return protocolError
}

// unclearWriteReason names why a write's outcome is unknown. Call it only once unknownWriteOutcome
// has said so; it always returns a reason.
//
// An endpoint that came back with a timeout did not answer either, so it counts with the ones still
// silent. The first rule that applies wins:
//   - no endpoint answered before a deadline: errUnknownWriteOutcome;
//   - some did, not every one: errUnclearWriteNodeSilent. A timeout or a silence wins over a lost
//     answer: the request spent its time waiting on the node that never answered, which is what
//     the client lived through, and the advice is the same either way;
//   - a connection broke after it was established: errUnclearWriteAnswerLost;
//   - a node answered with an error its chain reads as "may have run": errUnclearWriteMayHaveRun;
//   - anything else, a cancellation or an error nothing classifies: errUnclearWriteNoAnswer.
func unclearWriteReason(answered, dispatched int, cutOffs writeCutOffs) *unclearWriteError {
	notAnswered := min(max(dispatched-answered+cutOffs.timedOut, 0), dispatched)
	switch {
	case notAnswered == dispatched:
		return errUnknownWriteOutcome
	case notAnswered > 0:
		return errUnclearWriteNodeSilent
	case cutOffs.lost > 0:
		return errUnclearWriteAnswerLost
	case cutOffs.mayHaveRun > 0:
		return errUnclearWriteMayHaveRun
	default:
		return errUnclearWriteNoAnswer
	}
}

// isGraphQLWrite reports whether protocolMessage is a GraphQL write. MAG-5122 states its write
// outcome on its own rows, with write_outcome.go's Router-Write-Outcome values (Part I R-L:
// accepted > unknown > rejected > not_sent): accepted on the chain's success row
// (setGraphQLWriteAccepted), unknown when unclearWriteOutcomeFor could not settle it (the HTTP 200
// unclear-write reply), rejected and not_sent from every copy's refusal or the transport's proof
// that it was not sent (settledGraphQLWriteOutcome), and not_sent too from the router's own refusal
// of a write before any provider is asked (MAG-3800). A node's reply forwarded on a chain whose write
// rows have not shipped carries none. JSON-RPC and Tendermint RPC state theirs in write_outcome.go
// (MAG-5232).
func isGraphQLWrite(protocolMessage chainlib.ProtocolMessage) bool {
	if chainlib.GetStateful(protocolMessage) != common.CONSISTENCY_SELECT_ALL_PROVIDERS {
		return false
	}
	collection := protocolMessage.GetApiCollection()
	return collection != nil && collection.CollectionData.ApiInterface == spectypes.APIInterfaceGraphQL
}

// ensureReplyHeader adds a header to result's reply, unless it is already there: a client reading a
// repeated header as a list would see the same value twice.
func ensureReplyHeader(result *common.RelayResult, name, value string) {
	if result.Reply == nil {
		result.Reply = &pairingtypes.RelayReply{}
	}
	for _, md := range result.Reply.Metadata {
		if md.Name == name {
			return
		}
	}
	result.Reply.Metadata = append(result.Reply.Metadata, pairingtypes.Metadata{Name: name, Value: value})
}

// ensureWriteOutcomeHeader adds Router-Write-Outcome to result's reply, unless it is already there.
func ensureWriteOutcomeHeader(result *common.RelayResult, outcome string) {
	ensureReplyHeader(result, common.WRITE_OUTCOME_HEADER_NAME, outcome)
}

// ensureGraphQLWriteOutcomeHeaders puts a GraphQL write's outcome on its reply (MAG-5122, Part I
// R-L): Router-Write-Outcome, and Router-Tx-Hash when the transaction's digest can be computed from the
// request (graphQLWriteDigest), so a client can look the transaction up whatever the outcome.
func ensureGraphQLWriteOutcomeHeaders(result *common.RelayResult, protocolMessage chainlib.ProtocolMessage, outcome string) {
	ensureReplyHeader(result, common.WRITE_OUTCOME_HEADER_NAME, outcome)
	if digest := graphQLWriteDigest(protocolMessage); digest != "" {
		ensureReplyHeader(result, common.TX_HASH_HEADER_NAME, digest)
	}
}

// appendGraphQLWriteOutcomeHeader adds Router-Write-Outcome: unknown (MAG-5122) to the reply of a
// GraphQL write whose outcome unclearWriteOutcomeFor could not settle.
func (rpcss *RPCSmartRouterServer) appendGraphQLWriteOutcomeHeader(result *common.RelayResult, protocolMessage chainlib.ProtocolMessage, unclear *unclearWriteError) {
	if result == nil || unclear == nil || !isGraphQLWrite(protocolMessage) {
		return
	}
	ensureGraphQLWriteOutcomeHeaders(result, protocolMessage, writeOutcomeUnknown)
}

// setGraphQLWriteAccepted sets the client HTTP status and outcome header on a served GraphQL
// write whose reply the chain's write rows read as accepted (MAG-4909): on Sui, the write field ran
// (W1: effects with SUCCESS or FAILURE, a transaction that ran and paid gas counting as accepted,
// MAG-4742), with or without errors beside it and under any status, or an error below it (W2). No
// other reply gets the header: not a node error (a refused transaction answers with a GraphQL error
// inside a 200, which still returns err == nil), and no write on a chain without write rows.
//
// The status is HTTP 200 even when the copy that ran came back inside a 429 or a 5xx (MAG-5122 T14,
// ruled on MAG-4909 on 18 Nov and confirmed on 23 Nov): most GraphQL clients read a 429 or a 5xx as
// a failure without reading the body, so the app may sign the transaction again and pay twice. It
// is the same reasoning as the unknown reply's 200 (graphQLUnclearWriteStatus).
//
// It reports whether it added the header.
func (rpcss *RPCSmartRouterServer) setGraphQLWriteAccepted(result *common.RelayResult, protocolMessage chainlib.ProtocolMessage) bool {
	if result == nil || result.IsNodeError || result.Reply == nil || !isGraphQLWrite(protocolMessage) {
		return false
	}
	if outcome, known := graphQLWriteCopyOutcome(protocolMessage, result.Reply.Data, result.StatusCode); known && outcome == rpcInterfaceMessages.GraphQLWriteAccepted {
		// ProcessingResult returns a copy of the winning result. Keep the provider attempt's
		// status for diagnostics and serve the finalized body to the client under HTTP 200.
		result.StatusCode = http.StatusOK
		ensureGraphQLWriteOutcomeHeaders(result, protocolMessage, writeOutcomeAccepted)
		return true
	}
	return false
}

// withSettledGraphQLWriteOutcome answers a GraphQL write that no copy took and none may have run by
// settledGraphQLWriteOutcome (MAG-5122, Part I R-L):
//   - rejected: the best-ranked refusal the relay already chose goes back as is (a 401, 402 or 403,
//     or a refusal row), with Router-Write-Outcome: rejected;
//   - not_sent: there is no node reply, so the router speaks (graphQLNotSentWriteStatus).
//
// A write with no verdict, a node's reply forwarded on a chain whose write rows have not shipped,
// comes back unchanged.
func (rpcss *RPCSmartRouterServer) withSettledGraphQLWriteOutcome(ctx context.Context, result *common.RelayResult, protocolMessage chainlib.ProtocolMessage, relayProcessor *relaycore.RelayProcessor) *common.RelayResult {
	switch settledGraphQLWriteOutcome(protocolMessage, relayProcessor) {
	case writeOutcomeRejected:
		if result == nil {
			return nil
		}
		ensureGraphQLWriteOutcomeHeaders(result, protocolMessage, writeOutcomeRejected)
	case writeOutcomeNotSent:
		result = rpcss.graphQLNotSentWriteStatus(ctx, result, protocolMessage)
		ensureGraphQLWriteOutcomeHeaders(result, protocolMessage, writeOutcomeNotSent)
	}
	return result
}

// graphQLNotSentWriteMessage is the sentence of the router's reply to a write no copy of which left
// it (Part I R-L, not_sent). It names no provider, url, address or transport error: a caller learns
// only that no provider received the transaction.
const graphQLNotSentWriteMessage = "no answer from upstream: not sent"

// graphQLNotSentWriteStatus answers a GraphQL write whose copies the transport proved were not sent
// (Part I R-L, not_sent; GraphQL chapter T16): HTTP 502, the router's GraphQL error document with
// the code NO_PROVIDER_ANSWER, write_outcome: not_sent, and tx_hash when the digest can be computed. Masked mode leaves it as is,
// as it does the unknown reply: write_outcome, tx_hash and guid are the client's safety signals, and
// the sentence holds nothing to mask. result may be nil.
func (rpcss *RPCSmartRouterServer) graphQLNotSentWriteStatus(ctx context.Context, result *common.RelayResult, protocolMessage chainlib.ProtocolMessage) *common.RelayResult {
	if result == nil {
		result = &common.RelayResult{}
	}
	stamped := *result
	stamped.StatusCode = http.StatusBadGateway
	stamped.ClientFacing = &common.ClientFacingError{
		UpstreamStatus:      http.StatusBadGateway,
		UpstreamBody:        chainlib.ConvertToGraphQLNotSentWriteError(graphQLNotSentWriteMessage, requestGUID(ctx), graphQLWriteDigest(protocolMessage)),
		UpstreamContentType: common.JSONContentType,
	}
	return &stamped
}

// graphQLUnknownWriteMessage is the ticket's required wording (MAG-5122, GraphQL interface
// chapter section 5, point 2): the digest sentence, then the chain's own sentence, which is Sui's —
// the only chain this interface serves right now. graphQLUnknownWriteLookUp is the digest sentence
// when the digest is known; without it, the sentence says how to look the transaction up anyway.
const (
	graphQLUnknownWriteOpening   = "Status unknown - this transaction may have been broadcast. "
	graphQLUnknownWriteLookUp    = "Look up %s before signing anything new. "
	graphQLUnknownWriteNoDigest  = "Look up the transaction on chain before signing anything new. "
	graphQLUnknownWriteSuiAdvice = "Re-sending the same signed bytes is safe. If you replace it, reuse the same input objects."
)

// graphQLUnknownWriteMessage is the unknown reply's message for a write whose transaction digest is
// digest, or "" when it cannot be computed.
func graphQLUnknownWriteMessage(digest string) string {
	lookUp := graphQLUnknownWriteNoDigest
	if digest != "" {
		lookUp = fmt.Sprintf(graphQLUnknownWriteLookUp, digest)
	}
	return graphQLUnknownWriteOpening + lookUp + graphQLUnknownWriteSuiAdvice
}

// graphQLUnclearWriteStatus answers a GraphQL write whose outcome unclearWriteOutcomeFor could not
// settle with HTTP 200 and a GraphQL error document, not withUnclearWriteStatus's 500 (MAG-5122,
// GraphQL interface chapter section 5, changed 15 Nov in the chapter's change log): a GraphQL
// client's retry link re-sends a mutation on a 5xx, which would double-send exactly the write this
// subtask exists to protect. result may be nil (the early no-results branch in SendParsedRelay has
// none to copy); the Router-Write-Outcome and Router-Tx-Hash headers are appendGraphQLWriteOutcomeHeader's
// job at the call site, not this function's.
//
// extensions.tx_hash is the transaction's digest by the chain's formula, computed from the
// transaction bytes in the request (MAG-4909, Sui data 3), so the client can look the transaction up.
// When the request does not let it be computed, tx_hash is left out and the message says how to look
// the transaction up without it: the ticket's own fallback.
func (rpcss *RPCSmartRouterServer) graphQLUnclearWriteStatus(ctx context.Context, result *common.RelayResult, protocolMessage chainlib.ProtocolMessage) *common.RelayResult {
	if result == nil {
		result = &common.RelayResult{}
	}
	stamped := *result
	stamped.StatusCode = http.StatusOK
	// Router-authored, not an upstream's bytes: UpstreamStatus/Body/ContentType is the one channel
	// the listener forwards verbatim — status included, no masking (chainlib.buildFailedRelayReply)
	// — so it is reused here to carry this router-written GraphQL document.
	digest := graphQLWriteDigest(protocolMessage)
	stamped.ClientFacing = &common.ClientFacingError{
		UpstreamStatus:      http.StatusOK,
		UpstreamBody:        chainlib.ConvertToGraphQLWriteOutcomeError(graphQLUnknownWriteMessage(digest), requestGUID(ctx), writeOutcomeUnknown, digest),
		UpstreamContentType: common.JSONContentType,
	}
	return &stamped
}

// graphQLWriteDigest is the digest of the transaction a GraphQL write carries, by its chain's
// formula, or "" when it cannot be computed.
func graphQLWriteDigest(protocolMessage chainlib.ProtocolMessage) string {
	if protocolMessage == nil {
		return ""
	}
	graphQLMessage, ok := protocolMessage.GetRPCMessage().(*rpcInterfaceMessages.GraphQLMessage)
	if !ok || graphQLMessage == nil {
		return ""
	}
	return graphQLMessage.TransactionDigest()
}

// wakeWaitCap bounds how long a client relay that ends an idle period (or arrives while the wake
// burst it triggered is still in flight) waits for the first endpoint poll to land before it is
// routed. One upstream round trip is the intent; the cap keeps a slow upstream from turning idle
// mode into a latency cliff — past it the request routes as on cold start: no fresh chain tip, so
// consistency pre-validation is skipped, and the burst keeps polling in the background.
const wakeWaitCap = time.Second

// awaitWakeIfIdle is idle mode's hook on the client relay path (endpointstate/idle.go). It stamps
// this relay as activity on the chain and, when the relay ends an idle period — or joins a wake
// burst already running — holds it until the first endpoint poll of that burst has recorded a
// fresh tip, capped at wakeWaitCap. With idle mode off, or on an active chain, it is one atomic
// swap and returns at once.
//
// It sits on SendParsedRelay, which every client transport reaches (HTTP via SendRelay, websocket
// unary messages directly) and the crafted health relay does not (sendRelayWithRetries), so the
// router's own five-minute health probe cannot keep a chain awake or count as the relay that
// woke it.
func (rpcss *RPCSmartRouterServer) awaitWakeIfIdle(ctx context.Context, now time.Time) {
	if rpcss.endpointChainTrackerManager == nil {
		return
	}
	wait := rpcss.endpointChainTrackerManager.NoteClientRelay(now)
	if wait == nil {
		return
	}
	// The hold waits on a provider, the burst's first poll, so it is the request's provider wait and
	// not the router's own latency (smartrouter_own_latency_milliseconds).
	defer beginProviderCall(ctx).end()
	timer := time.NewTimer(wakeWaitCap)
	defer timer.Stop()
	select {
	case <-wait:
	case <-timer.C:
		utils.FormatDebug("idle wake: routing before the first poll landed (wait cap reached)",
			utils.LogAttr("GUID", ctx),
			utils.LogAttr("waitCap", wakeWaitCap),
		)
	case <-ctx.Done():
	}
}

// awaitWakeUnlessInternalProbe is awaitWakeIfIdle for every client relay except one that carries
// INTERNAL_PROBE_HEADER_NAME. The hub's serving probes ask each published hostname a question every
// few minutes; counted as activity they would keep every probed chain awake forever and idle mode
// would never trigger (MAG-4797). Such a request neither stamps the chain nor waits on a wake burst:
// on an idle chain it is routed on the tips the router already has, as on cold start.
func (rpcss *RPCSmartRouterServer) awaitWakeUnlessInternalProbe(ctx context.Context, directiveHeaders map[string]string, now time.Time) {
	if _, probe := directiveHeaders[common.INTERNAL_PROBE_HEADER_NAME]; probe {
		return
	}
	rpcss.awaitWakeIfIdle(ctx, now)
}

func (rpcss *RPCSmartRouterServer) SendParsedRelay(
	ctx context.Context,
	analytics *metrics.RelayMetrics,
	protocolMessage chainlib.ProtocolMessage,
) (relayResult *common.RelayResult, errRet error) {
	// Sends a relay request directly to RPC endpoints
	// Uses quorum comparison if enabled to verify response consistency across multiple endpoints
	ctx, span := tracing.StartInternalSpan(ctx, tracing.SpanParsedRelay)
	defer span.End()

	// The method is known once the request is parsed, so it is set before relaying: a failed
	// request is counted under its method too (SetRelayMetrics, MAG-4081).
	if analytics != nil {
		analytics.ApiMethod = protocolMessage.GetApi().GetName()
	}

	// A batch that holds a write and a read is split by kind before any copy leaves (MAG-5279 item 3):
	// its reads and its writes are each relayed as a request of their own, and the request writes one
	// relay_end for both (splitRelayEnd). The add-on refusal below comes first (MAG-5953): such a batch is not split.
	if !rpcss.refusesWriteBatchForAddOn(protocolMessage) {
		if split, ok := rpcss.splitWriteBatch(ctx, protocolMessage); ok {
			return rpcss.sendWriteBatchSplit(ctx, analytics, protocolMessage, split)
		}
	}

	relaySentTime := time.Now()

	// A split batch's part is a relay, not a client request: the request counts itself once for both
	// parts (sendWriteBatchSplit).
	splitPart := isSplitPart(ctx)
	if !splitPart {
		rpcss.openRelays.Add(1)
		defer rpcss.openRelays.Add(-1)
	}

	// What the relay waits on its providers for; the rest of its time is the router's own. A split
	// batch's part counts on the wait of its request, which ends it (sendWriteBatchSplit).
	var providers *providerWait
	if !splitPart {
		ctx, providers = withProviderWait(ctx)
	}
	// The request's place among those that missed the cache and are out to a provider, kept with
	// --additional-cache-metrics.
	ctx, flight := rpcss.trackCacheFlight(ctx)
	defer flight.leave()
	// The request's seat in the in-flight merge (--inflight-merge). A provider call it leads, and
	// has not shared by the time the request ends, ends with nothing here.
	ctx, seat := rpcss.withMergeSeat(ctx)
	defer seat.end()

	// Every return below ends the relay, so the event is written once, here, from what it returned.
	// cause is the error the relay's processing ended with, before the unclear-write substitution.
	var relayProcessor *relaycore.RelayProcessor
	var cause error
	defer func() {
		relayResult, errRet = rpcss.finishGRPCWrite(protocolMessage, relayProcessor, relayResult, errRet)
		rpcss.noteRelayHealth(ctx, relayProcessor, relayResult, errRet)
		// How the request is counted on smartrouter_requests_outcome_total (MAG-5250) is read from
		// the event, on the request goroutine, before the listener hands analytics to the metrics.
		rpcss.writeRelayEnd(ctx, relayEndInput{
			protocolMessage: protocolMessage,
			processor:       relayProcessor,
			result:          relayResult,
			err:             errRet,
			cause:           cause,
			start:           relaySentTime,
			providers:       providers,
		}).stamp(analytics)
	}()

	// A batch that holds a write and takes an add-on a write in it does not need is refused before
	// anything is sent (MAG-5953, MAG-6398), as Part I R-C refuses a batch: HTTP 400, one
	// REQUEST_REFUSED object under id null, and not_sent for each write in Router-Write-Outcome
	// (refusedWriteBatchReply).
	if rpcss.refusesWriteBatchForAddOn(protocolMessage) {
		cause = errBatchHoldsAWriteAndAnAddOnRequest
		reply := refusedWriteBatchReply(ctx, protocolMessage)
		rpcss.appendHeadersToRelayResult(ctx, reply, 0, noAttempt{}, protocolMessage, protocolMessage.GetApi().GetName(), analytics, false)
		return reply, cause
	}

	// Idle mode: this is a client relay. Stamp it, and if it ends an idle period hold it (capped)
	// until the first endpoint poll has landed so it is routed on fresh tips. The wait counts
	// toward the end-to-end latency below on purpose — the client experienced it. A request
	// marked as our own monitoring is not activity and is routed without stamping.
	rpcss.awaitWakeUnlessInternalProbe(ctx, protocolMessage.GetDirectiveHeaders(), relaySentTime)
	var err error
	relayProcessor, err = rpcss.ProcessRelaySend(ctx, protocolMessage, analytics)
	providers.stop(time.Now())

	// Both failure returns below ask the same question, and the answer cannot differ between them.
	// Memoised so the results snapshot and its two locks are taken once.
	// nil when the write's outcome is known, otherwise the error naming why it is not. GraphQL's: a
	// JSON-RPC, Tendermint RPC or REST write states its verdict itself (verdictOfWrite), and a reply
	// that verdict leaves to the node goes back as it came, never as the unclear reply. Defense in
	// depth: no reply the verdict forwards is one unclearWriteOutcomeFor finds unclear, since a status
	// that may have reached the node is read by its status, so the guard changes no reply today; it
	// keeps a future rule from putting the unclear reply on such a write.
	var unknownWriteOnce sync.Once
	var unknownWriteAnswer *unclearWriteError
	unknownWrite := func() *unclearWriteError {
		if statesWriteOutcome(protocolMessage) {
			return nil
		}
		unknownWriteOnce.Do(func() {
			unknownWriteAnswer = unclearWriteOutcomeFor(protocolMessage, relayProcessor)
		})
		return unknownWriteAnswer
	}
	// A JSON-RPC, Tendermint RPC or REST write states its verdict itself (MAG-5232, MAG-5256,
	// write_outcome.go), in place of unknownWrite, which stays GraphQL's.
	var writeVerdictOnce sync.Once
	var writeVerdictAnswer writeVerdict
	var hasWriteVerdict bool
	verdictOfWrite := func() (writeVerdict, bool) {
		writeVerdictOnce.Do(func() {
			writeVerdictAnswer, hasWriteVerdict = writeVerdictFor(protocolMessage, relayProcessor, rpcss.directRelayChainScope(), rpcss.listenEndpoint.ChainID)
		})
		return writeVerdictAnswer, hasWriteVerdict
	}
	// A request that ended before any provider was asked: a pin on a provider the router cannot use,
	// no provider to ask, a deadline before the first dispatch. The listener writes the router's
	// error, and this reply carries the request's own headers on it, Router-Guid and
	// router-user-request-type among them, as every other failed reply does (MAG-5076; Part I §1:
	// Router-Guid on every reply). Returning nil sent the error with none. No attempt went out, so
	// the reply names no provider and no retry. Only the attempts that went out count: one the
	// router gave up on before sending it asked no node (requestNeverSent, MAG-5134), so a relay
	// whose every attempt is one gets this reply too. A gRPC write's says it was not sent
	// (Router-Write-Outcome: not_sent), as JSON-RPC's and Tendermint RPC's do (MAG-5232). A
	// cross-validated request is left out: the header builder would count a round that never ran.
	// ok is false for any other request.
	refusedBeforeDispatch := func() (refused *common.RelayResult, ok bool) {
		if relayProcessor == nil || relayProcessor.GetSelection() == relaycore.CrossValidation || attemptsSent(relayProcessor) != 0 {
			return nil, false
		}
		// A write's targets are recorded when selection picks them. The consistency gate can then
		// turn every one away, as it does a strict pin on a node too far behind the chain tip. No
		// node received this write, so router-fast-tx-participants must name none.
		relayProcessor.SetStatefulRelayTargets(nil)
		refused = &common.RelayResult{}
		rpcss.appendHeadersToRelayResult(ctx, refused, relayProcessor.ProtocolErrors(), relayProcessor, protocolMessage, protocolMessage.GetApi().GetName(), analytics, false)
		if isGRPCWrite(protocolMessage) {
			ensureWriteOutcomeHeader(refused, writeOutcomeNotSent)
		}
		return refused, true
	}
	if err != nil && (relayProcessor == nil || !relayProcessor.HasResults()) {
		// we can't send anymore, and we don't have any responses
		cause = err
		writeNoProvidersForAddon(err)

		// A request-time cross-validation fail-fast (capacity/diversity check that aborts before any relay
		// completes) produces no RelayResult, so the structured failure-reason header would otherwise be
		// dropped here. Synthesize a minimal result carrying it so the client can still distinguish a
		// capacity/diversity failure from a generic upstream error (the "reuse header channel" contract).
		if relayProcessor != nil {
			if reason := relayProcessor.GetCrossValidationFailFastReason(); reason != "" {
				failFast := rpcss.crossValidationFailFast(reason, errors.Is(err, chainlib.ErrCrossValidationHeadersAskTooMuch), protocolMessage)
				rpcss.recordCrossValidationFailFast(ctx, relayProcessor, protocolMessage, analytics, reason, failFast)
				return failFast, err
			}
		}

		// A write pinned to a router-select-provider name the router does not have is refused before
		// any provider is asked, so its reply says the write was never sent, as the listener's other
		// refusals of a GraphQL write do (MAG-3800; Part I R-Q, Part II Q8). The listener writes the
		// refusal, an HTTP 400 with REQUEST_REFUSED ("Selected provider is not configured.", on JSON-RPC
		// and Tendermint RPC with write_outcome not_sent in error.data), a router reply to a write that is
		// not HTTP 200 (MAG-5232; the add-on refusal of a batch, refusedWriteBatchReply, is another), and
		// passes this reply's headers on; only this function knows the request is a write.
		//
		// A REST write whose router-providers-block names every provider that could serve it is refused
		// the same way (routersession.ProvidersBlockedByCallerError, scoped to the request's route): the
		// REST listener answers that request with 400 and REQUEST_REFUSED (MAG-5255), and nothing was
		// sent, so the reply says not_sent (MAG-5256).
		if (isGraphQLWrite(protocolMessage) || statesWriteOutcome(protocolMessage)) && (errors.Is(err, routersession.SelectedProviderNotConfiguredError) ||
			(isRESTWrite(protocolMessage) && errors.Is(err, routersession.ProvidersBlockedByCallerError))) {
			refused, ok := refusedBeforeDispatch()
			if !ok {
				refused = &common.RelayResult{}
			}
			if isGraphQLWrite(protocolMessage) {
				ensureGraphQLWriteOutcomeHeaders(refused, protocolMessage, writeOutcomeNotSent)
			} else {
				stampVerdict(ctx, refused, protocolMessage, writeOutcomeNotSent, "")
			}
			return refused, err
		}

		// The replies below are the router's own, made when the budget ran out before any attempt
		// it dispatched came back. They carry this request's headers all the same, as a reply some
		// upstream produced does (MAG-3980). Returning before appendHeadersToRelayResult sent them
		// with no Router-* header at all: no Router-Guid for the customer to quote on the failure
		// hardest to diagnose, a silent upstream, and no Router-Retries or Router-Provider-Address to
		// say what was tried. unknownWrite is true only for a processor that dispatched, so the
		// processor is never nil there.
		//
		// A JSON-RPC, Tendermint RPC or REST write gets the router's reply that states its verdict:
		// unknown when a copy it dispatched is still silent, not sent when none was dispatched
		// (MAG-5232, MAG-5256).
		if verdict, ok := verdictOfWrite(); ok {
			dispatched := relayProcessor.GetUsedProviders().SessionsDispatched()
			if dispatched == 0 {
				// No node received this write, so router-fast-tx-participants names none (MAG-5076).
				relayProcessor.SetStatefulRelayTargets(nil)
			}
			reply, txHash := rpcss.writeOutcomeReply(ctx, protocolMessage, nil, verdict, err, dispatched)
			rpcss.appendHeadersToRelayResult(ctx, reply, relayProcessor.ProtocolErrors(), relayProcessor, protocolMessage, protocolMessage.GetApi().GetName(), analytics, false)
			stampVerdict(ctx, reply, protocolMessage, verdict.outcome, txHash)
			return reply, writeOutcomeReplyError(verdict, err)
		}
		if unclear := unknownWrite(); unclear != nil {
			var unclearResult *common.RelayResult
			if isGraphQLWrite(protocolMessage) {
				unclearResult = rpcss.graphQLUnclearWriteStatus(ctx, nil, protocolMessage)
			} else {
				unclearResult = withUnclearWriteStatus(&common.RelayResult{})
			}
			rpcss.appendHeadersToRelayResult(ctx, unclearResult, relayProcessor.ProtocolErrors(), relayProcessor, protocolMessage, protocolMessage.GetApi().GetName(), analytics, false)
			rpcss.appendGraphQLWriteOutcomeHeader(unclearResult, protocolMessage, unclear)
			return unclearResult, unclear
		}

		// A hung upstream: the request was dispatched and the processing budget ran out before any
		// attempt recorded a result. Nobody answered, so the client gets the router's 504 rather
		// than a 500 carrying "context deadline exceeded" (MAG-4481).
		if relayProcessor != nil && errors.Is(err, context.DeadlineExceeded) && relayProcessor.GetUsedProviders().SessionsDispatched() > 0 {
			processingTimeout, _ := rpcss.GetProcessingTimeout(protocolMessage)
			timedOut := &common.RelayResult{
				StatusCode: http.StatusGatewayTimeout,
				ClientFacing: &common.ClientFacingError{
					TimedOut:        true,
					Timeout:         processingTimeout,
					RouterErrorCode: common.RouterErrorContextDeadline.Code,
					RouterErrorName: common.RouterErrorContextDeadline.Name,
				},
			}
			// A cross-validated request that ran out of time with nothing back has fewer successful
			// responses than its threshold: insufficient-responses, the reason the processor gives
			// when too few came back. Without it the reply said failed with no reason, and
			// cross_validation_failed_total counted a failure its by-reason breakdown never saw.
			if relayProcessor.GetSelection() == relaycore.CrossValidation {
				timedOut.CrossValidationFailureReason = common.CrossValidationReasonInsufficientResponses
			}
			rpcss.appendHeadersToRelayResult(ctx, timedOut, relayProcessor.ProtocolErrors(), relayProcessor, protocolMessage, protocolMessage.GetApi().GetName(), analytics, false)
			return timedOut, err
		}

		// Any other request that ended before a provider was asked carries its own headers too
		// (MAG-5076, refusedBeforeDispatch above). A GraphQL write no copy of which left the router
		// says so (MAG-5122, Part I R-L: not_sent); only this function knows the request is a write.
		if refused, ok := refusedBeforeDispatch(); ok {
			if isGraphQLWrite(protocolMessage) {
				ensureGraphQLWriteOutcomeHeaders(refused, protocolMessage, writeOutcomeNotSent)
			}
			return refused, err
		}
		// A write no copy of which left the router keeps the router's own reply to a request it
		// could not send, with Router-Write-Outcome: not_sent (MAG-5122, Part I R-L).
		if isGraphQLWrite(protocolMessage) && relayProcessor == nil {
			notSent := &common.RelayResult{}
			ensureGraphQLWriteOutcomeHeaders(notSent, protocolMessage, writeOutcomeNotSent)
			return notSent, err
		}
		return nil, err
	}

	returnedResult, err := func() (*common.RelayResult, error) {
		_, processSpan := tracing.StartInternalSpan(ctx, tracing.SpanProcessingResult)
		defer processSpan.End()
		r, e := relayProcessor.ProcessingResult()
		if r != nil && r.Reply != nil {
			if tracing.IsTraceBodyEnabled() {
				traced := r.Reply.Data
				if redact := chainlib.SignedBytesRedactor(protocolMessage); redact != nil {
					traced = []byte(redact(string(traced)))
				}
				tracing.RecordBody(processSpan, tracing.AttrRelayResponseBody, traced)
			}
		}
		return r, e
	}()
	// A gRPC write a copy shows the chain took is answered with that copy (a Cosmos code 19 among
	// them, which the fan-out read as a refusal), before the headers below describe the reply.
	grpcWriteAccepted := false
	if gm := grpcWriteMessage(protocolMessage); gm != nil {
		if acceptedCopy := grpcAcceptedCopy(gm, relayProcessor, returnedResult); acceptedCopy != nil {
			returnedResult, err, grpcWriteAccepted = acceptedCopy, nil, true
		}
	}
	// So is an EVM transaction send that a copy shows the node holds (MAG-5242): the copy that
	// served it, or else one that answered "already known", which beats every other copy.
	evmWriteAccepted := false
	if readsEVMWriteAcceptance(protocolMessage) {
		if acceptedCopy, ok := evmAcceptedCopy(relayProcessor, returnedResult, err); ok {
			returnedResult, err, evmWriteAccepted = acceptedCopy, nil, true
		}
	}
	if err != nil {
		if refusal := conversionRefusal(relayProcessor); refusal != nil {
			err = refusal
		}
	}
	cause = err

	// Every attempt was one the router gave up on before sending it (requestNeverSent): no node
	// received the request (MAG-5134). The reply is the one a request that dispatched nothing gets.
	// A request whose JSON the method's message does not read stays the caller's mistake, refused
	// INVALID_ARGUMENT (conversionRefusal). One every provider asked answered it does not describe is
	// GRPCMethodNotDescribedError, which the listener answers UNIMPLEMENTED, as the node answers a
	// binary call; any other, a lookup that failed without such an answer, is GRPCRequestNotSentError,
	// which it answers UNAVAILABLE. Either replaces the router's raw error under Unknown.
	if err != nil {
		if refused, ok := refusedBeforeDispatch(); ok {
			switch {
			case errors.Is(err, routersession.ErrGRPCRequestNotValidJSON):
				return refused, err
			case everyAttemptNotDescribed(relayProcessor):
				return refused, fmt.Errorf("%w: %w", common.GRPCMethodNotDescribedError, err)
			default:
				return refused, fmt.Errorf("%w: %w", common.GRPCRequestNotSentError, err)
			}
		}
	}

	// A request-time cross-validation fail-fast (a capacity/diversity guard that aborted a LATER batch)
	// may have set a structural reason on the shared processor even though an EARLIER batch produced a
	// non-quorum result — so HasResults() was true and the early-return above was skipped, and the result
	// here carries only the final-eval reason (no-agreement / diversity-unmet). A structural reason
	// (insufficient-capacity / insufficient-groups: the fleet cannot satisfy the policy at all) is strictly
	// more actionable for the client than "the providers disagreed", so on a FAILURE prefer it rather than
	// letting the two reason channels disagree. Only on failure (err != nil): a later successful batch
	// leaves err == nil and must not inherit a stale fail-fast reason.
	if err != nil && relayProcessor != nil {
		preferStructuralFailureReason(returnedResult, relayProcessor.GetCrossValidationFailFastReason())
	}

	// Set the request-level Success once, on the request goroutine (both the success and failure
	// paths below flow through here). relayInnerDirect no longer writes analytics.Success, so a
	// detached CV straggler cannot race this or the downstream consumer (MAG-2187).
	if analytics != nil {
		analytics.Success = err == nil
	}

	// Cross-validation cache write: per-response writes are skipped in the relay goroutines (a
	// detached dissenting straggler would land last and overwrite the cache with the data the
	// quorum just outvoted). The consensus WINNER is written exactly once, here — and BEFORE
	// appendHeadersToRelayResult appends this request's cross-validation response headers to
	// returnedResult.Reply.Metadata, so the cached entry (a snapshot of the reply taken here, see
	// cacheWriteReplySnapshot) does not carry per-request CV/GUID headers that would then be
	// replayed verbatim to unrelated stateless requests on a cache hit. A winner served after
	// the request degraded is not written either (skipCacheWriteAfterDegrade, MAG-4729), nor one
	// a url held out of rotation gave (MAG-5134), nor one whose agreement is on one named field
	// alone (MAG-6645); writesCrossValidationWinner holds both rules.
	if err == nil && relayProcessor.GetSelection() == relaycore.CrossValidation && returnedResult != nil && returnedResult.Reply != nil {
		degraded := skipCacheWriteAfterDegrade(ctx, relayProcessor)
		if !degraded && writesCrossValidationWinner(relayProcessor.GetCrossValidationParams(), returnedResult) {
			rpcss.tryCacheWrite(ctx, protocolMessage, returnedResult)
		} else {
			rpcss.cacheWriteGated(protocolMessage, returnedResult, degraded)
		}
	}

	pendingProviders := rpcss.appendHeadersToRelayResult(ctx, returnedResult, relayProcessor.ProtocolErrors(), relayProcessor, protocolMessage, protocolMessage.GetApi().GetName(), analytics, err == nil)
	accepted := err == nil && rpcss.setGraphQLWriteAccepted(returnedResult, protocolMessage)
	if evmWriteAccepted {
		stampWriteOutcome(returnedResult, writeOutcomeAccepted, rpcss.evmAcceptedTxHash(protocolMessage, returnedResult))
	}

	// Start the async straggler watcher AFTER the headers snapshot (MAG-2187): it becomes the responses
	// channel's sole reader and resolves the exact pending set the header just reported. No-op when
	// nothing is pending or no consensus was reached.
	rpcss.watchCrossValidationStragglers(ctx, relayProcessor, returnedResult, protocolMessage, protocolMessage.GetApi().GetName(), pendingProviders, analytics)

	// Checked BEFORE the err branch, and independently of it. processNonCrossValidationResult returns
	// the first node error with err == nil whenever there are no successes, so gating this on
	// err != nil skipped exactly the case a write cares about most: one endpoint answered with an
	// error inside an HTTP 200 while a sibling was still silent and may have broadcast. That request
	// was reported to the client as the node's error, and counted as a SUCCESS in analytics.
	//
	// Safe to hoist: unclearWriteOutcomeFor returns nil unless this is a stateful relay with no
	// successes, so a served write and every read are unaffected.
	//
	// A JSON-RPC, Tendermint RPC or REST write states its verdict (MAG-5232, MAG-5256): an unknown or
	// not-sent write gets the router's reply, and a rejected one the node's best-ranked reply as it
	// came, with Router-Write-Outcome and Router-Tx-Hash. An accepted EVM write has its verdict already
	// (MAG-5242): accepted beats unknown, so a copy still silent beside it changes nothing.
	if verdict, ok := verdictOfWrite(); ok && !evmWriteAccepted {
		if verdict.outcome == writeOutcomeRejected {
			stampVerdict(ctx, returnedResult, protocolMessage, writeOutcomeRejected, rpcss.writeTxHash(protocolMessage, returnedResult.GetReply().GetData()))
		} else {
			if analytics != nil {
				analytics.Success = false
			}
			reply, txHash := rpcss.writeOutcomeReply(ctx, protocolMessage, returnedResult, verdict, err, relayProcessor.GetUsedProviders().SessionsDispatched())
			stampVerdict(ctx, reply, protocolMessage, verdict.outcome, txHash)
			return reply, writeOutcomeReplyError(verdict, err)
		}
	} else if unclear := unknownWrite(); unclear != nil && !grpcWriteAccepted {
		if analytics != nil {
			analytics.Success = false
		}
		// The reply keeps this request's headers; only the status and the message the client reads
		// are replaced. The underlying error goes to relay_end's attempts rather than being
		// concatenated into the reply — "failed relay, insufficient results" in front of "status
		// unclear" would tell the customer both things at once.
		//
		// GraphQL answers this case with HTTP 200 and a GraphQL error document instead of 500
		// (MAG-5122): a GraphQL client's retry link re-sends a mutation on a 5xx, which would
		// double-send the write this subtask exists to protect against.
		if isGraphQLWrite(protocolMessage) {
			unclearResult := rpcss.graphQLUnclearWriteStatus(ctx, returnedResult, protocolMessage)
			rpcss.appendGraphQLWriteOutcomeHeader(unclearResult, protocolMessage, unclear)
			return unclearResult, unclear
		}
		return withUnclearWriteStatus(returnedResult), unclear
	}
	// A GraphQL write that no copy took and none may have run: every copy refused it or was not
	// sent (MAG-5122). Its outcome goes on the reply the relay chose, or, when no copy left, the
	// router speaks.
	if !accepted && isGraphQLWrite(protocolMessage) {
		returnedResult = rpcss.withSettledGraphQLWriteOutcome(ctx, returnedResult, protocolMessage, relayProcessor)
	}
	if err != nil {
		returnedResult = rpcss.withNoAnswerTimeout(returnedResult, protocolMessage)
		// relay_end records this failure; a line beside it would make a reader count it twice.
		return returnedResult, utils.FormatErrorSilent("failed processing responses from RPC endpoints", err, utils.Attribute{Key: "GUID", Value: ctx}, utils.Attribute{Key: utils.KEY_REQUEST_ID, Value: ctx}, utils.Attribute{Key: utils.KEY_TASK_ID, Value: ctx}, utils.Attribute{Key: utils.KEY_TRANSACTION_ID, Value: ctx}, utils.LogAttr("endpoint", rpcss.listenEndpoint.Key()))
	}

	// MAG-4032: pin what a served write names to the upstream that holds it, before the caller can
	// read it back. recordWrite decides which answers show that: a result, or "already known".
	rpcss.readYourWrites.recordWrite(protocolMessage, returnedResult, rpcss.directRelayChainScope())

	if analytics != nil {
		currentLatency := time.Since(relaySentTime)
		analytics.Latency = currentLatency.Milliseconds()
		api := protocolMessage.GetApi()
		analytics.ComputeUnits = api.ComputeUnits
		if rpcss.smartRouterEndpointMetrics != nil && !splitPart {
			rpcss.smartRouterEndpointMetrics.RecordRouterEndToEndLatency(
				rpcss.listenEndpoint.ChainID,
				rpcss.listenEndpoint.ApiInterface,
				api.Name,
				float64(currentLatency.Milliseconds()),
			)
		}
	}
	return returnedResult, nil
}

// upstreamAnswer is what a relay's attempts show about its upstreams: whether any answered, and how.
type upstreamAnswer int

const (
	upstreamAnswerNone   upstreamAnswer = iota // no upstream answered: timeouts, transport errors, or nothing sent
	upstreamAnswerError                        // an upstream answered, but not with a result
	upstreamAnswerResult                       // an upstream answered with a result
)

// upstreamAnswerOf reads a relay processor's recorded attempts. A nil processor sent nothing.
func upstreamAnswerOf(processor *relaycore.RelayProcessor) upstreamAnswer {
	if processor == nil {
		return upstreamAnswerNone
	}
	successes, nodeErrors, protocolErrors := processor.GetResultsDetail()
	return upstreamAnswerFrom(successes, nodeErrors, protocolErrors)
}

// upstreamAnswerFrom is the readiness rule for one relay's attempts (MAG-4641). Readiness asks
// whether this replica reaches its upstreams: a replica that does not differs from its siblings,
// while an upstream's own failure reaches every replica alike. So an answer of any kind counts,
// and it needs positive evidence: a result, a node error, an upstream's HTTP error status, or a
// rate limit. Anything else is no answer, an uncatalogued failure included, which keeps the rule
// failing closed: a timeout, a refused or reset connection, a DNS or TLS failure, an attempt the
// router stopped, or nothing sent at all.
func upstreamAnswerFrom(successes []common.RelayResult, nodeErrors, protocolErrors []relaycore.RelayError) upstreamAnswer {
	for i := range successes {
		if relayProvesEndpointHealthy(&successes[i]) {
			return upstreamAnswerResult
		}
	}
	if len(successes) > 0 || len(nodeErrors) > 0 {
		return upstreamAnswerError
	}
	for i := range protocolErrors {
		if protocolErrorIsAnAnswer(protocolErrors[i]) {
			return upstreamAnswerError
		}
	}
	return upstreamAnswerNone
}

// protocolErrorIsAnAnswer reports whether a failed attempt ended on something its upstream sent. A
// rate limit and the JSON-RPC sender's HTTPStatusError are typed. REST fails an attempt on an error
// status with a plain error, after copying the reply's node-error and rate-limit flags onto the
// attempt's result, so those flags are the evidence there.
func protocolErrorIsAnAnswer(protocolError relaycore.RelayError) bool {
	err := protocolError.GetError()
	if protocolError.RouterError.IsRateLimited() || errors.Is(err, common.StatusCodeError429) {
		return true
	}
	var status *routersession.HTTPStatusError
	if errors.As(err, &status) {
		return true
	}
	if protocolError.Response == nil {
		return false
	}
	result := &protocolError.Response.RelayResult
	return result.IsNodeError || result.IsRateLimited
}

// relayHealthSignal is what one client relay tells the chain's readiness monitor.
type relayHealthSignal int

const (
	relayHealthNone       relayHealthSignal = iota // nothing about reach: a cache hit, a client that hung up, an upstream's error answer
	relayHealthServed                              // an upstream answered it with a result
	relayHealthUnanswered                          // no upstream answered it
)

// relayHealthSignalOf classifies a finished client relay by the rule the health probe uses. A
// result proves the chain healthy. No answer at all is reason to probe now. An upstream's error
// answer says the replica reaches it, which is nothing to act on: it is the caller's mistake (a
// revert, a bad parameter) as often as the upstream's.
func relayHealthSignalOf(ctx context.Context, processor *relaycore.RelayProcessor, result *common.RelayResult, err error) relayHealthSignal {
	if common.IsClientCancellation(err, ctx) {
		return relayHealthNone
	}
	if result != nil && servedFromCache(result) {
		return relayHealthNone
	}
	switch upstreamAnswerOf(processor) {
	case upstreamAnswerResult:
		return relayHealthServed
	case upstreamAnswerError:
		return relayHealthNone
	default:
		return relayHealthUnanswered
	}
}

// noteRelayHealth feeds a finished client relay to the readiness monitor: a served relay proves the
// chain healthy and defers the probe, and one no upstream answered brings the probe forward to
// decide.
func (rpcss *RPCSmartRouterServer) noteRelayHealth(ctx context.Context, processor *relaycore.RelayProcessor, result *common.RelayResult, err error) {
	switch relayHealthSignalOf(ctx, processor, result, err) {
	case relayHealthServed:
		rpcss.relaysMonitor.LogRelay()
	case relayHealthUnanswered:
		rpcss.relaysMonitor.ProbeSoon()
	}
}

func (rpcss *RPCSmartRouterServer) GetChainIdAndApiInterface() (string, string) {
	return rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface
}

// RecordNodeError is relaycore.NodeErrorRecorder: the relay processor counts each node error it
// meters into the router's own tally (MAG-4718), under the request's name as relay_end gives it
// (relayAnswerMethod, MAG-5422).
func (rpcss *RPCSmartRouterServer) RecordNodeError(chainID, apiInterface, providerAddress string, protocolMessage chainlib.ProtocolMessage) {
	rpcss.relayErrors.RecordNodeError(chainID, apiInterface, providerAddress, relayAnswerMethod(protocolMessage, apiInterface))
}

type grpcRequestHealthKey struct{}

func (rpcss *RPCSmartRouterServer) ProcessRelaySend(ctx context.Context, protocolMessage chainlib.ProtocolMessage, analytics *metrics.RelayMetrics) (*relaycore.RelayProcessor, error) {
	ctx, span := tracing.StartInternalSpan(ctx, tracing.SpanProcessRelaySend)
	defer span.End()

	// make sure all of the child contexts are cancelled when we exit
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// One holder for the request's read faults held on the node's error document, shared by all its
	// attempts (MAG-5417).
	ctx = withReadFaultHolder(ctx)
	usedProviders := routersession.NewUsedProviders(protocolMessage)
	usedProviders.SetChainID(rpcss.listenEndpoint.ChainID)
	// A not-found the not-found rule treats as the answer answers the read, as data does: the faults
	// held for its other providers now count, and a later one counts at once (MAG-6332). The relay
	// processor reports each one it counts, with the provider that gave it, read by the verdict the
	// read's policy acts on, on every interface (relaycore.WithNotFoundAnswerHook), unless the request
	// itself carries a not-found row's words, which a node may quote back. The provider that gave it
	// is scored as before: a not-found is no proof its endpoint serves (relayProvesEndpointHealthy).
	// Not for the router's own health check, as for an answer with data.
	holder := readFaultHolderOf(ctx)
	ctx = relaycore.WithNotFoundAnswerHook(ctx, func(provider string) {
		if !usedProviders.IsRouterHealthCheck() {
			holder.answer(provider)
		}
	})
	// A read whose attempts all met such a fault makes one more attempt past its limits, when a
	// provider not yet asked could take it (relaycore.DecidingAttemptGate).
	ctx = relaycore.WithDecidingAttemptGate(ctx, rpcss.newReadDecidingAttemptGate(ctx, protocolMessage, usedProviders))
	if rpcss.listenEndpoint.ApiInterface == spectypes.APIInterfaceGrpc {
		ctx = context.WithValue(ctx, grpcRequestHealthKey{}, &routersession.RequestEndpointHealth{})
	}

	// Record retry count when this span ends. BatchNumber is incremented once per
	// GetSessions success (one batch may contain N parallel sessions for cross-validation,
	// so parallel calls don't inflate retry_count). retry_count = max(0, batches - 1).
	defer func() {
		tracing.RecordRetryCount(span, usedProviders.BatchNumber()-1)
	}()

	// Create state machine first - it determines Selection type based on per-method policy + headers
	stateMachine, err := NewSmartRouterRelayStateMachineWithPolicy(ctx, usedProviders, rpcss, protocolMessage, analytics, rpcss.debugRelays, rpcss.crossValidationResolver, rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface)
	if err != nil {
		tracing.RecordError(span, err)
		return nil, err
	}

	// Get cross-validation parameters from the state machine (nil for Stateless/Stateful)
	crossValidationParams := stateMachine.GetCrossValidationParams()

	// Validate the requested fan-out against the live candidate-endpoint count BEFORE constructing the
	// processor. The processor sizes its response channel from that fan-out, and this check is the only
	// thing that bounds MaxParticipants by the endpoints that actually exist, so a rejected request must
	// never reach the constructor. The ordering was copied from the initial/health relay path in
	// sendRelayWithRetries (MAG-2796), where the same call now cannot fire — that path stopped being
	// able to select CrossValidation (MAG-3746) — so this is the only place the bound is enforced.
	if reason, err := rpcss.validateCrossValidationCapacity(ctx, stateMachine.GetSelection(), crossValidationParams, chainlib.GetAddon(protocolMessage), common.GetExtensionNames(protocolMessage.GetExtensions()), protocolMessage.GetApi().GetName()); err != nil {
		// Nothing will be relayed on this path, so the processor exists only to carry the structured reason
		// back to SendParsedRelay. Build it with the single-relay defaults rather than the caller's params:
		// a request rejected for asking too many endpoints must not size an allocation from the very value
		// that was just rejected. validateCrossValidationCapacity only errors when selection is
		// CrossValidation, so the processor still needs non-nil params here.
		failFastParams := common.DefaultCrossValidationParams
		relayProcessor := relaycore.NewRelayProcessor(
			ctx,
			&failFastParams,
			rpcss.rpcSmartRouterLogs,
			rpcss,
			stateMachine,
		)
		if reason != "" {
			relayProcessor.SetCrossValidationFailFastReason(reason)
		}
		tracing.RecordError(span, err)
		// Return the processor (not nil) so SendParsedRelay can read the fail-fast reason and surface the
		// failure-reason header to the client.
		return relayProcessor, err
	}

	// A cross-validated request that names its provider groups asks the providers of those groups
	// alone (MAG-6214): every other provider, primary or backup, is left out of the whole request,
	// as a provider the caller named in router-providers-block is. Done after the capacity guard, which
	// has already refused a request the named groups cannot fill.
	if stateMachine.GetSelection() == relaycore.CrossValidation && crossValidationParams != nil && len(crossValidationParams.Groups) > 0 {
		usedProviders.ExcludeProviders(rpcss.sessionManager.ProvidersOutsideGroups(crossValidationParams.Groups))
	}

	// Direct RPC flow: pass nil for availabilityDegrader since there are no provider-relay sessions.
	// QoS punishment for node errors is handled by the optimizer via AppendRelayFailure in OnSessionFailure.
	relayProcessor := relaycore.NewRelayProcessor(
		ctx,
		crossValidationParams,
		rpcss.rpcSmartRouterLogs,
		rpcss,
		stateMachine,
	)
	// Cross-validation remains strict: accepting stale participants would change
	// the caller's requested validation contract. Stateless/stateful requests get
	// a request-local fallback that is activated only after normal selection has
	// exhausted every non-rejected candidate.
	var consistencyFallback *consistencyFallbackState
	if stateMachine.GetSelection() != relaycore.CrossValidation {
		consistencyFallback = newConsistencyFallbackState()
	}

	relayTaskChannel, err := relayProcessor.GetRelayTaskChannel()
	if err != nil {
		tracing.RecordError(span, err)
		return relayProcessor, routerFault{err}
	}

	// The loop's per-task scaffolding is DEBUG: it fires once per batch and reports nothing the
	// relay_end event does not already carry once per request.
	utils.FormatDebug("[RPCSmartRouterServer] task channel loop started",
		utils.LogAttr("GUID", ctx),
	)

	taskErr, done := runRelayTasks(ctx, relayTaskChannel, relayProcessor, func(taskCtx context.Context, task relaycore.RelayStateSendInstructions) error {
		return sendRelayTaskWithConsistencyFallback(
			taskCtx,
			stateMachine.GetSelection(),
			consistencyFallback,
			relayProcessor.GetUsedProviders(),
			func() error {
				return rpcss.sendRelayToEndpoint(taskCtx, task.NumOfProviders, task.RelayState, relayProcessor, consistencyFallback, task.Analytics)
			},
		)
	})
	if done {
		if taskErr != nil {
			tracing.RecordError(span, taskErr)
		}
		return relayProcessor, taskErr
	}

	// shouldn't happen.
	utils.FormatError("CHANNEL CLOSED UNEXPECTEDLY", nil,
		utils.LogAttr("GUID", ctx),
	)
	return relayProcessor, routerFault{utils.FormatError("ProcessRelaySend channel closed unexpectedly", nil)}
}

// relayTaskSink is what runRelayTasks tells about the request's tasks: the relay processor.
type relayTaskSink interface {
	SetStopReason(reason string)
	UpdateBatch(err error)
}

// runRelayTasks carries out the state machine's instructions until it says the request is done, and
// returns that instruction's error with done set; done is false only if the channel closed first.
// dispatch sends one instruction's attempts, on a context that carries the instruction's clock, when
// the request's budget ends and when the attempts' window starts (withRequestClock), and, for the
// deciding attempt, its mark (withDecidingDispatch); its result goes back to the state machine through
// the sink's UpdateBatch.
//
// A copy goes out only within the router timeout (rulebook Part I R-Q). An attempt the state machine
// asked for just before the request's budget ended can reach this loop after it: it is not sent, and
// the loop waits for the stop the state machine sends at the budget's end (MAG-6428). Nothing was
// taken for it, so nothing is released or reported to the batch.
func runRelayTasks(ctx context.Context, tasks <-chan relaycore.RelayStateSendInstructions, sink relayTaskSink,
	dispatch func(taskCtx context.Context, task relaycore.RelayStateSendInstructions) error,
) (taskErr error, done bool) {
	for task := range tasks {
		utils.FormatDebug("[RPCSmartRouterServer] task received",
			utils.LogAttr("is_done", task.IsDone()),
			utils.LogAttr("has_error", task.Err != nil),
			utils.LogAttr("num_providers", task.NumOfProviders),
			utils.LogAttr("GUID", ctx),
		)

		if task.IsDone() {
			// Hand the state machine's reason to the processor for the request's final line.
			sink.SetStopReason(task.StopReason)
			return task.Err, true
		}
		if task.BudgetSpentAt(time.Now()) {
			utils.FormatDebug("[RPCSmartRouterServer] request budget spent, sending no further copy",
				utils.LogAttr("num_providers", task.NumOfProviders),
				utils.LogAttr("GUID", ctx),
			)
			continue
		}
		utils.FormatTrace("[RPCSmartRouterServer] ProcessRelaySend - task", utils.LogAttr("GUID", ctx), utils.LogAttr("numOfEndpoints", task.NumOfProviders))
		// The deciding attempt's dispatch carries its own mark, so no other dispatch of the request
		// is taken for it (withDecidingDispatch).
		taskCtx := withRequestClock(ctx, task)
		if task.DecidingAttempt {
			taskCtx = withDecidingDispatch(taskCtx)
		}
		err := dispatch(taskCtx, task)

		utils.FormatDebug("[RPCSmartRouterServer] updating batch",
			utils.LogAttr("error", err),
			utils.LogAttr("GUID", ctx),
		)

		sink.UpdateBatch(err)
	}
	return nil, false
}

// getEarliestBlockHashRequestedFromCacheReply folds the reply's BlocksHashesToHeights into
// (latest, earliest). Every reply carries an empty list today: the router writes no
// block-hash→height mappings (MAG-3807), so the lookup's question is always answered empty and
// this returns (NOT_APPLICABLE, NOT_APPLICABLE) on every request. Kept, with its callers, for
// MAG-3892 — the day something writes them, the read side is already in place.
func (rpcss *RPCSmartRouterServer) getEarliestBlockHashRequestedFromCacheReply(cacheReply *pairingtypes.CacheRelayReply) (int64, int64) {
	blocksHashesToHeights := cacheReply.GetBlocksHashesToHeights()
	earliestRequestedBlock := spectypes.NOT_APPLICABLE
	latestRequestedBlock := spectypes.NOT_APPLICABLE

	for _, blockHashToHeight := range blocksHashesToHeights {
		if blockHashToHeight.Height >= 0 && (earliestRequestedBlock == spectypes.NOT_APPLICABLE || blockHashToHeight.Height < earliestRequestedBlock) {
			earliestRequestedBlock = blockHashToHeight.Height
		}
		if blockHashToHeight.Height >= 0 && (latestRequestedBlock == spectypes.NOT_APPLICABLE || blockHashToHeight.Height > latestRequestedBlock) {
			latestRequestedBlock = blockHashToHeight.Height
		}
	}
	return latestRequestedBlock, earliestRequestedBlock
}

// resolveCachedEntryKind reports whether a cache entry holds a node error rather than a
// successful response, and returns the payload with the legacy CACHED_ERROR placeholder
// replaced by this request's GUID.
//
// The two steps are inseparable and therefore share one helper: the kind must be decided
// BEFORE the substitution erases the placeholder that older backends use to mark the
// entry. Newer backends state it outright via CacheRelayReply.IsNodeError; the
// placeholder is the fallback for entries written before that field existed.
//
// Tier-agnostic on purpose. Entry kind is a property of the entry, not of which cache
// answered, and the router must label a replayed node error exactly as it labels a live
// one — appendHeadersToRelayResult turns RelayResult.IsNodeError into
// IDENTIFIED_NODE_ERROR_HEADER, so a tier that dropped the flag would silently
// serve the same bytes without the header.
func resolveCachedEntryKind(ctx context.Context, cacheReply *pairingtypes.CacheRelayReply, data []byte) (isNodeError bool, resolvedData []byte) {
	dataStr := string(data)
	hasPlaceholder := strings.Contains(dataStr, common.CachedErrorGUIDPlaceholder)
	isNodeError = cacheReply.GetIsNodeError() || hasPlaceholder
	if !hasPlaceholder {
		return isNodeError, data
	}
	guid, guidOk := utils.GetUniqueIdentifier(ctx)
	if !guidOk {
		// No GUID on this context: leave the placeholder rather than emit a half-substituted
		// payload. The kind is already decided above, so serving is unaffected.
		return isNodeError, data
	}
	guidStr := strconv.FormatUint(guid, 10)
	return isNodeError, []byte(strings.Replace(dataStr, common.CachedErrorGUIDPlaceholder, common.CachedErrorGUIDKeyPrefix+guidStr+`"`, 1))
}

// classifyCachedEntry decides what a cache entry is before either tier serves it: the
// label its writer attached, or its contents. resolveCachedEntryKind reads the label and
// substitutes the legacy placeholder; then, for an entry that carries no label,
// CheckResponseError, the verdict a live answer gets, classifies a well-formed error body
// as the node error it is. A writer whose build predates the label writes none, and its
// error body used to reach the caller as a success without the
// router-identified-node-error header the documentation promises (MAG-3597). That is as
// true of a primary shared by a fleet mid-rollout as of another zone's cache, so both
// tiers run this one step and which cache answered makes no difference to the label.
// CheckResponseError reads the envelope on JSON-RPC and Tendermint; on REST and gRPC it
// decides from the recorded status, so an error body under a 2xx status still passes
// there. tier names the caller in the log line only.
//
// read is the lookup's own read of the entry (readCachedEntry). When it read a batch's elements, the
// batch is not read again (MAG-5061, MAG-5810): CheckResponseError on a batch is the same walk, and a
// batch entry that walk found a failed element in was passed over as a miss before it reached here
// (Part I R-O), so a served batch entry never reads as a node error by its contents. A zero read
// reads the entry here.
func classifyCachedEntry(ctx context.Context, protocolMessage chainlib.ProtocolMessage, tier string, cacheReply *pairingtypes.CacheRelayReply, data []byte, read cachedEntryRead) (isNodeError bool, resolvedData []byte) {
	isNodeError, resolvedData = resolveCachedEntryKind(ctx, cacheReply, data)
	if isNodeError || read.batchRead {
		return isNodeError, resolvedData
	}
	if contentSaysError, errorMessage := protocolMessage.CheckResponseError(resolvedData, cacheReply.GetStatusCode()); contentSaysError {
		utils.FormatDebug(tier+" cache entry served as a node error by its contents",
			utils.LogAttr("GUID", ctx),
			utils.LogAttr("error", errorMessage),
		)
		return true, resolvedData
	}
	return false, resolvedData
}

// classifyCachedNodeError gives a node error served from either cache tier the retry verdict a
// node's reply with the same bytes gets: the JSON-RPC sender's classifyJSONRPCNodeError, on the
// same chain family. A deterministic error such as a revert then ends the relay with the cached
// answer, and a retryable one is retried on an upstream (cacheAnsweredEarlierAttempt) (MAG-4416).
// recordedStatus is the status the entry's writer recorded; zero means it recorded none, read as
// 200. An entry on another interface, or one CheckResponseError does not judge an error, gets no
// verdict and is retried like any unclassified node error.
func (rpcss *RPCSmartRouterServer) classifyCachedNodeError(protocolMessage chainlib.ProtocolMessage, result *common.RelayResult, recordedStatus int) {
	if !result.IsNodeError || result.Reply == nil {
		return
	}
	apiCollection := protocolMessage.GetApiCollection()
	if apiCollection == nil {
		return
	}
	switch apiCollection.CollectionData.ApiInterface {
	case spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC:
	default:
		return
	}
	statusCode := recordedStatus
	if statusCode == 0 {
		statusCode = http.StatusOK
	}
	hasError, errorMessage := protocolMessage.CheckResponseError(result.Reply.Data, statusCode)
	if !hasError {
		return
	}
	classifyJSONRPCNodeErrorWithSpecRows(result, rpcss.directRelayChainScope(),
		specRowsRequestOf(rpcss.listenEndpoint.ChainID, apiCollection.CollectionData.ApiInterface, protocolMessage), statusCode, result.Reply.Data, errorMessage)
	// A cached node error is served without the results manager, so its record is built here, from
	// the same bytes and status the verdict above read (PRD §3.1, MAG-5595), through the chain's shapes.
	// The side by side doesn't count it: the node's reply was counted when it was fetched.
	result.ErrorRecords = chainlib.RecordsFromReply(common.ChainErrorPolicyOf(rpcss.listenEndpoint.ChainID).Section(), apiCollection.CollectionData.ApiInterface,
		common.ErrorRowMethod(apiCollection.CollectionData.ApiInterface, apiCollection.CollectionData.Type, protocolMessage.GetApi().GetName()), statusCode, result.Reply.Data, errorMessage)
}

// primaryLookupVerdict classifies the primary tier's answer the way the secondary tier
// classifies its own: a hit whose bytes are not a reply this router can serve on the
// interface (usableCachedReply) is no hit, and is recorded as an error rather than a
// miss, since the tier answered and this router refused what it said. Such an entry is
// one an older build wrote from a web page or a truncated answer, and a primary shared
// by a fleet mid-rollout can hold one (MAG-3597). The request then proceeds as on a
// miss: to the secondary tier if there is one, and to a provider, whose answer replaces
// the entry through the ordinary write. read is the one read of a usable entry's bytes
// (readCachedEntry), for the pass-over's log line and for classifyCachedEntry.
func primaryLookupVerdict(cacheError error, cacheReply *pairingtypes.CacheRelayReply, apiInterface string, chainMessage chainlib.ChainMessage) (hit bool, unusable bool, outcome string, read cachedEntryRead) {
	hit = cacheError == nil && cacheReply != nil && cacheReply.GetReply() != nil
	if hit && !usableCachedReply(apiInterface, cacheReply.GetReply().Data) {
		hit, unusable = false, true
	}
	// An entry this router would not have written, by a router from before MAG-5249 or MAG-5061 or by
	// another writer, is no hit either: it is passed over as a miss (readCachedEntry), so the
	// request goes to a node, whose answer then takes the entry's place. A miss, not an error, because
	// the entry is a well-formed reply that this router simply does not serve from the cache.
	if hit {
		read = readCachedEntry(chainMessage, apiInterface, cacheReply.GetReply().Data, cacheReply.GetStatusCode())
		hit = read.passOver == ""
	}
	outcome = metrics.ClassifyCacheLookupOutcome(cacheError, hit)
	if unusable {
		outcome = metrics.CacheOutcomeError
	}
	return hit, unusable, outcome, read
}

// cachedEntryRead is what one read of a cache entry's bytes said, before either tier serves it.
type cachedEntryRead struct {
	// passOver names why the entry is passed over as a miss, or is "" to serve it.
	passOver string
	// batchRead is set when the entry answers a batch and its elements were read, so
	// classifyCachedEntry does not read them again.
	batchRead bool
}

// readCachedEntry is the lookup's one read of a cache entry of either tier: whether it is passed over
// as a miss though its bytes are a reply this router could serve (passOver), and, for a batch, the
// batch check's verdict. Each entry passed over is a reply this router never writes
// (tryCacheWriteResolved), so a hit on one must come from a router before the rule or from another
// writer, and serving it would replay what the rule keeps out of the cache:
//   - a JSON-RPC or Tendermint RPC result of null or [], less the [] that traces a block with no transactions
//     (uncachedReplyReason, MAG-5249; emptyBlockAnswerKept);
//   - a batch reply whose element count differs from the request's (uncachedReplyReason, MAG-5061;
//     Part I R-O). Its ids are the sender's to read (common.JSONRPCBatchReplyMismatch, ticket 5248);
//   - a batch with an element its chain's rule reads as failed, which the router never caches
//     (MAG-5061 item 3; Part I R-O, "cached only if every element is a non-null C1"). That holds
//     whatever --batch-node-error-on-any says: the flag decides whether such a batch is a node error,
//     not whether it is a clean answer, and either way this router never writes it. Served, it would
//     replay the failed element, without the node-error header when the flag is off, and from the
//     secondary tier it would be backfilled into the primary.
//
// chainMessage is the request the entry answers; a message that is not a batch is not read again.
// recordedStatus is the status the entry's writer recorded, zero read as 200. A batch entry is walked
// twice in all: once in place for its null or [] results and its count (uncachedReplyReason), once
// by its chain's batch check for a failed element; classifyCachedEntry does not walk it again (batchRead).
func readCachedEntry(chainMessage chainlib.ChainMessage, apiInterface string, data []byte, recordedStatus int) cachedEntryRead {
	if why := uncachedReplyReason(chainMessage, apiInterface, data); why != "" {
		return cachedEntryRead{passOver: why}
	}
	if recordedStatus == 0 {
		recordedStatus = http.StatusOK
	}
	// The batch check's node-error verdict implies a failed element (chainlib.CheckBatchResponse), so
	// the failed-element answer alone decides: such an entry is passed over, whatever the flag says.
	_, _, hasFailedElement, isBatch := chainlib.CheckBatchResponse(chainMessage, data, recordedStatus)
	if !isBatch {
		return cachedEntryRead{}
	}
	read := cachedEntryRead{batchRead: true}
	if hasFailedElement {
		read.passOver = "a batch element failed"
	}
	return read
}

// cachedRelayResult is the relay result a cache hit of either tier is served as.
// isNodeError serves the entry truthfully, so a cached node error carries the
// router-identified-node-error header exactly like a live one. The provider address
// is empty, which renders as "Cached".
func cachedRelayResult(reply *pairingtypes.RelayReply, relayData *pairingtypes.RelayPrivateData, statusCode int, isNodeError bool, cacheLookup common.CacheLookupReport) common.RelayResult {
	return common.RelayResult{
		Reply: reply,
		Request: &pairingtypes.RelayRequest{
			RelayData: relayData,
		},
		Finalized:    false, // cache responses are not considered finalized
		StatusCode:   statusCode,
		IsNodeError:  isNodeError,
		ProviderInfo: common.ProviderInfo{ProviderAddress: ""},
		CacheLookup:  cacheLookup,
	}
}

// cacheStep is one attempt's cache step once it has a key: the request, the key its lookup uses and
// its write shares, and what the attempt needs to serve an entry found under that key.
type cacheStep struct {
	protocolMessage chainlib.ProtocolMessage
	relayData       *pairingtypes.RelayPrivateData // the attempt's own copy
	relayProcessor  *relaycore.RelayProcessor
	analytics       *metrics.RelayMetrics
	hashKey         []byte
	outputFormatter func([]byte) []byte
	requestedBlock  int64 // the block the request names
	keyBlock        int64 // the block its key holds
	sharedStateID   string
	// callerSeenBlock is the newest block an entry is tested against for this caller: the block
	// the request was parsed at, and the fleet's once the primary lookup answered.
	callerSeenBlock int64
}

// primaryLookupOf is the primary tier's lookup for step: under its key, in both stores.
func (rpcss *RPCSmartRouterServer) primaryLookupOf(step *cacheStep) *pairingtypes.RelayCacheGet {
	chainId, _ := rpcss.GetChainIdAndApiInterface()
	return &pairingtypes.RelayCacheGet{
		RequestHash:           step.hashKey,
		RequestedBlock:        step.keyBlock,
		ChainId:               chainId,
		BlockHash:             nil,
		Finalized:             false,
		SharedStateId:         step.sharedStateID,
		SeenBlock:             step.relayData.SeenBlock,
		BlocksHashesToHeights: rpcss.newBlocksHashesToHeightsSliceFromRequestedBlockHashes(step.protocolMessage.GetRequestedBlocksHashes()),
	}
}

// lookUpPrimary makes the primary tier's lookup for step, under its key and in both of the tier's
// stores, and records it as every primary lookup is recorded: the span, the hit and latency series,
// the outcome and the result on report, and the fleet's tip the answer carries. hit says the entry
// is served, and entryRead is the lookup's one read of it. The request's first lookup runs through
// here, and so does the one a request makes after it waited on another pod (mergeAcrossPods).
func (rpcss *RPCSmartRouterServer) lookUpPrimary(ctx context.Context, step *cacheStep, report *common.CacheLookupReport) (cacheReply *pairingtypes.CacheRelayReply, entryRead cachedEntryRead, result string, hit bool) {
	chainId, apiInterface := rpcss.GetChainIdAndApiInterface()
	var cacheError error
	cacheCtx, cancel := context.WithTimeout(ctx, common.CacheTimeout)

	utils.FormatDebug("Cache lookup configuration",
		utils.LogAttr("GUID", ctx),
		utils.LogAttr("reqBlock", step.requestedBlock),
		utils.LogAttr("requestedBlockForCache", step.keyBlock),
		utils.LogAttr("seenBlock", step.relayData.SeenBlock),
		utils.LogAttr("lookupFinalized", false), // the lookup searches both stores (primaryLookupOf)
	)

	// Returns the outcome alongside the latency so the span, the counter and
	// the response header all describe the same classification of the same
	// lookup, rather than each re-deriving it from cacheError.
	var found string // what the backend found when it served nothing, if it says
	cacheLatencyMs, primaryOutcome, unusable, hit := func() (float64, string, bool, bool) {
		_, cacheSpan := tracing.StartInternalSpan(ctx, tracing.SpanCacheLookup)
		defer cacheSpan.End()
		cacheStart := time.Now()
		// The BlocksHashesToHeights question below is always answered empty today: the
		// router writes no mappings (MAG-3807). See
		// newBlocksHashesToHeightsSliceFromRequestedBlockHashes.
		cacheReply, found, cacheError = primaryCacheGet(cacheCtx, rpcss.cache, rpcss.primaryLookupOf(step)) // caching in the consumer doesn't care about hashes, and we don't have data on finalization yet
		cancel()
		latencyMs := float64(time.Since(cacheStart).Milliseconds())
		// A hit whose bytes are not a reply is no hit (MAG-3597): recorded as an
		// error, and the request proceeds as on a miss.
		served, unusable, outcome, read := primaryLookupVerdict(cacheError, cacheReply, apiInterface, step.protocolMessage)
		entryRead = read
		tracing.RecordCacheResult(ctx, cacheSpan, metrics.CacheTierPrimary, outcome, served, latencyMs)
		return latencyMs, outcome, unusable, served
	}()
	report.PrimaryOutcome = primaryOutcome

	if utils.IsDebugEnabled() {
		// The key the engine actually looked up: the hash plus the block it was
		// resolved to. Built only for this line, so only when it can be emitted.
		actualLookupCacheKey := make([]byte, len(step.hashKey), len(step.hashKey)+8)
		copy(actualLookupCacheKey, step.hashKey)
		actualLookupCacheKey = binary.LittleEndian.AppendUint64(actualLookupCacheKey, uint64(step.keyBlock))
		utils.FormatDebug("Cache lookup result",
			utils.LogAttr("GUID", ctx),
			utils.LogAttr("hashKeyHex", hex.EncodeToString(step.hashKey)),
			utils.LogAttr("actualLookupCacheKeyHex", hex.EncodeToString(actualLookupCacheKey)),
			utils.LogAttr("reqBlock", step.requestedBlock),
			utils.LogAttr("requestedBlockForCache", step.keyBlock),
			utils.LogAttr("seenBlock", step.relayData.SeenBlock),
			utils.LogAttr("cacheError", cacheError),
			utils.LogAttr("replyFound", cacheReply != nil && cacheReply.GetReply() != nil),
		)
	}
	reply := cacheReply.GetReply()

	// Cross-pod consistency (T10): peer pods publish their guarded chain tip under
	// the shared chain-level key; the server returns the fleet-max. Adopt it through
	// the same anti-lie guards as a local observation.
	rpcss.adoptSharedStateTip(ctx, cacheReply.GetSeenBlock(), step.relayData.SeenBlock)
	// The lookup's answer carries the newest block the fleet has seen, which is
	// what the store tested the entry against.
	step.callerSeenBlock = max(step.callerSeenBlock, cacheReply.GetSeenBlock())

	if unusable {
		// The tier answered with bytes that are not a reply (primaryLookupVerdict);
		// recorded as an error above, and the request proceeds as on a miss.
		utils.FormatWarning("primary cache hit dropped: the entry is not a usable reply", nil,
			utils.LogAttr("GUID", ctx),
			utils.LogAttr("apiInterface", apiInterface),
			utils.LogAttr("size", len(reply.Data)),
		)
	}
	rpcss.smartRouterEndpointMetrics.RecordCacheResult(chainId, apiInterface, step.protocolMessage.GetApi().GetName(), metrics.CacheTierPrimary, primaryOutcome, cacheLatencyMs)
	result = primaryLookupResult(primaryOutcome, unusable, entryRead.passOver != "", found)
	rpcss.notePrimaryLookup(report, step.protocolMessage, step.hashKey, step.requestedBlock, result, cacheReply.GetWrittenAt())
	rpcss.replayHoldsOnHit(step.protocolMessage.GetApi().GetName(), report, step.keyBlock, cacheReply.GetWrittenAt())
	if entryRead.passOver != "" && utils.IsDebugEnabled() {
		// The entry is one this router never writes (primaryLookupVerdict): recorded
		// as a miss, and the request proceeds to a node (MAG-5249, MAG-5061). The
		// reason is the lookup's own read, not a second one.
		utils.FormatDebug("cache hit passed over: the router does not serve the entry from the cache",
			utils.LogAttr("GUID", ctx),
			utils.LogAttr("why", entryRead.passOver),
		)
	}
	return cacheReply, entryRead, result, hit
}

// servePrimaryEntry answers the request with an entry of the primary tier that the lookup's verdict
// serves (primaryLookupVerdict; read is its read of the entry). served is the attempt's report as
// the result carries it. An entry another request's flight shared is served through here too
// (mergeInFlight), so it reaches its caller exactly as a hit on the stored entry does.
func (rpcss *RPCSmartRouterServer) servePrimaryEntry(ctx context.Context, step *cacheStep, cacheReply *pairingtypes.CacheRelayReply, read cachedEntryRead, served common.CacheLookupReport) {
	reply := cacheReply.GetReply()
	reply.Data = step.outputFormatter(reply.Data)
	// Whoever wrote the entry, the client gets the live reply's header set.
	rpcss.filterCachedReplyMetadata(reply, step.protocolMessage)

	// Entry kind: the label its writer attached, or its contents. Shared with the secondary tier
	// so both label a replayed node error identically (classifyCachedEntry).
	isNodeError, resolvedData := classifyCachedEntry(ctx, step.protocolMessage, metrics.CacheTierPrimary, cacheReply, reply.Data, read)
	reply.Data = resolvedData

	// 200 is correct even for a cached node error: a node error is delivered inside a 2xx body
	// (that is what IsNodeError marks), so this matches what a live relay of the same response
	// reports.
	relayResult := cachedRelayResult(reply, step.relayData, http.StatusOK, isNodeError, served)
	// A cached node error is retried, or not, exactly like a live one.
	rpcss.classifyCachedNodeError(step.protocolMessage, &relayResult, cacheReply.GetStatusCode())
	rpcss.serveCacheHit(step.relayProcessor, relayResult, step.analytics, step.protocolMessage)
}

// serveCacheHit answers the request with a cache hit of either tier and counts it.
//
// MAG-2160 Finding 1: a cache hit's reply.LatestBlock is the block that was current
// when the response was CACHED — it is not a fresh observation of the chain head and
// is not gated on tip-eligibility, so it must NOT feed tip state (it would plant a
// long-historical block as the chain head). Tip state is advanced only by
// tip-eligible live relays (harvestAndUpdateTipFromRelay) and the per-endpoint
// observation store, never by cache replays; nothing here reads it.
func (rpcss *RPCSmartRouterServer) serveCacheHit(relayProcessor *relaycore.RelayProcessor, relayResult common.RelayResult, analytics *metrics.RelayMetrics, protocolMessage chainlib.ChainMessage) {
	relayProcessor.SetResponse(&relaycore.RelayResponse{
		RelayResult: relayResult,
		Err:         nil,
	})
	if analytics == nil {
		analytics = &metrics.RelayMetrics{}
	}
	classifyRequest(analytics, protocolMessage)
	chainId, apiInterface := rpcss.GetChainIdAndApiInterface()
	rpcss.smartRouterEndpointMetrics.RecordCacheHitRequest(chainId, apiInterface, protocolMessage.GetApi().GetName(), analytics)
}

// classifyRequest sets the request-class flags the smartrouter_requests_* group splits on; each is
// a pure function of the message.
func classifyRequest(analytics *metrics.RelayMetrics, chainMessage chainlib.ChainMessage) {
	analytics.IsWrite = chainlib.GetStateful(chainMessage) != common.NO_STATE
	analytics.IsArchive = chainqueries.IsArchiveRequest(chainMessage)
	analytics.IsDebugTrace = chainqueries.IsDebugOrTraceRequest(chainMessage)
	analytics.IsBatch = chainqueries.IsBatchRequest(chainMessage)
}

func (rpcss *RPCSmartRouterServer) resolveRequestedBlock(reqBlock int64, seenBlock int64, latestBlockHashRequested int64, protocolMessage chainlib.ProtocolMessage) int64 {
	if reqBlock == spectypes.LATEST_BLOCK && seenBlock != 0 {
		// make optimizer select an endpoint that is likely to have the latest seen block
		reqBlock = seenBlock
	}

	// Following logic to set the requested block as a new value fetched from the cache reply.
	// It cannot act today: latestBlockHashRequested is folded from the reply's
	// BlocksHashesToHeights, and the router writes no block-hash→height mappings (MAG-3807), so
	// it is NOT_APPLICABLE on every request. Kept for MAG-3892.
	// 1. The cache reply carried a height for a requested hash. (latestBlockHashRequested >= 0)
	// 2. We didn't manage to parse the block and used the default value meaning we didnt have knowledge of the requested block (reqBlock == spectypes.LATEST_BLOCK && protocolMessage.GetUsedDefaultValue())
	// 3. The requested block is smaller than the latest block hash requested from the cache reply (reqBlock >= 0 && reqBlock < latestBlockHashRequested)
	// 4. The requested block is not applicable meaning block parsing failed completely (reqBlock == spectypes.NOT_APPLICABLE)
	if latestBlockHashRequested >= 0 &&
		((reqBlock == spectypes.LATEST_BLOCK && protocolMessage.GetUsedDefaultValue()) ||
			reqBlock >= 0 && reqBlock < latestBlockHashRequested) {
		reqBlock = latestBlockHashRequested
	}
	return reqBlock
}

// newBlocksHashesToHeightsSliceFromRequestedBlockHashes builds the lookup's block-hash→height
// question, one entry per hash the spec's BLOCK_HASH parser found. It is always answered empty
// today: nothing writes the mappings (both cache writes pass BlocksHashesToHeights nil —
// MAG-3807), so the engine finds no h2h: key for any hash. Kept so MAG-3892 has the question in
// place once a writer exists.
func (rpcss *RPCSmartRouterServer) newBlocksHashesToHeightsSliceFromRequestedBlockHashes(requestedBlockHashes []string) []*pairingtypes.BlockHashToHeight {
	blocksHashesToHeights := make([]*pairingtypes.BlockHashToHeight, 0, len(requestedBlockHashes))
	for _, blockHash := range requestedBlockHashes {
		blocksHashesToHeights = append(blocksHashesToHeights, &pairingtypes.BlockHashToHeight{Hash: blockHash, Height: spectypes.NOT_APPLICABLE})
	}
	return blocksHashesToHeights
}

func deepCopyRelayPrivateData(original *pairingtypes.RelayPrivateData) *pairingtypes.RelayPrivateData {
	if original == nil {
		return nil
	}

	// Deep copy all byte slices and string slices
	dataCopy := make([]byte, len(original.Data))
	copy(dataCopy, original.Data)

	saltCopy := make([]byte, len(original.Salt))
	copy(saltCopy, original.Salt)

	metadataCopy := make([]pairingtypes.Metadata, len(original.Metadata))
	copy(metadataCopy, original.Metadata)

	extensionsCopy := make([]string, len(original.Extensions))
	copy(extensionsCopy, original.Extensions)

	return &pairingtypes.RelayPrivateData{
		ConnectionType: original.ConnectionType,
		ApiUrl:         original.ApiUrl,
		Data:           dataCopy,
		RequestBlock:   original.RequestBlock,
		ApiInterface:   original.ApiInterface,
		Salt:           saltCopy,
		Metadata:       metadataCopy,
		Addon:          original.Addon,
		Extensions:     extensionsCopy,
		SeenBlock:      original.SeenBlock,
	}
}

// consistencyFallbackState tracks the providers rejected by pre-dispatch
// consistency validation during one client request. The normal path keeps
// those providers excluded while the router searches for a fresh alternative.
// Once selection reports PairingListEmpty, activate re-enables exactly this set
// for a single all-stale fallback pass.
type consistencyFallbackState struct {
	mu                sync.RWMutex
	rejectedProviders map[string]struct{}
	active            bool
	attempted         bool
}

func newConsistencyFallbackState() *consistencyFallbackState {
	return &consistencyFallbackState{rejectedProviders: make(map[string]struct{})}
}

func (state *consistencyFallbackState) recordRejected(sessions routersession.SessionsMap) {
	if state == nil || len(sessions) == 0 {
		return
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	for providerAddress := range sessions {
		state.rejectedProviders[providerAddress] = struct{}{}
	}
}

func (state *consistencyFallbackState) allows(providerAddress string) bool {
	if state == nil {
		return false
	}
	state.mu.RLock()
	defer state.mu.RUnlock()
	if !state.active {
		return false
	}
	_, rejected := state.rejectedProviders[providerAddress]
	return rejected
}

func (state *consistencyFallbackState) activate(usedProviders *routersession.UsedProviders) ([]string, bool) {
	if state == nil || usedProviders == nil {
		return nil, false
	}

	state.mu.Lock()
	if state.attempted || len(state.rejectedProviders) == 0 {
		state.mu.Unlock()
		return nil, false
	}
	state.attempted = true
	state.active = true
	providers := make([]string, 0, len(state.rejectedProviders))
	for providerAddress := range state.rejectedProviders {
		providers = append(providers, providerAddress)
	}
	state.mu.Unlock()

	sort.Strings(providers)
	usedProviders.RemoveUnwantedAddresses(providers)
	return providers, true
}

// sendRelayTaskWithConsistencyFallback consumes consistency-only
// pre-dispatch failures inside one state-machine task. These checks make no
// network request, so they should not consume the generic three-send error
// budget. A PairingListEmpty result proves normal selection is exhausted; at
// that point the helper reopens only the consistency-rejected providers and
// makes one fallback pass that may serve stale data instead of returning 500.
func sendRelayTaskWithConsistencyFallback(
	ctx context.Context,
	selection relaycore.Selection,
	state *consistencyFallbackState,
	usedProviders *routersession.UsedProviders,
	attempt func() error,
) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		err := attempt()
		if state == nil || selection == relaycore.CrossValidation {
			return err
		}
		if errors.Is(err, routersession.ConsistencyPreValidationError) {
			// The selected batch was stale and has been excluded. Keep selecting
			// within this task so larger fleets are not cut off by the generic
			// consecutive-send-error limit.
			continue
		}
		if errors.Is(err, routersession.PairingListEmptyError) {
			if providers, activated := state.activate(usedProviders); activated {
				utils.FormatWarning("all selectable providers failed consistency validation; serving from stale fallback",
					nil,
					utils.LogAttr("fallbackProviders", providers),
					utils.LogAttr("GUID", ctx),
				)
				continue
			}
		}
		return err
	}
}

// recordConsistencyOutcome puts what the consistency check did to a batch on the request's record:
// each provider it still passes over is a skip, with its lag, and each provider the stale fallback
// sent although it failed the check is flagged on its dispatch.
func recordConsistencyOutcome(usedProviders *routersession.UsedProviders, consistent map[string]struct{}, sent, passedOver routersession.SessionsMap, lags map[string]consistencyLag) {
	for provider := range passedOver {
		if lag, measured := lags[provider]; measured {
			usedProviders.RecordConsistencySkip(provider, lag.lag, lag.threshold)
		}
	}
	for provider := range sent {
		if _, passed := consistent[provider]; !passed {
			usedProviders.MarkStaleFallback(provider)
		}
	}
}

// promoteConsistencyFallback moves previously consistency-rejected sessions
// back into the valid set only while the one-shot fallback is active. Unknown
// stale providers remain failed, so activation cannot broaden eligibility past
// the exact providers whose exclusions were reopened.
func promoteConsistencyFallback(
	validSessions routersession.SessionsMap,
	failedSessions routersession.SessionsMap,
	filterErr error,
	state *consistencyFallbackState,
) (routersession.SessionsMap, routersession.SessionsMap, int, error) {
	if state == nil || !errors.Is(filterErr, routersession.ConsistencyPreValidationError) {
		return validSessions, failedSessions, 0, filterErr
	}

	if validSessions == nil {
		validSessions = make(routersession.SessionsMap)
	}
	promoted := 0
	for providerAddress, sessionInfo := range failedSessions {
		if state.allows(providerAddress) {
			validSessions[providerAddress] = sessionInfo
			delete(failedSessions, providerAddress)
			promoted++
		}
	}
	if promoted > 0 {
		filterErr = nil
	}
	return validSessions, failedSessions, promoted, filterErr
}

// shouldFailSessionForResult decides whether a completed direct-RPC relay is reported to the
// session manager as a failure (OnSessionFailure -> AppendRelayFailure, an availability sample of
// 0) or as a success (OnSessionDone -> AppendRelayDataConsensus, a sample of 1). It is the ONLY
// gate feeding the optimizer's availability dimension, so anything it calls a success is, to the
// optimizer, indistinguishable from a healthy relay.
//
// MAG-2156: this used to test only `err != nil || statusCode >= 500 || statusCode == 429`. A
// JSON-RPC node error is HTTP 200 with {"error":...} in the body, so none of those fired and the
// relay landed on OnSessionDone — scoring a failed response as a success. A provider erroring on
// 90% of relays therefore held availability 1.0, identical to a healthy peer, and stayed
// first-picked ~1/3 of the time no matter how long it kept failing. The classification itself was
// never the problem: direct_rpc_relay.go tags these IsNodeError=true, the gate just didn't read it.
//
// The three carve-outs are load-bearing, not defensive, and they exclude on DIFFERENT axes:
//
//   - IsNonRetryable — "retrying elsewhere would not help". Deterministic caller-fault errors
//     (invalid params, execution reverted) come back from EVERY endpoint for the same request,
//     so scoring them would drive the whole pairing below score.MinAcceptableAvailability on a
//     burst of malformed client requests and collapse every endpoint to the selection floor —
//     punishing healthy nodes for a bad request instead of identifying a bad node. Every
//     SubCategoryUnsupportedMethod code is Retryable=false, so this also preserves that
//     subcategory's "no provider scoring" contract. Since MAG-2771 no code carries it: a node's
//     own refusal (method not found, unimplemented, route, verb, credentials) is retryable and
//     reaches the IsNodeCapability carve-out below instead.
//   - IsRateLimited — "the endpoint is healthy but busy". SubCategoryRateLimit is contractually
//     backoff-without-marking-unhealthy (common/error_registry.go), and it does NOT follow from
//     retryability: NODE_RATE_LIMITED (2005) is Retryable=true, NODE_LIMIT_EXCEEDED (2011) is
//     Retryable=false, and both must stay out of the availability signal.
//   - IsDataScope — "the endpoint does not hold this data, and said so". SubCategoryDataScope
//     (gRPC NOT_FOUND / OUT_OF_RANGE) is the case neither axis above can express: retrying IS
//     worthwhile because a pruned node and an archive node genuinely disagree, yet the endpoint
//     that answered did nothing wrong. Without this carve-out the most COMMON non-OK code on a
//     Cosmos or Sui gRPC chain demotes every endpoint asked, once per retry (MAG-2549 review).
//
// KNOWN AND ACCEPTED — an unclassified error body scores. ClassifyNodeErrorForRetry returns all
// flags false when nothing in the registry matches, and a false flag is an absence of information,
// not a verdict of "the node's fault". Two consequences, both deliberate:
//
//  1. A novel/vendor error body is scored against availability. This is the behaviour the ticket
//     asks for — an endpoint failing in a way we have not catalogued is still failing — and
//     narrowing the gate to positively-classified errors would silently exempt exactly the novel
//     failures we most want to catch.
//  2. Request-shaped retryable errors are NO LONGER scored. This paragraph used to record the
//     opposite — that CHAIN_BLOCK_NOT_FOUND 3201, CHAIN_TX_NOT_FOUND 3202, 3203, 3205,
//     NODE_RESOURCE_NOT_FOUND 2012 and NODE_RESOURCE_UNAVAILABLE 2013 were "deliberately left on
//     the scoring side for now", with SubCategoryDataScope named as the escape hatch if that
//     proved wrong. FAILOVER-TASKS section 2 used it: those six, plus the Starknet / Solana / NEAR
//     not-found equivalents, now carry SubCategoryDataScope and are excluded by the carve-out
//     above. The case that decided it is the one the old text called out as the exception — a
//     customer polling for a transaction that is not mined yet gets not-found from EVERY endpoint,
//     and each retry lands on a different one, so a single unanswerable question wrote a mark
//     against the whole fleet.
//
// Every relay through this gate also feeds ConsecutiveErrors. An endpoint with ZERO successful
// relays is blocklisted on its 16th consecutive failure (session_manager.go), so a
// sustained burst of scored node errors can drain the pairing pool before it resets. That is the
// intended escalation for a genuinely dead endpoint, and the reason the carve-outs above are
// exclusions rather than mere score adjustments.
func shouldFailSessionForResult(err error, relayResult *common.RelayResult) bool {
	if err != nil {
		return true
	}
	if relayResult == nil {
		// Unreachable from the current call site, which dereferences relayResult first. Kept so
		// the helper is total on its own signature rather than relying on a caller invariant.
		return false
	}
	// REST/HTTP transport failures: err == nil but the status still means the node failed us.
	//
	// Deliberately NOT extended to gRPC status codes even though RelayResult.StatusCode now
	// carries them (0-16, so nothing here can fire on a gRPC relay). Every gRPC status reaches
	// this gate through the IsNodeError branch below, where the carve-outs apply; teaching this
	// clause that 13/14/15 are "gRPC 5xx" and 8 is "gRPC 429" would re-score them ahead of the
	// carve-outs and undo the rate-limit exemption that direct_rpc_relay.go just classified.
	//
	// A JSON REST 500 whose verdict excuses the endpoint, a chain's own error under a 5xx no status
	// row names, or the node's JSON-RPC error that answered a client's Tendermint GET under a 500
	// (IsChainClaimedServerError), is scored by its verdict, through the node-error carve-outs below,
	// as the same answer inside a 2xx would be.
	if (relayResult.StatusCode >= 500 && !relayResult.IsChainClaimedServerError) || relayResult.StatusCode == 429 {
		return true
	}
	// Node error delivered inside a 2xx body — scoreable unless a carve-out claims it.
	//
	// IsNodeCapability is here for the same reason as IsDataScope, one level up: the endpoint
	// answered truthfully about what it will serve, so the answer is no evidence it cannot serve.
	// It used to be absent, which was inert only because every node-capability code was also
	// non-retryable and so already excused by IsNonRetryable. NODE_ACCESS_DENIED is retryable
	// AND node-capability, so without this clause a 403 would be kept off MarkUnhealthy by
	// EndpointAtFault and still demote the endpoint through the availability signal — one answer
	// blaming the endpoint in one place and excusing it in the other.
	return relayResult.IsNodeError &&
		!relayResult.IsNonRetryable &&
		!relayResult.IsRateLimited &&
		!relayResult.IsDataScope &&
		!relayResult.IsNodeCapability
}

// relayProvesEndpointHealthy reports whether a completed direct-RPC relay is POSITIVE proof that
// the endpoint is working — the condition relayInnerDirect calls Endpoint.ResetHealth on.
//
// It used to be the exact negation of shouldFailSessionForResult, so every relay either counted
// against the endpoint or cleared it. FAILOVER-TASKS section 2 decision 4 adds a third outcome, and
// the negation cannot express it:
//
//	the endpoint was at fault          -> counter +1        (classifyEndpointHealth)
//	the relay demonstrably succeeded   -> counter reset     (this function)
//	anything else                      -> counter untouched
//
// The middle band is the point. A rate limit, a caller-fault rejection, an "I do not hold that",
// and an error nobody has catalogued all tell us nothing about whether the endpoint can serve, so
// they must neither punish it nor certify it.
//
// Concretely, this is what closes the unrecognised-4xx hole. Under the negation an unrecognised 4xx
// was not a failure, so it was a success, so it RESET the counter to zero — an endpoint 49 failures
// into its budget that then answered a strange 403 looked perfectly healthy again. Now the counter
// stays where it was.
//
// Any node error disqualifies, whatever its subcategory: an endpoint that rejected the request
// before doing work has not shown it can serve one. StatusCode 0 is gRPC's codes.OK — gRPC statuses
// are 0-16 and never reach the 2xx range.
func relayProvesEndpointHealthy(relayResult *common.RelayResult) bool {
	if relayResult == nil || relayResult.IsNodeError {
		return false
	}
	return relayResult.StatusCode == 0 || (relayResult.StatusCode >= 200 && relayResult.StatusCode < 300)
}

// statefulDeliveryLinger is how long a stateful broadcast's delivery may keep running after the
// request has its answer (MAG-4032). Long enough for any healthy upstream: a submission is answered
// in well under a second, and one still silent this long after another upstream accepted the write
// is either hung or will see the transaction by gossip first. Short enough to bound what a hung
// upstream costs: a write's copy may live its copy budget (common.WriteCopyBudget: its window, at
// least 60 s unless the processing budget is shorter), and without this a vendor that accepts the
// connection but never answers would hold a session that long per write, filling the default cap
// of 1000 sessions at about 17 writes a second at 60 s. At 5 s it takes 200.
const statefulDeliveryLinger = 5 * time.Second

// relayContext returns the context one relay of a batch runs under, and the cancel that ends it.
//
//   - Stateless: a child of the batch context, so a hedge's loser is cut off the moment the other
//     attempt answers. A read has nothing to deliver.
//   - CrossValidation: detached from the batch cancel, so a straggler runs to its own bound and is
//     compared against the consensus (MAG-2187).
//   - Stateful: detached, so every upstream receives the transaction even after the first
//     acceptance has answered the caller, then cut off linger after the batch ends (MAG-4032).
//
// Values (GUID, IP forwarding metadata) are preserved in every case.
func relayContext(batchCtx context.Context, selection relaycore.Selection, linger time.Duration) (context.Context, context.CancelFunc) {
	switch selection {
	case relaycore.CrossValidation:
		return context.WithCancel(context.WithoutCancel(batchCtx))
	case relaycore.Stateful:
		relayCtx, cancel := context.WithCancel(context.WithoutCancel(batchCtx))
		stopLinger := context.AfterFunc(batchCtx, func() {
			cutOff := time.AfterFunc(linger, cancel)
			context.AfterFunc(relayCtx, func() { cutOff.Stop() })
		})
		return relayCtx, func() {
			stopLinger()
			cancel()
		}
	default:
		return context.WithCancel(batchCtx)
	}
}

// decidingAttemptContext is the context of a read's deciding attempt (relaycore.DecidingAttemptGate).
// It is detached from the read's cancel, as a cross-validation straggler's is (relayContext): the
// read answers its client one attempt window after the deciding attempt went out, and the attempt
// goes on to its own attempt budget, which the sender holds it to. Its answer then counts the faults
// held for the read, its failing alike counts nothing, and its running out of budget is counted
// against it as any attempt's is. Values (GUID, IP forwarding metadata) are preserved. It ends with
// the router: the context ServeRPCRequests runs under cancels it too.
func (rpcss *RPCSmartRouterServer) decidingAttemptContext(batchCtx context.Context) (context.Context, context.CancelFunc) {
	relayCtx, cancel := context.WithCancel(context.WithoutCancel(batchCtx))
	if rpcss.serveCtx == nil {
		return relayCtx, cancel
	}
	stop := context.AfterFunc(rpcss.serveCtx, cancel)
	return relayCtx, func() {
		stop()
		cancel()
	}
}

// errLostBroadcastRejection is the release reason for a lostBroadcastRejection.
var errLostBroadcastRejection = errors.New("stateful delivery rejected after another upstream accepted the write")

// lostBroadcastRejection reports whether a relay is a stateful delivery that answered with a
// rejection after another upstream had already accepted the write (MAG-4032).
//
// Such an answer says nothing about the upstream's health. A loser's rejection is almost always
// about the transaction itself: it is already in the pool, by gossip or from this very broadcast,
// and each client words that differently ("already known", "Known transaction", "AlreadyKnown",
// "nonce too low" once the winner's block lands). Scoring it would blame a healthy upstream for
// every write it loses, and a wording the registry does not know reads as the node's fault, so it
// would mark the endpoint unhealthy too. It is released without a score instead, which is what a
// loser got while the broadcast was still cancelled on the first acceptance. A delivery that fails
// at the transport (refused, reset, never answered) is not a rejection, and still counts.
func lostBroadcastRejection(selection relaycore.Selection, answeredWithNodeError bool, acceptedElsewhere int) bool {
	return selection == relaycore.Stateful && answeredWithNodeError && acceptedElsewhere > 0
}

// releaseUndispatchedSessions hands back sessions GetSessions gave us that no relay will be sent
// on. Every return between GetSessions and dispatch owes this (MAG-3286): GetSessions' deferred
// AddUsed already registered them in UsedProviders, no relay goroutine will ever remove them, and
// the state machine's validateReturnCondition only delivers an error once CurrentlyUsed() == 0, so
// a skipped release holds the caller for the full processingTimeout (~30s).
//
// OnSessionDiscarded rather than a bare Session.Free: the relay was never sent, so the endpoint
// takes no QoS hit, and the compute units GetSessions reserved go back to the provider. A nil
// reason keeps the providers out of the errored set.
func (rpcss *RPCSmartRouterServer) releaseUndispatchedSessions(ctx context.Context, usedProviders *routersession.UsedProviders, sessions routersession.SessionsMap, reason error) {
	// Before the discard below: it frees the sessions, which resets the router key this releases under.
	usedProviders.ReleaseSessionsFromLatestBatch(sessions, reason)
	for endpointAddress, sessionInfo := range sessions {
		if sessionInfo == nil || sessionInfo.Session == nil {
			continue
		}
		if err := rpcss.sessionManager.OnSessionDiscarded(sessionInfo.Session, reason); err != nil {
			utils.FormatError("failed releasing an undispatched session", err,
				utils.LogAttr("endpoint", endpointAddress),
				utils.LogAttr("reason", reason),
				utils.LogAttr("GUID", ctx),
			)
		}
	}
}

// sendRelayToDirectEndpoints handles relay for direct RPC sessions (smart router direct mode)
func (rpcss *RPCSmartRouterServer) sendRelayToDirectEndpoints(
	ctx context.Context,
	sessions routersession.SessionsMap,
	protocolMessage chainlib.ProtocolMessage,
	relayProcessor *relaycore.RelayProcessor,
	consistencyFallback *consistencyFallbackState,
	analytics *metrics.RelayMetrics,
	// cacheReport is what the cache tiers did on this attempt, already complete before
	// this call: passed by value and only read from here on, so the relay goroutines
	// below can each copy it onto their own result without synchronization.
	cacheReport common.CacheLookupReport,
) error {
	chainMessage := protocolMessage

	// Extract original request bytes (for batch support - we need to forward the original JSON)
	originalRequestData := protocolMessage.RelayPrivateData().Data

	// Two clocks, deliberately separate. relayTimeout is the WINDOW: when the ticker dispatches the
	// next endpoint. attemptBudget is how long an attempt may LIVE. They used to be one value, so an
	// attempt was killed the instant the next was dispatched — and a method slower than the window
	// could never succeed anywhere. The provider-side proxies never had this (CapTimeoutForSend has
	// always used the processing budget).
	relayTimeout, attemptBudget := rpcss.attemptClocks(protocolMessage)

	utils.FormatDebug("sending direct RPC relay",
		utils.LogAttr("num_endpoints", len(sessions)),
		utils.LogAttr("window", relayTimeout),
		utils.LogAttr("attempt_budget", attemptBudget),
		utils.LogAttr("method", chainMessage.GetApi().Name),
		utils.LogAttr("GUID", ctx),
	)

	rpcss.checkParkedBackups(ctx, sessions, protocolMessage, relayProcessor.GetUsedProviders().IsRouterHealthCheck())

	// Pre-request consistency validation: filter out endpoints that are too far behind
	validSessions, failedSessions, lags, filterErr := rpcss.filterEndpointsByConsistencyWithLag(ctx, sessions, protocolMessage)
	consistent := make(map[string]struct{}, len(validSessions))
	for provider := range validSessions {
		consistent[provider] = struct{}{}
	}
	// The WARN "serving from stale fallback" that activated the fallback on this request records the
	// promotion; relay_end records the batch.
	validSessions, failedSessions, _, filterErr = promoteConsistencyFallback(
		validSessions,
		failedSessions,
		filterErr,
		consistencyFallback,
	)
	recordConsistencyOutcome(relayProcessor.GetUsedProviders(), consistent, validSessions, failedSessions, lags)
	// Record only sessions that remain rejected. During the active fallback,
	// promotion runs first so a newly encountered stale provider cannot grant
	// itself fallback eligibility.
	if consistencyFallback != nil {
		consistencyFallback.recordRejected(failedSessions)
	}

	// Release the consistency-rejected sessions: no relay goes to them. This is a routing exclusion
	// rather than an availability failure, so the release carries no QoS punishment; the reason marks
	// them errored so a retry batch skips them.
	//
	// The helper releases each session under the key it was taken with, not one derived from the
	// request's extensions: a request that degrades to a regular provider takes its sessions under
	// the plain key, and a release under the request's key would leave the provider in the dispatch
	// history that Router-Retries (MAG-3762) and unclearWriteOutcomeFor read.
	usedProviders := relayProcessor.GetUsedProviders()
	if len(failedSessions) > 0 {
		utils.FormatDebug("discarding stale sessions before relay dispatch",
			utils.LogAttr("endpoints", len(failedSessions)),
			utils.LogAttr("error", routersession.ConsistencyPreValidationError),
			utils.LogAttr("GUID", ctx),
		)
	}
	rpcss.releaseUndispatchedSessions(ctx, usedProviders, failedSessions, routersession.ConsistencyPreValidationError)

	// If ALL sessions failed consistency validation, return error to trigger retry with different providers
	if filterErr != nil {
		// Unless the request is pinned: then there is no different provider it may go to, and the
		// retry this error starts used to drop the pin and serve the request from a fresher node
		// with Router-Retries 0, silently (MAG-4123). The request fails instead, naming the lag.
		// Cross-validation overrides pins, so it keeps the retry.
		if relayProcessor.GetSelection() != relaycore.CrossValidation && relaycore.PinnedByDirectives(protocolMessage.GetDirectiveHeaders()) {
			for _, session := range failedSessions {
				if direct, ok := session.Session.Connection.(*routersession.DirectRPCSessionConnection); ok && direct.Endpoint != nil {
					direct.Endpoint.NoteStaleRefusal()
				}
			}
			return pinnedConsistencyRejection(ctx, failedSessions, lags)
		}
		// This is a request-time candidate-set failure (the whole batch was filtered out before any relay
		// ran), so carry the structured reason on the shared processor for the failure-reason header — same
		// as the other fail-fast sites. The error itself is left unchanged. If a later retry batch succeeds,
		// HasResults() becomes true and SendParsedRelay takes the normal path, ignoring this field.
		if relayProcessor.GetSelection() == relaycore.CrossValidation {
			relayProcessor.SetCrossValidationFailFastReason(common.CrossValidationReasonInsufficientCapacity)
		}
		return filterErr
	}

	// Post-filter CV guard: fail fast with a precise error message when the
	// filter dropped the surviving session count below the agreement threshold.
	// Returning PairingListEmptyError surfaces the precise cause; the CV
	// short-circuit in Policy.OnSendRelayResult ensures the state machine
	// stops immediately rather than retrying with NumOfProviders=1 (which
	// would silently violate quorum and mask this error).
	selection := relayProcessor.GetSelection()
	crossValidationParams := relayProcessor.GetCrossValidationParams()
	if selection == relaycore.CrossValidation && crossValidationParams != nil &&
		len(validSessions) < crossValidationParams.AgreementThreshold {
		rpcss.releaseUndispatchedSessions(ctx, usedProviders, validSessions, nil)
		// Carry the structured reason on the shared processor so SendParsedRelay can surface the
		// failure-reason header; the error itself is left unchanged so the state machine's
		// PairingListEmptyError stop logic is unaffected.
		relayProcessor.SetCrossValidationFailFastReason(common.CrossValidationReasonInsufficientCapacity)
		const sentence = "insufficient sessions for cross-validation consensus after consistency filter"
		return common.WithRouterSentence(sentence, utils.FormatError(sentence,
			routersession.PairingListEmptyError,
			utils.LogAttr("agreementThreshold", crossValidationParams.AgreementThreshold),
			utils.LogAttr("sessionsAcquired", len(sessions)),
			utils.LogAttr("sessionsAfterFilter", len(validSessions)),
			utils.LogAttr("sessionsFiltered", len(failedSessions)),
			utils.LogAttr("GUID", ctx),
		))
	}

	// Post-filter group guard (1.2d + 2.3): the consistency filter may drop an entire group, or drop a
	// group below its per-group quorum, while leaving enough total sessions to pass the count check above.
	// Fail fast when the survivors can no longer span the required groups, rather than launching relays the
	// group/per-group gate will reject. For MinGroups diversity: require MinGroups distinct surviving
	// groups. For PerGroupQuorum: require MinGroups surviving groups that EACH still have >= threshold
	// sessions (a distinct-group count alone passes even when a group dropped below its internal quorum).
	if selection == relaycore.CrossValidation && crossValidationParams != nil && crossValidationParams.MinGroups > 1 {
		survivingGroupCounts := make(map[string]int)
		for _, sessionInfo := range validSessions {
			if sessionInfo == nil || sessionInfo.Session == nil || sessionInfo.Session.Parent == nil {
				continue
			}
			label := common.DefaultProviderGroup
			if g := sessionInfo.Session.Parent.GroupLabel; g != "" {
				label = g
			}
			survivingGroupCounts[label]++
		}
		if qualifyingGroups, failReason := crossValidationGroupShortfall(survivingGroupCounts, crossValidationParams); failReason != "" {
			rpcss.releaseUndispatchedSessions(ctx, usedProviders, validSessions, nil)
			relayProcessor.SetCrossValidationFailFastReason(failReason)
			// failReason is one of the fixed structured reasons, so the sentence holds fixed words only.
			sentence := "insufficient provider groups for cross-validation after consistency filter (" + failReason + ")"
			return common.WithRouterSentence(sentence, utils.FormatError(sentence,
				routersession.PairingListEmptyError,
				utils.LogAttr("minGroups", crossValidationParams.MinGroups),
				utils.LogAttr("perGroupQuorum", crossValidationParams.PerGroupQuorum),
				utils.LogAttr("agreementThreshold", crossValidationParams.AgreementThreshold),
				utils.LogAttr("qualifyingGroupsAfterFilter", qualifyingGroups),
				utils.LogAttr("survivingGroupCounts", survivingGroupCounts),
				utils.LogAttr("sessionsAfterFilter", len(validSessions)),
				utils.LogAttr("GUID", ctx),
			))
		}
	}

	sessions = validSessions

	// Capture the batch number synchronously before launching goroutines so each
	// relayInnerDirect span can label itself as `relay.attempt = N`. This must happen
	// here (not inside the goroutine) because by the time a goroutine runs, a hedge or
	// retry batch from the state machine may have already incremented BatchNumber.
	relayAttempt := relayProcessor.GetUsedProviders().BatchNumber()

	// Request-classification analytics flags are pure functions of the chain message, so set them
	// once here on the request path, BEFORE launching goroutines. They used to be written inside
	// each relay goroutine; with CV stragglers now outliving the reply, a post-reply write raced
	// the analytics consumer (AddMetricForHttp). The goroutines only READ analytics from here on
	// (RecordDirectRelayEnd), and the request-level Success is set once in SendParsedRelay.
	if analytics != nil {
		classifyRequest(analytics, chainMessage)
	}

	// Cross-validation relays are detached from the batch cancel (MAG-2187): ProcessRelaySend cancels
	// its context as soon as the quorum early-exits, which used to kill straggler relays mid-flight —
	// their responses were silently dropped and never compared against the consensus. Detached
	// stragglers run to completion (bounded by the reflection pre-check + SendDirectRelay's
	// attemptBudget+url.Timeout window) and always push their response via the deferred SetResponse,
	// feeding the post-reply straggler watcher. Values (GUID, IP forwarding metadata) are preserved
	// by WithoutCancel. Trade-off: a client disconnect no longer aborts in-flight relays; they run out
	// their bounded timeout.
	//
	// A stateful broadcast is detached too, for its own reason (MAG-4032). Each of its relays
	// delivers the caller's transaction to one upstream, and the first acceptance used to cancel the
	// rest mid-flight. The request is often on the wire by then, but what an upstream does with a
	// request whose client hung up is its gateway's business, and one that drops it learns of the
	// transaction by gossip, seconds later. A read routed there in the meantime saw the state from
	// before the write: the pending nonce the caller had just used. Letting every delivery finish,
	// within statefulDeliveryLinger of the answer, is what makes the broadcast one. Nothing reads a
	// late stateful response — it lands in a buffer sized for the whole broadcast
	// (statefulFanOutCeiling) — a stateful request is never cache-written (cacheExclusionReason),
	// and a late rejection is released without a score (lostBroadcastRejection). Stateless keeps
	// the batch cancel: aborting a hedge's loser on first success is a deliberate resource-saver,
	// and a read has nothing to deliver. relayContext holds all three rules.
	//
	// Post-reply side-effect audit (the detachment reintroduces every post-relay side effect the
	// batch cancel used to suppress, so each is classified here rather than one review round at a
	// time). A detached straggler's success path runs, AFTER the reply: (1) the deferred SetResponse
	// — ESSENTIAL, feeds the watcher; (2) OnSessionDone/OnSessionFailure — frees the session
	// (essential) and records the straggler's real latency/QoS (honest slow-provider signal), all
	// under the session manager's own locks; (3) harvestAndUpdateTipFromRelay — per-endpoint tip
	// state, generation-gated (harvestGen captured pre-dispatch), internally synchronized; (4)
	// RecordDirectRelayEnd — per-endpoint metrics, reads only the pre-launch analytics flags
	// (disjoint from the consumer's Success/Origin writes); (5) provSpan.End() — safe anytime. None
	// of these touch request-shared state unsafely. The two that DID were gated: the response cache
	// write (skipped for CV in the goroutine; the consensus winner is cached once in SendParsedRelay)
	// and analytics.Success (removed from relayInnerDirect; set once on the request goroutine).
	//
	// No explicit per-provider detachment cap for cross-validation: a detached straggler holds its
	// session until it resolves, but the session manager already bounds outstanding sessions at
	// MaxSessionsAllowedPerProvider, so a dead provider self-limits (it stops being granted new
	// sessions and is excluded) without a second CV-specific cap to keep in sync. A stateful delivery
	// does get its own bound, statefulDeliveryLinger: cross-validation is opt-in per method, while
	// every write on every chain takes this path, at a write's copy budget (common.WriteCopyBudget).
	if selection == relaycore.CrossValidation {
		// Re-snapshot the queried-providers set to the post-filter survivors. The pre-filter
		// snapshot in sendRelayToEndpoint includes consistency-filtered endpoints that were
		// released above without ever being dispatched a relay (no SetResponse), so they would be
		// misreported to the client as pending in-flight stragglers — and the watcher would burn a
		// goroutine waiting for, then falsely counting not-received, a provider that was never
		// queried. This set is exactly the goroutines launched below.
		//
		// The same survivors' groups, with the groups of the startup layout that are smaller than
		// this request's threshold, are what the attempt-window stop needs to tell who could still
		// complete the quorum (MAG-3993). A survivor with no parent session has no known group, and
		// the stop stays off while it is in flight.
		queriedProviders := make([]string, 0, len(sessions))
		providerGroups := make(map[string]string, len(sessions))
		for providerPublicAddress, sessionInfo := range sessions {
			queriedProviders = append(queriedProviders, providerPublicAddress)
			if sessionInfo != nil && sessionInfo.Session != nil && sessionInfo.Session.Parent != nil {
				providerGroups[providerPublicAddress] = sessionInfo.Session.Parent.GroupLabel
			}
		}
		relayProcessor.SetCrossValidationQueriedProviders(queriedProviders)
		if crossValidationParams != nil {
			relayProcessor.SetCrossValidationGroupLayout(providerGroups,
				groupsBelowThreshold(rpcss.crossValidationGroupSizes, crossValidationParams.AgreementThreshold))
		}

		// Stamp a deliberately GENEROUS upper bound for the straggler watcher, anchored at launch.
		// A detached goroutine's lifetime is the sum of individually-bounded phases — the gRPC
		// reflection pre-check (≤ relayTimeout, see relayInnerDirect) THEN SendDirectRelay's
		// attemptBudget+url.Timeout window THEN post-relay bookkeeping — so rather than track each
		// phase precisely (they keep hiding), bound it at relayTimeout + attemptBudget + max
		// url.Timeout + grace, which dominates any real relay-phase sum.
		//
		// The send phase is bounded by the ATTEMPT BUDGET, not the window: the old 2*relayTimeout
		// form under-estimates once those two values differ, and would report a straggler still in
		// flight as never received. The watcher normally exits early when the last
		// straggler pushes, so this bound only bites when a goroutine genuinely leaks; then
		// "not-received" is the honest outcome. Overshoot cost is holding the processor a little
		// longer in that rare case.
		maxNodeTimeout := time.Duration(0)
		for _, sessionInfo := range sessions {
			if sessionInfo == nil || sessionInfo.Session == nil {
				continue
			}
			if directConn, ok := sessionInfo.Session.GetDirectConnection(); ok && directConn != nil {
				if nodeUrl := directConn.GetNodeUrl(); nodeUrl != nil && nodeUrl.Timeout > maxNodeTimeout {
					maxNodeTimeout = nodeUrl.Timeout
				}
			}
		}
		relayProcessor.SetCrossValidationRelayDeadline(time.Now().Add(relayTimeout + attemptBudget + maxNodeTimeout + crossValidationStragglerGrace))
	}

	// A read's deciding attempt runs detached from the read: the read answers its client one attempt
	// window after sending it, and the attempt goes on to its own budget so that its outcome still
	// settles the faults held for the read (decidingAttemptContext). One per provider at a time
	// (decidingAttemptSlots); a deciding attempt that finds its provider's slot taken (another read
	// took it since this one's gate was asked) goes out as an ordinary attempt, ending with its read.
	decidingAttempt := isDecidingDispatch(ctx)
	clock := requestClockOf(ctx)

	// Launch goroutines for each direct RPC endpoint (parallel relay pattern)
	for endpointAddress, sessionInfo := range sessions {
		// Taken before the attempt goes out, so its reading below knows whether the budget's end cuts it.
		detached := decidingAttempt && rpcss.decidingSlots.take(endpointAddress)
		// Whether this attempt's window, from when the state machine asked for it, runs past the moment
		// the request's budget ending cuts it (attemptCutClock), or the attempt goes out once that
		// moment has passed (windowOutlastsCut). If so, that cut comes before the attempt was silent
		// through its whole window, and does not count against it (budgetCutCounts, MAG-6428). Fixed
		// here, for every reader: the attempt's own, its result's (relay_end and a write's unclear
		// reason read a recorded attempt there), and its dispatch's (relay_end reads an attempt still
		// out there).
		windowOutlasts := windowOutlastsCut(clock, selection, detached, relayTimeout, time.Now())
		if windowOutlasts {
			relayProcessor.GetUsedProviders().MarkWindowOutlastsBudget(endpointAddress)
		}
		go func(endpointAddress string, sessionInfo *routersession.SessionInfo, detached, windowOutlasts bool) {
			goroutineCtx, goroutineCtxCancel := relayContext(ctx, selection, statefulDeliveryLinger)
			if detached {
				goroutineCtxCancel()
				goroutineCtx, goroutineCtxCancel = rpcss.decidingAttemptContext(ctx)
			}

			guid, found := utils.GetUniqueIdentifier(ctx)
			if found {
				goroutineCtx = utils.WithUniqueIdentifier(goroutineCtx, guid)
			}

			// StartInternalSpan declines to create a span when there is no
			// recording parent in context, which protects against orphan root
			// spans during init/crafted relays from sendRelayWithRetries.
			spanCtx, provSpan := tracing.StartInternalSpan(goroutineCtx, tracing.SpanRelayInnerDirect)
			tracing.RecordProviderAttributes(provSpan, guid, endpointAddress)
			tracing.RecordRelayAttempt(provSpan, relayAttempt)

			singleSession := sessionInfo.Session

			localRelayResult := &common.RelayResult{
				ProviderInfo: common.ProviderInfo{ProviderAddress: endpointAddress},
				Finalized:    true, // Direct responses don't need consensus
				// A provider is answering, so no tier served — but the tiers were still
				// consulted, and whether the secondary missed, errored or timed out on
				// the way is exactly what the resilience cases assert alongside "a
				// provider answered". ServedTier stays "none" here.
				CacheLookup:          cacheReport,
				WindowOutlastsBudget: windowOutlasts,
			}

			var errResponse error
			// notFoundReply, when set, is handed to the relay processor in place of errResponse: the
			// node's not-found reply that an upstream's 5xx carried (notFoundAnswerInStatusError).
			var notFoundReply *common.RelayResult
			// answerInsideError, when set, is handed to the relay processor beside errResponse: the
			// node's answer that a 5xx carried and that counts as served (servedAnswerInsideStatusError),
			// which the processor meters as the same reply inside a 2xx.
			var answerInsideError *relaycore.AnswerInsideError

			// CRITICAL: Use defer to set response (same as provider-relay pattern)
			// This ensures all work completes before response is sent
			defer func() {
				// Set response for relay processor (MUST be in defer!)
				response := &relaycore.RelayResponse{
					RelayResult:       *localRelayResult,
					Err:               errResponse,
					AnswerInsideError: answerInsideError,
				}
				if notFoundReply != nil {
					response = &relaycore.RelayResponse{RelayResult: *notFoundReply}
				}
				relayProcessor.SetResponse(response)

				// Close context
				goroutineCtxCancel()
			}()
			// Deferred after SetResponse's, so it runs first: the provider's slot is free again by the
			// time this attempt's result reaches its read.
			if detached {
				defer rpcss.decidingSlots.release(endpointAddress)
			}

			apiMethod := chainMessage.GetApi().Name

			if rpcss.smartRouterEndpointMetrics != nil {
				rpcss.smartRouterEndpointMetrics.RecordDirectRelayStart(
					rpcss.listenEndpoint.ChainID,
					rpcss.listenEndpoint.ApiInterface,
					endpointAddress,
					apiMethod,
				)
			}

			// Resolve the endpoint + its direct connection, ensure the per-endpoint ChainTracker,
			// and capture its observation generation BEFORE dispatching the relay (MAG-2159
			// finding 5). Capturing pre-dispatch is the safety property: a relay that completes
			// after this URL's tracker is removed and recreated (a new incarnation, new
			// generation) carries the OLD generation, so RecordRelayObservation's gate rejects
			// it — instead of misattributing it to the new tracker, which is exactly what
			// re-reading the live generation post-relay would do. Resolved here once and reused
			// in the success path below.
			var targetEndpoint *routersession.Endpoint
			var directConn routersession.DirectRPCConnection
			if drsc, ok := singleSession.Connection.(*routersession.DirectRPCSessionConnection); ok {
				targetEndpoint = drsc.Endpoint
				directConn = drsc.DirectConnection
			}
			// Set once, from the endpoint the attempt went to, and read by both cache writes: the one
			// below and the cross-validation write after the quorum, away from that endpoint (MAG-5134).
			localRelayResult.FromUnverifiedURL = unverifiedURL(targetEndpoint)
			var harvestGen uint64
			if targetEndpoint != nil && directConn != nil {
				rpcss.ensureEndpointChainTracker(singleSession.Parent.PublicAddress, targetEndpoint, directConn)
				harvestGen = rpcss.endpointObservationGeneration(targetEndpoint.NetworkAddress)
			}

			// This relay's own result is recorded only by the deferred SetResponse above, so a
			// success already in the processor is another upstream's acceptance.
			lostBroadcast := func(answeredWithNodeError bool) bool {
				if selection != relaycore.Stateful || !answeredWithNodeError {
					return false
				}
				accepted, _, _, _ := relayProcessor.GetResults()
				return lostBroadcastRejection(selection, answeredWithNodeError, accepted)
			}

			// Marked when this attempt's fault is held on the request's readFaultHolder. Any other
			// failure is recorded on the holder before the result reaches the processor, so a read's
			// deciding attempt is never opened past a failure of another kind.
			var attemptHeld atomic.Bool
			attemptCtx, attemptErrors := withAttemptErrorCount(spanCtx)
			// Asked once the attempt has ended, when the request's stop reason is known.
			budgetCut := func() bool {
				return budgetCutCounts(requestRanOutOfRoad(relayProcessor.GetStopReason()), windowOutlasts)
			}
			relayLatency, err := rpcss.relayInnerDirect(
				withAttemptHeldMark(attemptCtx, &attemptHeld),
				singleSession,
				localRelayResult,
				relayTimeout,
				attemptBudget,
				chainMessage,
				originalRequestData,
				budgetCut,
				lostBroadcast,
				relayProcessor.GetUsedProviders().IsRouterHealthCheck(),
			)
			localRelayResult.AttemptLatency = relayLatency
			if (err != nil || localRelayResult.IsNodeError) && !attemptHeld.Load() {
				readFaultHolderOf(spanCtx).noteOtherFailure()
			}

			// bitcoind answers a JSON-RPC 1.0 request's not-found with HTTP 500 (MAG-4448). The
			// not-found rule makes that reply the node's answer, as it is inside a 200: it counts as
			// an answer in the metrics, and the processor is handed the node's reply. The attempt is
			// still released below as the same reply inside a 200 is (answerInsideStatusError), as data
			// scope: no strike, no availability failure.
			notFound := notFoundAnswerInStatusError(err, rpcss.directRelayChainFamily(), selection, chainMessage)
			// The attempt's one count in smartrouter_errors_total. A not-found is handed to the relay
			// processor as the node's answer, which the results manager counts as a node error.
			if notFound == nil {
				attemptErrors.emit(err, rpcss.listenEndpoint.ChainID, protocolMessage)
			}

			// A JSON-RPC 5xx whose body is an answer the endpoint is not at fault for is that answer
			// inside a 2xx (answerInsideStatusError): the session release scores it as one.
			// When it is an answer about the request or the data it names (served,
			// servedAnswerInsideStatusError), the metric below counts it as served and the relay
			// processor meters it as one, a node error unless it is the caller's mistake: one value
			// feeds both. The relay itself still fails with err. A not-found the processor is handed
			// as the node's reply (notFoundReply) is metered there already.
			released, releasedStatus := answerInsideStatusError(err, rpcss.directRelayChainScope())
			served := servedAnswerInsideStatusError(released)
			if notFound == nil {
				answerInsideError = served
			}

			// Did the request run out of road with this attempt silent through its whole window, or
			// did we cut this attempt short? Decides below whether a relay that produced nothing is a
			// hang or a race loser (budgetCutCounts).
			ranOutOfRoad := budgetCut()

			// Did WE stop this relay? When a hedged read races two endpoints the first answer
			// cancels the other, which lands here holding context.Canceled through no fault of its
			// endpoint. Same for a client that hung up. Resolved once, here, and reused by both the
			// metric outcome and the session release below so the two can never disagree about
			// what happened (MAG-2648).
			//
			// goroutineCtx is the right context to ask: for cross-validation and for a stateful
			// broadcast it is derived from a WithoutCancel parent, so a detached relay is correctly
			// NOT seen as cancelled.
			isClientCancel := err != nil && common.IsClientCancellation(err, goroutineCtx)
			// A gRPC call type the router does not serve, found in this attempt (MAG-5133): the
			// call's, not the endpoint's, so the endpoint is released with no score, as a cancel is.
			unservedCall := err != nil && errors.Is(err, common.UnservedGRPCCallError)
			// A JSON gRPC request the router could not convert for this node was never sent: the
			// node's lookup gave no definition of the method or of a type the request names, or the
			// request is not JSON the method's message reads (MAG-5676). The endpoint is released with
			// no score below, and the metric does not count it as the endpoint's error either. One
			// flag decides both.
			neverSent := err != nil && requestNeverSent(err)

			if rpcss.smartRouterEndpointMetrics != nil {
				// analytics is read-only here (classification flags set once pre-launch, Success set
				// once in SendParsedRelay), so this per-endpoint metric is safe from a detached
				// straggler goroutine; the per-relay outcome is passed explicitly.
				outcome := metrics.RelayOutcomeSuccess
				switch {
				case isClientCancel && ranOutOfRoad:
					// Silent through its whole window when the budget ran out. Cancelled would keep it
					// out of the error and latency series, which is right for a race loser and wrong
					// for a hang.
					outcome = metrics.RelayOutcomeError
				case isClientCancel, unservedCall, neverSent:
					outcome = metrics.RelayOutcomeCancelled
				case err != nil && notFound == nil && served == nil && !callersMistakeInStatusError(err, common.ChainScopeOf(rpcss.listenEndpoint.ChainID)):
					// A caller's mistake inside an error status is the node's answer, as inside a 2xx:
					// no endpoint error (Part I R-0.3, MAG-5250). So is a 5xx whose body is a request
					// or data answer (served).
					outcome = metrics.RelayOutcomeError
				}
				rpcss.smartRouterEndpointMetrics.RecordDirectRelayEnd(
					rpcss.listenEndpoint.ChainID,
					rpcss.listenEndpoint.ApiInterface,
					endpointAddress,
					apiMethod,
					float64(relayLatency.Milliseconds()),
					outcome,
					analytics,
				)
				// Per url too: a provider can have several urls, and the stuck-and-serving page
				// asks whether customers' requests reach the stuck one (MAG-4204).
				if outcome == metrics.RelayOutcomeSuccess && targetEndpoint != nil {
					rpcss.countURLRelayServiced(endpointAddress, targetEndpoint.NetworkAddress)
				}
			}

			// Handle response
			if err != nil {
				tracing.RecordError(provSpan, err)
				// A relay WE cancelled is not an endpoint failure: a hedge's loser is cancelled
				// when the other answers, so promoting this unconditionally would emit an INFO
				// line per race for endpoints that did nothing wrong — the same mis-attribution
				// MAG-2648 removed from scoring. Keep those at DEBUG; a genuine endpoint failure
				// is the exceptional path an operator needs at INFO.
				//
				// Once the request has stopped, no relay processor reads this attempt: a stateful
				// copy that fails after another upstream accepted the write, a straggler, an upstream
				// silent until the caller's deadline. Its "could not send relay to provider" is never
				// written, so this line is its only one, and it is written at ERROR in that line's
				// place (failedAttemptLineLevel, requestHasStopped).
				logRelayFailure := utils.FormatInfo
				switch failedAttemptLineLevel(isClientCancel, neverSent, notFound != nil, requestHasStopped(ctx, relayProcessor)) {
				case attemptLineDebug:
					logRelayFailure = utils.FormatDebug
				case attemptLineError:
					logRelayFailure = func(description string, attributes ...utils.Attribute) error {
						return utils.FormatError(description, nil, attributes...)
					}
				}
				logRelayFailure("direct RPC relay failed in goroutine", relayFailureLogAttrs(err,
					chainlib.SignedBytesRedactor(protocolMessage),
					utils.LogAttr("endpoint", endpointAddress),
					utils.LogAttr("error", err.Error()),
					utils.LogAttr("latency", relayLatency),
					utils.LogAttr("GUID", goroutineCtx),
				)...)
				errResponse = err
				if notFound != nil {
					notFoundReply = notFoundNodeReply(*localRelayResult, notFound, common.AsRouterError(err), directConn)
				}
			} else {
				utils.FormatDebug("direct RPC relay succeeded in goroutine",
					utils.LogAttr("endpoint", endpointAddress),
					utils.LogAttr("latency", relayLatency),
					utils.LogAttr("GUID", goroutineCtx),
				)

				// Cache write for successful responses (non-blocking). Skipped in cross-validation
				// mode: a per-response write is not consensus-validated, and with detached
				// stragglers a dissenter's late response would land LAST, overwriting the cache
				// with the exact data the quorum just outvoted — served to subsequent stateless
				// requests until TTL (CV requests themselves never read the cache). The consensus
				// winner is cache-written once, post-quorum, in SendParsedRelay. Nor is a reply
				// written once the request degraded (skipCacheWriteAfterDegrade, MAG-4729).
				// Nor is a reply from a url held out of rotation because verification could not run a
				// check on it (MAG-5134): nothing proves it serves the chain, so its answer is served
				// to this caller alone (FromUnverifiedURL).
				if selection != relaycore.CrossValidation && !skipCacheWriteAfterDegrade(goroutineCtx, relayProcessor) && !localRelayResult.FromUnverifiedURL {
					rpcss.tryCacheWrite(goroutineCtx, protocolMessage, localRelayResult)
				} else if selection != relaycore.CrossValidation {
					// Not cross-validated, so a reply no held url gave is here for the degrade.
					rpcss.cacheWriteGated(protocolMessage, localRelayResult, !localRelayResult.FromUnverifiedURL)
				}
			}
			provSpan.End()

			// Update session manager with result
			// Check status code to determine if session should fail
			// For REST 5xx/429, err == nil but we still want to fail the session for QoS/retry
			//
			// A released 5xx (above) is scored as that answer inside a 2xx: scoredErr and scored are
			// what the release below reads.
			statusCode := localRelayResult.StatusCode
			scoredErr, scored := err, localRelayResult
			if released != nil {
				scoredErr, scored, statusCode = nil, &released.Result, releasedStatus
			}
			shouldFailSession := shouldFailSessionForResult(scoredErr, scored)

			// Hold-off registry keys for this attempt (docs/RATE-LIMIT-HOLDOFF.md): the
			// provider on this chain and api-interface, and the node URL actually dialed.
			holdoffProvider := rpcss.holdoffProviderKey(singleSession.Parent.PublicAddress)
			holdoffURL := endpointAddress
			if targetEndpoint != nil {
				holdoffURL = targetEndpoint.NetworkAddress
			}

			if isClientCancel && ranOutOfRoad {
				// Cancelled only because the request spent its budget with this endpoint silent
				// through its whole window: a hang, not a race loser. A hang used to surface as
				// DeadlineExceeded and land on the failure path by itself; now it is a cancellation,
				// and without this branch it would take the MAG-2648 no-penalty path and be forgiven.
				utils.FormatDebug("endpoint produced no response before the budget ran out",
					utils.LogAttr("endpoint", endpointAddress),
					utils.LogAttr("budget", attemptBudget),
					utils.LogAttr("waited", relayLatency),
					utils.LogAttr("GUID", goroutineCtx),
				)
				if errSession := rpcss.sessionManager.OnSessionUnresponsive(singleSession, err); errSession != nil {
					utils.FormatWarning("OnSessionUnresponsive failed for direct RPC", errSession,
						utils.LogAttr("GUID", goroutineCtx),
					)
				}
			} else if unservedCall {
				if errSession := rpcss.sessionManager.OnSessionCancelled(singleSession, err); errSession != nil {
					utils.FormatWarning("OnSessionCancelled failed for direct RPC", errSession,
						utils.LogAttr("GUID", goroutineCtx),
					)
				}
			} else if neverSent {
				// The JSON request could not be converted for this node, for want of the gRPC
				// method's definition (MAG-5675) or of a type the request names, or because it is not
				// JSON the method's message reads (MAG-5676), so nothing was sent and the endpoint's
				// availability was never tested. The failure arm below would score it 0 and count a
				// consecutive error against an endpoint that was never asked. Released like a session
				// that was selected and not used. A cancelled relay keeps its own release: the error
				// carries either only when the conversion ended with the relay's context still live.
				if errSession := rpcss.sessionManager.OnSessionDiscarded(singleSession, err); errSession != nil {
					utils.FormatWarning("OnSessionDiscarded failed for direct RPC", errSession,
						utils.LogAttr("GUID", goroutineCtx),
					)
				}
			} else if isClientCancel {
				// An attempt the budget's end cut before its window ran out is released here too: it
				// was not given its whole window (budgetCutCounts, MAG-6428).
				//
				// Cancelled while it still had budget left, so availability was never tested —
				// release without a QoS penalty (MAG-2648). OnSessionFailure here would feed the
				// optimizer a 0 for every race a healthy node happened to lose.
				//
				// This branch precedes the shouldFailSession test on purpose — a cancelled relay
				// always has err != nil, so it would otherwise be swallowed by the failure arm.
				if errSession := rpcss.sessionManager.OnSessionCancelled(singleSession, err); errSession != nil {
					utils.FormatWarning("OnSessionCancelled failed for direct RPC", errSession,
						utils.LogAttr("GUID", goroutineCtx),
					)
				}
			} else if scoredErr == nil && !scored.IsRateLimited && lostBroadcast(scored.IsNodeError) {
				// A rejection after another upstream accepted the write is about the transaction,
				// not this upstream (lostBroadcastRejection): no score either way, as when a loser
				// was still cancelled on the first acceptance. A rate limit is excluded so it keeps
				// its own treatment below — the hold-off is worth having whoever won.
				utils.FormatDebug("stateful delivery rejected after another upstream accepted the write, releasing without a score",
					utils.LogAttr("endpoint", endpointAddress),
					utils.LogAttr("GUID", goroutineCtx),
				)
				if errSession := rpcss.sessionManager.OnSessionCancelled(singleSession, errLostBroadcastRejection); errSession != nil {
					utils.FormatWarning("OnSessionCancelled failed for direct RPC", errSession,
						utils.LogAttr("GUID", goroutineCtx),
					)
				}
			} else if isRateLimitedRelayOutcome(err, scored) {
				// A rate-limit is neither failure nor success — the upstream is healthy but
				// busy, and both scoring directions get it wrong: OnSessionFailure lets a
				// busy vendor hard-block a healthy endpoint after 15 consecutive failures,
				// OnSessionDone rewards the fast rejection with a latency sample that ranks
				// the limiter above endpoints doing real work. Release without a QoS sample
				// either way, and hold the endpoint off so the in-request retry and
				// subsequent requests prefer somewhere else (docs/RATE-LIMIT-HOLDOFF.md).
				retryAfter, ok := common.RetryAfterFrom(err)
				if !ok {
					// A refusal that completed the relay (a gRPC status) has no error to carry its
					// wait; the result carries it instead (MAG-4914).
					retryAfter = localRelayResult.RetryAfter
				}
				heldFor := relayHoldoff().RecordRateLimit(holdoffProvider, holdoffURL, retryAfter)
				releaseErr := err
				if releaseErr == nil {
					releaseErr = fmt.Errorf("upstream rate-limited the relay (HTTP %d)", statusCode)
				}
				utils.FormatInfo("relay rate-limited by upstream, holding endpoint off",
					utils.LogAttr("endpoint", endpointAddress),
					utils.LogAttr("holdoff", heldFor.String()),
					utils.LogAttr("GUID", goroutineCtx),
				)
				if errSession := rpcss.sessionManager.OnSessionRateLimited(singleSession, releaseErr); errSession != nil {
					utils.FormatWarning("OnSessionRateLimited failed for direct RPC", errSession,
						utils.LogAttr("GUID", goroutineCtx),
					)
				}
			} else if isDataScopeRelayOutcome(scoredErr, scored) {
				// "I do not hold this data" is neither failure nor success. It comes back fast, so
				// OnSessionDone would reward a lagging or pruned node with availability and latency
				// for data it did not serve. The request still fails over; only the endpoint's tip is scored.
				relayHoldoff().RecordAnswer(holdoffProvider, holdoffURL)
				releaseErr := fmt.Errorf("upstream does not hold the requested data (status %d)", statusCode)
				if errSession := rpcss.sessionManager.OnSessionDataNotHeld(singleSession, releaseErr); errSession != nil {
					utils.FormatWarning("OnSessionDataNotHeld failed for direct RPC", errSession,
						utils.LogAttr("GUID", goroutineCtx),
					)
				}
			} else if isUnscoredRelayOutcome(scoredErr, scored) {
				// An unknown reply, a refusal, or a well-formed request the node turned down gives the
				// provider no score sample at all (rulebook Part I: "'Not scored' means none: the score
				// is untouched"; R-G; the class table's C3 and C6 rows; MAG-5248 round 3). The success
				// arm below would sample availability 1 and the fast reply's latency, and clear the
				// session's consecutive errors, so a URL that redirects or refuses every request would
				// rank with a healthy one. Only a C3 among them ends a pause (UnscoredReply.ClearsPause).
				if scored.Unscored.ClearsPause(statusCode) {
					relayHoldoff().RecordAnswer(holdoffProvider, holdoffURL)
				}
				releaseErr := fmt.Errorf("upstream reply not scored (status %d)", statusCode)
				if errSession := rpcss.sessionManager.OnSessionNotScored(singleSession, releaseErr); errSession != nil {
					utils.FormatWarning("OnSessionNotScored failed for direct RPC", errSession,
						utils.LogAttr("GUID", goroutineCtx),
					)
				}
			} else if !shouldFailSession {
				// The endpoint answered for real — success or a plain client error — so any
				// standing rate-limit hold-off for it is stale.
				relayHoldoff().RecordAnswer(holdoffProvider, holdoffURL)
				// Success or client error (4xx except 429) - update session as success.
				// targetEndpoint / directConn were resolved and the tracker ensured before
				// dispatch (above), so harvestGen is the generation captured pre-relay.

				// MAG-2159 (Topic B) tip harvest + tip-state update — gated on tip-eligibility so
				// historical responses cannot poison the endpoint tip / estimator / metric
				// (finding 4). harvestGen was captured before dispatch (finding 5).
				localRelayResult.TipBlock = rpcss.harvestAndUpdateTipFromRelay(targetEndpoint, chainMessage, localRelayResult.Reply, harvestGen, endpointAddress)

				// latestServicedBlock: the block this response actually serviced (may be
				// historical), used for OnSessionDone and propagated to downstream consumers
				// (consistency, caching). This is intentionally NOT gated on tip-eligibility — it
				// is "the block returned by this response", a separate concept from "the current
				// tip" updated above. Site B (MAG-2160): when the response carried no block, fall
				// back to THIS endpoint's own observed latest — never another node's tip. The old
				// global-tracker fallback stamped provider[0]'s value onto this endpoint's
				// QoS/seenBlock (cross-attribution S6); the per-endpoint value is the honest one.
				latestBlock := int64(0)
				if localRelayResult.Reply != nil && localRelayResult.Reply.LatestBlock > 0 {
					latestBlock = localRelayResult.Reply.LatestBlock
				} else if targetEndpoint != nil && rpcss.endpointChainTrackerManager != nil {
					// MAG-2160 Finding 6: read this endpoint's freshest OBSERVATION record, not the
					// dedicated tracker's atomic (GetLatestBlockNum). Under the MAG-2159 traffic gate
					// the tracker's poll cycle is skipped while served relays keep the tip current, so
					// the tracker atomic can lag the latest relay-harvested block (or still be 0 on a
					// purely relay-fed endpoint). The observation store is updated on every harvest, so
					// it is the honest, freshest per-endpoint value.
					latestBlock = rpcss.currentEndpointBlock(targetEndpoint.NetworkAddress)
					if latestBlock > 0 && localRelayResult.Reply != nil {
						localRelayResult.Reply.LatestBlock = latestBlock
					}
					utils.FormatTrace("using this endpoint's own latest block (site B)",
						utils.LogAttr("endpoint", endpointAddress),
						utils.LogAttr("latest_block", latestBlock),
						utils.LogAttr("GUID", goroutineCtx),
					)
				}

				// Calculate syncGap (detect lagging endpoints) against this interface's reference
				// tip — see endpointSyncGap for the reference-selection + clamp rules (Site C).
				syncGap := int64(0)
				if targetEndpoint != nil {
					syncGap = rpcss.endpointSyncGap(targetEndpoint.NetworkAddress, endpointAddress, goroutineCtx)
				}

				// Call OnSessionDone with correct signature
				numSessions := len(sessions)
				errSession := rpcss.sessionManager.OnSessionDone(
					singleSession,
					latestBlock, // latestServicedBlock
					chainlib.GetComputeUnits(protocolMessage), // specComputeUnits
					relayLatency,        // currentLatency
					syncGap,             // Real syncGap (detect lagging endpoints)
					numSessions,         // numOfEndpoints (int)
					uint64(numSessions), // providersCount (uint64)
					protocolMessage.GetApi().Category.HangingApi, // hangingApi
					protocolMessage.GetExtensions(),              // extensions
				)
				if errSession != nil {
					utils.FormatWarning("OnSessionDone failed for direct RPC", errSession,
						utils.LogAttr("GUID", goroutineCtx),
					)
				}
			} else {
				// Failure case: err != nil OR status >= 500 OR status == 429 OR a scoreable node error
				failureErr := err
				if failureErr == nil {
					// err == nil - create descriptive error. Either a REST 5xx/429, or a node
					// error the upstream delivered inside an HTTP 200 body (MAG-2156).
					if localRelayResult.IsNodeError {
						failureErr = fmt.Errorf("upstream returned a node error (HTTP %d)", statusCode)
					} else {
						failureErr = fmt.Errorf("upstream returned HTTP %d", statusCode)
					}
				}
				rpcss.sessionManager.OnSessionFailure(singleSession, failureErr)
			}

			// NOTE: Don't call Free() here - OnSessionDone/OnSessionFailure already do it!
		}(endpointAddress, sessionInfo, detached, windowOutlasts)
	}

	// NOTE: Don't call WaitForResults here!
	// The state machine already calls it via readResultsFromProcessor
	// Calling it twice causes a deadlock

	utils.FormatDebug("GOROUTINES LAUNCHED - RETURNING TO LET STATE MACHINE WAIT",
		utils.LogAttr("num_endpoints", len(sessions)),
		utils.LogAttr("GUID", ctx),
	)

	return nil
}

// consistencyLag is how far behind the chain tip an endpoint that failed the consistency check was,
// and the lag it was allowed.
type consistencyLag struct{ lag, threshold int64 }

// filterEndpointsByConsistencyWithLag filters out endpoints that are too far behind the chain tip.
// This is pre-request validation to avoid wasting requests on endpoints that are likely stale.
// Returns: validSessions (pass validation), failedSessions (too far behind) with each one's lag, and
// error (if ALL failed). Uses per-endpoint ChainTracker for accurate, continuously-polled block data.
func (rpcss *RPCSmartRouterServer) filterEndpointsByConsistencyWithLag(
	ctx context.Context,
	sessions routersession.SessionsMap,
	protocolMessage chainlib.ProtocolMessage,
) (validSessions routersession.SessionsMap, failedSessions routersession.SessionsMap, lags map[string]consistencyLag, filterErr error) {
	_, span := tracing.StartInternalSpan(ctx, tracing.SpanFilterEndpointsByConsistency)
	defer func() {
		tracing.RecordConsistencyStats(span, len(sessions), len(validSessions), len(failedSessions))
		if filterErr != nil {
			tracing.RecordError(span, filterErr)
		}
		span.End()
	}()

	// Skip if consistency config is not set
	if rpcss.consistencyConfig == nil {
		return sessions, nil, nil, nil
	}

	// Get requested block and check if we should validate
	reqBlock, _ := protocolMessage.RequestedBlock()
	if relaycore.ShouldSkipConsistencyValidation(reqBlock) {
		return sessions, nil, nil, nil
	}

	// The consistency reference is the global chain tip (Topic C C-G), NOT a per-user seen block.
	// The tip is anti-lie-guarded (SetLatestBlock's outlier guard + Recompute's edge correction);
	// the per-user seenBlock this replaced was not, which is what let one lying-high provider
	// filter out every honest endpoint here (F14). See ValidateEndpointCapability's doc block.
	chainTip := int64(0)
	if rpcss.chainState != nil {
		if tip, ok := rpcss.chainState.GetLatestBlock(); ok {
			chainTip = tip
		}
	}
	if chainTip <= 0 {
		// No fresh tip to measure against - skip validation rather than guess.
		return sessions, nil, nil, nil
	}

	// Validate each endpoint
	validSessions = make(routersession.SessionsMap, len(sessions))
	failedSessions = make(routersession.SessionsMap)
	lags = make(map[string]consistencyLag)
	threshold := rpcss.consistencyConfig.EndpointLagThreshold
	// One "<endpoint> latest=<block> lag=<blocks>" entry per rejected endpoint, for the batch line.
	rejected := make([]string, 0, len(sessions))

	for endpointAddress, sessionInfo := range sessions {
		if sessionInfo == nil || sessionInfo.Session == nil {
			continue
		}

		// Get endpoint's latest block from ChainTracker (if available), fallback to reactive value
		var endpointLatest int64
		endpointURL := ""

		// Extract the actual endpoint URL (ChainTrackers are stored by URL, not provider name)
		if drsc, ok := sessionInfo.Session.Connection.(*routersession.DirectRPCSessionConnection); ok && drsc.Endpoint != nil {
			endpointURL = drsc.Endpoint.NetworkAddress
		}

		// A parked backup's block is as old as its heartbeat, so its distance from the tip says
		// nothing about its node. checkParkedBackups polled it just before; without an answer yet, or
		// on a request that does not poll, it is sent to like a url with no block (MAG-4275).
		if rpcss.endpointChainTrackerManager.ReadingPredatesPark(endpointURL) {
			validSessions[endpointAddress] = sessionInfo
			continue
		}

		// Prefer the endpointtip store (the single source of truth), falling back to the poll
		// atomic only when the store is empty (MAG-2160 Finding 6 + follow-up): see
		// endpointTipPreferStore. The old atomic-then-store-if-0 logic rejected a current relay-fed
		// endpoint whose poll atomic was frozen by the traffic gate; a naive max() would instead
		// keep a STALE-HIGH atomic winning over a newer lower store tip after a reorg.
		pollAtomic := int64(0)
		if rpcss.endpointChainTrackerManager != nil && endpointURL != "" {
			pollAtomic = rpcss.endpointChainTrackerManager.GetLatestBlockNum(endpointURL)
		}
		storeTip := rpcss.endpointTipBlock(endpointURL)
		endpointLatest = endpointTipPreferStore(pollAtomic, storeTip)

		// If we still have no block data, skip validation for this endpoint (allow first relay)
		if endpointLatest == 0 {
			trackerState := endpointstate.EndpointChainTrackerMissing
			trackerLastError := ""
			if rpcss.endpointChainTrackerManager != nil && endpointURL != "" {
				trackerState, trackerLastError, _ = rpcss.endpointChainTrackerManager.GetTrackerState(endpointURL)
			}
			utils.FormatInfo("skipping consistency validation because endpoint latest block is unknown",
				utils.LogAttr("endpoint", endpointAddress),
				utils.LogAttr("endpointURL", metrics.NodeLogName(endpointAddress, endpointURL)),
				utils.LogAttr("chainTip", chainTip),
				utils.LogAttr("requestedBlock", reqBlock),
				utils.LogAttr("trackerState", trackerState),
				utils.LogAttr("trackerLastError", metrics.NodeText(trackerLastError, "", endpointURL)),
				utils.LogAttr("GUID", ctx),
			)
			validSessions[endpointAddress] = sessionInfo
			continue
		}

		// Validate endpoint capability
		err := relaycore.ValidateEndpointCapability(
			endpointLatest,
			chainTip,
			reqBlock,
			rpcss.consistencyConfig,
		)
		if err != nil {
			// Endpoint is too far behind - add to failed sessions
			// lag + threshold are what an operator actually needs here, and they were being
			// dropped: ValidateEndpointCapability logs them at DEBUG and this caller discards
			// its err. Recompute them rather than promote the inner line as well — one INFO
			// line per rejected endpoint, carrying the endpoint identity the inner line lacks.
			lag := chainTip - endpointLatest
			rejected = append(rejected, fmt.Sprintf("%s latest=%d lag=%d", endpointAddress, endpointLatest, lag))
			utils.FormatInfo("skipping endpoint due to consistency check",
				utils.LogAttr("endpoint", endpointAddress),
				utils.LogAttr("endpointLatest", endpointLatest),
				utils.LogAttr("chainTip", chainTip),
				utils.LogAttr("lag", lag),
				utils.LogAttr("threshold", threshold),
				// Report which source produced the value: the store wins whenever it holds a
				// positive tip (prefer-store), else the poll atomic is the bootstrap fallback.
				utils.LogAttr("source", func() string {
					if storeTip > 0 {
						return "endpointtip_store"
					}
					return "poll_tracker"
				}()),
				utils.LogAttr("GUID", ctx),
			)
			failedSessions[endpointAddress] = sessionInfo
			lags[endpointAddress] = consistencyLag{lag: lag, threshold: threshold}
			continue
		}

		validSessions[endpointAddress] = sessionInfo
	}

	skippedCount := len(failedSessions)
	sort.Strings(rejected)

	// Every endpoint picked for this attempt is behind. The caller picks again without them, so this
	// is not a failed request: WARN, not ERROR, and one record of it — the returned error is not
	// logged again, so anything counting the sentinel counts each rejection once. `selected` counts
	// this attempt's pick, not the pool. Log and response-body checks match on this message; keep it.
	if len(validSessions) == 0 && skippedCount > 0 {
		const rejectedAll = "all endpoints failed consistency pre-validation"
		utils.FormatWarning(rejectedAll, routersession.ConsistencyPreValidationError,
			utils.LogAttr("selected", len(sessions)),
			utils.LogAttr("rejected", strings.Join(rejected, "; ")),
			utils.LogAttr("chainTip", chainTip),
			utils.LogAttr("threshold", threshold),
			utils.LogAttr("GUID", ctx),
		)
		// Cross-validation fails fast with this error and a client can read it, so it names no endpoint.
		// A gRPC client is answered with rejectedAll alone (common.WithRouterSentence).
		return nil, failedSessions, lags, common.WithRouterSentence(rejectedAll, fmt.Errorf("%s: %w", rejectedAll, routersession.ConsistencyPreValidationError))
	}

	if skippedCount > 0 {
		utils.FormatInfo("filtered endpoints by consistency",
			utils.LogAttr("selected", len(sessions)),
			utils.LogAttr("validEndpoints", len(validSessions)),
			utils.LogAttr("rejected", strings.Join(rejected, "; ")),
			utils.LogAttr("chainTip", chainTip),
			utils.LogAttr("threshold", threshold),
			utils.LogAttr("GUID", ctx),
		)
	}

	return validSessions, failedSessions, lags, nil
}

// ensureEndpointChainTracker ensures that a ChainTracker exists for the given endpoint.
// If not, it creates one lazily. This enables continuous block polling for accurate
// consistency pre-validation.
// This is called the first time we successfully communicate with an endpoint.
// recordRelayBlockObservation harvests a reliable current-tip block (see tipBlockFromRelay)
// into the per-endpoint observation store (MAG-2159 / Topic B), tagged Source=Relay. It is
// keyed on endpoint.NetworkAddress — the same key the dedicated poll path uses
// (EndpointMonitor.GetOrCreateTracker) — so relay and poll observations land on one
// record. gen is the observation generation captured for this endpoint (after ensuring its
// tracker); RecordRelayObservation rejects the write if gen no longer matches the live
// generation, so a relay from a removed/replaced tracker cannot corrupt the record
// (finding 5). Side-effect-free: it never touches QoS or endpoint.Enabled. No-op when no
// monitor is wired, the endpoint is nil, or block is non-positive.
//
// Returns whether the observation was accepted (passed the generation + monotonic guards).
// The caller gates the remaining ungated tip-state writes on this so a relay this method
// drops cannot still poison them.
func (rpcss *RPCSmartRouterServer) recordRelayBlockObservation(endpoint *routersession.Endpoint, gen uint64, block int64) bool {
	if rpcss.endpointChainTrackerManager == nil || endpoint == nil || block <= 0 {
		return false
	}
	return rpcss.endpointChainTrackerManager.RecordRelayObservation(endpoint.NetworkAddress, gen, block, time.Now())
}

// endpointTipPreferStore returns an endpoint's observed tip, PREFERRING the endpointtip store
// (the documented single source of truth) and falling back to the poll-tracker atomic only when
// the store has no positive value (MAG-2160 Finding 6 + follow-up review).
//
// The store is fed by BOTH the poll observer AND relay harvest under the T4 block-monotonic guard,
// so it DOES eventually correct downward after a reorg/rollback — but not immediately: a newer
// LOWER block is held off while the stored higher tip is still fresh and adopted once that tip goes
// stale, so the downward correction lags by up to the staleness window. The poll atomic, by
// contrast, advances only on a real poll that saw a new block (replaceBlocksQueue runs only when
// gotNewBlock || forked) and never regresses on a plain rollback at all, so it can sit STALE-HIGH
// indefinitely while the store already holds — or is about to adopt — the correct lower tip. Taking
// max() (the earlier implementation) would then pick the stale atomic and make consistency
// pre-validation believe a rolled-back endpoint is still caught up. Preferring the store fixes both
// that reorg case AND the original traffic-gate-frozen case (there the store is the fresher/higher
// value, so it still wins). The atomic is only a bootstrap fallback for the window before the store
// has ever been written; a non-positive store value means "unknown", so we defer to the atomic.
//
// Safe to return a lower block: the sole caller is consistency pre-validation, where a lower tip
// means "more likely behind" → a conservative reject.
//
// The tip may also be a PEER pod's observation borrowed through the cache backend (the fleet
// tracker gate), which can read higher than this pod has seen. Accepted deliberately: the
// reference it is compared against is the guarded chain tip, so a too-high endpoint value can
// only mask that ONE endpoint's lag — it can never reject an honest one.
func endpointTipPreferStore(pollAtomic, storeTip int64) int64 {
	if storeTip > 0 {
		return storeTip
	}
	return pollAtomic
}

// newChainState builds this server's per-chain tip with production config and the MAG-4153
// regression hook wired. One constructor so the tests exercise the exact wiring ServeRPCRequests uses.
func (rpcss *RPCSmartRouterServer) newChainState(effectiveBlockTime time.Duration) *chainstate.ChainState {
	cfg := chainstate.DefaultConfig(effectiveBlockTime)
	cfg.OnRegression = rpcss.onChainBlockRegression
	return chainstate.New(rpcss.listenEndpoint.ChainID, cfg)
}

// onChainBlockRegression is ChainState's OnRegression hook: this chain's latest block moved
// backwards (MAG-4153). Logged at ERROR and counted on smartrouter_latest_block_regressions_total,
// which is what the fleet alert reads. The gauge is refreshed here too: after a consensus snap-down
// nothing else rewrites it until the next accepted observation, so it would keep showing the
// higher block that was just rejected.
func (rpcss *RPCSmartRouterServer) onChainBlockRegression(from, to int64, reason string) {
	chainID, apiInterface := rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface
	utils.FormatError("chain latest block went backwards", nil,
		utils.LogAttr("chainID", chainID),
		utils.LogAttr("apiInterface", apiInterface),
		utils.LogAttr("fromBlock", from),
		utils.LogAttr("toBlock", to),
		utils.LogAttr("blocksBack", from-to),
		utils.LogAttr("reason", reason),
	)
	rpcss.smartRouterEndpointMetrics.RecordRouterLatestBlockRegression(chainID, apiInterface, reason)
	rpcss.smartRouterEndpointMetrics.SetRouterLatestBlock(chainID, apiInterface, to)
}

// endpointTipBlock reads an endpoint's observed tip from the shared single-source-of-truth
// endpointtip store, keyed by this server's chain + apiInterface + the endpoint URL. It
// returns 0 (the "unknown tip" sentinel) when the listen endpoint is unset or the URL is
// empty, so callers never need to nil-check listenEndpoint.
func (rpcss *RPCSmartRouterServer) endpointTipBlock(endpointURL string) int64 {
	if rpcss.listenEndpoint == nil || endpointURL == "" {
		return 0
	}
	return endpointtip.Default().Block(
		endpointtip.Key(rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface, endpointURL),
	)
}

// endpointSyncGap computes how far the given endpoint lags the interface's reference tip, for the
// QoS sync dimension (Site C, MAG-2160 Finding 2). Reference selection:
//   - a fresh strict-majority CONSENSUS baseline is preferred: measuring against the optimistic
//     observed tip while a consensus EXISTS would penalize the whole pod whenever one endpoint
//     races ahead (baseline 1000, one node reports 1099 → everyone at 1000 gets a bogus gap of 99);
//   - with NO fresh baseline, fall back to the outlier-guarded OBSERVED tip instead of skipping the
//     check. On a 2-endpoint pod a badly lagging endpoint destroys the majority BY ITSELF (two
//     votes beyond BucketWidth cluster into nothing), so "no baseline → no penalty" would disable
//     lag detection in exactly the case that needs it — the laggard would keep its traffic share
//     with gap forever 0. The guarded tip restores main's behavior there (leader reads 0, laggard
//     reads its real distance).
//
// The gap feeds CalculateQoS (QoS report / reputation). The optimizer's sync dimension keeps the
// stricter F5 contract (omit on no-majority) via resolveSyncReference — deliberately unchanged, so
// a lone-reporter tip never reaches the optimizer even though it can inform this QoS gap.
func (rpcss *RPCSmartRouterServer) endpointSyncGap(endpointURL, endpointAddress string, guid context.Context) int64 {
	if rpcss.chainState == nil {
		return 0
	}
	// Topic C T1/D4: one reference — the tip. This used to prefer the consensus baseline and fall
	// back to the tip; the two-source ladder is gone (F5) now that Recompute keeps the tip inside
	// the consensus band.
	reference := int64(0)
	if tip, ok := rpcss.chainState.GetLatestBlock(); ok {
		reference = tip
	}
	if rpcss.endpointChainTrackerManager.ReadingPredatesPark(endpointURL) {
		return 0 // no current block to measure (MAG-4275)
	}
	endpointLatest := rpcss.endpointTipBlock(endpointURL)
	syncGap := syncGapAgainstReference(reference, endpointLatest, rpcss.chainState.ConsensusBucketWidth())
	if reference > 0 && endpointLatest > 0 {
		utils.FormatDebug("calculated sync gap",
			utils.LogAttr("endpoint", endpointAddress),
			utils.LogAttr("reference_tip", reference),
			utils.LogAttr("reference_source", "chain_tip"),
			utils.LogAttr("endpoint_latest", endpointLatest),
			utils.LogAttr("sync_gap", syncGap),
			utils.LogAttr("GUID", guid),
		)
	}
	return syncGap
}

// syncGapAgainstReference is the pure gap math: reference − endpointLatest, clamped to 0 when the
// endpoint is within bucketWidth of the reference (inside the agreeing cluster, so keeping up — PR
// #143; the same clamp applies to the observed-tip fallback) or when either input is unknown (<= 0).
// A negative raw gap (endpoint ahead of the reference) also clamps to 0.
func syncGapAgainstReference(reference, endpointLatest, bucketWidth int64) int64 {
	if reference <= 0 || endpointLatest <= 0 {
		return 0
	}
	gap := reference - endpointLatest
	if gap <= bucketWidth {
		return 0
	}
	return gap
}

// minChainStateRecomputeInterval floors the consensus recompute cadence so very fast chains
// don't recompute the strict-majority baseline excessively (it's a windowed, off-hot-path step).
const minChainStateRecomputeInterval = time.Second

// runChainStateConsensusLoop periodically recomputes the per-chain ChainState consensus
// baseline (MAG-2160 / Topic C) until ctx is cancelled. The cadence is the chain's average
// block time, floored at minChainStateRecomputeInterval.
func (rpcss *RPCSmartRouterServer) runChainStateConsensusLoop(ctx context.Context, averageBlockTime time.Duration) {
	interval := averageBlockTime
	if interval < minChainStateRecomputeInterval {
		interval = minChainStateRecomputeInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			rpcss.recomputeChainStateConsensus()
		}
	}
}

// recomputeChainStateConsensus pulls one snapshot of all per-endpoint observations (single
// monitor lock, released before touching ChainState) and hands them to ChainState.Recompute,
// which computes the strict-majority baseline and realigns the tip downward if needed.
func (rpcss *RPCSmartRouterServer) recomputeChainStateConsensus() {
	if rpcss.chainState == nil || rpcss.endpointChainTrackerManager == nil {
		return
	}
	// MAG-2160 Finding 5: do NOT early-return on an empty snapshot. An empty (or sub-majority)
	// snapshot must still reach ChainState.Recompute so it CLEARS any previously-set baseline —
	// otherwise a pod that has lost all its endpoints keeps anti-lie-guarding against a baseline
	// no live endpoint still supports. Recompute(empty) is the explicit "no consensus" signal.
	snap := rpcss.endpointChainTrackerManager.SnapshotObservations()
	rpcss.chainState.Recompute(consensusObservations(snap, rpcss.excludedFromConsensus))
}

// excludedFromConsensus reports whether url's block is left out of the consensus baseline: a url held
// as head-stalled (MAG-3986), one verification holds out of rotation (unverifiedVoter, MAG-5134), or
// a WebSocket url polled slowly beside a voting url of its provider (MAG-6734): its reading is fresh
// for part of each interval only, so its vote would come and go, and the provider has one already.
func (rpcss *RPCSmartRouterServer) excludedFromConsensus(url string) bool {
	return rpcss.headStall.isStalled(url) || rpcss.unverifiedVoter(url) || rpcss.endpointChainTrackerManager.IsSlowPolled(url)
}

// unverifiedVoters caches the urls verification holds out of rotation, by pairing generation. Read
// under its read lock on every tip vote; written once per generation.
type unverifiedVoters struct {
	mu         sync.RWMutex
	generation uint64
	read       bool
	urls       map[string]struct{}
}

// unverifiedVoter reports whether url is held out of rotation because verification could not run a
// check on it (unverifiedURL, MAG-5134). Its blocks do not vote on the chain tip: nothing proves the
// node serves this chain, and a node of another one, at a higher height, would move the tip every
// route reads. A url with another endpoint whose checks ran is that same node, proven, and votes.
// The set is read once per pairing generation, since only an install of rebuilt endpoints changes it
// (routersession.SessionManager.URLsWithStateReason).
func (rpcss *RPCSmartRouterServer) unverifiedVoter(url string) bool {
	if rpcss.sessionManager == nil {
		return false
	}
	voters := &rpcss.unverifiedVoters
	generation := rpcss.sessionManager.PairingGeneration()
	voters.mu.RLock()
	if voters.read && voters.generation == generation {
		_, held := voters.urls[url]
		voters.mu.RUnlock()
		return held
	}
	voters.mu.RUnlock()
	voters.mu.Lock()
	defer voters.mu.Unlock()
	if !voters.read || voters.generation != generation {
		voters.urls, voters.generation = rpcss.sessionManager.URLsWithStateReason(routersession.EndpointDisableVerificationInconclusive)
		voters.read = true
	}
	_, held := voters.urls[url]
	return held
}

// consensusObservations turns the monitor's snapshot into consensus votes. A url held as
// head-stalled does not vote (MAG-3986): its repeated block keeps its own tip fresh, so with two
// frozen urls out of three the frozen pair would form the majority baseline and the healthy url's
// real head would be rejected as an outlier — the tip lock the onTipObservation filter alone only
// prevents when there is no majority. Neither does a url verification holds out of rotation
// (excludedFromConsensus, MAG-5134).
func consensusObservations(snap map[string]endpointstate.EndpointObservation, excluded func(url string) bool) []chainstate.BlockObservation {
	obs := make([]chainstate.BlockObservation, 0, len(snap))
	for url, o := range snap {
		if o.LatestBlock <= 0 || (excluded != nil && excluded(url)) {
			continue
		}
		obs = append(obs, chainstate.BlockObservation{URL: url, Block: o.LatestBlock, ObservedAt: o.ObservedAt})
	}
	return obs
}

// probeQoSAppender is the narrow optimizer capability the prober uses to feed QoS (Topic E's
// AppendProbeData). The concrete *provideroptimizer.ProviderOptimizer satisfies it; an inline
// assertion keeps the routersession optimizer interface unchanged.
type probeQoSAppender interface {
	AppendProbeData(provider string, availability float64, latency time.Duration, hasLatency bool, syncBlock uint64, hasSync bool, syncRef provideroptimizer.SyncReference)
}

// Compile-time guard: the concrete optimizer must satisfy probeQoSAppender. Without this, the
// inline type assertion in runProbeLoop would silently degrade to a nil appender (re-enable-only,
// no QoS feed) if AppendProbeData's signature ever drifts — a regression no test would catch.
var _ probeQoSAppender = (*provideroptimizer.ProviderOptimizer)(nil)

// defaultProbeCadence is the prober's polling period. It floors runProbeLoop's cadence so
// time.NewTicker can never be handed a non-positive duration (which panics).
const defaultProbeCadence = 5 * time.Second

// validatedProbeCadence validates the operator-configured probe cadence (MAG-2161 D5): a non-positive
// value (which would panic time.NewTicker and is never a sane config) is rejected back to the default
// with a warning, so a misconfiguration degrades loudly to the default rather than crashing the loop.
func validatedProbeCadence(configured time.Duration) time.Duration {
	if configured <= 0 {
		utils.FormatWarning("invalid probe-loop-interval, falling back to default", nil,
			utils.LogAttr("configured", configured),
			utils.LogAttr("default", defaultProbeCadence),
		)
		return defaultProbeCadence
	}
	return configured
}

// probeLoopStats holds the most-recent runProbeLoop cycle telemetry for /debug/probe-loop (MAG-2202
// endpoint 4): the configured cadence plus a snapshot of the LAST completed cycle. Written once per
// cycle by runProbeCycle (off the data plane) and read by the debug handler, under its own mutex so
// a debug read never contends with relay/probe state. One per RPCSmartRouterServer, like the chain
// it probes. The zero value is a valid "no cycle run yet" state.
type probeLoopStats struct {
	mu               sync.Mutex
	cycleIntervalMs  int64     // configured --probe-loop-interval; set once when the loop starts
	cyclesCompleted  uint64    // monotonic count of completed cycles (F6 liveness)
	lastCycleStarted time.Time // wall-clock the last cycle began (zero before the first cycle)
	lastCycleDurMs   int64     // wall-clock duration of the last cycle
	endpointsScored  int       // endpoints scored in the last cycle
	reEnabledCount   int       // endpoints the probe re-enabled in the last cycle (F1)
	syncOmittedCount int       // providers whose last-cycle QoS sample fed no sync evidence (F5)
	// qosFeedPausedIdle is whether the last cycle withheld its QoS feed (qosFeedPaused), and
	// headStallPausedIdle whether it ran the head-stall step remove-only (headStallAddPaused). Two fields
	// because they are two decisions: today both follow idle mode, but either may gain a reason
	// of its own.
	qosFeedPausedIdle   bool
	headStallPausedIdle bool
	// Cumulative MAG-3986 head-stall transitions.
	stalledAdded    uint64
	stalledRemoved  uint64
	stalledKept     uint64
	stalledReleased uint64
}

// recordHeadStall adds one cycle's head-stall transitions to the cumulative counters.
func (s *probeLoopStats) recordHeadStall(r headStallResult) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stalledAdded += uint64(r.added)
	s.stalledRemoved += uint64(r.removed)
	s.stalledKept += uint64(r.kept)
	s.stalledReleased += uint64(r.released)
}

// setInterval publishes the effective probe cadence. Called once at loop start.
func (s *probeLoopStats) setInterval(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cycleIntervalMs = d.Milliseconds()
}

// recordCycle overwrites the last-cycle snapshot and bumps the completed-cycle counter.
func (s *probeLoopStats) recordCycle(startedAt time.Time, dur time.Duration, scored, reEnabled, syncOmitted int, qosFeedPausedIdle, headStallPausedIdle bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cyclesCompleted++
	s.lastCycleStarted = startedAt
	s.lastCycleDurMs = dur.Milliseconds()
	s.endpointsScored = scored
	s.reEnabledCount = reEnabled
	s.syncOmittedCount = syncOmitted
	s.qosFeedPausedIdle = qosFeedPausedIdle
	s.headStallPausedIdle = headStallPausedIdle
}

// probeLoopSnapshot is the read-only view the /debug/probe-loop handler emits per chain.
type probeLoopSnapshot struct {
	CycleIntervalMs     int64
	CyclesCompleted     uint64
	LastCycleStartedAt  time.Time
	LastCycleDurationMs int64
	EndpointsScored     int
	ReEnabledCount      int
	SyncOmittedCount    int
	QoSFeedPausedIdle   bool
	HeadStallPausedIdle bool
	StalledAdded        uint64
	StalledRemoved      uint64
	StalledKept         uint64
	StalledReleased     uint64
}

// snapshot returns a consistent copy of the stats under the lock (no mutex in the returned value).
func (s *probeLoopStats) snapshot() probeLoopSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return probeLoopSnapshot{
		CycleIntervalMs:     s.cycleIntervalMs,
		CyclesCompleted:     s.cyclesCompleted,
		LastCycleStartedAt:  s.lastCycleStarted,
		LastCycleDurationMs: s.lastCycleDurMs,
		EndpointsScored:     s.endpointsScored,
		ReEnabledCount:      s.reEnabledCount,
		SyncOmittedCount:    s.syncOmittedCount,
		QoSFeedPausedIdle:   s.qosFeedPausedIdle,
		HeadStallPausedIdle: s.headStallPausedIdle,
		StalledAdded:        s.stalledAdded,
		StalledRemoved:      s.stalledRemoved,
		StalledKept:         s.stalledKept,
		StalledReleased:     s.stalledReleased,
	}
}

// runProbeLoop is the Topic D proactive health prober (MAG-2161). On its own cadence it reads stored
// per-endpoint telemetry (Topic A) + the consensus baseline (Topic C) — making NO upstream call —
// renders a health verdict for EVERY direct-RPC endpoint (regular AND backup), proactively
// re-enables recovered endpoints (the O1 win), and feeds ONE aggregated QoS sample per provider
// (Topic E contract). It is read-only toward the data plane: it never writes block/consensus state.
// probeVerdictConfigFor derives the probe's per-endpoint verdict thresholds.
//
// effectiveBlockTime (the floored block time), NOT the raw spec value, drives DefaultVerdictConfig:
// the alive horizon (StalenessMultiplier × block time, floored at minProbeStaleness) must share the
// SAME staleness horizon as ChainState and the monitor's poll cadence. With the raw 0 the horizon
// floors to ~5s while the poll cadence is effectiveBlockTime/divisor (~6-12s), so every healthy
// endpoint's newest observation would routinely be "too old" at probe time — scoring the pod not-alive
// and decaying availability QoS on any chain whose spec omits average_block_time.
//
// The "keeping up" tolerance is sourced from the SAME per-chain threshold consistency pre-validation
// uses (relaycore.EndpointLagThreshold), not the probing package's compile-time default of 10. On a
// chain whose derived threshold exceeds 10 (large blockLagForQosSync, or an operator's
// --consistency-block-gap-factor override) the relay path would otherwise serve an
// endpoint lagging 11..threshold blocks while every probe cycle marked it unhealthy — decaying its
// QoS and, worse, blocking the F1 re-enable (RecoveryEvidence.PollHealthy requires keepingUp under
// the same tolerance), so a disabled endpoint within the accepted lag could never recover until the
// epoch flip. A nil/zero consistency config falls back to the compile-time default.
func probeVerdictConfigFor(effectiveBlockTime time.Duration, consistencyConfig *relaycore.ConsistencyValidationConfig) probing.VerdictConfig {
	cfg := probing.DefaultVerdictConfig(effectiveBlockTime)
	if consistencyConfig != nil && consistencyConfig.EndpointLagThreshold > 0 {
		cfg.LagToleranceBlocks = consistencyConfig.EndpointLagThreshold
	}
	return cfg
}

func (rpcss *RPCSmartRouterServer) runProbeLoop(ctx context.Context, cadence time.Duration, cfg probing.VerdictConfig) {
	if rpcss.sessionManager == nil || rpcss.endpointChainTrackerManager == nil {
		return
	}
	// What the loop meets is the router's own probe, never a client's (MAG-5598). A cycle sends
	// nothing that reaches a counted error today; the tag keeps it so if one ever does.
	ctx = common.WithErrorSource(ctx, common.ErrorSourceProbe)
	if cadence <= 0 {
		cadence = defaultProbeCadence
	}
	// Publish the effective cadence for /debug/probe-loop (CycleIntervalMs) before the first tick,
	// so the endpoint reports the interval even before a cycle has completed.
	rpcss.probeStats.setInterval(cadence)
	// The optimizer's AppendProbeData is optional (inline assertion) so the loop degrades to
	// re-enable-only if a future optimizer lacks it, rather than failing to start.
	appender, _ := rpcss.sessionManager.GetProviderOptimizer().(probeQoSAppender)

	rpcss.publishChainIdle(time.Now()) // the series exists from boot whenever idle mode is on
	ticker := time.NewTicker(cadence)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			rpcss.runProbeCycle(appender, cfg)
		}
	}
}

// runProbeCycle pulls this server's live dependencies and runs one probe cycle. It resolves THIS
// interface's tip once — feeding both the verdict (keeping-up check) and the QoS sync reference
// (F4: scoped to this interface; F5: sync fed only when a fresh reference exists).
//
// Topic C T1/D4: the reference was the consensus baseline until the single-reader decision; it is
// now the tip (Recompute keeps it inside the consensus band). The local variable stays named
// `baseline` because runProbeCycleCore's signature is shared with tests.
func (rpcss *RPCSmartRouterServer) runProbeCycle(appender probeQoSAppender, cfg probing.VerdictConfig) {
	var baseline int64
	var hasBaseline bool
	syncRef := provideroptimizer.SyncReference{ConsensusConfigured: true}
	if rpcss.chainState != nil {
		if block, at, ok := rpcss.chainState.GetLatestBlockWithTime(); ok && block > 0 {
			baseline, hasBaseline = block, true
			syncRef.Block, syncRef.Time, syncRef.Fresh = uint64(block), at, true
		}
	}
	startedAt := time.Now()
	endpoints := rpcss.sessionManager.GetAllDirectRPCEndpoints()
	feedPaused := rpcss.qosFeedPaused(startedAt)
	rpcss.publishChainIdle(startedAt)
	judged := probeScoredEndpoints(endpoints, rpcss.endpointChainTrackerManager.IsUntrackedByDesign)
	scored, reEnabled, syncOmitted := runProbeCycleCore(
		probeScoredEndpoints(judged, rpcss.notJudgedByProbe),
		rpcss.endpointChainTrackerManager.GetObservation,
		baseline, hasBaseline, syncRef, startedAt, cfg, probeAppenderUnlessIdle(appender, feedPaused),
		rpcss.sessionManager.RestoreRecoveredProvider,
	)
	reEnabled += reEnableSlowPolled(judged, rpcss.endpointChainTrackerManager.IsSlowPolled,
		rpcss.endpointChainTrackerManager.GetObservation, startedAt, cfg, rpcss.sessionManager.RestoreRecoveredProvider)
	// MAG-3986: after the re-enable pass, so an endpoint the probe just returned to rotation is
	// counted as usable by never-empty. While idle it still runs, removing only (MAG-5742).
	stallAddPaused := rpcss.runHeadStall(endpoints, startedAt)
	// MAG-6878: on the rotation settled above, so the traffic gate replaces no poll of a url that is
	// out of it, and the url comes back on this pod's own polls.
	rpcss.endpointChainTrackerManager.ReviewRotation(endpoints)
	// MAG-4275: on the rotation settled above, so a primary that just left it wakes a backup.
	rpcss.updateParking(endpoints, startedAt)
	// MAG-5244: last, so the per-url gauge shows what the re-enable pass and the head-stall step left.
	rpcss.publishURLsOutOfRotation(endpoints)
	// MAG-6837: beside it, from the same state.
	rpcss.publishRouteURLs(endpoints)
	// MAG-5868: on the rotation this cycle settled, end the subscriptions still on a url that left
	// it and stayed out for the head-stall grace, for their clients to subscribe again elsewhere.
	rpcss.endSubscriptionsOutOfRotation(startedAt)
	// MAG-6269: end the refusal episodes that are over, once per cycle.
	rpcss.refusals.expire()
	rpcss.probeStats.recordCycle(startedAt, time.Since(startedAt), scored, reEnabled, syncOmitted, feedPaused, stallAddPaused)
}

// reEnableSlowPolled is the probe's re-enable pass for the WebSocket urls polled slowly (MAG-6734),
// which its scored list leaves out. The evidence is the same, distinct successful polls since the
// url was switched off, except that the block they read is not compared with the baseline: between
// two slow polls the chain moves past it, and each such cycle would start the count again.
func reEnableSlowPolled(
	endpoints []*routersession.EndpointWithDirectConnection,
	slowPolled func(url string) bool,
	getObservation func(url string) (endpointstate.EndpointObservation, bool),
	now time.Time,
	cfg probing.VerdictConfig,
	onRecover func(provider string),
) (reEnabled int) {
	var slow []*routersession.EndpointWithDirectConnection
	for _, ep := range endpoints {
		if ep != nil && ep.Endpoint != nil && slowPolled(ep.Endpoint.NetworkAddress) {
			slow = append(slow, ep)
		}
	}
	_, reEnabled, _ = runProbeCycleCore(slow, getObservation, 0, false, provideroptimizer.SyncReference{}, now, cfg, nil, onRecover)
	return reEnabled
}

// probeScoredEndpoints is the endpoint list the probe cycle judges: all of them except the urls
// held as not tracked by design (MAG-5349), and, called again with notJudgedByProbe, except the urls
// whose reading is too old to judge them by (MAG-6734, MAG-4275).
//
// The probe judges a url by its block polls. A url not tracked by design has none, ever, so every
// cycle would read it as "not alive" and feed its provider availability 0 (or drag a provider that
// also has tracked urls down by its share). Left out, it counts as neither healthy nor unhealthy —
// the same treatment a rate-limited url gets — and a provider with no other url sends no probe
// sample; its score then comes from its relays alone.
//
// Nothing is lost on the re-enable side: the probe re-enables only on a successful poll, which
// this url cannot have. A disabled one returns through the reconnect routine, as before.
//
// The head-stall step keeps the full list. It marks a url only once it has shown a block, so
// it never marks this one, and it must still count it as a url the provider can be reached on.
func probeScoredEndpoints(endpoints []*routersession.EndpointWithDirectConnection, untrackedByDesign func(url string) bool) []*routersession.EndpointWithDirectConnection {
	if untrackedByDesign == nil {
		return endpoints
	}
	// The common case has none: return the caller's slice untouched, no allocation per cycle.
	firstUntracked := slices.IndexFunc(endpoints, func(ep *routersession.EndpointWithDirectConnection) bool {
		return ep != nil && ep.Endpoint != nil && untrackedByDesign(ep.Endpoint.NetworkAddress)
	})
	if firstUntracked < 0 {
		return endpoints
	}
	scored := make([]*routersession.EndpointWithDirectConnection, 0, len(endpoints)-1)
	scored = append(scored, endpoints[:firstUntracked]...)
	for _, ep := range endpoints[firstUntracked+1:] {
		if ep != nil && ep.Endpoint != nil && untrackedByDesign(ep.Endpoint.NetworkAddress) {
			continue
		}
		scored = append(scored, ep)
	}
	return scored
}

// qosFeedPaused is the probe loop's decision to withhold its QoS feed this cycle. Idle mode
// (endpointstate/idle.go): with the trackers paused and no relays, every observation ages past the
// staleness window and each verdict reads "not alive" — the feed would hand the optimizer
// Availability=0 for EVERY provider every cycle and decay the whole pod's scores over nothing but
// silence. That holds until the wake burst has re-polled, hence IdleOrWaking. The pause ends with
// the burst, so an endpoint whose wake poll failed is scored normally on the next cycle. Relays
// re-score providers at 4x the probe weight the moment traffic returns.
//
// Its own function, not a shared flag: a future reason to pause scoring belongs here and must not
// pause adding head-stall (headStallAddPaused).
func (rpcss *RPCSmartRouterServer) qosFeedPaused(now time.Time) bool {
	return rpcss.endpointChainTrackerManager.IdleOrWaking(now)
}

// headStallAddPaused is the probe loop's decision to run only the remove half of the head-stall step
// (MAG-3986) this cycle. Idle mode: while idle and until the wake burst has re-polled, the endpoints'
// blocks show when each was last polled, not whether it is stuck. During the burst (or idle
// heartbeats, which poll one url at a time) the first url to answer raises the chain tip (MAG-4632)
// while the others still hold their pre-idle block, and a url that carried SameBlockCycles >= N into
// the idle period (every url of a chain that was quiet before it went idle) would be marked
// head-stalled for not having answered yet. Adding resumes on the first cycle after the burst, with
// fresh evidence: a url that is really frozen answered its wake poll with the same block and is
// marked then.
//
// Removing keeps running (MAG-5742): a url whose highest block went above the one it was stuck on has
// moved, however late it was polled, so it comes back without waiting for a client request.
//
// Its own function, not a shared flag: it must not follow reasons that pause scoring
// (qosFeedPaused), which have nothing to do with whether an endpoint is stuck.
func (rpcss *RPCSmartRouterServer) headStallAddPaused(now time.Time) bool {
	return rpcss.endpointChainTrackerManager.IdleOrWaking(now)
}

// publishChainIdle sets smartrouter_chain_idle to this chain+interface's idle state at now. The
// probe loop is its only writer and publishes every cycle, so the gauge is never more than one
// cycle behind and cannot stick at a stale value (alerts mute the frozen-tip page on it). Nothing
// is published while idle mode is off, so the series exists only where the feature is on.
func (rpcss *RPCSmartRouterServer) publishChainIdle(now time.Time) {
	monitor := rpcss.endpointChainTrackerManager
	if monitor == nil || !monitor.IdleModeEnabled() || rpcss.listenEndpoint == nil {
		return
	}
	rpcss.smartRouterEndpointMetrics.SetChainIdle(rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface, monitor.IsIdle(now))
}

// probeAppenderUnlessIdle is the one place the idle verdict reaches the QoS feed: nil (no feed)
// while the chain is idle, the live appender otherwise. runProbeCycleCore already treats a nil
// appender as "re-enable only", so nothing else changes shape.
func probeAppenderUnlessIdle(appender probeQoSAppender, idle bool) probeQoSAppender {
	if idle {
		return nil
	}
	return appender
}

// runProbeCycleCore is the pure probe-cycle body (no rpcss fields), so it is testable with
// constructed endpoints + a fake observation getter + a fake appender. For every endpoint it renders
// a verdict, applies the proactive re-enable, then feeds ONE aggregated QoS sample per provider
// (rule E2). A nil appender still performs the re-enable (QoS feed simply skipped). The one shared
// state it reads is the rate-limit hold-off registry (relayHoldoff(), which tests swap): a stale
// endpoint whose url is held off is left out of its provider's sample rather than scored dead.
//
// Returns the per-cycle telemetry for /debug/probe-loop (MAG-2202 endpoint 4): scored = endpoints
// that received a verdict; reEnabled = endpoints the probe re-enabled this cycle; syncOmitted =
// providers whose QoS sample fed NO sync evidence (F5: no fresh consensus baseline, or no block in
// the sample). syncOmitted is 0 when appender is nil (no QoS feed happens, so nothing is omitted).
func runProbeCycleCore(
	endpoints []*routersession.EndpointWithDirectConnection,
	getObservation func(url string) (endpointstate.EndpointObservation, bool),
	baseline int64,
	hasBaseline bool,
	syncRef provideroptimizer.SyncReference,
	now time.Time,
	cfg probing.VerdictConfig,
	appender probeQoSAppender,
	onRecover func(provider string),
) (scored, reEnabled, syncOmitted int) {
	// releaseIfUsable lets the provider back in only when the url the probe just turned back on can
	// take traffic. Turning a url back on clears only its error switch; a state reason (head-stalled)
	// can still hold it out. Releasing then hands selection a provider with nothing to dial, and the
	// next request blocks it again: a release-then-block churn in the logs and the block counters
	// (MAG-4737). Leaving it blocked loses nothing: when the stall clears, the head-stall step
	// releases the provider behind the same check.
	releaseIfUsable := func(target *routersession.EndpointWithDirectConnection) {
		if onRecover == nil {
			return
		}
		if target.Endpoint.IsUsable() {
			onRecover(target.ProviderAddress)
			return
		}
		// Said out loud because the re-enable was: RecordProbeVerdict has just logged it and counted
		// it in reEnabled, and without this line an operator following the address sees the url come
		// back and the provider stay blocked with nothing in between.
		snap := target.Endpoint.HealthSnapshot()
		reasons := make([]string, 0, len(snap.StateReasons))
		for _, rec := range snap.StateReasons {
			reasons = append(reasons, string(rec.Reason))
		}
		utils.FormatDebug("probe re-enabled a url but its provider stays blocked: a state reason still holds the url out",
			utils.LogAttr("endpoint", metrics.NodeLogName(target.ProviderAddress, target.Endpoint.NetworkAddress)),
			utils.LogAttr("provider", target.ProviderAddress),
			utils.LogAttr("state_reasons", reasons),
		)
	}
	// One verdict per endpoint (regular + backup), grouped by provider for the single-sample rule.
	verdictsByProvider := make(map[string][]probing.EndpointVerdict)
	for _, ep := range endpoints {
		if ep == nil || ep.Endpoint == nil {
			continue
		}
		scored++
		obs, _ := getObservation(ep.Endpoint.NetworkAddress)
		verdict := probing.RenderEndpointVerdict(obs, baseline, hasBaseline, now, cfg)
		ep.Endpoint.RecordPollOutcome(obs.PollUnanswered(), verdict.Alive)
		// Proactive re-enable from POST-DISABLE successful-poll evidence only (F1). RecordProbeVerdict
		// releases the endpoint mutex before returning, so onRecover (which takes csm.lock) cannot
		// nest under endpoint.mu — no lock-order inversion (F2).
		if ep.Endpoint.RecordProbeVerdict(verdict.Recovery.LastSuccessfulPoll, verdict.Recovery.PollHealthy, cfg.ReEnableHysteresis) {
			reEnabled++
			releaseIfUsable(ep)
		}
		// Busy is not dead (MAG-4387). A rate-limit hold-off stops the url's poll on purpose — and on
		// an interface whose user relays carry no tip, nothing else refreshes the observation — so a
		// held-off url goes stale for that reason alone. Scored, it fed its provider availability 0
		// every cycle for the length of the hold-off, and a healthy vendor that only asked us to slow
		// down was routed away from. Left out instead, under either key the url is held off by: it
		// counts as neither healthy nor unhealthy, and a provider whose every endpoint is in this state
		// sends no sample this cycle. A fresh observation is judged as usual, held off or not; the
		// re-enable pass above is unaffected.
		if !verdict.Alive {
			// Unknown is not dead either (MAG-5134). A gRPC url whose poll fails only because no
			// provider of the chain has given the router a definition of the poll method has a
			// height nobody can read; the url itself may be fine. It is left out of its provider's
			// sample, as a held-off url is, rather than feeding the provider availability 0.
			if obs.LastPollNoDefinition {
				utils.FormatDebug("probe leaves an endpoint with no method definition out of its provider's sample",
					utils.LogAttr("endpoint", metrics.NodeLogName(ep.ProviderAddress, ep.Endpoint.NetworkAddress)),
					utils.LogAttr("provider", ep.ProviderAddress),
				)
				continue
			}
			if readyAt := relayHoldoff().URLReadyAt(ep.HoldoffKey, ep.Endpoint.NetworkAddress); !readyAt.IsZero() {
				utils.FormatDebug("probe leaves a rate-limited endpoint out of its provider's sample",
					utils.LogAttr("endpoint", metrics.NodeLogName(ep.ProviderAddress, ep.Endpoint.NetworkAddress)),
					utils.LogAttr("provider", ep.ProviderAddress),
					utils.LogAttr("held_off_until", readyAt),
				)
				continue
			}
		}
		verdictsByProvider[ep.ProviderAddress] = append(verdictsByProvider[ep.ProviderAddress], verdict)
	}

	if appender == nil {
		return scored, reEnabled, syncOmitted // re-enable still happened above; QoS feed unavailable
	}
	for provider, verdicts := range verdictsByProvider {
		sample, ok := probing.AggregateProviderSample(verdicts)
		if !ok {
			continue
		}
		// hasSync only when an accepted consensus baseline exists (F5): no baseline → no sync evidence,
		// never the legacy max-across-providers reference. syncRef carries the same baseline.
		hasSync := sample.HasBlock && hasBaseline
		if !hasSync {
			syncOmitted++ // F5: this provider's QoS sample carries no sync evidence this cycle
		}
		appender.AppendProbeData(provider, sample.Availability, sample.Latency, sample.HasLatency, sample.Block, hasSync, syncRef)
	}
	return scored, reEnabled, syncOmitted
}

// onTipObservation is the EndpointMonitor's OnTipObservation hook: it feeds every positive
// poll/relay block into the per-chain ChainState tip, then mirrors the resulting GUARDED tip into
// the router-wide smartrouter_latest_block gauge.
//
// MAG-2629 — the gauge mirror lives HERE, on the hook that advances the tip, because the gauge
// used to be written only in the relay-harvest path (harvestAndUpdateTipFromRelay below). The tip
// itself has two feeders — polls and relay harvest — so on a router serving no relay traffic the
// gauge froze at the last relay's value while polls kept the real tip fresh: dashboards read
// "falling behind head" on an idle pod, indistinguishable from a genuinely stuck tip, and
// contradicting the poll-fed rpc_endpoint_latest_block right next to it. Writing it where the tip
// changes makes the metric a faithful mirror under poll-only traffic; the harvest-path write
// remains (redundant, not wrong) as the relay-side immediacy guarantee.
//
// Only-when-fresh semantics, same as the harvest-path write: the gated GetLatestBlock returns
// ok=false when the tip is stale, and the gauge is then left alone — a stale tip must not advance
// it, and zeroing it would turn routine TTL expiry into a false "chain reset" on the graph. The
// gauge always carries the guarded tip, never the raw observed block, so a lying-high endpoint
// cannot inflate it through this path either.
//
// Nil-guards cover test fixtures that construct the server without metrics or ChainState wired.
func (rpcss *RPCSmartRouterServer) onTipObservation(endpointURL string, block int64, repeat bool) {
	if rpcss.chainState == nil {
		return
	}
	// A head-stalled endpoint repeating its block must not keep the tip fresh (MAG-3986): that
	// repeat vote is what pinned the Plasma tip for 70 minutes. A HIGHER block still counts — it
	// is real news, and the next probe cycle takes head-stalled off because of it. A url
	// verification holds out of rotation votes no block at all (unverifiedVoter, MAG-5134).
	if (repeat && rpcss.headStall.isStalled(endpointURL)) || rpcss.unverifiedVoter(endpointURL) {
		return
	}
	rpcss.chainState.SetLatestBlock(block)
	rpcss.mirrorRouterLatestBlock()
}

// onEndpointAnswer is the EndpointMonitor's OnAnswer hook: it hands ChainState every block a url
// answered this pod with first-hand, polls and relays alike, including the ones the url's tip store
// dropped (ChainState.NoteAnswer, MAG-5080). That keeps the tip fresh past a load balancer whose bad
// backend's block sits in the url's store, and it is what lets ChainState tell such a url from one in
// a block storm before following a sole voter's jump. A url held as head-stalled is left out, as its
// repeat votes are in onTipObservation: its answers at the tip are what kept a wrong tip fresh
// (MAG-3986). A block that is news for it still reaches the tip through onTipObservation, because
// its store takes a higher block. A url verification holds out of rotation is left out too
// (unverifiedVoter, MAG-5134). When the answer moves the tip up, the router-wide gauge follows.
func (rpcss *RPCSmartRouterServer) onEndpointAnswer(endpointURL string, block int64) {
	if rpcss.chainState == nil || rpcss.headStall.isStalled(endpointURL) || rpcss.unverifiedVoter(endpointURL) {
		return
	}
	if rpcss.chainState.NoteAnswer(endpointURL, block) {
		rpcss.mirrorRouterLatestBlock()
	}
}

// mirrorRouterLatestBlock writes the guarded tip to the router-wide smartrouter_latest_block gauge
// when it is fresh, and leaves the gauge alone otherwise (see onTipObservation for why).
func (rpcss *RPCSmartRouterServer) mirrorRouterLatestBlock() {
	if rpcss.smartRouterEndpointMetrics == nil || rpcss.listenEndpoint == nil {
		return
	}
	if accepted, ok := rpcss.chainState.GetLatestBlock(); ok {
		rpcss.smartRouterEndpointMetrics.SetRouterLatestBlock(
			rpcss.listenEndpoint.ChainID,
			rpcss.listenEndpoint.ApiInterface,
			accepted,
		)
	}
}

// urlAnswerTimeout is how long a url counts as answering after its last answer (MAG-4249). A url
// that answers every poll answers again within worstCaseGapBetweenPolls of its last answer, which
// covers the polls the traffic gate skips, and one pollInterval more covers the round trip of the
// poll that ends the gap. Never less than metrics.DefaultURLAnswerTimeout.
//
// Both come from the interval the trackers actually wait (EndpointMonitor.PollInterval), which the
// tracker caps at one minute: BTC polls every minute and a dead BTC url reads as down 6 minutes
// after its last answer, while ETH and TON keep the 2-minute floor.
func urlAnswerTimeout(worstCaseGapBetweenPolls, pollInterval time.Duration) time.Duration {
	return max(metrics.DefaultURLAnswerTimeout, worstCaseGapBetweenPolls+pollInterval)
}

// answerTimeout is urlAnswerTimeout for this server's trackers, passed with every per-url write.
// A backup's covers the gap between two heartbeats of a parked one (EndpointMonitor.AnswerGap).
func (rpcss *RPCSmartRouterServer) answerTimeout(endpointURL string) time.Duration {
	m := rpcss.endpointChainTrackerManager
	return urlAnswerTimeout(max(m.WorstCaseGapBetweenPolls(), m.AnswerGap(endpointURL)), m.PollInterval())
}

// onEndpointPollBlock is the EndpointMonitor's OnPollBlock hook. It records the head a url
// answered with on rpc_endpoint_url_latest_block (MAG-4204), on every answered poll: the tracker's
// first poll, every repeat of the same block, and an answer below a tip the router already holds
// from a peer or a relay, none of which OnNewBlock reports. So a url that keeps answering with one
// block stands still on its own series while its answered-until time keeps moving, which is what
// the stuck alerts look for; a url that stops answering stops both, which they leave alone.
// rpc_endpoint_latest_block, the provider series, is still written by OnNewBlock and the relay
// harvest, as before.
//
// A ws/wss url is left out. It never serves a relay (Endpoint.ServesDirectRelays), so its head
// says nothing about the answers customers' relays get.
//
// Nil-guards cover test fixtures that construct the server without metrics wired.
func (rpcss *RPCSmartRouterServer) onEndpointPollBlock(endpointURL string, block int64) {
	if rpcss.smartRouterEndpointMetrics == nil || rpcss.listenEndpoint == nil {
		return
	}
	if protocol, err := routersession.DetectProtocol(endpointURL, rpcss.listenEndpoint.ApiInterface); err == nil &&
		(protocol == routersession.DirectRPCProtocolWS || protocol == routersession.DirectRPCProtocolWSS) {
		return
	}
	rpcss.smartRouterEndpointMetrics.SetEndpointURLLatestBlock(rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface, endpointURL, block, rpcss.answerTimeout(endpointURL))
	rpcss.forgetURLLatestBlockIfUntracked(endpointURL)
}

// countURLRelayServiced counts a successful relay on rpc_endpoint_url_relays_serviced_total for the
// url it went to. A relay in flight when cleanupStaleTrackers removes the url's tracker completes
// after the url's series were deleted, and its harvest is dropped by the generation gate, so nothing
// else would undo the count: without the check after it, the counter would stay for the life of the
// pod, though a removed url loses its series.
func (rpcss *RPCSmartRouterServer) countURLRelayServiced(providerName, endpointURL string) {
	if rpcss.smartRouterEndpointMetrics == nil || rpcss.listenEndpoint == nil {
		return
	}
	rpcss.smartRouterEndpointMetrics.AddEndpointURLRelayServiced(rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface, providerName, endpointURL)
	rpcss.forgetURLLatestBlockIfUntracked(endpointURL)
}

// forgetURLLatestBlockIfUntracked undoes a per-url write that raced its url's removal.
// cleanupStaleTrackers removes the url's tracker and then deletes its per-url series. The poll,
// harvest and relay-count writes land after that removal can happen (the poll and harvest writes
// are generation-gated, but run after the gate's lock is released), so one can arrive just after
// that delete and leave a series behind for the life of the pod. The stuck alerts read such a
// series as down once its answered-until time passes, so this prevents a leaked series, not a
// false alert. Checking for the tracker after the write closes every interleaving, because
// the removal always comes before the delete.
func (rpcss *RPCSmartRouterServer) forgetURLLatestBlockIfUntracked(endpointURL string) {
	if rpcss.endpointChainTrackerManager == nil || rpcss.smartRouterEndpointMetrics == nil || rpcss.listenEndpoint == nil {
		return
	}
	// A url held as not tracked by design is still configured: it has no tracker to remove,
	// so no removal to race, and its series (the relays it served, its tracking flag) stay.
	//
	// This check comes BEFORE the generation check, and the order matters. The two read under
	// different locks, and a url can go from not tracked to tracked in between, when another
	// provider's endpoint that can read the head claims it. That move drops the "not tracked"
	// entry and sets the generation under one hold of the monitor's lock, so a url read here as
	// no longer "not tracked" already has its generation by the time the next line asks. In the
	// other order a relay could read "no generation", then "not held as not tracked", and delete
	// the series of a url that is configured and now tracked.
	if rpcss.endpointChainTrackerManager.IsUntrackedByDesign(endpointURL) {
		return
	}
	if _, tracked := rpcss.endpointChainTrackerManager.ObservationGeneration(endpointURL); !tracked {
		rpcss.smartRouterEndpointMetrics.ForgetEndpointURLLatestBlock(rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface, endpointURL)
	}
}

// harvestAndUpdateTipFromRelay applies a served relay's block to TIP state — but only when the
// response is tip-eligible (MAG-2159 finding 4). tipBlockFromRelay distinguishes a "block
// associated with a response" (historical: eth_getBlockByNumber(N), getBlockByHash,
// getTransactionReceipt, getLogs — all carry a positive Reply.LatestBlock) from a "current-tip
// observation" (eth_blockNumber / eth_getBlockByNumber("latest") / Solana result.context.slot).
// ONLY the latter may move tip state: the per-endpoint observation store, the endpoint's
// reactive LatestBlock (read by consistency pre-validation), and the latest-block metric. A
// historical response updates NONE of these, so it can no longer poison the endpoint tip. The
// router-wide latest-block metric is sourced from the guarded ChainState tip (see the inline comment
// below) — per-endpoint acceptance alone must not move a router-wide value. "The block this response
// serviced" (latestServicedBlock) is a separate
// concept the caller handles ungated. No-op when targetEndpoint is nil or the response is not
// tip-eligible. harvestGen is the generation captured before dispatch (finding 5).
//
// It returns the tip the response reported, zero when it is not tip-eligible, whether or not the
// tip stores took it: a block below the endpoint's stored tip is dropped there, and is the stale
// answer smartrouter_served_lag_blocks counts.
func (rpcss *RPCSmartRouterServer) harvestAndUpdateTipFromRelay(
	targetEndpoint *routersession.Endpoint,
	chainMessage chainlib.ChainMessage,
	reply *pairingtypes.RelayReply,
	harvestGen uint64,
	endpointAddress string,
) int64 {
	tip, ok := rpcss.tipBlockFromRelay(chainMessage, reply)
	if !ok {
		return 0
	}
	if targetEndpoint == nil {
		return tip
	}
	// recordRelayBlockObservation funnels through the gated RecordRelayObservation into the
	// single-source-of-truth endpointtip store. The previous unconditional second write to
	// targetEndpoint.LatestBlock is gone — it bypassed the generation/monotonic gate and was
	// the source of tip divergence. The remaining tip-state writes below (the router-wide and
	// per-endpoint latest-block metrics) are gated on acceptance so a stale relay the store drops
	// (replaced/removed tracker, or older-than-stored observation) cannot still poison them.
	if !rpcss.recordRelayBlockObservation(targetEndpoint, harvestGen, tip) {
		return tip
	}
	// Router-wide latest-block metric, sourced from the guarded tip (the bootstrap atomic is retired,
	// T3). By the time recordRelayBlockObservation returns, the monitor's OnTipObservation hook has
	// driven ChainState.SetLatestBlock with this block (synchronously, after obsMu release — see
	// RecordRelayObservation's deferred callback), so the tip already reflects the verdict: an accepted
	// block reads back as tip >= block, a rejected outlier reads back lower (or stale). Reporting the
	// guarded tip (not the raw harvested `tip`) keeps a lying-high endpoint out of the router-wide
	// metric, the scope the old chain-accepted gate protected. The per-endpoint metric below stays
	// gated on the store only: it reports THIS endpoint's own view.
	//
	// Since MAG-2629 this is no longer the gauge's only writer: onTipObservation (the hook above)
	// refreshes it on every accepted poll observation too, so the gauge no longer freezes on a
	// router serving no relay traffic. This write is now redundant on the relay path (the hook has
	// already fired by this point) and is kept as the explicit relay-side guarantee.
	if rpcss.chainState != nil && rpcss.smartRouterEndpointMetrics != nil {
		if accepted, ok := rpcss.chainState.GetLatestBlock(); ok {
			rpcss.smartRouterEndpointMetrics.SetRouterLatestBlock(
				rpcss.listenEndpoint.ChainID,
				rpcss.listenEndpoint.ApiInterface,
				accepted,
			)
		}
	}
	if rpcss.smartRouterEndpointMetrics != nil {
		// endpointAddress is the provider name (session map key), so resolveProviderName
		// returns it unchanged — endpoint_id = provider name in the metric.
		rpcss.smartRouterEndpointMetrics.SetEndpointLatestBlock(
			rpcss.listenEndpoint.ChainID,
			rpcss.listenEndpoint.ApiInterface,
			endpointAddress,
			tip,
		)
		// And the url's own series, for the provider relayed to (MAG-4204).
		rpcss.smartRouterEndpointMetrics.SetProviderURLLatestBlock(
			rpcss.listenEndpoint.ChainID,
			rpcss.listenEndpoint.ApiInterface,
			endpointAddress,
			targetEndpoint.NetworkAddress,
			tip,
			rpcss.answerTimeout(targetEndpoint.NetworkAddress),
		)
		rpcss.forgetURLLatestBlockIfUntracked(targetEndpoint.NetworkAddress)
	}
	return tip
}

// endpointObservationGeneration returns the live observation generation for an endpoint
// URL (0 if no monitor or no active tracker). The relay-harvest path captures it after
// ensuring the tracker and passes it to recordRelayBlockObservation.
func (rpcss *RPCSmartRouterServer) endpointObservationGeneration(endpointURL string) uint64 {
	if rpcss.endpointChainTrackerManager == nil {
		return 0
	}
	gen, _ := rpcss.endpointChainTrackerManager.ObservationGeneration(endpointURL)
	return gen
}

// tipBlockFromRelay returns a reliable current-tip block observed from a served relay
// response, and whether one is available — distinguishing a "block associated with a
// response" (historical) from a "current-tip observation" (MAG-2159 findings 1 & 2).
//
// Tip sources, by transport/chain:
//   - Solana family (JSON-RPC): result.context.slot — the slot the query was processed at,
//     i.e. the node's current tip — present on most successful Solana responses
//     (getBalance, getAccountInfo, getLatestBlockhash, ...). Chain-aware; never applied to
//     other chains. See extractSolanaContextSlot. The GET_BLOCK_BY_NUM method (getBlock) is
//     skipped without reading the reply: it answers with the block itself, never with a
//     context, and looking for one would walk every transaction in a multi-MB block.
//   - Otherwise (EVM/gRPC): Reply.LatestBlock is the tip ONLY for a method whose semantics make the
//     reply's block the node's current tip, identified by SPEC TAG (not by RequestedBlock alone):
//     1. GET_BLOCKNUM (eth_blockNumber-equivalent): the result IS the tip.
//     2. GET_BLOCK_BY_NUM (eth_getBlockByNumber-equivalent) AND RequestedBlock == LATEST_BLOCK.
//     Methods with no parseable block param (eth_getTransactionReceipt, eth_getBlockByHash, ...)
//     fall back to a DEFAULT parser that ALSO reports RequestedBlock == LATEST_BLOCK, while
//     Reply.LatestBlock is the HISTORICAL block of the tx/block — so RequestedBlock == LATEST_BLOCK
//     cannot discriminate, and neither can GetUsedDefaultValue() (non-deterministic for
//     eth_blockNumber across runs). The spec tag is the only reliable discriminator. A concrete
//     eth_getBlockByNumber(N) requests N (not LATEST) and is historical.
//     Reply.LatestBlock is populated for JSON-RPC and gRPC; REST and GraphQL harvest nothing (a
//     GraphQL caller names its reply's fields, so the tip directive's path is the caller's to
//     fill — see sendGraphQLRelay, MAG-4373).
//
// Note: RequestedBlock() is not concretized during the relay flow (the
// UpdateLatestBlockInMessage call in relaycore/results_manager.go is disabled), so it still
// reads LATEST_BLOCK here for latest-requesting methods.
func (rpcss *RPCSmartRouterServer) tipBlockFromRelay(chainMessage chainlib.ChainMessage, reply *pairingtypes.RelayReply) (int64, bool) {
	if reply == nil {
		return 0, false
	}
	if common.IsSolanaFamily(rpcss.listenEndpoint.ChainID) {
		if rpcss.isGetBlockByNumMethod(chainMessage) {
			return 0, false
		}
		return extractSolanaContextSlot(reply.Data)
	}
	if reply.LatestBlock <= 0 {
		return 0, false
	}
	// A response is a CURRENT-TIP observation in exactly two method-defined cases (NOT by RequestedBlock
	// alone — receipt/by-hash also default to LATEST_BLOCK but carry a HISTORICAL Reply.LatestBlock):
	//   1. The GET_BLOCKNUM method (eth_blockNumber-equivalent): its result IS the node's tip. (It has
	//      no block param, so it parses to LATEST via the default — indistinguishable from a receipt by
	//      RequestedBlock/UsedDefaultValue — and must be matched by its spec tag.)
	//   2. The GET_BLOCK_BY_NUM method (eth_getBlockByNumber-equivalent) when it requested the LATEST
	//      block. A concrete eth_getBlockByNumber(N) requests N (not LATEST) and is historical.
	// Everything else — receipt, by-hash, logs — is neither tagged method and is dropped.
	// Deliberately does NOT consult GetUsedDefaultValue (which is unreliable for eth_blockNumber).
	if rpcss.isGetBlockNumMethod(chainMessage) {
		return reply.LatestBlock, true
	}
	requestedLatest, _ := chainMessage.RequestedBlock()
	if requestedLatest == spectypes.LATEST_BLOCK && rpcss.isGetBlockByNumMethod(chainMessage) {
		return reply.LatestBlock, true
	}
	return 0, false
}

// resolveTipApiNames caches, once, the API names of the two tip-defining spec methods so the
// per-relay tip classification needs no parser lock. The tag→ApiName mapping is immutable after
// parser construction; sync.Once gives the read of the cached fields a happens-after on the write.
// Lazy (not done in ServeRPCRequests) so it also covers servers built directly (e.g. in tests).
func (rpcss *RPCSmartRouterServer) resolveTipApiNames() {
	rpcss.tipApiNamesOnce.Do(func() {
		if rpcss.chainParser == nil {
			return
		}
		if parsing, _, ok := rpcss.chainParser.GetParsingByTag(spectypes.FUNCTION_TAG_GET_BLOCKNUM); ok && parsing != nil {
			rpcss.getBlockNumApiName = parsing.ApiName
		}
		if parsing, _, ok := rpcss.chainParser.GetParsingByTag(spectypes.FUNCTION_TAG_GET_BLOCK_BY_NUM); ok && parsing != nil {
			rpcss.getBlockByNumApiName = parsing.ApiName
		}
	})
}

// isGetBlockNumMethod: the "current block number" call (e.g. eth_blockNumber) — result IS the tip.
func (rpcss *RPCSmartRouterServer) isGetBlockNumMethod(chainMessage chainlib.ChainMessage) bool {
	rpcss.resolveTipApiNames()
	api := chainMessage.GetApi()
	return api != nil && rpcss.getBlockNumApiName != "" && api.Name == rpcss.getBlockNumApiName
}

// isGetBlockByNumMethod: the "get block by number" call (e.g. eth_getBlockByNumber) — a tip only when
// it requested LATEST.
func (rpcss *RPCSmartRouterServer) isGetBlockByNumMethod(chainMessage chainlib.ChainMessage) bool {
	rpcss.resolveTipApiNames()
	api := chainMessage.GetApi()
	return api != nil && rpcss.getBlockByNumApiName != "" && api.Name == rpcss.getBlockByNumApiName
}

func (rpcss *RPCSmartRouterServer) ensureEndpointChainTracker(
	providerName string,
	endpoint *routersession.Endpoint,
	directConnection routersession.DirectRPCConnection,
) {
	if rpcss.endpointChainTrackerManager == nil || endpoint == nil || directConnection == nil {
		return
	}

	// Check if ChainTracker already exists, or the url is held as not tracked by design
	endpointURL := endpoint.NetworkAddress
	if _, exists := rpcss.endpointChainTrackerManager.GetTracker(endpointURL); exists {
		return
	}
	if rpcss.endpointChainTrackerManager.IsSettledUntracked(endpoint) {
		return
	}

	// Create the ChainTracker SYNCHRONOUSLY (Finding 4). GetOrCreateTracker registers the tracker
	// and allocates its observation generation under the manager lock with NO network I/O — the
	// blocking poll loop is started internally via `go startTrackerWithRetry`. Running it inline
	// (not in a goroutine) guarantees the generation EXISTS before this relay's dispatch captures
	// it via endpointObservationGeneration: an async creation let an early relay capture generation
	// 0 (no tracker yet), so its harvested tip was recorded against a generation that the real
	// tracker would never match — silently dropping the first relay's tip. The poll loop stays
	// async, so dispatch is not blocked on the network.
	if _, err := rpcss.endpointChainTrackerManager.GetOrCreateTracker(providerName, endpoint, directConnection); err != nil {
		utils.FormatWarning("failed to create ChainTracker for endpoint", metrics.NodeError(err, providerName, endpointURL),
			utils.LogAttr("endpoint", metrics.NodeLogName(providerName, endpointURL)),
		)
		return
	}
	rpcss.publishBlockTracking(endpointURL)
}

// publishBlockTracking writes a url's rpc_endpoint_url_block_tracking series from the monitor's
// decision about it: 1 for a url with a tracker, 0 for one held as not tracked by design
// (MAG-5349). Called where that decision is made (the relay path, the reconcile pass, the
// /debug/reset-chaintracker-rows handler), and again for every url on every reconcile pass: the
// url's series are deleted when it leaves the pairing, and a url that comes back through a path
// that does not write this one would otherwise have no series until the pod restarts. Never per
// relay.
//
// Like every per-url write, it can land just after the url's removal deleted its series, so it
// ends with the same check the other writers run.
func (rpcss *RPCSmartRouterServer) publishBlockTracking(endpointURL string) {
	if rpcss.endpointChainTrackerManager == nil || rpcss.smartRouterEndpointMetrics == nil || rpcss.listenEndpoint == nil {
		return
	}
	tracked := !rpcss.endpointChainTrackerManager.IsUntrackedByDesign(endpointURL)
	rpcss.smartRouterEndpointMetrics.SetEndpointURLBlockTracking(rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface, endpointURL, tracked)
	rpcss.forgetURLLatestBlockIfUntracked(endpointURL)
}

// chainTrackerReconcileInterval is how often initializeChainTrackers re-walks the live pairing
// looking for direct-RPC endpoints that have no ChainTracker. It is deliberately short relative to
// the paths that ADMIT an endpoint after startup (the verification retry loop: 2s–3m while a chain
// is dark, else 30s doubling to 15m; the periodic full
// re-verify), because it is the only thing standing between a late-admitted endpoint and
// permanent silence — a reconcile pass is a map lookup per endpoint when nothing is missing, so the
// cost of running it often is nil. Package-level var, not a const, so tests can shorten it.
var chainTrackerReconcileInterval = 15 * time.Second

// initializeChainTrackers keeps a ChainTracker registered for every direct-RPC endpoint in the live
// pairing, for the lifetime of the server. It runs one pass ~100ms after startup and then reconciles
// on chainTrackerReconcileInterval.
//
// MAG-2622 — why this is a LOOP and not the one-shot it used to be. Endpoints enter the pairing at
// three points AFTER this function's first pass, and none of them registered a tracker:
//
//	runVerificationRetries an upstream out of the pairing recovers (its retry backoff, MAG-3950)
//	applyReverification promote  a demoted provider passes re-verification (full pass)
//	rebuildPairingFromConfig     /debug/reset-pairing re-admits cold
//
// All three build fresh DirectRPCConnections, so the endpoint is fully usable and shows up in
// GetAllDirectRPCEndpoints — it just had no poll loop, forever. Its signature is PollIntervalMs=0
// with ConsecutivePollFailures=0: not polling, and not even failing. The docstring used to name
// ensureEndpointChainTracker as the fallback, but that only fires when a relay is ROUTED to the
// endpoint, and an endpoint with no observations does not score well enough to attract one — a
// chicken-and-egg that never resolves.
//
// The damage is not the missing telemetry. Below chainstate's min-2 rule no consensus baseline can
// form, which switches OFF the consensus-anchored anti-lie guard in SetLatestBlock and Recompute's
// snap-down correction, so a cold-start lie becomes permanent and effectively all traffic routes to
// the one endpoint that does have data. On a 3-endpoint pod with 2 upstreams down at boot, that is
// the whole pod.
//
// Registering for a DOWN endpoint is safe and is the point: GetOrCreateTracker does no network I/O
// (it registers the row and its observation generation under the manager lock, then starts the poll
// via `go startTrackerWithRetry`), and the poll-failure backoff already handles unreachability
// correctly — an endpoint that goes down AFTER its tracker exists backs off and recovers cleanly.
// This loop simply guarantees the tracker exists so that machinery can apply.
//
// Relationship to MAG-2445 (a brief outage across one pass costing ~15 minutes) — this
// closes HALF of it, and it matters which half. That bug runs: a full re-verify sees a 503 and
// DEMOTES the endpoint out of the pairing (applyReverification) → cleanupStaleTrackers drops its
// row → the endpoint heals → a later pass's re-verify PROMOTES it back into the pairing.
//
//	exclusion (demote → promote, up to one pass)    NOT fixed here, and must not be: this loop
//	                                                reconciles against the LIVE PAIRING, so a
//	                                                demoted endpoint is correctly invisible to it.
//	                                                Polling an upstream the re-verifier deliberately
//	                                                dropped would be wrong. Fix belongs in the demote
//	                                                decision (spec_reverifier.go), not here.
//	recovery (promote → polling again)              FIXED here. Nothing on the promote path called
//	                                                GetOrCreateTracker, so a re-promoted endpoint sat
//	                                                paired with no poll loop until a relay happened to
//	                                                land on it via ensureEndpointChainTracker —
//	                                                non-deterministic and possibly indefinite. It is
//	                                                now deterministic, within one reconcile tick.
func (rpcss *RPCSmartRouterServer) initializeChainTrackers(ctx context.Context) {
	// Small delay to let startup complete and connections stabilize
	select {
	case <-ctx.Done():
		return
	case <-time.After(100 * time.Millisecond):
	}

	if rpcss.endpointChainTrackerManager == nil || rpcss.sessionManager == nil {
		return
	}

	rpcss.reconcileChainTrackers(ctx, true)

	ticker := time.NewTicker(chainTrackerReconcileInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			rpcss.reconcileChainTrackers(ctx, false)
		}
	}
}

// reconcileChainTrackers registers a ChainTracker for every direct-RPC endpoint in the live pairing
// that does not already have one. Idempotent and cheap when nothing is missing (one RLock'd map
// lookup per endpoint, no network I/O). Returns the counts so tests can assert on them directly.
//
// firstPass controls only logging volume: the startup pass keeps the original
// "initializing…"/"…complete" Info pair operators grep for, while later passes stay silent unless
// they actually create something — a creation after startup is a real signal (that endpoint was
// unobserved until now) and is logged as a warning naming the endpoints, so the condition MAG-2622
// describes can never again pass silently.
func (rpcss *RPCSmartRouterServer) reconcileChainTrackers(ctx context.Context, firstPass bool) (created, alreadyPresent, failed int) {
	if rpcss.endpointChainTrackerManager == nil || rpcss.sessionManager == nil {
		return 0, 0, 0
	}

	chainID := ""
	if rpcss.listenEndpoint != nil {
		chainID = rpcss.listenEndpoint.ChainID
	}

	endpoints := rpcss.sessionManager.GetAllDirectRPCEndpoints()
	if len(endpoints) == 0 {
		if firstPass {
			utils.FormatDebug("no direct RPC endpoints to initialize ChainTrackers")
		}
		return 0, 0, 0
	}

	// Partition first so the 50ms stagger below paces only endpoints that need a NEW tracker.
	// Staggering the steady-state (all-present) case would make every reconcile pass sleep
	// 50ms × len(endpoints) for nothing.
	missing := make([]*routersession.EndpointWithDirectConnection, 0, len(endpoints))
	for _, ep := range endpoints {
		if ep == nil || ep.Endpoint == nil {
			continue
		}
		if _, exists := rpcss.endpointChainTrackerManager.GetTracker(ep.Endpoint.NetworkAddress); exists {
			alreadyPresent++
			rpcss.publishBlockTracking(ep.Endpoint.NetworkAddress)
			continue
		}
		// Held as not tracked by design (MAG-5349): nothing is missing, so it is not re-tried
		// and not reported as "had no tracker" on every pass. An endpoint that can read the
		// head on such a url is not settled: it goes on to get the url its tracker.
		if rpcss.endpointChainTrackerManager.IsSettledUntracked(ep.Endpoint) {
			alreadyPresent++
			rpcss.publishBlockTracking(ep.Endpoint.NetworkAddress)
			continue
		}
		missing = append(missing, ep)
	}

	createdURLs := make([]string, 0, len(missing))
	for i, ep := range missing {
		select {
		case <-ctx.Done():
			utils.FormatDebug("ChainTracker initialization cancelled",
				utils.LogAttr("completed", i),
				utils.LogAttr("total", len(missing)),
			)
			return created, alreadyPresent, failed
		default:
		}

		// Stagger by 50ms between endpoints to avoid rate limiting
		if i > 0 {
			select {
			case <-ctx.Done():
				return created, alreadyPresent, failed
			case <-time.After(50 * time.Millisecond):
			}
		}

		_, err := rpcss.endpointChainTrackerManager.GetOrCreateTracker(ep.ProviderAddress, ep.Endpoint, ep.DirectConnection)
		if err != nil {
			utils.FormatWarning("failed to initialize ChainTracker", metrics.NodeError(err, ep.ProviderAddress, ep.Endpoint.NetworkAddress),
				utils.LogAttr("endpoint", metrics.NodeLogName(ep.ProviderAddress, ep.Endpoint.NetworkAddress)),
				utils.LogAttr("provider", ep.ProviderAddress),
			)
			failed++
			continue
		}
		rpcss.publishBlockTracking(ep.Endpoint.NetworkAddress)
		// The monitor decided on this pass that the url gets no tracker by design: settled, not
		// created, so it stays out of the "had no tracker" warning below.
		if rpcss.endpointChainTrackerManager.IsUntrackedByDesign(ep.Endpoint.NetworkAddress) {
			alreadyPresent++
			continue
		}
		created++
		createdURLs = append(createdURLs, metrics.NodeLogName(ep.ProviderAddress, ep.Endpoint.NetworkAddress))
	}

	// After the trackers exist: a WebSocket url is polled slowly only beside a url that has one.
	rpcss.endpointChainTrackerManager.ReviewWebSocketPolls(endpoints)

	switch {
	case firstPass:
		utils.FormatInfo("ChainTracker initialization complete",
			utils.LogAttr("success", created+alreadyPresent),
			utils.LogAttr("failed", failed),
			utils.LogAttr("chainID", chainID),
		)
	case created > 0 || failed > 0:
		// Reaching here means an endpoint was in the pairing with no poll loop until this tick.
		// Warn rather than Info: it is either a post-startup admission (expected, but the operator
		// should know that endpoint contributed nothing before now) or a tracker that went missing.
		utils.FormatWarning("ChainTracker reconcile: registered endpoints that had no tracker", nil,
			utils.LogAttr("created", created),
			utils.LogAttr("failed", failed),
			utils.LogAttr("endpoints", createdURLs),
			utils.LogAttr("chainID", chainID),
		)
	}

	return created, alreadyPresent, failed
}

// isFinalizedForCacheWrite picks the chain tip used to decide whether a
// cache-write goes to the long-TTL finalized store or the short-TTL temp
// store. Reply.LatestBlock is unreliable for methods that echo the requested
// block (eth_getBlockByNumber returns result.number = requested), so the
// router's tracked tip (surfaced via the GATED getLatestBlock()) wins when it is
// higher.
//
// IMPORTANT — finalization MUST be passed the GATED getLatestBlock() (fresh tip or
// 0), never getLatestBlockAllowStale() the way archive routing (#1) does. A higher
// "latest" here FALSELY finalizes (writes a not-yet-final block to the long-TTL
// store, globally and durably — far worse than replyLatestBlock, which is
// self-scoped to one provider's reply), so the source must never be a value with
// no downward correction. getLatestBlockAllowStale serves a slightly-stale tip and
// is disqualified for exactly that reason; the gated getLatestBlock returns 0 when
// stale (the retired bootstrap atomic never healed — the original reason it too was
// disqualified).
//
// Topic C T1/D4: getLatestBlock (the gated read) returned the strict-majority
// CONSENSUS baseline (or 0) for finalization until the single-reader decision; it now returns the
// TIP. The tip DOES have a downward path — Recompute snaps it to the baseline
// when it leads by more than OutlierThreshold, and TTL expiry allows downward
// re-adoption — but it is a looser bound than the baseline was:
//   - it may lead consensus by up to OutlierThreshold, so slightly-not-yet-final
//     blocks can be finalized at the margin;
//   - on a pod that never forms a majority (1-2 endpoints) there is no baseline
//     to snap to, so a sub-threshold lying-high value heals only after TTL —
//     where the old code returned a strict 0 and simply under-finalized.
//
// Under-finalizing (finalized data landing in the short-TTL store) is the safe
// direction; over-finalizing is not. If this margin ever proves too loose in
// production, restoring the baseline HERE — as a documented exception to the
// single-reader rule — is the intended remedy.
func isFinalizedForCacheWrite(requestedBlock, replyLatestBlock, trackedLatestBlock, finalizationDistance int64) bool {
	latest := replyLatestBlock
	if trackedLatestBlock > latest {
		latest = trackedLatestBlock
	}
	return spectypes.IsFinalizedBlock(requestedBlock, latest, finalizationDistance)
}

// peerObservationStore returns the fleet observation store for the per-endpoint tracker gate,
// or nil when shared state is off or no cache backend is configured (MAG-2981).
//
// Observations travel through the KVStore seam, so both shipped backends carry them: the gRPC
// client over the cache server's RPC pair, the RESP backend in-process. The capability check is
// on the interface, not the concrete type, so a backend that truly lacks the pair polls locally
// with a warning — the same degradation the adapter applies to a cache-be that predates the RPC
// (see cachePeerObservations.warnIfUnimplemented). Called once per listen endpoint, so the
// warning matches that granularity rather than firing per tick.
func (rpcss *RPCSmartRouterServer) peerObservationStore() endpointstate.PeerObservationStore {
	if !rpcss.sharedState || rpcss.cache == nil {
		return nil
	}
	// An unconfigured cache travels as a typed-nil *Cache (no --cache-be): no store, gate off.
	if grpcCache, isGRPCCache := rpcss.cache.(*performance.Cache); isGRPCCache && grpcCache == nil {
		return nil
	}
	backend, ok := rpcss.cache.(performance.EndpointObservationBackend)
	if !ok {
		utils.FormatWarning("fleet tracker gate: the configured cache backend does not implement endpoint observations; polling locally", nil,
			utils.LogAttr("backend", fmt.Sprintf("%T", rpcss.cache)),
			utils.LogAttr("chainID", rpcss.listenEndpoint.ChainID),
			utils.LogAttr("apiInterface", rpcss.listenEndpoint.ApiInterface),
		)
		return nil
	}
	return endpointstate.NewCachePeerObservations(backend)
}

// adoptSharedStateTip feeds a peer pod's chain tip — read from the shared cache under the
// chain-level key, so it is the fleet-max of every pod's guarded tip — into this pod's
// ChainState, but only when it is ahead of our local view and is not our own tip read back
// (MAG-4964, see below). SetLatestBlock applies the same anti-lie guards as a local observation
// (outlier threshold against the clustered baseline, or against the fresh tip before a baseline
// exists), so a poisoned peer value is snapped down rather than trusted (T10). No-op when shared
// state is off or ChainState is not yet wired.
func (rpcss *RPCSmartRouterServer) adoptSharedStateTip(ctx context.Context, peerTip, localSeenBlock int64) {
	if !rpcss.sharedState || rpcss.chainState == nil || peerTip <= localSeenBlock {
		return
	}
	// An echo of our own tip is not a confirmation (MAG-4964). A relay's block reaches the cache
	// clamped to the publishing router's tip (replyLatestBlockForCacheWrite, MAG-3755), so the fleet
	// value a lookup returns is often this router's own tip read back. SetLatestBlock would take it as
	// an equal-block confirmation and refresh the tip's TTL although no endpoint reported the block,
	// so a tip the outlier guard held below the head never went stale and the head never got in
	// (bitcoin-testnet rest, 28 hours). A peer value above or below our tip still goes through.
	if peerTip == rpcss.chainState.GetLatestBlockAllowStale() {
		return
	}
	// SetLatestBlock re-guards. Its `advanced` return means "the tip moved UP" — it is false both
	// when the guard rejected the peer value AND when a stale local tip was re-adopted DOWNWARD to
	// it, so it cannot on its own distinguish rejection from acceptance. Compare the resulting tip
	// to the peer value for that: peer_tip_taken is true iff ChainState now holds the peer's block
	// (accepted upward, already equal, or stale-tip downward self-heal), so peer_tip_taken=false is
	// the unambiguous signature of a rejected/snapped-down — i.e. poisoned — shared tip.
	tip, _, advanced := rpcss.chainState.SetLatestBlock(peerTip)
	utils.FormatDebug("shared-state tip fed to chain state",
		utils.LogAttr("peer_tip", peerTip),
		utils.LogAttr("local_seen_block", localSeenBlock),
		utils.LogAttr("peer_tip_taken", tip == peerTip),
		utils.LogAttr("tip_advanced", advanced),
		utils.LogAttr("chain_state_tip", tip),
		utils.LogAttr("GUID", ctx),
	)
}

// cacheExclusionReason names why a request's answer must never be served to another
// caller from the cache, or returns "" when it may be. Both cache gates — the lookup in
// sendRelayToEndpoint and the write in tryCacheWriteResolved — consult this one rule, so
// the two cannot drift apart.
//
// Two things decide it. A stateful request (eth_sendRawTransaction) mutates chain state
// and is broadcast to every upstream; its answer is an event, not a fact. A node-bound
// one (nodeBoundMethods) creates or names state that lives on ONE node, or reports a fact
// about one node: eth_newFilter hands back a filter id no other node knows,
// eth_getFilterLogs reads a filter another caller opened, eth_accounts lists one node's
// keys. Served from the cache, such an answer reaches a caller it was never produced for
// (MAG-3461). Answers that merely differ across nodes without belonging to one of them
// (a trace, a log query, a fee estimate) are not excluded here: that is a reproducibility
// question, and the spec's deterministic flag, which cross-validation owns, is where it
// is answered.
//
// GraphQL adds a third: a root field whose answer differs from provider to provider because
// each runs its own server version, such as introspection or Sui's serviceConfig
// (graphQLNeverCacheRootFields, MAG-5123), and gRPC a method of the same kind, such as Sui's
// SimulateTransaction (grpcNeverCacheMethods, MAG-5186). REST adds a path where a provider can give
// a wrong value that looks like a right one, such as Tron's getaccountbalance (restNeverCachePaths,
// MAG-6551). They are read on both gates too, so an entry an older router wrote for such a request
// is not served either.
func cacheExclusionReason(protocolMessage chainlib.ProtocolMessage) string {
	if chainlib.GetStateful(protocolMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS {
		return "stateful"
	}
	if nodeBoundReason(protocolMessage.GetApi().Name) != "" {
		return "node-bound"
	}
	if graphQLNeverCacheReason(protocolMessage) != "" || grpcNeverCacheReason(protocolMessage) != "" || restNeverCacheReason(protocolMessage) != "" {
		return "never-cache"
	}
	return ""
}

// cacheExclusionWhy is the detail behind cacheExclusionReason for the log: which method is
// node-bound, or which GraphQL field, gRPC method or REST path is never cached, and why. "" for a
// stateful request, whose reason says it all.
func cacheExclusionWhy(protocolMessage chainlib.ProtocolMessage) string {
	if why := nodeBoundReason(protocolMessage.GetApi().Name); why != "" {
		return why
	}
	if why := graphQLNeverCacheReason(protocolMessage); why != "" {
		return why
	}
	if why := grpcNeverCacheReason(protocolMessage); why != "" {
		return why
	}
	return restNeverCacheReason(protocolMessage)
}

// cacheAnsweredEarlierAttempt reports whether the cache answered an earlier attempt of this relay.
// Only node errors are checked, because a cached success ends the relay, and so does a cached error
// that is not retryable (classifyCachedNodeError). A retry after a retryable one goes to an upstream.
// Another lookup would find the same entry for as long as it lives, so every retry would get the
// cached error again until the error budget ran out, and no upstream would be asked (MAG-4416). The
// cached error still answers the first attempt.
func cacheAnsweredEarlierAttempt(relayProcessor *relaycore.RelayProcessor) bool {
	_, nodeErrors, _ := relayProcessor.GetResultsData()
	for _, result := range nodeErrors {
		if servedFromCache(&result) {
			return true
		}
	}
	return false
}

// skipCacheWriteAfterDegrade reports whether the request's reply must stay out of the cache
// because an attempt went out without an extension the caller asked for, and logs the skip
// (MAG-4729). The entry would sit under a key that names the caller's router-extension, so every
// repeat request would be answered from it: data from a node without the extension, with no
// Router-Extension-Unavailable, since a cache hit never reaches the degrade path that records it,
// and still after a node serving the extension is back. Not caching costs only the hits the
// request would have had while degraded.
func skipCacheWriteAfterDegrade(ctx context.Context, relayProcessor *relaycore.RelayProcessor) bool {
	degraded := relayProcessor.GetDegradedExtensions()
	if len(degraded) == 0 {
		return false
	}
	utils.FormatDebug("cache write skipped: served without an extension the caller asked for",
		utils.LogAttr("extensions", degraded),
		utils.LogAttr("GUID", ctx),
	)
	return true
}

// writesCrossValidationWinner reports whether returned, the winner of a request cross-validated
// under params, is written to the cache after the quorum. When the request compared one field, it is
// not: the providers agreed on that field alone, the rest of the reply is one provider's word, and a
// caller served from the cache would not be told (MAG-6645). A winner a url held out of rotation gave is not
// (FromUnverifiedURL, MAG-5134), as no reply of such a url is. A cross-validated request never takes
// the last chance, so selection lends it no held url today; the rule holds should that change.
func writesCrossValidationWinner(params *common.CrossValidationParams, returned *common.RelayResult) bool {
	return !returned.FromUnverifiedURL && (params == nil || params.CompareField == "")
}

// unverifiedURL reports whether endpoint is held out of rotation because verification could not run
// a check on its url, for want of a method definition no provider of the chain has given (MAG-5134).
// It serves only as a route's last url, and its replies are never cached: nothing proves it serves
// the chain, and a cached reply would answer other callers.
func unverifiedURL(endpoint *routersession.Endpoint) bool {
	if endpoint == nil {
		return false
	}
	_, held := endpoint.StateReason(routersession.EndpointDisableVerificationInconclusive)
	return held
}

// tryCacheWrite attempts to write a successful relay response to the cache.
// It runs in a separate goroutine to avoid blocking the relay response.
// Cache writes are skipped when:
// - Cache is not active
// - Quorum is enabled (quorum requires fresh endpoint validation)
// - Request is stateful or node-bound, or its GraphQL field, gRPC method or REST path is on a never-cache list (cacheExclusionReason)
// - Request carries router-force-cache-refresh, which neither reads nor writes the cache
// - Request chose its node with router-select-provider, router-stickiness or router-providers-block (nodeSteeringDirective)
// - Response is a node error, or a batch with a failed element (HasFailedBatchElement)
// - Response body is larger than cacheMaxEntryBytes (--cache-max-entry-bytes)
// - Requested block is NOT_APPLICABLE
// - Reply is a JSON-RPC or Tendermint result of null or [], or a batch with such an element (uncachedReplyReason), less the [] that traces a block with no transactions (emptyBlockAnswerKept)
// - Reply is a batch whose element count differs from the request's (uncachedReplyReason, Part I R-O)
// - REST reply answers nothing ({}, an error document) for a concrete block at or below the router's tip (noAnswerForBlockAtOrBelowTip)
// - Reply is a GraphQL reply with an error, or with a root field that is null or [] (graphQLReplyCacheExclusion)
// - Requested block is a tag the resolution above leaves negative (EARLIEST/PENDING/SAFE/FINALIZED)
func (rpcss *RPCSmartRouterServer) tryCacheWrite(
	ctx context.Context,
	protocolMessage chainlib.ProtocolMessage,
	relayResult *common.RelayResult,
) {
	rpcss.tryCacheWriteResolved(ctx, protocolMessage, relayResult, nil)
}

// tryCacheWriteResolved is tryCacheWrite with an optional pre-resolved cache-key
// block. resolvedBlock == nil preserves the normal resolution (latestCacheBlock: the
// parse-time seen block, else the gated tip, else skip). A non-nil resolvedBlock
// carries the exact block that produced a secondary-cache hit, so the backfill SET
// lands on the identical server-side key (hash ‖ block) — re-deriving it here could
// land on a different key (tip advance between parse and lookup) or skip the write
// entirely (LATEST replies with no parsable height, e.g. eth_call). Only the KEY
// resolution is overridden; finalization still uses the raw requested block and the
// gated tip.
func (rpcss *RPCSmartRouterServer) tryCacheWriteResolved(
	ctx context.Context,
	protocolMessage chainlib.ProtocolMessage,
	relayResult *common.RelayResult,
	resolvedBlock *int64,
) {
	// Skip if cache is not active (nil interface: server wired without a backend)
	if rpcss.cache == nil || !rpcss.cache.CacheActive() {
		return
	}
	write, skip := rpcss.decideCacheWrite(ctx, protocolMessage, relayResult, resolvedBlock, rpcss.cacheMaxEntryBytes)
	if skip != "" {
		rpcss.cacheWriteSkipped(protocolMessage, relayResult, skip)
		// A reply that its size alone keeps out of the cache still answers the requests waiting on
		// this one (--inflight-merge). The size cap is the first check that reads the body, so
		// "its size alone" is not known yet: the rest of the decision runs here, without the cap,
		// and only when a request waits.
		if skip == common.CacheWriteSkipSize && rpcss.inflightShareWanted(ctx) {
			if unstored, rest := rpcss.decideCacheWrite(ctx, protocolMessage, relayResult, resolvedBlock, 0); rest == "" {
				rpcss.shareInFlight(ctx, unstored, false)
			}
		}
		return
	}

	chainId, apiInterface := rpcss.GetChainIdAndApiInterface()
	apiName := protocolMessage.GetApi().GetName()
	// The requests waiting on this one are answered here, with the entry being written. The flight
	// they waited on, and the claim on its key in the store, stay until the write below has
	// returned (shareInFlight).
	landed := rpcss.shareInFlight(ctx, write, true)
	rpcss.smartRouterEndpointMetrics.RecordCacheEntryWritten(chainId, apiInterface, apiName, len(relayResult.Reply.Data))
	rpcss.cacheWritten(protocolMessage, relayResult, write.byHash, write.requestedBlock, write.finalizationDistance, write.set.Finalized)

	// A copy of a secondary-tier hit asks for no hold. Nothing says how old the entry it was taken
	// from is, so a hold of its own would serve the trace past byHashHold, and two zones that read
	// each other's cache would start one on every read. The copy lives for the short lifetime and
	// the next reader finds the first entry again, for as long as its own hold lasts.
	copiedFromSecondary := resolvedBlock != nil
	// Read off the result and the entry here, before the write below and the response path go on
	// changing them.
	answer := rpcss.holdReplayAnswerOf(apiName, relayResult, write)

	// Write to cache in a non-blocking goroutine
	go func() {
		written := false
		defer func() {
			// The requests waiting on this answer are let go first: the replay reads the whole body.
			landed(written)
			if written {
				rpcss.replayHolds(answer)
			}
		}()
		// Read here, off the response path: it walks a block trace, which can be megabytes.
		if write.byHash && !write.set.Finalized && !copiedFromSecondary {
			write.set.KeepFor = int64(byHashKeepFor(apiName, write.set.Response.Data))
		}
		cacheCtx, cancel := context.WithTimeout(context.Background(), common.CacheWriteTimeout)
		defer cancel()

		err := rpcss.cache.SetEntry(cacheCtx, write.set)
		if err != nil {
			utils.FormatWarning("cache write failed", err,
				utils.LogAttr("chainId", chainId),
				utils.LogAttr("requestedBlock", write.set.RequestedBlock),
				utils.LogAttr("GUID", ctx),
			)
		} else {
			written = true
			utils.FormatDebug("cache write succeeded",
				utils.LogAttr("chainId", chainId),
				utils.LogAttr("requestedBlock", write.set.RequestedBlock),
				utils.LogAttr("finalized", write.set.Finalized),
				utils.LogAttr("GUID", ctx),
			)
		}
	}()
}

// cacheWrite is what decideCacheWrite decided to store for one reply.
type cacheWrite struct {
	// set is the entry as the backend takes it. Its Response is a snapshot private to the write
	// (cacheWriteReplySnapshot). Its KeepFor is the hold of an answer filed under the newest block
	// (latestAnswerHold); a block trace's own hold (byHashKeepFor) is set by the write itself.
	set *pairingtypes.RelayCacheSet
	// byHash is identityKeyed's answer for the request.
	byHash bool
	// requestedBlock is the block the request names, before it was resolved to the key's.
	requestedBlock       int64
	finalizationDistance int64
}

// decideCacheWrite is the cache write's decision for one reply: the entry to store, or why the
// reply is not stored (common.CacheWriteSkip*), by the rules tryCacheWrite lists, in their order.
// It records nothing and writes nothing. maxEntryBytes is the size cap to apply, 0 for none.
// resolvedBlock is tryCacheWriteResolved's.
func (rpcss *RPCSmartRouterServer) decideCacheWrite(
	ctx context.Context,
	protocolMessage chainlib.ProtocolMessage,
	relayResult *common.RelayResult,
	resolvedBlock *int64,
	maxEntryBytes int64,
) (cacheWrite, string) {
	// Skip what must never reach another caller: a stateful write, or an answer that
	// belongs to the node that produced it (cacheExclusionReason).
	if reason := cacheExclusionReason(protocolMessage); reason != "" {
		utils.FormatDebug("cache write skipped: "+reason+" request",
			utils.LogAttr("api", protocolMessage.GetApi().Name),
			utils.LogAttr("why", cacheExclusionWhy(protocolMessage)),
			utils.LogAttr("GUID", ctx),
		)
		return cacheWrite{}, cacheExclusionLabel(reason)
	}

	// router-force-cache-refresh keeps the request out of the cache both ways. The lookup in
	// sendRelayToEndpoint is skipped, and the answer is not written here, so a refresh changes
	// nothing another caller is served (MAG-1765, Omer's Path B).
	if protocolMessage.GetForceCacheRefresh() {
		utils.FormatDebug("cache write skipped: force-cache-refresh request",
			utils.LogAttr("GUID", ctx),
		)
		return cacheWrite{}, common.CacheWriteSkipForceRefresh
	}

	// A request that chose its node is answered by a node the caller allows, never from the cache,
	// and its answer stays with it: it is that node's view, which the caller asked for, not the
	// chain's (MAG-5249, MAG-6688; nodeSteeringDirective).
	if directive := nodeSteeringDirective(protocolMessage); directive != "" {
		utils.FormatDebug("cache write skipped: the caller chose the node",
			utils.LogAttr("api", protocolMessage.GetApi().Name),
			utils.LogAttr("directive", directive),
			utils.LogAttr("GUID", ctx),
		)
		return cacheWrite{}, nodeSteeringWriteSkip(directive)
	}

	// Skip if this is a node error
	if relayResult.IsNodeError {
		utils.FormatDebug("cache write skipped: node error response",
			utils.LogAttr("GUID", ctx),
		)
		return cacheWrite{}, common.CacheWriteSkipNodeError
	}

	// A batch with a failed element beside a success is served, not retried, but it is not a clean
	// answer: the next caller must reach a node, not the failed element (MAG-5061 item 3).
	if relayResult.HasFailedBatchElement {
		utils.FormatDebug("cache write skipped: a batch element failed",
			utils.LogAttr("GUID", ctx),
		)
		return cacheWrite{}, common.CacheWriteSkipFailedBatchElement
	}

	// A record no provider held (MAG-5121 P6): served as an answer, but a provider that holds it
	// later must be asked again.
	if relayResult.IsNotFoundAnswer {
		utils.FormatDebug("cache write skipped: not-found answer",
			utils.LogAttr("GUID", ctx),
		)
		return cacheWrite{}, common.CacheWriteSkipNotFoundAnswer
	}

	// An answer that is never cached (a failed abci_query, MAG-5248 item 10).
	if relayResult.NeverCached {
		utils.FormatDebug("cache write skipped: an answer that is never cached",
			utils.LogAttr("GUID", ctx),
		)
		return cacheWrite{}, common.CacheWriteSkipNeverCachedAnswer
	}

	// Skip if no reply data. An empty reply is a node's answer to a notification, which asks for none
	// (common.RelayResult.MarkEmptyReplyAnswered): the cache key leaves the request's id out, so,
	// written, it would answer the same request sent with an id with nothing.
	if relayResult.Reply == nil || len(bytes.TrimSpace(relayResult.Reply.Data)) == 0 {
		utils.FormatDebug("cache write skipped: no reply data",
			utils.LogAttr("GUID", ctx),
		)
		return cacheWrite{}, common.CacheWriteSkipNoReply
	}

	// Get request data for cache key computation
	relayData := protocolMessage.RelayPrivateData()
	if relayData == nil {
		utils.FormatDebug("cache write skipped: no relay data",
			utils.LogAttr("GUID", ctx),
		)
		return cacheWrite{}, common.CacheWriteSkipKeyError
	}

	// Skip if requested block is NOT_APPLICABLE
	requestedBlock, _ := protocolMessage.RequestedBlock()
	if requestedBlock == spectypes.NOT_APPLICABLE {
		utils.FormatDebug("cache write skipped: NOT_APPLICABLE block",
			utils.LogAttr("GUID", ctx),
		)
		return cacheWrite{}, common.CacheWriteSkipNoBlock
	}

	// Validate status code (same as consumer: skip caching for 429, 504, and non-2xx in strict mode)
	// This is checked in the success path, but we double-check here for safety
	statusCode := relayResult.StatusCode
	if statusCode == http.StatusTooManyRequests || statusCode == http.StatusGatewayTimeout {
		utils.FormatDebug("cache write skipped: error status code",
			utils.LogAttr("statusCode", statusCode),
			utils.LogAttr("GUID", ctx),
		)
		return cacheWrite{}, common.CacheWriteSkipStatus
	}
	// Strict mode: only cache 2xx responses
	if statusCode != 0 && (statusCode < 200 || statusCode >= 300) {
		utils.FormatDebug("cache write skipped: non-2xx status code",
			utils.LogAttr("statusCode", statusCode),
			utils.LogAttr("GUID", ctx),
		)
		return cacheWrite{}, common.CacheWriteSkipStatus
	}

	// Checked before anything that reads the body: encoding a multi-MB entry costs the router
	// and the cache backend more than its rare hits save. Covers every backend and the
	// secondary tier's backfill, which all write through here.
	chainId, apiInterface := rpcss.GetChainIdAndApiInterface()
	apiName := protocolMessage.GetApi().GetName()
	bodyBytes := len(relayResult.Reply.Data)
	if maxEntryBytes > 0 && int64(bodyBytes) > maxEntryBytes {
		utils.FormatDebug("cache write skipped: reply over the entry size cap",
			utils.LogAttr("chainId", chainId),
			utils.LogAttr("api", apiName),
			utils.LogAttr("size", bodyBytes),
			utils.LogAttr("GUID", ctx),
		)
		return cacheWrite{}, common.CacheWriteSkipSize
	}

	// A JSON-RPC or Tendermint result of null or [], in a single reply or in any element of a batch,
	// can be a lagging node's miss as easily as the chain's answer, and the cache cannot tell the two
	// apart. Written, it would be replayed to every caller as "not there" for the entry's lifetime
	// (MAG-5249, MAG-4124, MAG-5201). The [] that traces a block with no transactions is the exception
	// (emptyBlockAnswerKept). A batch reply with more or fewer elements than the request is no
	// whole answer either (MAG-5061, Part I R-O). The caller that drew either still gets it; only the
	// replay is refused.
	if why := uncachedReplyReason(protocolMessage, apiInterface, relayResult.Reply.Data); why != "" {
		utils.FormatDebug("cache write skipped: the reply is not an answer the cache keeps",
			utils.LogAttr("chainId", chainId),
			utils.LogAttr("api", apiName),
			utils.LogAttr("why", why),
			utils.LogAttr("GUID", ctx),
		)
		return cacheWrite{}, common.CacheWriteSkipEmptyResult
	}

	// No answer for a block the router knows exists (a REST {} or error document) is one node's
	// answer, not the chain's. Written, it would be replayed to every caller of that block as a gap
	// (MAG-5307). The caller that drew it still gets it; only the replay is refused.
	if tip := int64(rpcss.getLatestBlock()); noAnswerForBlockAtOrBelowTip(requestedBlock, tip, relayResult.Reply.Data) {
		utils.FormatDebug("cache write skipped: no answer for a block at or below the tip",
			utils.LogAttr("chainId", chainId),
			utils.LogAttr("api", apiName),
			utils.LogAttr("requestedBlock", requestedBlock),
			utils.LogAttr("tip", tip),
			utils.LogAttr("GUID", ctx),
		)
		return cacheWrite{}, common.CacheWriteSkipNoAnswerForBlock
	}

	// A GraphQL reply is cached only as a clean, complete answer: no error (a partial reply
	// included), and no root field that is null or an empty list (MAG-5123). Each is a 200 that
	// passed the node-error gate above, and each, replayed, would hand the next caller one
	// provider's miss as the chain's answer (MAG-5201's lagging-provider null).
	if why := graphQLReplyCacheExclusion(protocolMessage, relayResult.Reply.Data); why != "" {
		utils.FormatDebug("cache write skipped: not a clean graphql answer",
			utils.LogAttr("chainId", chainId),
			utils.LogAttr("api", apiName),
			utils.LogAttr("why", why),
			utils.LogAttr("GUID", ctx),
		)
		return cacheWrite{}, common.CacheWriteSkipGraphQLNotClean
	}

	// The key the lookup asks for (cacheKeyOf), from the message and the relay data this reply
	// came back with. The rules below narrow its block for the write alone.
	key, hashErr := rpcss.cacheKeyOf(protocolMessage, relayData)
	if hashErr != nil {
		utils.FormatDebug("cache write skipped: hash computation failed",
			utils.LogAttr("error", hashErr),
			utils.LogAttr("GUID", ctx),
		)
		return cacheWrite{}, common.CacheWriteSkipKeyError
	}

	// Get chain stats for finalization check
	_, averageBlockTime, blockDistanceForFinalizedData, _ := rpcss.chainParser.ChainBlockStats()

	// Determine if response is finalized. Prefer the router's tracked chain
	// tip over Reply.LatestBlock: for eth_getBlockByNumber the per-response
	// value is the requested block itself (extractBlockHeightFromEVMResponse
	// reads result.number), so the naive check never marks any historical
	// block finalized and every entry takes the ~625 ms non-finalized TTL.
	//
	// The reply's claim is bounded by what this router vouches for before it is
	// used anywhere here — finalization, the older-than-tip guard below, and the
	// copy SetRelay reads — so an upstream cannot publish a head the router did
	// not believe as the cache's chain-level tip or the entry's floor (MAG-3755;
	// see replyLatestBlockForCacheWrite).
	latestBlock := replyLatestBlockForCacheWrite(relayResult.Reply.LatestBlock, int64(rpcss.getLatestBlock()), relayData.SeenBlock)
	// Finalization uses the GATED getLatestBlock (fresh tip or 0), never getLatestBlockAllowStale:
	// a stale or too-high head here would falsely finalize a mutable block into the long-TTL store.
	finalized := isFinalizedForCacheWrite(requestedBlock, latestBlock, int64(rpcss.getLatestBlock()), int64(blockDistanceForFinalizedData))
	byHash := key.identity
	eventsPage := byHash && apiName == starknetEventsMethod
	if eventsPage {
		start, _ := starknetEventsStart(protocolMessage)
		finalized = starknetEventsPageSettled(relayResult.Reply.Data, start, int64(rpcss.getLatestBlock()), int64(blockDistanceForFinalizedData))
	} else if byHash {
		// The object's own block decides the store, re-read from the response rather than
		// taken from Reply.LatestBlock: a reply that carried no block (a pending
		// transaction answers null) is stamped downstream with the endpoint's observed
		// tip, and that value must never settle an answer that can still change.
		finalized = byHashFinalized(extractBlockHeightFromJSONResponse(relayResult.Reply.Data, protocolMessage), int64(rpcss.getLatestBlock()), int64(blockDistanceForFinalizedData))
	}
	// An element that names no block took no part in the request's block, so that block being
	// final says nothing about the element's answer: a gas price batched with a read of a final
	// block is still a gas price, and filed as final it was served for an hour (MAG-4650). The
	// entry gets the chain's short lifetime, as a block-less element beside a latest read does.
	if finalized && protocolMessage.HasBlocklessElement() {
		finalized = false
	}
	// The block being far enough behind the tip says nothing about what this node answered
	// with: a node behind the network answers a numbered read with its own copy of that block,
	// which can still change, and says so in the reply (MAG-5339). Where the chain's spec names
	// that field, a reply that says "not final" takes the chain's short lifetime, like a block
	// too close to the tip. The reply itself is untouched; see replyAllowsFinal.
	if finalized {
		path, finalValue := rpcss.chainParser.FinalityField()
		finalized = replyAllowsFinal(relayResult.Reply.Data, path, finalValue)
	}
	// Nothing at the lookup says how old an identity-keyed entry is, so a page of events that can
	// still change is not written at all: a caller that already saw a newer block would be served
	// a page without that block's events.
	if eventsPage && !finalized {
		utils.FormatDebug("cache write skipped: a page of events that can still change",
			utils.LogAttr("chainId", chainId),
			utils.LogAttr("api", apiName),
			utils.LogAttr("GUID", ctx),
		)
		return cacheWrite{}, common.CacheWriteSkipUnsettledPage
	}

	// The block of the key is the lookup's (cacheKeyOf), with two rules of the write's own: a
	// backfill is filed under the block its entry was found at, and the newest block needs a
	// known tip and an answer that is not older than it.
	requestedBlockForCache := key.block
	// How long an answer filed under the newest block is kept: zero keeps the chain's short lifetime.
	var latestHold time.Duration
	switch {
	case byHash:
		// An answer identified by the object it names lives under one constant key on
		// both ends, so it survives tip advance (MAG-3462).
	case resolvedBlock != nil && *resolvedBlock >= 0:
		// Exact-key backfill: the caller proved this block is the server-side
		// key that hit — trust it over re-derivation.
		requestedBlockForCache = *resolvedBlock
	case requestedBlock == spectypes.LATEST_BLOCK:
		// The key's block is the tip latestCacheBlock resolved, never Reply.LatestBlock: for a
		// receipt or a block fetched by its hash that is the historical block of the object, a
		// key no lookup asks for (MAG-3460).
		if requestedBlockForCache <= 0 {
			// No tip was known at parse time or now, so there is no key to file this under.
			utils.FormatDebug("cache write skipped: cannot resolve LATEST_BLOCK",
				utils.LogAttr("GUID", ctx),
			)
			return cacheWrite{}, common.CacheWriteSkipNoTip
		}
		// The key says "the newest block as of tip N"; an answer about a block older
		// than N is not that. For a head-shaped method (eth_blockNumber,
		// eth_getBlockByNumber("latest")) it means the node that answered is behind the
		// router's tip, and filing its answer under N would serve a stale head to every
		// caller parsed at N for the non-finalized lifetime, which the old mismatch
		// prevented by accident (MAG-3460 review). For a by-hash answer (a receipt, a
		// block by hash) Reply.LatestBlock is the object's own block and this skips too,
		// which is main's effective behaviour, until MAG-3462 keys those under a constant
		// block above this branch. A node ahead of the router's tip is not stale and is
		// filed under N as before. One harvest reports neither a tip nor an object's
		// block: eth_getLogs yields its FIRST log's block, so a latest-tagged log query
		// with results skips here, which is main's effective behaviour (filed under
		// that block, never found), while an empty result harvests 0 and is filed under
		// N for the short lifetime, also as on main.
		if latestBlock > 0 && latestBlock < requestedBlockForCache {
			utils.FormatDebug("cache write skipped: the answer is about a block older than the tip it would be keyed under",
				utils.LogAttr("answerBlock", latestBlock),
				utils.LogAttr("keyBlock", requestedBlockForCache),
				utils.LogAttr("api", protocolMessage.GetApi().Name),
				utils.LogAttr("GUID", ctx),
			)
			return cacheWrite{}, common.CacheWriteSkipOlderThanTip
		}
		// Only here: this answer came from a node a moment ago and is filed under the tip the
		// request was parsed at. A copy written back from the secondary tier has an age this
		// router does not know, and a numbered block names a block that can still change.
		latestHold = latestAnswerHold(rpcss.cacheLatestBlockShare, averageBlockTime)
	}

	// EARLIEST (-3), PENDING (-4), SAFE (-5) and FINALIZED (-6) are never resolved to a
	// height above, so they would reach SetRelay as a negative RequestedBlock, which it
	// rejects outright — one "cache write failed" warning per relay for no possible gain.
	// Skipping loses nothing: SetRelay's guard returns before it publishes the chain tip,
	// so that side effect is already forgone today. NOT_APPLICABLE (-1) is filtered above.
	if requestedBlockForCache < 0 {
		utils.FormatDebug("cache write skipped: unresolved block tag",
			utils.LogAttr("requestedBlock", requestedBlockForCache),
			utils.LogAttr("GUID", ctx),
		)
		return cacheWrite{}, common.CacheWriteSkipBlockTag
	}

	// Get seen block
	seenBlock := relayData.SeenBlock
	if resolvedBlock != nil && *resolvedBlock > seenBlock {
		// Exact-key backfill: the cache server validates hits against the
		// stored max(SeenBlock, Reply.LatestBlock) — a follow-up GET at key N with
		// SeenBlock=N rejects an entry stored with SeenBlock=N-1 as "smaller than
		// our expectations" (ecosystem/cache/handlers.go GetRelay), which would make
		// the backfill invisible to the very lookup it was written for.
		//
		// The lift is BOUNDED by the local gated tip, because resolvedBlock is only
		// locally vouched for up to there. For a LATEST-tagged request it came from
		// getLatestBlock() itself, so the bound never cuts it. For an explicit-block
		// request it is the RAW user-requested height — vouched for by nothing but
		// the foreign tier's willingness to answer that key — and SetRelay publishes
		// max(Response.LatestBlock, SeenBlock) as the cache server's chain-level tip
		// through a write that only ever moves up while the tip is fresh (MAG-3755)
		// and resolves LATEST/SAFE/FINALIZED/PENDING for the whole chain. Lifted past
		// the local tip, one request at a far-future key would retarget negative-tag
		// resolution on this router's own primary
		// until expiry (TestSecondaryFutureKeyBackfillNeverRaisesPrimaryChainTip).
		// Clamping costs the legitimate cases nothing: the entry still lands on its
		// exact key, and it stays visible to its own follow-up GET because a
		// requester's SeenBlock is a local parse-time value that cannot exceed the
		// local tip this floor is clamped to.
		lift := *resolvedBlock
		if localTip := int64(rpcss.getLatestBlock()); lift > localTip {
			lift = localTip
		}
		if lift > seenBlock {
			seenBlock = lift
		}
	}

	// Get shared state ID if enabled
	sharedStateId := ""
	if rpcss.sharedState {
		sharedStateId = rpcss.listenEndpoint.Key()
	}

	// A copy of a secondary-tier hit says nothing: this router does not know when a provider gave
	// that answer, and the time of the copy would make it look new.
	var writtenAt int64
	if resolvedBlock == nil {
		writtenAt = time.Now().UnixMilli()
	}

	// Snapshot the reply for the async write; see cacheWriteReplySnapshot for what it shares.
	copyReply := cacheWriteReplySnapshot(relayResult.Reply)
	// The snapshot is what the cache server reads: it carries the bounded claim, not the
	// upstream's, while the live reply keeps the block the node answered with (MAG-3755).
	copyReply.LatestBlock = latestBlock

	return cacheWrite{
		set: &pairingtypes.RelayCacheSet{
			RequestHash:           key.hash,
			ChainId:               chainId,
			RequestedBlock:        requestedBlockForCache, // Use resolved block (LATEST_BLOCK converted to actual)
			SeenBlock:             seenBlock,
			BlockHash:             nil, // SmartRouter cache doesn't use block hashes
			Response:              copyReply,
			Finalized:             finalized,
			OptionalMetadata:      nil,
			SharedStateId:         sharedStateId,
			AverageBlockTime:      int64(averageBlockTime),
			IsNodeError:           false, // node errors are rejected by the eligibility checks above
			BlocksHashesToHeights: nil,   // the router learns no heights (MAG-3807, MAG-3892)
			// Captured here, not read off relayResult by the write: the write outlives this call
			// and the response path keeps mutating relayResult, so reading a field off it there
			// would be a cross-goroutine read of live state.
			StatusCode: statusCode,
			KeepFor:    int64(latestHold),
			WrittenAt:  writtenAt,
		},
		byHash:               byHash,
		requestedBlock:       requestedBlock,
		finalizationDistance: int64(blockDistanceForFinalizedData),
	}, ""
}

// cacheWriteReplySnapshot returns the copy of a reply the async cache write reads while the
// response path keeps using the original. The write outlives this call, and the response path
// then mutates the reply: the relay goroutine stamps LatestBlock with the endpoint's observed
// tip when the reply carried none, and appendHeadersToRelayResult appends this request's
// headers to Metadata. So the struct is copied and Metadata cloned, and the snapshot is
// immune to both.
//
// The byte slices are shared, not copied. Data is the body, up to tens of MB on a block
// reply, and nothing writes into it after it is read off the wire — every later change
// (the JSON-RPC id restore, the secondary cache's rewrites) builds a new slice and
// reassigns the field, which leaves the snapshot's slice alone. This replaced a
// JSON-and-base64 deep copy that cost 33 ms and a second full copy of the body per write
// on a 5 MB Solana block. Anything that starts writing into Data in place would corrupt
// cached entries: TestCacheWriteSnapshotSurvivesResponseMutation pins the contract.
//
// The snapshot is also private to the write, which mutates it: the RESP backend's
// NewEnvelope reassigns Response.Sig and, for a compressed body, Response.Data. Handing the
// write relayResult.Reply itself would race the response path even with nothing appended.
func cacheWriteReplySnapshot(reply *pairingtypes.RelayReply) *pairingtypes.RelayReply {
	snapshot := *reply
	snapshot.Metadata = slices.Clone(reply.Metadata)
	return &snapshot
}

// replyHeaderDirectives is the reply-direction header directives of the served API
// interface, from the chain parser (ChainParser.ReplyHeaderDirectives), or nil for a server
// built without one (tests). The relay sender and the primary cache hit path filter an
// upstream's headers by them (MAG-3104).
func (rpcss *RPCSmartRouterServer) replyHeaderDirectives() []*spectypes.Header {
	if rpcss.chainParser == nil {
		return nil
	}
	return rpcss.chainParser.ReplyHeaderDirectives()
}

// filterCachedReplyMetadata applies the live path's upstream-header filter to a reply
// served from the primary cache, so a hit replays the same reduced set as a live reply
// whoever wrote the entry: a pod on an older binary during a rollout, or this one before
// the filter existed. Entries are written before the router's own headers are appended,
// so nothing the router minted is in the set. The reply is the lookup's own unmarshalled
// copy and is filtered in place.
func (rpcss *RPCSmartRouterServer) filterCachedReplyMetadata(reply *pairingtypes.RelayReply, protocolMessage chainlib.ProtocolMessage) {
	if reply == nil || (len(reply.Metadata) == 0 && len(reply.Trailers) == 0) {
		return
	}
	interfaceDirectives, collectionDirectives := rpcss.cachedReplyDirectives(protocolMessage)
	reply.Metadata = common.FilterUpstreamReplyMetadata(reply.Metadata, interfaceDirectives, collectionDirectives)
	reply.Trailers = common.FilterUpstreamReplyMetadata(reply.Trailers, interfaceDirectives, collectionDirectives)
}

// cachedReplyDirectives is the pair of directive lists a cached reply is filtered with,
// whichever tier served it: the API interface's union and the matched collection's own,
// the same two the live relay passes. A message with no collection (tests) runs on the
// union alone.
func (rpcss *RPCSmartRouterServer) cachedReplyDirectives(protocolMessage chainlib.ProtocolMessage) (interfaceDirectives, collectionDirectives []*spectypes.Header) {
	if protocolMessage != nil {
		if apiCollection := protocolMessage.GetApiCollection(); apiCollection != nil {
			collectionDirectives = apiCollection.Headers
		}
	}
	return rpcss.replyHeaderDirectives(), collectionDirectives
}

// resolvePinDirectives returns the router-select-provider and router-stickiness directives for one
// attempt.
//
// A strict pin (relaycore.PinnedByDirectives: router-stickiness, or router-select-provider without
// router-select-provider-allow-retry: true) is honoured on every attempt. Such a request is
// answered by the pinned upstream or fails with that upstream's error: the retry policy never
// retries or hedges it (Policy.Decide, "Pinned"), so a second batch cannot normally exist. Should
// one ever be sent, the pin still applies and selection refuses the already-tried upstream loudly
// (SelectedProviderAlreadyFailedError) rather than quietly serving the request elsewhere.
//
// A router-select-provider sent with router-select-provider-allow-retry: true pins the first
// attempt only (the MAG-2228 rule): once a batch has been dispatched (firstAttempt false) no pin
// is read, so a retry or hedge may reach the rest of the pool instead of re-pinning the upstream
// that just failed. firstAttempt stays true while nothing has been dispatched, so a resend after a
// selection failure keeps it.
//
// MAG-2228 used to apply the first-attempt rule to every pin. For router-stickiness that made a
// session straddle two nodes mid-sequence: for the head-then-fetch pattern the header exists for,
// the exact false gap it was meant to prevent, since the peer is not checked to have reached the
// block. MAG-2280 made sticky strict, and MAG-4123 is the same rule for the router's own
// consistency gate. MAG-5711 made router-select-provider strict too, because a header that names
// one upstream should not be answered by another, and left the first-attempt rule as an opt-in.
func resolvePinDirectives(ctx context.Context, directiveHeaders map[string]string, firstAttempt bool) (selectedProvider, stickiness string) {
	if !firstAttempt && !relaycore.PinnedByDirectives(directiveHeaders) {
		return "", ""
	}
	if id, ok := directiveHeaders[common.STICKINESS_HEADER_NAME]; ok {
		stickiness = id
		utils.FormatTrace("found stickiness header", utils.LogAttr("id", stickiness), utils.LogAttr("GUID", ctx))
	}
	if providerAddr, exists := directiveHeaders[common.SELECT_PROVIDER_HEADER_NAME]; exists {
		selectedProvider = providerAddr
		utils.FormatTrace("found provider selection header", utils.LogAttr("provider", selectedProvider), utils.LogAttr("GUID", ctx))
	}
	return selectedProvider, stickiness
}

// pinnedConsistencyRejection is the terminal error for a pinned request whose upstream the
// consistency gate judged too far behind the chain tip (MAG-4123). It wraps
// SelectedProviderUnavailableError, "cannot serve this request", which the policy stops on at
// once (relaycore.PinnedUpstreamUnservable), so no resend runs selection without the pin. The
// client gets an error rather than another node's answer. The session keeps its choice: a
// lagging upstream is not a dead one, and the health machinery, not this gate, decides when a
// stalled upstream leaves the pool and with it the pin. The gate only tells it of the refusal
// (Endpoint.NoteStaleRefusal), which counts for an upstream that has stopped answering.
func pinnedConsistencyRejection(ctx context.Context, failed routersession.SessionsMap, lags map[string]consistencyLag) error {
	attrs := []utils.Attribute{utils.LogAttr("GUID", ctx)}
	for provider := range failed {
		attrs = append(attrs, utils.LogAttr("provider", provider))
		if lag, ok := lags[provider]; ok {
			attrs = append(attrs, utils.LogAttr("lag", lag.lag), utils.LogAttr("threshold", lag.threshold))
		}
	}
	// A gRPC client is answered with the description alone, without the providers and lags after it
	// (common.WithRouterSentence).
	const sentence = "pinned provider is too far behind the chain tip; a pinned request is not served by another provider"
	return common.WithRouterSentence(sentence, utils.FormatWarning(sentence, routersession.SelectedProviderUnavailableError, attrs...))
}

// crossValidationOverridesPin reports whether cross-validation displaces the caller's
// single-provider directives.
//
// router-select-provider and a sticky claim each pin selection to exactly ONE provider, while a
// cross-validation relay needs several providers to have anything to compare. The two cannot both
// be honoured, so the cross-validation wins. An operator policy outranks the caller anyway (UC-1:
// stricter validation regardless of what the caller asked). A caller who switched cross-validation
// on with its own headers asked for both, and the quorum is the stricter of the two asks.
//
// Before this existed the pin stayed in force. Selection returned the one pinned session, and the
// session-count guard further down this function then failed the request with insufficient-capacity
// before any upstream was asked. That guard does not release the session it took (MAG-3286), so the
// request first waited out its whole deadline. Only a threshold of 1 got through, served by the
// pinned provider alone. A pinned request on a cross-validated method hung and failed; it never came
// back validated.
//
// Keyed on cross-validation being active AT ALL, not on the policy also mandating group diversity.
// The override existed before, deep inside selection, keyed on minGroups > 1; MinGroups defaults to
// 1 whenever a policy is merely enabled, so the common configuration never reached it.
func crossValidationOverridesPin(crossValidationEnabled bool, selectedProvider, stickiness string) bool {
	return crossValidationEnabled && (selectedProvider != "" || stickiness != "")
}

func (rpcss *RPCSmartRouterServer) sendRelayToEndpoint(
	ctx context.Context,
	numOfEndpoints int,
	relayState *relaycore.RelayState,
	relayProcessor *relaycore.RelayProcessor,
	consistencyFallback *consistencyFallbackState,
	analytics *metrics.RelayMetrics,
) (errRet error) {
	// Send relay to direct RPC endpoints:
	// - Get sessions from SessionManager for the requested endpoints
	// - Send the relay request directly to the RPC node
	// - Handle QoS updates based on response latency and success
	// - Update endpoint health status on connection failures
	// Use the latest protocol message from the relay state machine: the earliest-block re-parse may
	// have replaced it with one that carries the archive extension.
	protocolMessage := relayProcessor.GetProtocolMessage()
	// IMPORTANT: Create an isolated copy of RelayPrivateData at function entry to prevent race conditions.
	// This ensures that modifications in this call don't affect goroutines from previous calls,
	// and goroutines launched in this call aren't affected by future calls.
	localRelayData := deepCopyRelayPrivateData(protocolMessage.RelayPrivateData())
	if localRelayData == nil {
		return routerFault{utils.FormatError("RelayPrivateData is nil", nil, utils.LogAttr("GUID", ctx))}
	}

	userData := protocolMessage.GetUserData()
	var sharedStateId string // defaults to "", if shared state is disabled then no shared state will be used.
	if rpcss.sharedState {
		// Chain-level shared-state id (T10): matches the write key in tryCacheWrite, so the
		// value each pod publishes (its guarded chain tip) round-trips. Must equal the write
		// key or the read never resolves it.
		sharedStateId = rpcss.listenEndpoint.Key()
	}

	chainId, _ := rpcss.GetChainIdAndApiInterface()

	// Get Session. we get session here so we can use the epoch in the callbacks
	reqBlock, _ := protocolMessage.RequestedBlock()

	// try using cache before sending relay
	earliestBlockHashRequested := spectypes.NOT_APPLICABLE
	latestBlockHashRequested := spectypes.NOT_APPLICABLE
	selection := relayProcessor.GetSelection()
	crossValidationParams := relayProcessor.GetCrossValidationParams()

	// Cache lookup: bypass rules are evaluated once for both tiers; each tier is then
	// attempted iff it is itself active — a
	// healthy secondary keeps serving while the primary is down or unconfigured.
	crossValidationEnabled := selection == relaycore.CrossValidation && crossValidationParams != nil
	primaryCacheActive := rpcss.cache != nil && rpcss.cache.CacheActive()
	secondaryCacheActive := rpcss.secondaryCacheActive()

	// What the tiers did on THIS attempt, carried onto every result this attempt
	// produces so the caller can read it off the reply instead of racing the
	// cache_tier counter, which is incremented after the reply has gone out
	// (MAG-3540). Seeded to the truth for a request that performs no lookup at all:
	// an inactive tier reports "off", an active one that is never asked — because a
	// bypass rule applied below, or because the primary hit first — keeps "skipped".
	// Each branch that does look up overwrites its own field.
	cacheReport := common.CacheLookupReport{ServedTier: common.CacheTierNone, PrimaryOutcome: common.CacheOutcomeOff, SecondaryOutcome: common.CacheOutcomeOff}
	if primaryCacheActive {
		cacheReport.PrimaryOutcome = common.CacheOutcomeSkipped
	}
	if secondaryCacheActive {
		cacheReport.SecondaryOutcome = common.CacheOutcomeSkipped
	}

	if primaryCacheActive || secondaryCacheActive {
		if crossValidationEnabled {
			rpcss.cacheLookupBypassed(ctx, &cacheReport, protocolMessage, common.CacheBypassCrossValidation)
			// Cross-validation requires fresh endpoint validation - cache would defeat consensus verification
			utils.FormatDebug("Cache bypassed due to cross-validation requirements",
				utils.LogAttr("GUID", ctx),
				utils.LogAttr("cacheActive", true),
				utils.LogAttr("selection", selection),
				utils.LogAttr("agreementThreshold", crossValidationParams.AgreementThreshold),
				utils.LogAttr("reason", "cross-validation requires fresh endpoint validation, cache would defeat consensus verification"),
			)
		} else if reason := cacheExclusionReason(protocolMessage); reason != "" {
			rpcss.cacheLookupBypassed(ctx, &cacheReport, protocolMessage, cacheExclusionLabel(reason))
			// A stateful request mutates state; a node-bound one has an answer that
			// belongs to the node that produced it. Neither may be served from the cache.
			utils.FormatDebug("Cache bypassed due to "+reason+" request",
				utils.LogAttr("GUID", ctx),
				utils.LogAttr("cacheActive", true),
				utils.LogAttr("api", protocolMessage.GetApi().Name),
				utils.LogAttr("reason", reason),
				utils.LogAttr("why", cacheExclusionWhy(protocolMessage)),
			)
		} else if protocolMessage.GetForceCacheRefresh() {
			rpcss.cacheLookupBypassed(ctx, &cacheReport, protocolMessage, common.CacheBypassForceRefresh)
			// The caller asked to bypass the cache. The answer is not written either
			// (tryCacheWriteResolved, MAG-1765).
			utils.FormatDebug("Cache bypassed due to force-cache-refresh header",
				utils.LogAttr("GUID", ctx),
				utils.LogAttr("cacheActive", true),
			)
		} else if directive := nodeSteeringDirective(protocolMessage); directive != "" {
			rpcss.cacheLookupBypassed(ctx, &cacheReport, protocolMessage, common.CacheBypassNodeSteering)
			// The caller chose the node that answers, and a cached answer may be any node's
			// (MAG-3520, MAG-3864). The answer is not written either (tryCacheWriteResolved).
			utils.FormatDebug("Cache bypassed due to a node-steering directive",
				utils.LogAttr("GUID", ctx),
				utils.LogAttr("cacheActive", true),
				utils.LogAttr("directive", directive),
			)
		} else if cacheAnsweredEarlierAttempt(relayProcessor) {
			rpcss.cacheLookupBypassed(ctx, &cacheReport, protocolMessage, common.CacheBypassCachedErrorRetry)
			// This is a retry of a node error the cache answered. Asking the cache again would
			// return the same entry, so this attempt goes to an upstream (MAG-4416).
			utils.FormatDebug("Cache bypassed due to a retry after a cached node error",
				utils.LogAttr("GUID", ctx),
				utils.LogAttr("cacheActive", true),
			)
		} else {
			// Proceed with cache lookup
			utils.FormatDebug("Cache lookup attempt",
				utils.LogAttr("GUID", ctx),
				utils.LogAttr("cacheActive", true),
				utils.LogAttr("reqBlock", reqBlock),
				utils.LogAttr("forceCacheRefresh", false),
				utils.LogAttr("selection", selection),
			)
			allowCacheLookup := reqBlock != spectypes.NOT_APPLICABLE

			if allowCacheLookup {
				var cacheReply *pairingtypes.CacheRelayReply
				key, err := rpcss.cacheKeyOf(protocolMessage, localRelayData)
				if err != nil {
					rpcss.cacheLookupBypassed(ctx, &cacheReport, protocolMessage, common.CacheBypassKeyError)
					utils.FormatError("sendRelayToEndpoint failed getting hash for cache request", err, utils.LogAttr("GUID", ctx))
				} else {
					// Only the log line is gated: the rest of this branch IS the cache lookup,
					// and it must run at every log level.
					if utils.IsDebugEnabled() {
						utils.FormatDebug("Cache lookup hash generated",
							utils.LogAttr("GUID", ctx),
							utils.LogAttr("hashKey", hex.EncodeToString(key.hash)),
							utils.LogAttr("apiUrl", localRelayData.ApiUrl),
						)
					}

					hashKey, outputFormatter, requestedBlockForCache := key.hash, key.formatter, key.block
					step := &cacheStep{
						protocolMessage: protocolMessage, relayData: localRelayData, relayProcessor: relayProcessor, analytics: analytics,
						hashKey: hashKey, outputFormatter: outputFormatter, requestedBlock: reqBlock, keyBlock: requestedBlockForCache,
						sharedStateID: sharedStateId, callerSeenBlock: localRelayData.SeenBlock,
					}

					if primaryCacheActive {
						var entryRead cachedEntryRead
						var cacheHit bool
						cacheReply, entryRead, _, cacheHit = rpcss.lookUpPrimary(ctx, step, &cacheReport)
						if cacheHit {
							// Cache hit - return cached response
							utils.FormatDebug("cache hit",
								utils.LogAttr("chainId", chainId),
								utils.LogAttr("requestedBlock", requestedBlockForCache),
								utils.LogAttr("GUID", ctx),
							)
							// The secondary is only consulted after a primary non-hit, so it keeps
							// whichever not-consulted value it was seeded with.
							rpcss.servePrimaryEntry(ctx, step, cacheReply, entryRead, cacheReport.ServedBy(common.CacheTierPrimary))
							return nil
						}
						// Cache miss - will relay to endpoint
						latestBlockHashRequested, earliestBlockHashRequested = rpcss.getEarliestBlockHashRequestedFromCacheReply(cacheReply)
						utils.FormatTrace("[Archive Debug] Reading block hashes from cache", utils.LogAttr("latestBlockHashRequested", latestBlockHashRequested), utils.LogAttr("earliestBlockHashRequested", earliestBlockHashRequested), utils.LogAttr("GUID", ctx))
					}
					// Secondary tier (docs/SECONDARY-CACHE.md): consulted whenever the primary
					// produced no hit — including primary inactive or unconfigured. A hit is
					// sanitized, served, and backfilled through the populator. A miss leaves
					// latestBlockHashRequested/earliestBlockHashRequested exactly as the primary
					// left them — NOT_APPLICABLE today, since the router writes none of the
					// mappings they are folded from (MAG-3807). Were they ever set they would
					// steer local block resolution and archive routing, and the secondary is a
					// trust boundary, not a second source of chain state.
					if secondaryCacheActive {
						if rpcss.trySecondaryCacheLookup(ctx, protocolMessage, localRelayData, relayProcessor, analytics, hashKey, outputFormatter, requestedBlockForCache, &cacheReport) {
							return nil
						}
					}
					rpcss.noteNoTierServed(ctx, &cacheReport, protocolMessage, requestedBlockForCache)
					// The request waits here for another request's answer to the same key, when one
					// is out to a provider (--inflight-merge). The primary tier's write decides what
					// such an answer may be, so there is no merge without it.
					if primaryCacheActive && rpcss.mergeInFlight(ctx, step, &cacheReport) {
						return nil
					}
				}
			} else {
				rpcss.cacheLookupBypassed(ctx, &cacheReport, protocolMessage, common.CacheBypassNoBlock)
				utils.FormatDebug("skipping cache due to requested block being NOT_APPLICABLE",
					utils.LogAttr("GUID", ctx),
					utils.LogAttr("apiName", protocolMessage.GetApi().Name),
					utils.LogAttr("reqBlock", reqBlock),
				)
			}
		}
	}

	addon := chainlib.GetAddon(protocolMessage)
	reqBlock = rpcss.resolveRequestedBlock(reqBlock, localRelayData.SeenBlock, latestBlockHashRequested, protocolMessage)
	// check whether we need a new protocol message with the new earliest block hash requested
	protocolMessage = rpcss.updateProtocolMessageIfNeededWithNewEarliestData(ctx, relayState, protocolMessage, earliestBlockHashRequested, addon)

	// Smart router doesn't track epochs, use fixed value
	virtualEpoch := uint64(0)
	extensions := protocolMessage.GetExtensions()
	utils.FormatTrace("[Archive Debug] Extensions to send", utils.LogAttr("extensions", extensions), utils.LogAttr("GUID", ctx))

	// Debug: Check if the protocol message has the archive extension in its internal state
	utils.FormatTrace("[Archive Debug] RelayPrivateData extensions", utils.LogAttr("relayPrivateDataExtensions", localRelayData.Extensions), utils.LogAttr("GUID", ctx))
	usedProviders := relayProcessor.GetUsedProviders()
	directiveHeaders := protocolMessage.GetDirectiveHeaders()

	// A strict pin (router-stickiness, or router-select-provider without
	// router-select-provider-allow-retry: true) applies to every attempt and is never served by
	// another provider (MAG-2280, MAG-4123, MAG-5711); with the allow-retry header
	// router-select-provider pins the first attempt only. See resolvePinDirectives.
	selectedProvider, stickiness := resolvePinDirectives(ctx, directiveHeaders, usedProviders.BatchNumber() == 0)

	// Dropped here rather than inside routersession so the rest of this call stays coherent: the
	// failover cascade reads selectedProvider to decide whether releasing the blocked provider
	// list could serve this request, and a pin that selection has already discarded makes it
	// answer for an address nobody will be routed to.
	if crossValidationOverridesPin(crossValidationEnabled, selectedProvider, stickiness) {
		utils.FormatWarning("cross-validation overrides caller provider selection / stickiness", nil,
			utils.LogAttr("selectedProvider", selectedProvider),
			utils.LogAttr("stickiness", stickiness),
			utils.LogAttr("maxParticipants", crossValidationParams.MaxParticipants),
			utils.LogAttr("minGroups", crossValidationParams.MinGroups),
			utils.LogAttr("chainID", rpcss.listenEndpoint.ChainID),
			utils.LogAttr("GUID", ctx))
		selectedProvider = ""
		stickiness = ""
	}

	// Group-aware fan-out: when a cross-validation policy requires group diversity, select across at
	// least MinGroups distinct provider groups (1.2a). Default 1 leaves selection group-blind. For
	// per-group quorum (2.3), also front-load AgreementThreshold providers per group so each group can
	// independently reach its internal quorum — otherwise QoS-skewed selection starves the smaller groups.
	sessionOpts := routersession.GetSessionsOptions{MinGroups: 1, PerGroupTarget: 1}
	// Which internal path this api is served under, so selection can pick the
	// endpoint whose URL is that path's root. In direct mode the path lives in
	// the upstream url — one node-url per API version — and dialing the wrong
	// one returns the vendor's 404 as if it were the chain's answer.
	if apiCollection := protocolMessage.GetApiCollection(); apiCollection != nil {
		resolvedInternalPath := apiCollection.CollectionData.InternalPath
		sessionOpts.InternalPath = &resolvedInternalPath
	}
	// Which api this is, so selection keeps it off a url restricted to other methods and sends
	// it to the urls restricted to it (a node url's `methods` list, MAG-5667).
	sessionOpts.Method = protocolMessage.GetApi().GetName()
	// With router-select-provider-allow-retry the selection is a first choice: a selected provider
	// with no url for the method is passed over for the rest of the pool (MAG-5857).
	sessionOpts.SelectedProviderMayFailOver = selectedProvider != "" && relaycore.SelectProviderAllowsRetry(directiveHeaders)
	if cvp := relayProcessor.GetCrossValidationParams(); cvp != nil {
		if cvp.MinGroups > 1 {
			sessionOpts.MinGroups = cvp.MinGroups
			if cvp.PerGroupQuorum {
				sessionOpts.PerGroupTarget = cvp.AgreementThreshold
			}
		}
		// max-participants: all (MAG-2783) — independent of group diversity, so this is read
		// unconditionally rather than nested under the MinGroups > 1 branch above.
		sessionOpts.IncludeBackups = cvp.IncludeBackups
	}
	// A cross-validated request is never served from a provider the router has blocked, however dry
	// the pool runs (MAG-2785): see GetSessionsOptions.CrossValidation.
	sessionOpts.CrossValidation = crossValidationEnabled
	// A cross-validated request for a block height goes only to providers that hold it (MAG-2786): a
	// node asked for a block it does not have answers as if the block did not exist, with no error,
	// so two lagging nodes agree on "not found" and carry the quorum. The height is the one the
	// caller named, not reqBlock. By now a latest request has been resolved to the chain tip, and
	// holding it to the tip would turn away every provider a block behind; latest stays with the
	// consistency filter's lag threshold. Any other sentinel names no height to hold.
	if namedBlock, _ := protocolMessage.RequestedBlock(); crossValidationEnabled && namedBlock > 0 {
		sessionOpts.RequiredBlock = namedBlock
	}

	// MAG-4032: a pending-nonce read or a transaction lookup that names a write this router just
	// served prefers the upstream that accepted the write. A preference, not a pin: selection falls
	// back on its own when that upstream cannot take the read (GetSessionsOptions.PreferredProvider).
	// The caller's own directives outrank it, cross-validation needs more than one upstream, and
	// it holds for the first attempt only.
	if selectedProvider == "" && stickiness == "" && selection != relaycore.CrossValidation && usedProviders.BatchNumber() == 0 {
		if pin := rpcss.readYourWrites.pinFor(protocolMessage); pin != "" {
			sessionOpts.PreferredProvider = pin
			utils.FormatDebug("read-your-writes: preferring the upstream that accepted the write",
				utils.LogAttr("upstream", pin),
				utils.LogAttr("api", protocolMessage.GetApi().GetName()),
				utils.LogAttr("GUID", ctx),
			)
		}
	}

	_, sessSpan := tracing.StartInternalSpan(ctx, tracing.SpanGetSessions)
	sessions, err := rpcss.sessionManager.GetSessions(ctx, numOfEndpoints, chainlib.GetComputeUnits(protocolMessage), usedProviders, reqBlock, addon, extensions, chainlib.GetStateful(protocolMessage), virtualEpoch, stickiness, selectedProvider, sessionOpts)
	tracing.RecordSessionStats(sessSpan, numOfEndpoints, len(sessions))
	if err != nil {
		tracing.RecordError(sessSpan, err)
	}
	sessSpan.End()

	// A cross-validated request that runs out of providers fails on capacity, the reason the
	// session-count guard below gives one that got too few. The guard never sees a request that got
	// none, so that one failed with a bare error and no cross-validation status at all. Since
	// MAG-2785 it is how a cross-validated request ends whenever no trusted provider is left.
	outOfProviders := func(err error) error {
		if selection == relaycore.CrossValidation && errors.Is(err, routersession.PairingListEmptyError) {
			relayProcessor.SetCrossValidationFailFastReason(common.CrossValidationReasonInsufficientCapacity)
		}
		return err
	}
	if err != nil {
		if errors.Is(err, routersession.PairingListEmptyError) {
			if addon != "" {
				// Each selection attempt returns it; the request writes it once, when it ends on it
				// with no reply (SendParsedRelay).
				return outOfProviders(newNoProvidersForAddonError(err, utils.LogAttr("addon", addon), utils.LogAttr("extensions", extensions), utils.LogAttr("userIp", userData.ClientIp), utils.LogAttr("GUID", ctx)))
			} else if len(extensions) > 0 && relayProcessor.GetAllowSessionDegradation() { // if we have no providers for that extension, use a regular provider, otherwise return the extension results
				sessions, err = rpcss.sessionManager.GetSessions(ctx, numOfEndpoints, chainlib.GetComputeUnits(protocolMessage), usedProviders, reqBlock, addon, []*spectypes.Extension{}, chainlib.GetStateful(protocolMessage), virtualEpoch, stickiness, selectedProvider, sessionOpts)
				if err != nil {
					return outOfProviders(err)
				}
				// This attempt goes out without its extensions. One can parse as offered and still
				// have no node to take it here: the policy is built from the add-ons both tiers
				// declare, before verification, so an extension whose only node was refused it at
				// boot, or was unreachable then, is still in it. Record the ones the caller asked
				// for, so the reply names them as it does when no node declares them (MAG-4729);
				// otherwise a non-archive answer to an archive request reads as a real one.
				relayProcessor.AddDegradedExtensions(rpcss.callerRequestedExtensions(protocolMessage, extensions))
				localRelayData.Extensions = []string{} // reset request data extensions in our local copy
				extensions = []*spectypes.Extension{}  // reset extensions too so we wont hit SetDisallowDegradation
			} else {
				return outOfProviders(err)
			}
		} else {
			return err
		}
	}

	// For stateful APIs, capture all endpoints that we're sending the relay to
	// This must be done immediately after GetSessions while all endpoints are still in the sessions map
	if chainlib.GetStateful(protocolMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS {
		statefulRelayTargets := make([]string, 0, len(sessions))
		for endpointAddress := range sessions {
			statefulRelayTargets = append(statefulRelayTargets, endpointAddress)
		}
		relayProcessor.SetStatefulRelayTargets(statefulRelayTargets)
	}

	// For cross-validation, capture all endpoints that were queried
	// This must be done immediately after GetSessions, before any responses come back
	// so we track all queried endpoints even if their response doesn't arrive (early exit when threshold met)
	if selection == relaycore.CrossValidation {
		queriedProviders := make([]string, 0, len(sessions))
		for providerPublicAddress := range sessions {
			queriedProviders = append(queriedProviders, providerPublicAddress)
		}
		relayProcessor.SetCrossValidationQueriedProviders(queriedProviders)

		// Verify we have enough sessions to meet the agreement threshold
		// If not, fail early with a clear error rather than proceeding knowing consensus is impossible
		if crossValidationParams != nil && len(sessions) < crossValidationParams.AgreementThreshold {
			rpcss.releaseUndispatchedSessions(ctx, usedProviders, sessions, nil)
			relayProcessor.SetCrossValidationFailFastReason(common.CrossValidationReasonInsufficientCapacity)
			const sentence = "insufficient sessions for cross-validation consensus"
			return common.WithRouterSentence(sentence, utils.FormatError(sentence,
				routersession.PairingListEmptyError,
				utils.LogAttr("agreementThreshold", crossValidationParams.AgreementThreshold),
				utils.LogAttr("sessionsAcquired", len(sessions)),
				utils.LogAttr("GUID", ctx)))
		}
	}

	// making sure next get sessions wont use regular endpoints
	if len(extensions) > 0 {
		relayProcessor.SetDisallowDegradation()
	}

	if rpcss.debugRelays {
		routerKey := routersession.NewRouterKeyFromExtensions(extensions)
		utils.FormatDebug("[Before Send] returned the following sessions",
			utils.LogAttr("sessions", sessions),
			utils.LogAttr("usedProviders.GetUnwantedProvidersToSend", usedProviders.GetUnwantedProvidersToSend(routerKey)),
			utils.LogAttr("usedProviders.GetErroredProviders", usedProviders.GetErroredProviders(routerKey)),
			utils.LogAttr("addons", addon),
			utils.LogAttr("extensions", extensions),
			utils.LogAttr("AllowSessionDegradation", relayProcessor.GetAllowSessionDegradation()),
			utils.LogAttr("GUID", ctx),
		)
	}

	// Smart router supports direct RPC sessions only.
	if len(sessions) == 0 {
		return utils.FormatError("no sessions available for direct RPC", nil, utils.LogAttr("GUID", ctx))
	}
	for endpointAddress, sessionInfo := range sessions {
		if sessionInfo == nil || sessionInfo.Session == nil || !sessionInfo.Session.IsDirectRPC() {
			rpcss.releaseUndispatchedSessions(ctx, usedProviders, sessions, nil)
			return utils.FormatError("rpcsmartrouter only supports direct RPC sessions", nil,
				utils.LogAttr("endpoint", endpointAddress),
				utils.LogAttr("GUID", ctx),
			)
		}
	}

	utils.FormatDebug("routing to direct RPC flow (direct-only)",
		utils.LogAttr("num_sessions", len(sessions)),
		utils.LogAttr("GUID", ctx),
	)
	return rpcss.sendRelayToDirectEndpoints(ctx, sessions, protocolMessage, relayProcessor, consistencyFallback, analytics, cacheReport)
}

// relayInnerDirect handles relay requests using direct RPC connections (smart router mode)
// relayTimeout is the WINDOW — how long this endpoint is expected to take. attemptBudget is how
// long the attempt may live. See sendRelayToDirectEndpoints for why the two must not be one value.
//
// budgetExpired reports whether the REQUEST ran out of budget with this attempt silent through its
// whole window (budgetCutCounts: never for an attempt the budget cut before its window ran out,
// MAG-6428), read at the moment the endpoint-health decision is made rather than passed as a value,
// because it is only knowable once the attempt has ended. It is what separates a hang from a
// cancellation for the per-URL health machinery: nil is treated as "not expired", which is the safe
// default for callers with no request context (tests).
//
// lostBroadcast reports whether this relay is a lostBroadcastRejection — a stateful delivery whose
// rejection arrived after another upstream accepted the write — and is likewise asked only once the
// answer is in, because the other acceptance can land while this relay is in flight. Such a
// rejection is not the endpoint's fault, whatever its wording, so it never marks the endpoint
// unhealthy. nil means "never", the right answer for a caller outside a broadcast.
func (rpcss *RPCSmartRouterServer) relayInnerDirect(
	ctx context.Context,
	singleSession *routersession.SingleSession,
	relayResult *common.RelayResult,
	relayTimeout time.Duration,
	attemptBudget time.Duration,
	chainMessage chainlib.ChainMessage,
	originalRequestData []byte,
	budgetExpired func() bool,
	lostBroadcast func(answeredWithNodeError bool) bool,
	routerHealthCheck bool,
) (relayLatency time.Duration, err error) {
	// Get direct connection from session
	directConnection, ok := singleSession.GetDirectConnection()
	if !ok {
		countAttemptError(ctx, common.ErrorOriginOf(ctx, rpcss.listenEndpoint.ApiInterface))
		return 0, fmt.Errorf("session does not have direct RPC connection")
	}

	if rpcss.debugRelays {
		utils.FormatDebug("Sending direct RPC relay",
			utils.LogAttr("window", relayTimeout),
			utils.LogAttr("attempt_budget", attemptBudget),
			utils.LogAttr("method", chainMessage.GetApi().Name),
			utils.LogAttr("endpoint", singleSession.Parent.PublicAddress),
			utils.LogAttr("protocol", directConnection.GetProtocol()),
			utils.LogAttr("GUID", ctx),
		)
	}

	// Backstop against invoking a server-streaming method as a unary call (MAG-2643).
	//
	// Streaming methods are served by the gRPC listener now, which recognises them from
	// the spec and routes them to DirectGRPCSubscriptionManager before they ever reach
	// a relay. Anything that arrives here is therefore either a spec-declared
	// subscription that slipped past the listener — a wiring bug — or a method that is
	// server-streaming upstream but not declared as one in the spec.
	//
	// Both are refused. A unary Invoke on a server-streaming method reads the first
	// message and then fails the response-must-be-single check, so the caller gets a
	// truncated stream after waiting out the (typically generous, hanging_api) timeout.
	// A refusal is a worse-looking but far more honest answer.
	//
	// The listener's gate refuses both before any provider is picked whenever the router
	// already holds the method's definition (MAG-5133). What reaches here is a definition
	// this attempt's own lookup found. The refusal is common.UnservedGRPCCallError: the
	// call type's, not the endpoint's, so it is never retried and blames no one.
	if directConnection.GetProtocol() == routersession.DirectRPCProtocolGRPC {
		methodPath := chainMessage.GetApi().Name

		// The spec check comes first and is deliberately independent of both the
		// manager and reflection: it is the one signal that is always available. When
		// reflection was the only classifier, a throttled reflection endpoint (normal
		// on public gRPC gateways) skipped the guard entirely and dropped the call into
		// the unary path — silently.
		if chainlib.IsGrpcSubscription(chainMessage) {
			utils.FormatWarning("gRPC subscription reached the unary relay path", nil,
				utils.LogAttr("method", methodPath),
				utils.LogAttr("endpoint", singleSession.Parent.PublicAddress),
				utils.LogAttr("GUID", ctx),
			)
			return 0, fmt.Errorf("%w: gRPC streaming method %q must be served through the streaming listener, not as a unary relay", common.UnservedGRPCCallError, methodPath)
		}

		// Second line of defence for methods the spec does not declare as
		// subscriptions, from the method's descriptor. Without one the call proceeds as
		// unary, which is right for the overwhelming majority of methods.
		if resolver, ok := directConnection.(routersession.GRPCMethodResolver); ok {
			if grpcMethodIsServerStreaming(ctx, resolver, directConnection, chainMessage, methodPath, relayTimeout) {
				utils.FormatWarning("gRPC method is server-streaming upstream but carries no SUBSCRIBE directive in the spec", nil,
					utils.LogAttr("method", methodPath),
					utils.LogAttr("chainID", rpcss.listenEndpoint.ChainID),
					utils.LogAttr("endpoint", singleSession.Parent.PublicAddress),
					utils.LogAttr("GUID", ctx),
				)
				return 0, fmt.Errorf("%w: gRPC method %q is server-streaming upstream but the %s spec gives it no SUBSCRIBE parse directive; refusing to invoke it as a unary call", common.UnservedGRPCCallError, methodPath, rpcss.listenEndpoint.ChainID)
			}
		}
	}

	// Create direct RPC relay sender
	// Use provider name (configured name) instead of raw URL to avoid leaking API keys
	endpointName := singleSession.Parent.PublicAddress
	// Resolve chain family for Tier 2 error classification
	senderChainFamily := common.ChainFamily(-1)
	if family, ok := common.GetChainFamily(rpcss.listenEndpoint.ChainID); ok {
		senderChainFamily = family
	}
	directSender := &DirectRPCRelaySender{
		directConnection:      directConnection,
		endpointName:          endpointName,
		originalRequestData:   originalRequestData,
		chainID:               rpcss.listenEndpoint.ChainID,
		chainFamily:           senderChainFamily,
		groupLabel:            singleSession.Parent.GroupLabel,
		replyHeaderDirectives: rpcss.replyHeaderDirectives(),
	}

	// Send relay directly to RPC endpoint
	startTime := time.Now()
	result, err := directSender.SendDirectRelay(ctx, chainMessage, attemptBudget)
	relayLatency = time.Since(startTime)

	// Get endpoint for health tracking (use stored reference, not string lookup)
	var targetEndpoint *routersession.Endpoint
	if drsc, ok := singleSession.Connection.(*routersession.DirectRPCSessionConnection); ok {
		targetEndpoint = drsc.Endpoint // Robust: use stored reference
	}

	// A url that refused the router (C6): the refusal path probes it, and takes it out of rotation
	// when the probe is refused too (MAG-6269). The attempt itself goes on below as #956 left it:
	// not scored, and retried elsewhere.
	rpcss.observeRelayRefusal(ctx, singleSession, targetEndpoint, directConnection, chainMessage, originalRequestData, result, err, routerHealthCheck)

	if err != nil {
		utils.FormatDebug("direct RPC relay failed",
			utils.LogAttr("endpoint", singleSession.Parent.PublicAddress),
			utils.LogAttr("error", err.Error()),
			utils.LogAttr("latency", relayLatency),
			utils.LogAttr("GUID", ctx),
		)

		// The node streamed its replies to a call the router made as a single-reply call: the
		// router's mistake about the call type, not the endpoint's failure (MAG-5133). Nothing
		// below applies to it.
		if errors.Is(err, common.UnservedGRPCCallError) {
			return relayLatency, err
		}

		// Classify error using the error registry and decide on health tracking. A status error
		// is judged by its body here, while the verdict it carries decides retry (healthVerdict).
		classified := healthVerdictIn(err, rpcss.directRelayChainScope(), rpcss.directRelayTransport(directConnection))

		// PROTOCOL_CONTEXT_CANCELED is expected in two cases:
		// 1. Relay race: multiple goroutines race in parallel; when one wins, ProcessRelaySend
		//    returns and its defer cancel() cancels the parent ctx, which cancels all still-in-flight
		//    goroutines — those see context.Canceled as a result.
		// 2. Client disconnect: the upstream caller closed the connection before we responded.
		// The caller's own gRPC deadline running out is read the same way (D10).
		// None of these is a provider fault — classifyEndpointHealth handles the carve-out
		// using common.IsClientCancellation so every endpoint-health decision site uses the
		// same rule.
		//
		// Compute the cancellation flag BEFORE logging so race losers don't get
		// tagged as errors and don't pollute smartrouter_errors_total — on a busy router
		// doing parallel races, the race-loser count would otherwise swamp the
		// real error count.
		isClientCancel := common.IsClientCancellation(err, ctx)
		switch {
		case isClientCancel:
			utils.FormatDebug("direct RPC relay cancelled by client (race loser or client disconnect)",
				utils.LogAttr("endpoint", singleSession.Parent.PublicAddress),
				utils.LogAttr("ctx_err", ctx.Err()),
				utils.LogAttr("GUID", ctx),
			)
		case requestNeverSent(err):
			// The request never reached the node (a missing method definition, a failed type lookup,
			// JSON the method's message does not read): no fault of the endpoint, and one per client
			// request and per tracker poll of a url held for it, so debug (MAG-5134). The attempt
			// counts once in smartrouter_errors_total, under the sender's verdict (countAttemptError).
			countAttemptError(ctx, common.ErrorOriginOf(ctx, rpcss.listenEndpoint.ApiInterface))
			common.LogCodedNodeAnswerLine("direct RPC relay not sent", err, classified,
				rpcss.listenEndpoint.ChainID, 0, err.Error(),
				utils.LogAttr("endpoint", singleSession.Parent.PublicAddress),
			)
		default:
			// The attempt counts once in smartrouter_errors_total, under the verdict relay_end gives
			// it (countAttemptError); the relay processor's line for it counts nothing. Its lines are
			// "direct RPC relay failed in goroutine" from the caller and "could not send relay to
			// provider" from the relay processor. health_verdict is what endpoint health reads.
			countAttemptError(ctx, common.ErrorOriginOf(ctx, rpcss.listenEndpoint.ApiInterface))
			healthName := common.RouterErrorUnknown.Name
			if classified != nil {
				healthName = classified.Name
			}
			utils.FormatDebug("direct RPC relay error",
				utils.LogAttr("endpoint", singleSession.Parent.PublicAddress),
				utils.LogAttr("health_verdict", healthName),
				utils.LogAttr("error", err.Error()),
				utils.LogAttr("GUID", ctx),
			)
		}

		// Decide endpoint health based on error classification.
		//
		// One condition, deliberately: if the REQUEST ran out of budget with this endpoint silent through
		// its whole window, that is a hang and it counts — whatever the context error happens to look
		// like. Every other ending stays exempt, a cut before the window ran out included.
		//
		// Needed because a budget cancel reaches here indistinguishable from a race loser, and the
		// client-cancellation carve-out returns early before looking at anything else. That carve-out is
		// right for a race loser (MAG-2648) but it also swallowed genuine hangs, so a single bad URL
		// behind a provider with several was never disabled and never probed for recovery — while the
		// provider's own QoS availability did drop.
		var shouldMarkUnhealthy bool
		shouldMarkUnhealthy, _ = classifyEndpointHealth(classified, endpointCancellationIsExempt(isClientCancel, budgetExpired))

		// The router's own protocol-error count (MAG-4718). Recorded here, in the branch where the
		// sender itself failed, because this is the one place every cut isProtocolFailure makes is
		// structural: an upstream status reaches this branch only as the JSON-RPC sender's
		// HTTPStatusError or a redirect the REST sender did not follow, both answers isProtocolFailure
		// leaves out (other REST statuses take the status branch below), and the refusals above return
		// before any sender runs. Two kinds of attempt stay out, as they do for node errors (review
		// 626-5): the router's own health check, which is not a client request, and a write (the
		// stateful category, the same test the relay state machine selects Stateful by).
		silentThroughWindow := relayTimeout > 0 && relayLatency >= relayTimeout
		if !routerHealthCheck && chainlib.GetStateful(chainMessage) != common.CONSISTENCY_SELECT_ALL_PROVIDERS &&
			isProtocolFailure(rpcss.directRelayTransport(directConnection), err, isClientCancel, budgetExpired, silentThroughWindow) {
			rpcss.relayErrors.RecordProtocolError(rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface, endpointName,
				relayEndMethod(chainMessage.GetApi().Name, requestNamedByURL(rpcss.listenEndpoint.ApiInterface, originalRequestData)))
		}

		// Apply health tracking based on error classification.
		//
		// A JSON-RPC or Tendermint RPC read's 5xx that carries the node's own JSON-RPC error is held
		// until another provider answers the same request, and counts only then, as the same error
		// inside a 2xx is below (readFaultHolder). So is a redirect the REST sender did not follow on a
		// read (MAG-5254, restReadRedirectNotFollowed); a write's or a broadcast's counts at once, as
		// every other failure does (MAG-6236). Both are held through holdReadFault, which marks the
		// attempt held, so a read whose every attempt met such a fault still makes its deciding
		// attempt. A read batch's 2xx that is not the batch's shape is the node's reply, and its fault
		// is the node-error arm's below (markUnpairedReply). The router's own health check, and every
		// other failure, counts at once.
		if shouldMarkUnhealthy && targetEndpoint != nil {
			reason := endpointDisableReasonFor(classified)
			heldFault := readFaultInServerErrorDocument(rpcss.listenEndpoint.ApiInterface, chainMessage, err) ||
				restReadRedirectNotFollowed(chainMessage, err)
			if routerHealthCheck || !heldFault || !holdReadFault(ctx, endpointName, targetEndpoint.HeldStrike(reason)) {
				targetEndpoint.MarkUnhealthy(reason)
			}
		}

		return relayLatency, err
	}

	// Check status code even when err == nil (for REST 5xx/429).
	//
	// HTTP 501 (Not Implemented) is deliberately excluded: a Cosmos REST node
	// returns it to mean "I don't implement this method" — a node-capability
	// error, not a server/transport failure. Routing it through this branch
	// would convert it into a synthetic transport error (triggering retry +
	// backoff) and discard the node's response. Excluding it lets the result
	// flow through as the NodeError the REST sender already produced
	// (IsNodeError=true), where it classifies as NODE_UNIMPLEMENTED: retried on
	// another provider (MAG-2771), and returned to the client when none serves it.
	//
	// A 5xx that is the node's own JSON reply (rpcInterfaceMessages.ServerErrorIsNodeReply) is
	// excluded for the same reason: when every node answers Horizon's
	// 503 {"tx_status":"TRY_AGAIN_LATER"}, the client must get that reply, not a router-made 500.
	// Nothing else changes for it: the registry's 500/503 rows are retryable and at fault, so a
	// read is still retried, and the endpoint is still marked unhealthy and scored, through the
	// IsNodeAtFault arm and the availability gate. Under a 5xx, result.IsNodeError is true here only
	// for a REST reply, or for a client's Tendermint GET that CometBFT answered with its JSON-RPC
	// error under a 500, which the JSON-RPC sender keeps as the node's reply
	// (uriServerErrorIsNodeReply, MAG-5267). The JSON-RPC sender returns every other 5xx as an error
	// before this point.
	//
	// A reply the sender filed by its interface's own rows (a GraphQL read, MAG-5121) is excluded
	// too, under every 5xx: its verdict was read from the body, where the rows decide before the
	// status, so a 502 carrying the caller's BAD_USER_INPUT is served as is and not blamed, as the
	// same body under a 500 or a 503 already was. A fault verdict still marks the endpoint
	// unhealthy, through the IsNodeAtFault arm below. A 429 still takes this branch. So is a JSON
	// REST reply under a 500 whose verdict excuses the endpoint, such as a Cosmos pruned height, or
	// under a 5xx no status row names that its chain's own row reads, such as Aptos's 507
	// mempool_is_full (common.ChainClaimsServerErrorReply).
	//
	// A write copy the chain's write rows read as run is excluded too, whatever its status (MAG-4909
	// W1, W2): it is the write's answer, and failing it here would turn a transaction that ran into an
	// unknown outcome.
	//
	// Each of these readings decides which way the reply goes, and reads the node's text: the sender
	// decoded a failed answer from its Content-Encoding before anything read it
	// (routersession.HTTPDirectRPCResponse.DecodeAnswer). An answer it could not decode is
	// still in its coding: no reading here takes it as the node's reply, so its 5xx fails here, and
	// the client gets its answer from the failed-relay path, which does not forward a body it cannot
	// read (clientFacingFromProtocolError, rulebook Part I R-A, MAG-6466).
	statusCode := result.StatusCode
	carriesNodeReply := result.IsNodeError && (result.IsOwnVerdict || rpcInterfaceMessages.ServerErrorIsNodeReply(statusCode, result.Reply.GetData()))
	failsByStatus := (statusCode >= 500 && statusCode != http.StatusNotImplemented && !carriesNodeReply) || statusCode == 429
	if failsByStatus && !result.IsNodeError && result.Reply != nil {
		if outcome, known := graphQLWriteCopyOutcome(chainMessage, result.Reply.Data, statusCode); known && outcome == rpcInterfaceMessages.GraphQLWriteAccepted {
			failsByStatus = false
		}
	}
	if failsByStatus {
		// Classify the status through the registry rather than deciding from the raw code. This
		// branch is reached when the sender returned (result, nil) with an error status — REST's
		// shape. The JSON-RPC sender wraps the same status into an HTTPStatusError that reaches the
		// site above and is classified there, so deciding locally here would label one upstream 5xx
		// incident two different ways depending only on the customer's api-interface, and a
		// dashboard grouped by disable_reason would show two half-incidents. The one verdict decides
		// both the health and the reason.
		// The status reaches the rows as the JSON-RPC sender writes it ("HTTP 429"), so JSON-RPC's status
		// rows read it, where its table has no row for the bare code since the body's mirrored 429 row
		// went (MAG-5248); REST's code rows read the code first.
		statusClassified := common.ClassifyError(nil,
			rpcss.directRelayChainFamily(), rpcss.directRelayTransport(directConnection), statusCode, fmt.Sprintf("HTTP %d", statusCode))
		shouldMarkUnhealthy, _ := classifyHTTPStatus(statusCode, statusClassified)
		countAttemptError(ctx, common.ErrorOriginOf(ctx, rpcss.listenEndpoint.ApiInterface))

		if shouldMarkUnhealthy && targetEndpoint != nil {
			targetEndpoint.MarkUnhealthy(endpointDisableReasonFor(statusClassified))
			utils.FormatDebug("endpoint returned error status",
				utils.LogAttr("status", statusCode),
				utils.LogAttr("endpoint", singleSession.Parent.PublicAddress),
			)
		} else if statusCode == 429 {
			utils.FormatDebug("endpoint rate limited",
				utils.LogAttr("status", statusCode),
				utils.LogAttr("endpoint", singleSession.Parent.PublicAddress),
			)
		}

		// Copy the classifier's verdict into relayResult before failing the relay — the
		// fault-axis flags (IsRateLimited above all) are only readable downstream through
		// relayResult, and dying here left the rate-limit carve-out unreachable for real
		// HTTP 429s. StatusCode is deliberately NOT copied: listeners surface a non-zero
		// relayResult.StatusCode to the client, and what the client sees on a failed relay
		// is the hot-path ticket's decision, not this propagation fix's.
		relayResult.IsNodeError = result.IsNodeError
		relayResult.IsNonRetryable = result.IsNonRetryable
		relayResult.IsUnsupportedMethod = result.IsUnsupportedMethod
		relayResult.IsRateLimited = result.IsRateLimited
		relayResult.IsDataScope = result.IsDataScope
		relayResult.IsNodeCapability = result.IsNodeCapability
		relayResult.IsNodeAtFault = result.IsNodeAtFault
		relayResult.Unscored = result.Unscored
		relayResult.ProviderInfo = result.ProviderInfo

		return relayLatency, httpStatusRelayErrorDecodedFrom(statusCode, result.Reply, result.UpstreamContentEncoding)
	}

	// A JSON-RPC null for a block named by its number may be this provider not holding a block the
	// chain has (MAG-5933): filed before the health arms below read the reply, so the endpoint is
	// scored as data scope and one more provider is asked.
	if !routerHealthCheck && nullForNamedBlock(rpcss.listenEndpoint.ApiInterface, chainMessage, result) {
		markNullBlockNotFound(result)
	}

	// A node error delivered inside a 2xx body reaches here with err == nil and a 200 status, so it
	// used to touch the endpoint counter in NEITHER direction: no MarkUnhealthy (the err arm above
	// never ran) and no ResetHealth (the reset gate returned false). The counter FROZE.
	//
	// That is the gap FAILOVER-TASKS section 2 names — the router caught endpoints that were dead,
	// not ones that were dying — because an endpoint answering every request with an error inside a
	// 200 is the commonest shape of a dying node and the single most likely thing to freeze it.
	//
	// Classified through the same gate as the err arm, so "was the endpoint at fault" has one
	// answer regardless of how the failure arrived.
	// The verdict was already resolved by the sender's ApplyNodeErrorClassification, so this reads
	// it rather than re-classifying — one answer to "was the endpoint at fault", wherever it is
	// asked (common.RouterError.EndpointAtFault).
	//
	// The two arms are CHAINED, not two independent ifs: one answer must never both blame the
	// endpoint and certify it. On JSON-RPC and gRPC that cannot arise anyway, because a body error
	// always sets IsNodeError and the reset gate reads it. REST is what makes the chaining
	// load-bearing — there IsNodeError comes from the HTTP status alone, so a 200 carrying a fault
	// would take BOTH arms, counting up and then resetting to zero in the same relay. No registry
	// row produces that shape today; the chaining is what keeps it impossible when one is added.
	//
	// A batch reply counts once toward N when any element is a provider fault, whatever its worst
	// element is: beside a rate limit, which pauses the provider, the fault still counts (rulebook
	// Part I R-O, "one per class per reply"; common.RelayResult.BatchReading, MAG-5248 item 8).
	countNodeFault := (result.IsNodeAtFault || result.BatchReading.HoldsProviderFault()) && targetEndpoint != nil && (lostBroadcast == nil || !lostBroadcast(result.IsNodeError))
	clientGRPC := !routerHealthCheck && directConnection.GetProtocol() == routersession.DirectRPCProtocolGRPC
	if clientGRPC && countNodeFault && statusCode == int(codes.Internal) {
		health, _ := ctx.Value(grpcRequestHealthKey{}).(*routersession.RequestEndpointHealth)
		health.RecordNodeError(endpointName, targetEndpoint)
		countNodeFault = false
	}
	if countNodeFault {
		// EndpointDisableNodeError unconditionally, rather than through endpointDisableReasonFor:
		// reaching this arm REQUIRES an answer to have arrived (err == nil): a non-2xx the sender
		// kept as the node's reply — any 4xx, or a 5xx whose JSON body is the node's own answer
		// (carriesNodeReply above). A 5xx the sender could not read as the node's answer, and every
		// 429, took the transport branch before this point. So the node replied and the reply carried
		// its own failure: that is the definition of node-error, and unreachable is unrepresentable
		// here by construction — a stronger guarantee than the category check the other arms need.
		//
		// A read's fault the node wrote as its own error document (a GraphQL errors list, a JSON-RPC
		// or Tendermint RPC error object, a REST JSON body) is held until another provider answers
		// the same request, and counts only then (MAG-5417, readFaultHolder). The router's
		// own health check is not a client request, and counts at once as before. A REST read's 2xx
		// that is not the node's answer is held the same way (heldReadFault). Every fault is held
		// through holdReadFault, which marks the attempt held for the read's deciding attempt.
		if routerHealthCheck || !heldReadFault(rpcss.listenEndpoint.ApiInterface, chainMessage, result) ||
			!holdReadFault(ctx, endpointName, targetEndpoint.HeldStrike(routersession.EndpointDisableNodeError)) {
			targetEndpoint.MarkUnhealthy(routersession.EndpointDisableNodeError)
		}
	} else if targetEndpoint != nil && relayProvesEndpointHealthy(result) {
		// This answer settles the faults other providers gave the same request: each held strike
		// now counts (readFaultHolder). Faults this provider's other urls gave stay held.
		if !routerHealthCheck {
			readFaultHolderOf(ctx).answer(endpointName)
		}
		// Reset only on POSITIVE proof the endpoint served — see relayProvesEndpointHealthy for why
		// this is no longer the negation of the failure gate.
		//
		// Except that the router's own health check never switches an endpoint back ON (MAG-4790).
		// It reaches a switched-off endpoint only through the last chance, and its answer is the
		// router's own latest-block poll: not the "REAL traffic" ResetHealth is for, and not the
		// "real customer request" a lent success re-enables on (MAG-4232). On a single-provider
		// router whose url was off because one method hung, the health check's eth_blockNumber
		// switched it back on 0.35 s after it had been switched off for that method.
		//
		// So the health check is still lent the url — readiness reports whether a node answers, and
		// it does — but the url stays off until a client request succeeds on it or the probe loop
		// re-enables it on its polls. On an endpoint that is already on, its success resets
		// the counter as any success does, as it did before: failures of the health check count
		// against an endpoint, so its successes must too, or an idle chain's endpoint would collect
		// blips that nothing ever cleared.
		healthCheckOnASwitchedOffEndpoint := routerHealthCheck && !targetEndpoint.IsEnabled()
		if healthCheckOnASwitchedOffEndpoint {
			utils.FormatDebug("health check answered on a switched-off endpoint; it stays off until a client request or the prober brings it back",
				utils.LogAttr("endpoint", endpointName))
		} else {
			targetEndpoint.ResetHealth()
			if clientGRPC {
				health, _ := ctx.Value(grpcRequestHealthKey{}).(*routersession.RequestEndpointHealth)
				health.RecordSuccess(endpointName)
			}
		}
	}

	// A node's error goes back to the caller as the reply, so it is redacted like every error the
	// router writes itself, before it is returned, cached or compared: a node that repeats the
	// url it was called on, or the key, must not hand the operator's key to the caller (MAG-4863).
	// A batch reply with a failed element that the sender did not file as a node error
	// (HasFailedBatchElement: a success masked the element, or an accepted send made a write batch
	// an answer) holds a node's error too, and goes through the same pass: the redaction reads the
	// two fields the node-error header reads (identifiedNodeError; MAG-5061). Such a batch keeps the
	// sender's filing as an answer: the pass changes only text inside an element, so the results
	// manager takes the sender's reading of the bytes it gets (markBatchAnAnswer) instead of reading
	// them again under its own rule.
	if (result.IsNodeError || result.HasFailedBatchElement) && !isRefusedGRPCBroadcast(directConnection, chainMessage, result) {
		keepsItsFiling := !result.IsNodeError && result.ReplyCheckedClean()
		redactNodeReply(result.Reply)
		if keepsItsFiling {
			result.MarkReplyCheckedClean()
		}
	}

	// Update relayResult with the response
	relayResult.Reply = result.Reply
	relayResult.Finalized = result.Finalized
	relayResult.StatusCode = result.StatusCode
	relayResult.ReplyCheck = result.ReplyCheck
	relayResult.IsNodeError = result.IsNodeError
	relayResult.IsNonRetryable = result.IsNonRetryable
	// IsUnsupportedMethod, IsRateLimited and IsDataScope are the fault-axis flags
	// direct_rpc_relay.go classifies alongside IsNonRetryable. The first two were dropped here, so
	// the zero-CU/caching carve-out and the availability gate's rate-limit exclusion could never see
	// them on the direct path; IsDataScope would have the same fate if it were not copied too.
	relayResult.IsUnsupportedMethod = result.IsUnsupportedMethod
	relayResult.IsRateLimited = result.IsRateLimited
	relayResult.RetryAfter = result.RetryAfter
	relayResult.IsDataScope = result.IsDataScope
	relayResult.IsNodeCapability = result.IsNodeCapability
	relayResult.Unscored = result.Unscored
	relayResult.IsNotFoundAnswer = result.IsNotFoundAnswer
	relayResult.HasFailedBatchElement = result.HasFailedBatchElement
	// A failed abci_query served as the application's answer is never cached (MAG-5248 item 10).
	relayResult.NeverCached = result.NeverCached
	// A batch reply read element by element: the results manager files it under its worst element,
	// and a rate limit among answers does not send it again (MAG-5248 item 8).
	relayResult.BatchReading = result.BatchReading
	// A read's 2xx that does not pair with the ids the router sent (MAG-5279), or a read batch's 2xx
	// that is not the batch's shape (MAG-5248, 956-8): the results manager files it under the
	// sender's verdict, NODE_MALFORMED_REPLY, without reading the bytes.
	relayResult.UnpairedReply = result.UnpairedReply
	relayResult.IsNodeAtFault = result.IsNodeAtFault
	// The session release reads it: a chain's error claimed under a REST 5xx, and the node's error
	// that answered a client's Tendermint GET under a 500, are scored by their verdict, not by their
	// status (shouldFailSessionForResult).
	relayResult.IsChainClaimedServerError = result.IsChainClaimedServerError
	relayResult.ProviderInfo = result.ProviderInfo
	if relayResult.Reply != nil {
		relayResult.Reply.Metadata = append(relayResult.Reply.Metadata, pairingtypes.Metadata{
			Name:  common.RELAY_PROTOCOL_HEADER_NAME,
			Value: string(directConnection.GetProtocol()),
		})
	}

	// NOTE: analytics.Success is intentionally NOT written here. It is a request-level field owned
	// by the consumer (AddMetricForHttp sets Success = err==nil) and set once on the request
	// goroutine in SendParsedRelay; a per-relay write from a detached CV straggler would race that
	// consumer post-reply (MAG-2187). RecordDirectRelayEnd already receives per-relay success as an
	// explicit argument, so nothing here depends on this field.

	utils.FormatTrace("direct RPC relay succeeded",
		utils.LogAttr("endpoint", singleSession.Parent.PublicAddress),
		utils.LogAttr("latency", relayLatency),
		utils.LogAttr("status_code", result.StatusCode),
		utils.LogAttr("response_size", len(result.Reply.Data)),
		utils.LogAttr("GUID", ctx),
	)

	return relayLatency, nil
}

// attemptClocks returns a direct relay's window and its attempt budget, how long one attempt may
// live.
//
// The window is chainlib.GetRelayTimeout's. The gRPC reflection pre-check in relayInnerDirect reads it.
//
// The attempt budget is the processing budget from GetProcessingTimeout, the one the state machine
// runs on, except for a copy of a write. That copy gets common.WriteCopyBudget, computed from the
// state machine's window and that budget, so a silent node no longer holds the caller for the whole
// processing budget (MAG-4067). The state machine's window is GetProcessingTimeout's, not the one
// above: it pins Sui's gRPC ExecuteTransaction at 80s, so those copies keep 80s instead of the
// floor. The pin reaches nothing else here: a Sui execute's pre-check is bounded by the window.
//
// A copy that never answers ends at its attempt budget plus the url's own timeout
// (LowerContextTimeoutWithDuration), counted from after any gRPC reflection pre-check.
//
// A batch that holds a write is a write: its category is the strictest of its requests', so its
// copies get the copy budget, the reads in it included. A read that would get more than
// max(window, 60s) as a request of its own gets only that much in such a batch. On ETH1 the reads
// this reaches are the base collection's heavy ones, eth_estimateGas (CU 100, a 180s processing
// budget alone) for one: a write batched with a read that needs an add-on (debug_*, trace_*) is
// refused before it is sent (refusesWriteBatchForAddOn, MAG-5953).
func (rpcss *RPCSmartRouterServer) attemptClocks(chainMessage chainlib.ChainMessage) (window, attemptBudget time.Duration) {
	_, averageBlockTime, _, _ := rpcss.chainParser.ChainBlockStats()
	window = chainlib.GetRelayTimeout(chainMessage, averageBlockTime)
	processingTimeout, stateMachineWindow := rpcss.GetProcessingTimeout(chainMessage)
	if chainlib.GetStateful(chainMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS {
		return window, common.WriteCopyBudget(stateMachineWindow, processingTimeout)
	}
	return window, processingTimeout
}

func (rpcss *RPCSmartRouterServer) GetProcessingTimeout(chainMessage chainlib.ChainMessage) (processingTimeout time.Duration, relayTimeout time.Duration) {
	_, averageBlockTime, _, _ := rpcss.chainParser.ChainBlockStats()
	relayTimeout = chainlib.GetRelayTimeout(chainMessage, averageBlockTime)
	if gm, ok := chainMessage.GetRPCMessage().(*rpcInterfaceMessages.GrpcMessage); ok && gm.IsChainListWrite() && strings.TrimPrefix(gm.Path, "/") == suiGRPCExecuteMethod {
		relayTimeout = 80 * time.Second
	}
	processingTimeout = common.GetTimeoutForProcessing(relayTimeout, chainlib.GetTimeoutInfo(chainMessage))
	return processingTimeout, relayTimeout
}

func (rpcss *RPCSmartRouterServer) DirectiveHeaders(metadata []pairingtypes.Metadata) ([]pairingtypes.Metadata, map[string]string) {
	metadataRet := []pairingtypes.Metadata{}
	headerDirectives := map[string]string{}
	for _, metaElement := range metadata {
		name := strings.ToLower(metaElement.Name)
		if _, found := common.SPECIAL_DIRECTIVE_HEADERS[name]; found {
			headerDirectives[name] = metaElement.Value
		} else {
			metadataRet = append(metadataRet, metaElement)
		}
	}
	return metadataRet, headerDirectives
}

func (rpcss *RPCSmartRouterServer) getExtensionsFromDirectiveHeaders(directiveHeaders map[string]string) extensionslib.ExtensionInfo {
	extensionsStr, ok := directiveHeaders[common.EXTENSION_OVERRIDE_HEADER_NAME]
	if ok {
		utils.FormatTrace("[Archive Debug] Found extension override header", utils.LogAttr("extensionsStr", extensionsStr))
		if common.AsksForNoExtensions(extensionsStr) {
			// The request goes out without the extensions the router would add. Read before the
			// spec's names, which "none" is not one of (MAG-6713).
			return extensionslib.ExtensionInfo{LatestBlock: rpcss.getLatestBlockAllowStale(), ExtensionOverride: []string{}}
		}
		_, extensions, unknownErr := rpcss.chainParser.SeparateAddonsExtensions(context.Background(), common.RequestedExtensionNames(extensionsStr))
		if unknownErr != nil {
			// The relay goes on without the name: say which one was dropped (MAG-5731).
			utils.FormatDebugErr("ignoring an extension override name this spec does not define", unknownErr)
		}
		utils.FormatTrace("[Archive Debug] Processed extensions", utils.LogAttr("extensions", extensions))
		if len(extensions) > 0 {
			// All extensions from headers use AdditionalExtensions (consistent behavior)
			utils.FormatTrace("[Archive Debug] Using AdditionalExtensions for all header extensions", utils.LogAttr("extensions", extensions))
			return extensionslib.ExtensionInfo{LatestBlock: rpcss.getLatestBlockAllowStale(), AdditionalExtensions: extensions}
		}
	}
	utils.FormatTrace("[Archive Debug] No extension override header found")
	return extensionslib.ExtensionInfo{LatestBlock: rpcss.getLatestBlockAllowStale()}
}

// callerRequestedExtensions returns the names among extensions that the request's router-extension
// directive asked for, read as ParseRelay reads it. The router also adds extensions on its own,
// such as archive for an eth_call deep behind the head, and never reports those back (MAG-3935),
// so they are left out. The names returned are the spec's, not the header's, so the warn-once
// register can keep them past the request (MAG-3881).
func (rpcss *RPCSmartRouterServer) callerRequestedExtensions(protocolMessage chainlib.ProtocolMessage, extensions []*spectypes.Extension) []string {
	requested := rpcss.getExtensionsFromDirectiveHeaders(protocolMessage.GetDirectiveHeaders()).AdditionalExtensions
	var named []string
	for _, extension := range extensions {
		if slices.Contains(requested, extension.Name) {
			named = append(named, extension.Name)
		}
	}
	return named
}

func (rpcss *RPCSmartRouterServer) HandleDirectiveHeadersForMessage(chainMessage chainlib.ChainMessage, directiveHeaders map[string]string) {
	if timeoutStr, ok := directiveHeaders[common.RELAY_TIMEOUT_HEADER_NAME]; ok {
		// Any caller can send this, unauthenticated. A value that is not a positive duration is
		// dropped here rather than stored: a negative one used to reach time.NewTicker and end the
		// process (MAG-3600). A positive one is stored as sent and bounded where it is used
		// (chainlib.GetRelayTimeout), so a message rebuilt from this one (preserveRelayTimeout) is
		// bounded against its own budget. The caller learns what applied from the
		// Router-Relay-Timeout-Applied reply header. Debug level on purpose: the value is the
		// caller's, and anything louder would let any caller write to the log at will.
		timeout, err := time.ParseDuration(timeoutStr)
		switch {
		case err != nil:
			utils.FormatDebug("router-relay-timeout ignored: not a duration", utils.LogAttr("timeout", timeoutStr))
		case timeout <= 0:
			utils.FormatDebug("router-relay-timeout ignored: not positive", utils.LogAttr("timeout", timeoutStr))
		default:
			utils.FormatDebug("router-relay-timeout set by the caller", utils.LogAttr("timeout", timeoutStr))
			chainMessage.TimeoutOverride(timeout)
		}
	}

	_, ok := directiveHeaders[common.FORCE_CACHE_REFRESH_HEADER_NAME]
	chainMessage.SetForceCacheRefresh(ok)
}

// warnUnavailableExtensions logs, once per extension for the life of this endpoint, that callers
// are requesting an extension no node offers. It is an operator configuration gap, not a caller
// error, so once is enough to surface it; the per-request signal is the response header.
func (rpcss *RPCSmartRouterServer) warnUnavailableExtensions(ctx context.Context, unavailable []string) {
	for _, extension := range unavailable {
		if _, alreadyWarned := rpcss.warnedUnavailableExtensions.LoadOrStore(extension, struct{}{}); alreadyWarned {
			continue
		}
		chainID, apiInterface := "", ""
		if rpcss.listenEndpoint != nil {
			chainID, apiInterface = rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface
		}
		utils.FormatWarning("a caller's router-extension names an extension no node offers, serving without it", nil,
			utils.LogAttr("extension", extension),
			utils.LogAttr("chainID", chainID),
			utils.LogAttr("apiInterface", apiInterface),
			utils.LogAttr("responseHeader", common.EXTENSION_UNAVAILABLE_HEADER_NAME),
			utils.LogAttr("GUID", ctx),
		)
	}
}

// countUnavailableExtensions counts this request against each extension it asked for that no node
// offers. Unlike the WARN it fires on every request, so operators can see how much traffic
// depends on an extension the deployment lacks, not just that some did once.
func (rpcss *RPCSmartRouterServer) countUnavailableExtensions(unavailable []string) {
	if rpcss.smartRouterEndpointMetrics == nil || rpcss.listenEndpoint == nil {
		return
	}
	for _, extension := range unavailable {
		rpcss.smartRouterEndpointMetrics.RecordExtensionUnavailable(rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface, extension)
	}
}

// requestRanOutOfRoad reports whether the request ended because its budget expired, rather than
// because an attempt answered or the policy stopped it.
//
// It is the fairness test behind the availability verdict for a relay that produced nothing: did
// this endpoint run out of road, or did we cut it short? "Was it given its full window" is the
// wrong test — a hedge is dispatched AT the window, so a race loser has always been silent longer
// than its window by the time it is cancelled, and blaming it is the MAG-2648 penalty.
//
// Trade: an endpoint that hangs while a different one answers is not blamed for that request. We
// cancelled it early, so we do not know it hung; a real hang is still caught on every request that
// has no other answer.
//
// It is the request's half of the test. The attempt's half is its window: a request that ran out of
// road counts against an attempt only when the attempt's whole window lay within the budget, so one
// the budget cut before its window ran out does not count against its endpoint either
// (budgetCutCounts, MAG-6428).
func requestRanOutOfRoad(stopReason string) bool {
	return stopReason == relaycore.StopReasonProcessingTimeout
}

// crossValidationStragglerGrace pads the straggler watcher's launch-anchored deadline to absorb the
// overhead outside the bounded relay phases — goroutine scheduling before the relay clock starts, and
// post-relay bookkeeping (tip harvest, OnSessionDone under session-manager locks) before the deferred
// SetResponse pushes the response. Sized comfortably because it only matters in the rare case a
// straggler resolves right at the relay-phase bound; the watcher otherwise exits when the last
// straggler pushes.
const crossValidationStragglerGrace = 5 * time.Second

// watchCrossValidationStragglers starts the async post-reply compare path for cross-validation
// stragglers (MAG-2187): providers whose relays were still in flight when the quorum early-exit built
// the reply. pendingProviders is the exact set appendHeadersToRelayResult put in the
// pending-providers header (single source of truth — the client-visible header and the watched set
// cannot diverge). Their goroutines keep running — CV relays are detached from the batch cancel in
// sendRelayToDirectEndpoints — and always push a response, which the watcher consumes, classifies
// against the reached consensus, and records (log + bounded straggler metric; a late confirmed
// content dissent on a deterministic method also feeds the mismatch alerting surface, which the
// reply-time path could never see for a provider that lost the race to quorum). No-op unless a
// consensus was reached and a provider is actually pending; on a failed cross-validation there is
// no consensus to compare against.
func (rpcss *RPCSmartRouterServer) watchCrossValidationStragglers(ctx context.Context, relayProcessor *relaycore.RelayProcessor, relayResult *common.RelayResult, protocolMessage chainlib.ProtocolMessage, apiName string, pendingProviders []string, analytics *metrics.RelayMetrics) {
	if relayProcessor == nil || relayResult == nil || relayProcessor.GetSelection() != relaycore.CrossValidation || len(pendingProviders) == 0 {
		return
	}
	cvParams := relayProcessor.GetCrossValidationParams()
	if cvParams == nil || relayResult.CrossValidation < cvParams.AgreementThreshold {
		return
	}
	successResults, nodeErrorResults, protocolErrorResults := relayProcessor.GetResultsData()

	consensusHash := relayResult.ResponseHash
	agrees := crossValidationAgreesWith(relayProcessor, consensusHash)
	deterministic := protocolMessage.GetApi() != nil && protocolMessage.GetApi().Category.Deterministic
	finality := rpcss.crossValidationFinalityLabel(protocolMessage)
	var chainId, apiInterface string
	if rpcss.listenEndpoint != nil {
		chainId, apiInterface = rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface
	}

	// MAG-2787: the compliance record this request owns (appendHeadersToRelayResult deferred it here
	// because providers were still pending when a consensus was already reached). Built once, now,
	// from everything known at this exact moment — pendingProviders are reported not-received
	// provisionally — then patched in place as each straggler resolves (the record closure below),
	// and emitted exactly once after the watch loop returns, by which point every pending provider has
	// been accounted for one way or another.
	requestedBlock, _ := protocolMessage.RequestedBlock()
	complianceRecord := buildCrossValidationRecord(crossValidationRecordInputs{
		ChainID:              chainId,
		ApiInterface:         apiInterface,
		Method:               crossValidationRecordMethod(protocolMessage, apiInterface),
		RequestID:            crossValidationRequestID(ctx),
		Tenant:               crossValidationRecordTenant(analytics),
		BlockHeight:          requestedBlock,
		Finality:             finality,
		CVParams:             cvParams,
		CVSuccess:            true,
		ConsensusHash:        consensusHash,
		Contained:            relayResult.CrossValidationContained,
		Agrees:               agrees,
		SuccessResults:       successResults,
		NodeErrorResults:     nodeErrorResults,
		ProtocolErrorResults: protocolErrorResults,
		AllProviders:         relayProcessor.GetCrossValidationQueriedProviders(),
	})
	// Deadline: the generous per-batch bound stamped at launch (see sendRelayToDirectEndpoints —
	// relayTimeout + attemptBudget + max url.Timeout + grace, anchored at launch, dominating any real relay-phase
	// sum). The watcher normally returns early when the last straggler pushes, so this only bounds a
	// genuinely leaked goroutine. Fallback (callers that never launched a batch through
	// sendRelayToDirectEndpoints) uses the same generous shape from now.
	var maxWait time.Duration
	if deadline := relayProcessor.GetCrossValidationRelayDeadline(); !deadline.IsZero() {
		maxWait = time.Until(deadline)
	} else {
		_, averageBlockTime, _, _ := rpcss.chainParser.ChainBlockStats()
		relayWindow := chainlib.GetRelayTimeout(protocolMessage, averageBlockTime)
		maxWait = relayWindow + common.GetTimeoutForProcessing(relayWindow, chainlib.GetTimeoutInfo(protocolMessage)) + crossValidationStragglerGrace
	}
	if maxWait < crossValidationStragglerGrace {
		maxWait = crossValidationStragglerGrace
	}

	// Mismatch alerting contract: ONE increment per distinct outlier group per request. Seed with
	// the groups the reply-time path already counted (crossValidationSuccessOutliers over the
	// received results) so a straggler dissent from an already-counted group is not double-counted,
	// and dedup across stragglers. Written on this goroutine before the watcher starts, then read
	// only from the single watcher goroutine (record runs there) — no lock needed.
	emittedMismatchGroups := map[string]struct{}{}
	for _, outlier := range crossValidationSuccessOutliers(successResults, consensusHash, cvParams.CompareField, true, deterministic, agrees) {
		group := outlier.ProviderInfo.ProviderGroup
		if group == "" {
			group = common.DefaultProviderGroup
		}
		emittedMismatchGroups[group] = struct{}{}
	}

	record := func(straggler relaycore.CrossValidationStragglerResult) {
		utils.FormatInfo("cross-validation straggler resolved",
			utils.LogAttr("GUID", ctx),
			utils.LogAttr("provider", straggler.ProviderAddress),
			utils.LogAttr("outcome", straggler.Outcome),
			utils.LogAttr("delayAfterReply", straggler.Delay),
			utils.LogAttr("method", apiName),
			utils.LogAttr("consensusHashHex", hex.EncodeToString(consensusHash[:8])),
		)
		group := straggler.ProviderGroup
		if group == "" {
			group = common.DefaultProviderGroup
		}
		// Decide admission to the mismatch alerting surface FIRST, so the decision is recorded on the
		// debug event even on a fixture with no metrics manager wired. Shared admission rule with the
		// reply-time outlier path — see crossValidationMismatchEligible — plus the once-per-distinct-
		// group-per-request dedup this closure carries across stragglers.
		mismatchCounted := false
		if straggler.Outcome == common.CrossValidationStragglerOutcomeDisagreed && crossValidationMismatchEligible(deterministic, consensusHash) &&
			!crossValidationLacksComparedField(cvParams.CompareField, straggler.ResponseHash) {
			if _, counted := emittedMismatchGroups[group]; !counted {
				emittedMismatchGroups[group] = struct{}{}
				// The flag means the counter MOVED, so it stays false on a fixture with no metrics
				// manager — matching the reply-time path rather than claiming an increment that
				// never happened.
				mismatchCounted = rpcss.smartRouterEndpointMetrics != nil
			}
		}
		// Record the debug event BEFORE either metric, so the straggler counter remains the LAST side
		// effect of record(): a caller (or test) that observes the straggler count reaching N is then
		// guaranteed both the mismatch decision AND the event for those N have already landed
		// (MAG-2772). Recording is a no-op unless the router runs with --debug-address.
		recordCrossValidationEvent(crossValidationEvent{
			Source:          crossValidationEventSourceStraggler,
			ChainID:         chainId,
			ApiInterface:    apiInterface,
			RequestID:       crossValidationRequestID(ctx),
			Method:          relayEndMethod(apiName, relayEndNamedByURL(protocolMessage, apiInterface)),
			ProviderAddress: straggler.ProviderAddress,
			ProviderGroup:   group,
			Outcome:         straggler.Outcome,
			Finality:        finality,
			ConsensusHash:   consensusHash,
			OutlierHash:     straggler.ResponseHash,
			MismatchCounted: mismatchCounted,
			DelayMs:         straggler.Delay.Milliseconds(),
		})
		// MAG-2787: patch this provider's entry in the compliance record owned by this request from
		// its provisional not-received state to the real resolution. Safe without a lock: record() runs
		// sequentially on the single watcher goroutine below, strictly before WatchCrossValidationStragglers
		// returns and the record is emitted. Before the metrics guard below: the record is written
		// whether or not the router exposes metrics (--metrics-listen-address defaults to disabled).
		patchCrossValidationRecordStraggler(complianceRecord, straggler)
		if rpcss.smartRouterEndpointMetrics == nil {
			return
		}
		// Mismatch before straggler, for the same last-side-effect reason.
		if mismatchCounted {
			rpcss.smartRouterEndpointMetrics.SetCrossValidationMismatchMetric(chainId, apiInterface, apiName, group, finality)
		}
		rpcss.smartRouterEndpointMetrics.SetCrossValidationStragglerMetric(chainId, apiInterface, apiName, straggler.Outcome)
	}

	// WithoutCancel: the reply has already been sent, so the watcher must outlive the request context;
	// it is bounded by maxWait. Values (GUID) are preserved for log correlation. The compliance record
	// is emitted once every pending provider is accounted for — genuinely resolved or, past maxWait,
	// reported not-received — which is exactly what WatchCrossValidationStragglers guarantees before
	// it returns.
	go func() {
		relayProcessor.WatchCrossValidationStragglers(context.WithoutCancel(ctx), pendingProviders, consensusHash, maxWait, record)
		rpcss.emitCrossValidationRecord(complianceRecord)
	}()
}

// RelayProcessorForHeaders interface for methods used by appendHeadersToRelayResult
type RelayProcessorForHeaders interface {
	GetCrossValidationParams() *common.CrossValidationParams // nil for Stateless/Stateful
	GetSelection() relaycore.Selection
	GetResultsData() ([]common.RelayResult, []common.RelayResult, []relaycore.RelayError)
	GetStatefulRelayTargets() []string
	GetCrossValidationQueriedProviders() []string // all providers queried (even if response not received)
	GetUsedProviders() *routersession.UsedProviders
	NodeErrors() (ret []common.RelayResult)
	GetDegradedExtensions() []string // the caller's extensions an attempt was sent without (MAG-4729)
	// CrossValidationAgrees holds a successful result to the consensus reply carrying consensusHash.
	CrossValidationAgrees(consensusHash [32]byte, result common.RelayResult) bool
}

// appendHeadersToRelayResult returns the cross-validation pending-providers list it computed for
// the header (nil outside CV mode), so SendParsedRelay can hand the SAME set to the straggler
// watcher — a single call site defines "pending", keeping the client-visible header and the
// watched set structurally in sync.
func (rpcss *RPCSmartRouterServer) appendHeadersToRelayResult(ctx context.Context, relayResult *common.RelayResult, protocolErrors uint64, relayProcessor RelayProcessorForHeaders, protocolMessage chainlib.ProtocolMessage, apiName string, analytics *metrics.RelayMetrics, success bool) (pendingProviders []string) {
	metadataReply := []pairingtypes.Metadata{}

	// Check if cross-validation is enabled via Selection type
	selection := relayProcessor.GetSelection()

	if selection == relaycore.CrossValidation {
		// For cross-validation mode: show all participating providers and status
		successResults, nodeErrorResults, protocolErrorResults := relayProcessor.GetResultsData()
		cvParams := relayProcessor.GetCrossValidationParams()

		// Get all providers that were queried (set before any responses came back)
		// This includes providers whose responses may not have been received due to early exit
		allProvidersList := relayProcessor.GetCrossValidationQueriedProviders()
		sort.Strings(allProvidersList)

		// Determine cross-validation status and agreeing/disagreeing providers
		cvSuccess := relayResult != nil && cvParams != nil && relayResult.CrossValidation >= cvParams.AgreementThreshold
		cvStatus := "failed"
		var agreeingProvidersList, disagreeingProvidersList []string

		// Error providers always disagree regardless of consensus outcome
		for _, result := range nodeErrorResults {
			if result.ProviderInfo.ProviderAddress != "" {
				disagreeingProvidersList = append(disagreeingProvidersList, result.ProviderInfo.ProviderAddress)
			}
		}
		for _, result := range protocolErrorResults {
			if result.ProviderInfo.ProviderAddress != "" {
				disagreeingProvidersList = append(disagreeingProvidersList, result.ProviderInfo.ProviderAddress)
			}
		}

		if cvSuccess {
			cvStatus = "success"
			winningHash := relayResult.ResponseHash
			for _, result := range successResults {
				if result.ProviderInfo.ProviderAddress == "" {
					continue
				}
				if relayProcessor.CrossValidationAgrees(winningHash, result) {
					agreeingProvidersList = append(agreeingProvidersList, result.ProviderInfo.ProviderAddress)
				} else {
					disagreeingProvidersList = append(disagreeingProvidersList, result.ProviderInfo.ProviderAddress)
				}
			}
		} else {
			// No consensus — every successful provider is also in conflict
			for _, result := range successResults {
				if result.ProviderInfo.ProviderAddress != "" {
					disagreeingProvidersList = append(disagreeingProvidersList, result.ProviderInfo.ProviderAddress)
				}
			}
		}

		// Deduplicate and sort both lists for stable metric labels and headers
		agreeingProvidersList = dedupSortedStrings(agreeingProvidersList)
		disagreeingProvidersList = dedupSortedStrings(disagreeingProvidersList)

		// Emit cross-validation metric (even on failure)
		if cvParams != nil && rpcss.listenEndpoint != nil && rpcss.rpcSmartRouterLogs != nil {
			chainId, apiInterface := rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface
			rpcss.rpcSmartRouterLogs.SetCrossValidationMetric(
				chainId, apiInterface, apiName, cvSuccess,
				agreeingProvidersList, disagreeingProvidersList,
			)
			// Bounded by-reason breakdown for a quorum-time failure (no-agreement / diversity-unmet /
			// compare-field-missing / group-quorum-unmet / insufficient-responses). The reason rides on the minimal failure result;
			// it is "" on success, where SetCrossValidationFailureMetric is a no-op. The request-time
			// structural fail-fast emits its own reason via crossValidationFailFast (the two paths are
			// mutually exclusive).
			if !cvSuccess && relayResult != nil && relayResult.CrossValidationFailureReason != "" {
				rpcss.rpcSmartRouterLogs.SetCrossValidationFailureMetric(
					chainId, apiInterface, apiName, relayResult.CrossValidationFailureReason,
				)
			}
		}

		// Mismatch alerting surface (1.3): record one bounded group+finality-labeled metric per distinct
		// outlier group — but ONLY for a SUCCESSFUL content outlier (a successful response whose hash differs
		// from the consensus, with quorum reached) on a DETERMINISTIC method. Node/protocol errors,
		// no-agreement, diversity-unmet and insufficient-responses are NOT content outliers (they belong to
		// the structured failure signal), and non-deterministic methods legitimately differ.
		deterministic := protocolMessage.GetApi() != nil && protocolMessage.GetApi().Category.Deterministic
		var compareField string // the one field the request compares, "" for the whole reply (MAG-6645)
		if cvParams != nil {
			compareField = cvParams.CompareField
		}
		var consensusHash [32]byte
		if relayResult != nil {
			consensusHash = relayResult.ResponseHash
		}
		// A consensus no response hash reached is counted on its own, beside the mismatch surface: the
		// providers that contain the delivered reply are not outliers.
		if cvSuccess && relayResult.CrossValidationContained && rpcss.listenEndpoint != nil {
			rpcss.smartRouterEndpointMetrics.SetCrossValidationContainedAgreementMetric(rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface, apiName)
		}
		agrees := crossValidationAgreesWith(relayProcessor, consensusHash)
		successOutliers := crossValidationSuccessOutliers(successResults, consensusHash, compareField, cvSuccess, deterministic, agrees)
		// listenEndpoint is still required — it is where the chain identity comes from, and both the
		// metric labels and the self-describing debug row are meaningless without it. The metrics
		// manager is NOT required: a router that cannot count the dissent can still record it.
		if len(successOutliers) > 0 && rpcss.listenEndpoint != nil {
			chainId, apiInterface := rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface
			finality := rpcss.crossValidationFinalityLabel(protocolMessage)
			requestID := crossValidationRequestID(ctx)
			// One pass, so the debug event can say WHICH outlier carried the group's single increment.
			// The metric contract is unchanged — once per distinct outlier group — and emitting in
			// outlier order rather than map order makes it deterministic as a side benefit.
			countedGroups := map[string]struct{}{}
			for _, outlier := range successOutliers {
				group := outlier.ProviderInfo.ProviderGroup
				if group == "" {
					group = common.DefaultProviderGroup
				}
				_, alreadyCounted := countedGroups[group]
				countedGroups[group] = struct{}{}
				utils.FormatInfo("cross-validation outlier detected",
					utils.LogAttr("GUID", ctx),
					utils.LogAttr("provider", outlier.ProviderInfo.ProviderAddress),
					utils.LogAttr("group", group),
					utils.LogAttr("method", apiName),
					utils.LogAttr("finality", finality),
					utils.LogAttr("consensusHashHex", hex.EncodeToString(consensusHash[:8])),
					utils.LogAttr("outlierHashHex", hex.EncodeToString(outlier.ResponseHash[:8])),
				)
				// The debug read surface for the same dissent the log and the counter describe, keyed
				// by request so the automation can assert per-request facts a counter cannot carry
				// (MAG-2772). No-op unless the router runs with --debug-address.
				recordCrossValidationEvent(crossValidationEvent{
					Source:          crossValidationEventSourceReplyTime,
					ChainID:         chainId,
					ApiInterface:    apiInterface,
					RequestID:       requestID,
					Method:          relayEndMethod(apiName, relayEndNamedByURL(protocolMessage, apiInterface)),
					ProviderAddress: outlier.ProviderInfo.ProviderAddress,
					ProviderGroup:   group,
					// A reply-time content outlier is by construction a dissent: crossValidationSuccessOutliers
					// only returns successful responses whose hash differs from a reached consensus.
					Outcome:         common.CrossValidationStragglerOutcomeDisagreed,
					Finality:        finality,
					ConsensusHash:   consensusHash,
					OutlierHash:     outlier.ResponseHash,
					MismatchCounted: !alreadyCounted && rpcss.smartRouterEndpointMetrics != nil,
				})
				if !alreadyCounted && rpcss.smartRouterEndpointMetrics != nil {
					rpcss.smartRouterEndpointMetrics.SetCrossValidationMismatchMetric(chainId, apiInterface, apiName, group, finality)
				}
			}
		}

		// Add cross-validation headers (always, even on failure)
		metadataReply = append(metadataReply, pairingtypes.Metadata{
			Name:  common.CROSS_VALIDATION_STATUS_HEADER_NAME,
			Value: cvStatus,
		})

		// Name the one field that was compared: the rest of the reply is one provider's word (MAG-6645).
		if compareField != "" {
			metadataReply = append(metadataReply, pairingtypes.Metadata{
				Name:  common.CROSS_VALIDATION_COMPARED_FIELD_HEADER,
				Value: compareField,
			})
		}

		// Add all providers header (comma-separated for easy parsing)
		metadataReply = append(metadataReply, pairingtypes.Metadata{
			Name:  common.CROSS_VALIDATION_ALL_PROVIDERS_HEADER_NAME,
			Value: strings.Join(allProvidersList, ","),
		})

		// Add agreeing providers header (comma-separated for easy parsing)
		metadataReply = append(metadataReply, pairingtypes.Metadata{
			Name:  common.CROSS_VALIDATION_AGREEING_PROVIDERS_HEADER,
			Value: strings.Join(agreeingProvidersList, ","),
		})

		// Add disagreeing providers header so clients see dissent (providers whose response conflicted
		// with the consensus, plus node/protocol-error providers) without needing debug mode.
		metadataReply = append(metadataReply, pairingtypes.Metadata{
			Name:  common.CROSS_VALIDATION_DISAGREEING_PROVIDERS_HEADER,
			Value: strings.Join(disagreeingProvidersList, ","),
		})

		// Add pending providers header: queried providers with no response of any kind by reply time
		// (still in flight after the quorum early-exit). These are deliberately NOT folded into
		// disagreeing-providers — the router only reports dissent it actually received, so an empty
		// disagreeing header means "everyone we heard from agreed", never "we didn't hear everyone"
		// (MAG-2187). Always appended (empty means every queried provider responded); the async
		// straggler watcher resolves this exact set (the named return) against the consensus after
		// the reply.
		pendingProviders = crossValidationPendingProviders(allProvidersList, successResults, nodeErrorResults, protocolErrorResults)
		metadataReply = append(metadataReply, pairingtypes.Metadata{
			Name:  common.CROSS_VALIDATION_PENDING_PROVIDERS_HEADER,
			Value: strings.Join(pendingProviders, ","),
		})

		// On failure, surface WHY (no-agreement / diversity-unmet / insufficient-responses) so clients
		// and metrics can distinguish a diversity failure from an ordinary no-agreement.
		if relayResult != nil && relayResult.CrossValidationFailureReason != "" {
			metadataReply = append(metadataReply, pairingtypes.Metadata{
				Name:  common.CROSS_VALIDATION_FAILURE_REASON_HEADER,
				Value: relayResult.CrossValidationFailureReason,
			})
		}

		// On failure, also surface the plurality composition (MAG-2192): disagreeing-providers above
		// names every successful provider, because nothing reached the threshold, so these two headers
		// are where a client finds who the odd one out was. Computed from the received results, never
		// the queried set, so a pending provider can never appear in the plurality.
		if !cvSuccess {
			pluralitySize, pluralityProviders := relaycore.CrossValidationPlurality(successResults)
			metadataReply = append(metadataReply,
				pairingtypes.Metadata{
					Name:  common.CROSS_VALIDATION_PLURALITY_SIZE_HEADER,
					Value: strconv.Itoa(pluralitySize),
				},
				pairingtypes.Metadata{
					Name:  common.CROSS_VALIDATION_PLURALITY_PROVIDERS_HEADER,
					Value: strings.Join(pluralityProviders, ","),
				},
			)
		}

		// MAG-2787: the structured compliance record. Deferred to the straggler watcher — which the
		// caller invokes right after this function returns, handed the exact pendingProviders computed
		// above — whenever a consensus was reached but providers are still in flight: the watcher owns
		// building the FINAL record once every one of them resolves, so emitting here too would double
		// -record that exact case. Every other case (a failure, or a success with nothing pending) is
		// already complete right now.
		if !(cvSuccess && len(pendingProviders) > 0) {
			var failureReason string
			if relayResult != nil {
				failureReason = relayResult.CrossValidationFailureReason
			}
			var chainId, apiInterface string
			if rpcss.listenEndpoint != nil {
				chainId, apiInterface = rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface
			}
			requestedBlock, _ := protocolMessage.RequestedBlock()
			rpcss.emitCrossValidationRecord(buildCrossValidationRecord(crossValidationRecordInputs{
				ChainID:              chainId,
				ApiInterface:         apiInterface,
				Method:               crossValidationRecordMethod(protocolMessage, apiInterface),
				RequestID:            crossValidationRequestID(ctx),
				Tenant:               crossValidationRecordTenant(analytics),
				BlockHeight:          requestedBlock,
				Finality:             rpcss.crossValidationFinalityLabel(protocolMessage),
				CVParams:             cvParams,
				CVSuccess:            cvSuccess,
				FailureReason:        failureReason,
				ConsensusHash:        consensusHash,
				Contained:            cvSuccess && relayResult.CrossValidationContained,
				Agrees:               agrees,
				SuccessResults:       successResults,
				NodeErrorResults:     nodeErrorResults,
				ProtocolErrorResults: protocolErrorResults,
				AllProviders:         allProvidersList,
			}))
		}
	} else if relayResult != nil {
		// For non-cross-validation mode: keep existing single provider behavior
		providerAddress := relayResult.GetProvider()
		// No provider and no reply: nothing answered, and this is the router's own reply, made when
		// the budget ran out before any attempt came back (MAG-3980). It has no resolver, so it is
		// named by the attempts that went out, below, and by nothing after them. "Cached" would
		// name a cache that never answered: a cache hit is a result with a reply.
		nothingAnswered := providerAddress == "" && relayResult.Reply == nil
		if providerAddress == "" && !nothingAnswered {
			providerAddress = "Cached"
		}
		if !nothingAnswered {
			metadataReply = append(metadataReply, pairingtypes.Metadata{
				Name:  common.PROVIDER_ADDRESS_HEADER_NAME,
				Value: providerAddress,
			})
		}

		// On a cache hit, name the backend that served it. Debug-gated: the
		// value is an internal infrastructure address (a Redis node, a cache-be
		// pod) and must never reach ordinary clients. Under sentinel it is the
		// current master, so it visibly changes across a failover — which is
		// what makes a promotion observable from the outside.
		//
		// The reporter is chosen by the tier that actually served (MAG-3540). It used
		// to be the primary unconditionally, but a SECONDARY hit also arrives here with
		// providerAddress == "Cached" — so an entry the secondary served was reported
		// with the primary's backend address. The tier was not merely unreported then,
		// it was misreported. No recorded tier means no header rather than a guess.
		//
		// Note the gate: --debug-relays, the operator flag, NOT the client-settable
		// router-debug-relay directive the cache-tier headers below use. The tier name is
		// a fact about routing; this is an infrastructure address, and a client must not
		// be able to ask for one.
		if providerAddress == "Cached" && rpcss.debugRelays {
			var reporter performance.BackendEndpointReporter
			switch relayResult.CacheLookup.ServedTier {
			case common.CacheTierPrimary:
				reporter, _ = rpcss.cache.(performance.BackendEndpointReporter)
			case common.CacheTierSecondary:
				reporter, _ = rpcss.secondaryCache.(performance.BackendEndpointReporter)
			}
			if reporter != nil {
				if endpoint := reporter.BackendEndpoint(); endpoint != "" {
					metadataReply = append(metadataReply, pairingtypes.Metadata{
						Name:  common.CACHE_BACKEND_HEADER_NAME,
						Value: endpoint,
					})
				}
			}
		}

		// add the relay retried count: total attempts minus 1 (the initial attempt is not a retry)
		successResults, nodeErrorResults, protocolErrorResults := relayProcessor.GetResultsData()

		// The three lists hold only the attempts whose result was recorded before this reply was
		// built, and a hedge's loser is not among them (MAG-3762). An attempt outlives the window
		// that dispatches the hedge, so the loser is still running when the hedge wins. The router
		// then cancels it, and the loser posts its result to a channel that nothing reads again.
		// Counting results alone reported a two-attempt hedge race as zero retries. Router-Retries
		// counts every attempt the router sent (MAG-1818), so the attempts still out count too.
		dispatched := relayProcessor.GetUsedProviders().DispatchedProviders()
		unfinished := attemptsWithoutResult(dispatched, successResults, nodeErrorResults, protocolErrorResults)

		// The caller read its protocol-error count before this snapshot. On a failure path a
		// reader still draining the responses can record one more in between. That attempt is in
		// protocolErrorResults, so attemptsWithoutResult no longer counts it, and the caller's
		// count does not either. Counting from the same snapshot keeps it counted once. The list
		// only grows, so the larger of the two is the snapshot's own count.
		protocolErrorCount := max(protocolErrors, uint64(len(protocolErrorResults)))
		totalAttempts := uint64(len(successResults)) + uint64(len(nodeErrorResults)) + protocolErrorCount + uint64(len(unfinished))
		// An attempt the router never sent is not one it sent (MAG-5134).
		notSentTo, notSent := sentNothingTo(dispatched, successResults, nodeErrorResults, protocolErrorResults)
		totalAttempts -= min(uint64(notSent), totalAttempts)

		// Stateful selection fans out to all top providers in a single batch and
		// never retries (relaypolicy.Decide returns Stop for Stateful). Failures
		// inside that fan-out are expected — only one provider needs to win —
		// so they must not inflate Router-Retries. Without this absorption,
		// healthy stateful traffic shows non-zero retry rates whenever any
		// parallel attempt loses the race or returns an error.
		totalRetries := uint64(0)
		if selection != relaycore.Stateful && totalAttempts > 1 {
			totalRetries = totalAttempts - 1
		}

		if totalRetries > 0 {
			metadataReply = append(metadataReply, pairingtypes.Metadata{
				Name:  common.RETRY_COUNT_HEADER_NAME,
				Value: strconv.FormatUint(totalRetries, 10),
			})
			// Record retry incident metrics
			if rpcss.listenEndpoint != nil && rpcss.rpcSmartRouterLogs != nil {
				chainId := rpcss.listenEndpoint.ChainID
				apiInterface := rpcss.listenEndpoint.ApiInterface
				rpcss.rpcSmartRouterLogs.RecordIncidentRetry(chainId, apiInterface, apiName, totalRetries, success)
			}
		}

		if totalRetries > 0 || nothingAnswered {
			// When there are retries, show every attempted provider in the order
			// the router asked them, the resolver last. "Cached" stays in the
			// list so the entry count matches Router-Retries — without it,
			// retries=N and a single provider name disagree on how many actors
			// participated (MAG-1653 Bug #2).
			//
			// Ordering rule: walk the dispatch history, then protocol errors →
			// node errors → successes, skipping the resolver, then append the
			// resolver (`providerAddress`, which is "Cached" when
			// relayResult.GetProvider() was empty). The history lists the
			// batches in the order they went out, and a batch that reaches this
			// list holds one session (a stateful fan-out never reports retries,
			// and cross-validation has its own headers), so the list is
			// chronological whether an attempt errored, answered or is still out.
			// Walking the results by kind instead named every protocol error
			// before every node error, whatever order they were asked in, and
			// left an attempt still out with no true place (MAG-3762). On a live
			// request every result's provider is in the history, so the result
			// lists only add a provider the history does not hold. The
			// skip-then-append is load-bearing: dedup alone preserves first-seen
			// position, so if the resolver went out first (a hedge overtook it
			// and it answered anyway), the chain tail would be a *loser*,
			// violating "last entry == response source" (MAG-1871). Walking
			// slices makes the value deterministic across runs; the explicit
			// final append makes the contract structurally true.
			//
			// A reply nothing answered has no response source, so nothing is
			// appended after its attempts, and it names them even when there
			// was a single one: no provider was named above (MAG-3980).
			seen := make(map[string]struct{})
			allProvidersList := make([]string, 0)
			addEarlierAttempt := func(addr string) {
				if addr == "" || addr == providerAddress {
					return
				}
				if _, nothingSent := notSentTo[addr]; nothingSent {
					return
				}
				if _, ok := seen[addr]; ok {
					return
				}
				seen[addr] = struct{}{}
				allProvidersList = append(allProvidersList, addr)
			}
			for _, addr := range dispatched {
				addEarlierAttempt(addr)
			}
			for _, r := range protocolErrorResults {
				addEarlierAttempt(r.ProviderInfo.ProviderAddress)
			}
			for _, r := range nodeErrorResults {
				addEarlierAttempt(r.ProviderInfo.ProviderAddress)
			}
			for _, r := range successResults {
				addEarlierAttempt(r.ProviderInfo.ProviderAddress)
			}
			if !nothingAnswered {
				allProvidersList = append(allProvidersList, providerAddress) // resolver — "Cached" or the winning real provider, always last
			}

			if len(allProvidersList) > 0 {
				allProvidersString := strings.Join(allProvidersList, ",")
				named := false
				for i, metadata := range metadataReply {
					if metadata.Name == common.PROVIDER_ADDRESS_HEADER_NAME {
						metadataReply[i].Value = allProvidersString
						named = true
						break
					}
				}
				if !named {
					metadataReply = append(metadataReply, pairingtypes.Metadata{
						Name:  common.PROVIDER_ADDRESS_HEADER_NAME,
						Value: allProvidersString,
					})
				}
			}
		}
	}

	// Record consistency and hedge incident metrics (only for non-cross-validation mode)
	if selection != relaycore.CrossValidation && rpcss.listenEndpoint != nil && rpcss.rpcSmartRouterLogs != nil {
		chainId := rpcss.listenEndpoint.ChainID
		apiInterface := rpcss.listenEndpoint.ApiInterface
		// Consistency: triggered when the consumer enforces a minimum seen block height
		if protocolMessage.RelayPrivateData().SeenBlock > 0 {
			rpcss.rpcSmartRouterLogs.RecordIncidentConsistency(chainId, apiInterface, apiName, success)
		}
		// Hedge: triggered when the batch ticker fired during this relay
		if analytics != nil && analytics.HedgeCount > 0 {
			rpcss.rpcSmartRouterLogs.RecordIncidentHedgeResult(chainId, apiInterface, apiName, analytics.HedgeCount, success)
		}
	}

	// If relayResult is nil but we have headers to add (e.g., cross-validation failure),
	// we still need to return early as there's no way to attach headers to the error response.
	// The cross-validation info is included in the error message and metrics have been emitted.
	if relayResult == nil {
		return pendingProviders
	}

	// The caller asked for an extension no node here offers, so the request was served without it
	// (MAG-3935). Say so, or a non-archive answer to an archive request reads as a real one. Parsing
	// finds the ones no node declares; the degrade path records the ones a node declares but none
	// could take this request (MAG-4729). The two never share a name: parsing never applies the
	// first, so no attempt can have dropped them.
	// A request that holds a write, served without every extension it would have taken, named by the
	// caller or added by the router, says so the same way (extensionsNotTaken); the operator's WARN
	// and counter are only for an extension no node offers.
	offeredByNone := slices.Concat(protocolMessage.GetUnavailableExtensions(), relayProcessor.GetDegradedExtensions())
	if unavailable := slices.Concat(offeredByNone, rpcss.extensionsNotTaken(protocolMessage)); len(unavailable) > 0 {
		metadataReply = append(metadataReply, pairingtypes.Metadata{
			Name:  common.EXTENSION_UNAVAILABLE_HEADER_NAME,
			Value: strings.Join(unavailable, ","),
		})
		rpcss.warnUnavailableExtensions(ctx, offeredByNone)
		rpcss.countUnavailableExtensions(offeredByNone)
	}

	// Add selection stats header if feature is enabled
	if rpcss.enableSelectionStats {
		if selectionStats := rpcss.sessionManager.GetSelectionStats(); selectionStats != nil {
			statsString := selectionStats.FormatSelectionStats()
			if statsString != "" {
				metadataReply = append(metadataReply, pairingtypes.Metadata{
					Name:  common.SELECTION_STATS_HEADER_NAME,
					Value: statsString,
				})
			}
		}
	}

	if relayResult.Reply == nil {
		relayResult.Reply = &pairingtypes.RelayReply{}
	}
	if relayResult.Reply.LatestBlock > 0 {
		metadataReply = append(metadataReply,
			pairingtypes.Metadata{
				Name:  common.PROVIDER_LATEST_BLOCK_HEADER_NAME,
				Value: strconv.FormatInt(relayResult.Reply.LatestBlock, 10),
			})
	}
	guid, found := utils.GetUniqueIdentifier(ctx)
	if found && guid != 0 {
		guidStr := strconv.FormatUint(guid, 10)
		metadataReply = append(metadataReply,
			pairingtypes.Metadata{
				Name:  common.GUID_HEADER_NAME,
				Value: guidStr,
			})
	}

	// add stateful API (hanging, transactions)
	if protocolMessage.GetApi().Category.Stateful == common.CONSISTENCY_SELECT_ALL_PROVIDERS {
		metadataReply = append(metadataReply,
			pairingtypes.Metadata{
				Name:  common.STATEFUL_API_HEADER,
				Value: "true",
			})

		// add all providers that received the stateful relay: a target the router sent nothing to
		// did not (sentNothingTo, MAG-5134). A write goes out once to each target, in one batch, so
		// its results alone say which target got nothing.
		statefulRelayTargets := relayProcessor.GetStatefulRelayTargets()
		if len(statefulRelayTargets) > 0 {
			successResults, nodeErrorResults, protocolErrorResults := relayProcessor.GetResultsData()
			notSentTo, _ := sentNothingTo(nil, successResults, nodeErrorResults, protocolErrorResults)
			statefulRelayTargets = slices.DeleteFunc(slices.Clone(statefulRelayTargets), func(target string) bool {
				_, nothingSent := notSentTo[target]
				return nothingSent
			})
		}
		if len(statefulRelayTargets) > 0 {
			allProvidersString := fmt.Sprintf("%v", statefulRelayTargets)
			metadataReply = append(metadataReply,
				pairingtypes.Metadata{
					Name:  common.STATEFUL_ALL_PROVIDERS_HEADER_NAME,
					Value: allProvidersString,
				})
		}
	}

	// add user requested API
	metadataReply = append(metadataReply,
		pairingtypes.Metadata{
			Name:  common.USER_REQUEST_TYPE,
			Value: apiName,
		})

	// add is node error flag
	if identifiedNodeError(protocolMessage, relayResult) {
		metadataReply = append(metadataReply,
			pairingtypes.Metadata{
				Name:  common.IDENTIFIED_NODE_ERROR_HEADER,
				Value: "true",
			})
	}

	// MAG-1818: signal that the hedge ticker dispatched at least one speculative
	// batch on this request. Independent of Router-Retries, which inclusively counts
	// canceled hedge primaries — tests need this orthogonal flag to distinguish
	// "hedge fired" from "classical retry." Omit-when-false convention (no "false"
	// emitted), mirroring router-identified-node-error above.
	if analytics != nil && analytics.HedgeCount > 0 {
		metadataReply = append(metadataReply,
			pairingtypes.Metadata{
				Name:  common.HEDGE_TRIGGERED_HEADER,
				Value: "true",
			})
	}

	// MAG-3600: a caller who sent router-relay-timeout is told the window the router actually used —
	// the value as sent, the bound it was held to, or the router's own window when the value was
	// ignored (not a duration, or not positive). Read through GetRelayTimeout, the function the
	// relay itself used, so the two cannot disagree. Emitted whenever the directive was sent, so an
	// absent header means only "not sent" or "router predates this header".
	if _, sent := protocolMessage.GetDirectiveHeaders()[common.RELAY_TIMEOUT_HEADER_NAME]; sent {
		var averageBlockTime time.Duration
		if rpcss.chainParser != nil {
			_, averageBlockTime, _, _ = rpcss.chainParser.ChainBlockStats()
		}
		metadataReply = append(metadataReply,
			pairingtypes.Metadata{
				Name:  common.RELAY_TIMEOUT_APPLIED_HEADER_NAME,
				Value: chainlib.GetRelayTimeout(protocolMessage, averageBlockTime).String(),
			})
	}

	directiveHeaders := protocolMessage.GetDirectiveHeaders()
	_, debugRelays := directiveHeaders[common.DEBUG_RELAY]
	if debugRelays {
		metadataReply = append(metadataReply,
			pairingtypes.Metadata{
				Name:  common.REQUESTED_BLOCK_HEADER_NAME,
				Value: strconv.FormatInt(protocolMessage.RelayPrivateData().GetRequestBlock(), 10),
			})

		// Which tier served this request, and what each tier did on the way (MAG-3540).
		// Gated on the per-request directive rather than --debug-relays because no
		// deployed router sets that flag, so a flag-gated header would be silently
		// absent on exactly the runners that need it; the directive is owned by the
		// caller and needs no deploy change. It is safe to gate on a client-settable
		// header precisely because these two values name nothing internal.
		//
		// router-debug-relay stays out of the cache key: it is registered in
		// common.SPECIAL_DIRECTIVE_HEADERS and stripped by DirectiveHeaders before ParseMsg.
		// The key hashes only the metadata HandleHeaders keeps, which is the headers the
		// spec declares plus a REST body's Content-Type, so the flag leaves the lane as is.
		//
		// Both are emitted unconditionally under the directive, including "none" and
		// the not-consulted outcomes: an absent header must be able to mean only
		// "router too old / directive not honored", never "nothing served it".
		metadataReply = append(metadataReply,
			pairingtypes.Metadata{
				Name:  common.CACHE_TIER_HEADER_NAME,
				Value: relayResult.CacheLookup.TierHeaderValue(),
			},
			pairingtypes.Metadata{
				Name:  common.CACHE_OUTCOME_HEADER_NAME,
				Value: relayResult.CacheLookup.OutcomeHeaderValue(),
			})
		// Whether the request waited for another request's answer, and how the wait ended. On a
		// router that merges, every reply under the directive carries it, "none" included.
		if rpcss.inflightMerge != nil {
			metadataReply = append(metadataReply, pairingtypes.Metadata{
				Name:  common.CACHE_MERGE_HEADER_NAME,
				Value: mergeSeatFrom(ctx).wait().HeaderValue(),
			})
		}

		routerKey := routersession.NewRouterKeyFromExtensions(protocolMessage.GetExtensions())
		erroredProviders := relayProcessor.GetUsedProviders().GetErroredProviders(routerKey)
		if len(erroredProviders) > 0 {
			erroredProvidersArray := make([]string, len(erroredProviders))
			idx := 0
			for providerAddress := range erroredProviders {
				erroredProvidersArray[idx] = providerAddress
				idx++
			}
			erroredProvidersString := fmt.Sprintf("%v", erroredProvidersArray)
			erroredProvidersMD := pairingtypes.Metadata{
				Name:  common.ERRORED_PROVIDERS_HEADER_NAME,
				Value: erroredProvidersString,
			}
			relayResult.Reply.Metadata = append(relayResult.Reply.Metadata, erroredProvidersMD)
		}

		nodeErrors := relayProcessor.NodeErrors()
		if len(nodeErrors) > 0 {
			// One buffer for the header: the string concatenation it replaces copied every node
			// error's body once per provider, and the bodies can be whole error replies.
			var nodeErrorHeader strings.Builder
			for _, nodeError := range nodeErrors {
				nodeErrorHeader.WriteString(nodeError.GetProvider())
				nodeErrorHeader.WriteString(": ")
				nodeErrorHeader.Write(nodeError.Reply.Data)
				nodeErrorHeader.WriteByte(',')
			}
			relayResult.Reply.Metadata = append(relayResult.Reply.Metadata,
				pairingtypes.Metadata{
					Name:  common.NODE_ERRORS_PROVIDERS_HEADER_NAME,
					Value: nodeErrorHeader.String(),
				})
		}

		relayResult.Reply.Metadata = append(relayResult.Reply.Metadata, pairingtypes.Metadata{
			Name:  common.SMART_ROUTER_VERSION_HEADER_NAME,
			Value: version.Version,
		})
	}

	relayResult.Reply.Metadata = append(relayResult.Reply.Metadata, metadataReply...)
	return pendingProviders
}

func (rpcss *RPCSmartRouterServer) IsHealthy() bool {
	return rpcss.relaysMonitor.IsHealthy()
}

func (rpcss *RPCSmartRouterServer) IsInitialized() bool {
	if rpcss == nil {
		return false
	}

	return rpcss.initialized.Load()
}

// dedupSortedStrings returns a sorted, deduplicated copy of the input slice.
func dedupSortedStrings(s []string) []string {
	if len(s) == 0 {
		return s
	}
	sort.Strings(s)
	out := s[:1]
	for _, v := range s[1:] {
		if v != out[len(out)-1] {
			out = append(out, v)
		}
	}
	return out
}

// updateProtocolMessageIfNeededWithNewEarliestData rebuilds the protocol message once a cache
// reply has named the height of a requested hash, so the archive rule can be applied to it. The
// branch cannot open today: earliestBlockHashRequested is folded from the reply's
// BlocksHashesToHeights, and the router writes no block-hash→height mappings (MAG-3807), so it
// is NOT_APPLICABLE on every request. Kept for MAG-3892, which needs the rebuild once a writer
// exists.
func (rpcss *RPCSmartRouterServer) updateProtocolMessageIfNeededWithNewEarliestData(
	ctx context.Context,
	relayState *relaycore.RelayState,
	protocolMessage chainlib.ProtocolMessage,
	earliestBlockHashRequested int64,
	addon string,
) chainlib.ProtocolMessage {
	if !relayState.GetIsEarliestUsed() && earliestBlockHashRequested != spectypes.NOT_APPLICABLE {
		// A cache reply carried a height for a requested hash: rebuild the protocol message with
		// the earliest block parsed, and update the extension rules with it as it might be archive.
		// Setting earliest used to attempt this only once.
		relayState.SetIsEarliestUsed()
		relayRequestData := protocolMessage.RelayPrivateData()
		userData := protocolMessage.GetUserData()
		// Preserve the client's directive headers (e.g. router-extension, force-cache-refresh) across
		// the re-parse. Passing nil drops them, which on the archive/earliest-block path would make
		// the rebuilt message's cache key disagree with the original message's key (and silently
		// discards the directive the client sent).
		directiveMetadata := metadataFromDirectiveHeaders(protocolMessage.GetDirectiveHeaders())
		newProtocolMessage, err := rpcss.ParseRelay(ctx, relayRequestData.ApiUrl, string(relayRequestData.Data), relayRequestData.ConnectionType, userData.DappId, userData.ClientIp, directiveMetadata)
		if err != nil {
			utils.FormatError("failed copying protocol message in sendRelayToEndpoint", err)
			return protocolMessage
		}

		newProtocolMessage.UpdateEarliestAndValidateExtensionRules(rpcss.chainParser.ExtensionsParser(), earliestBlockHashRequested, addon, relayRequestData.SeenBlock)
		relayState.SetProtocolMessage(newProtocolMessage)
		return newProtocolMessage
	}
	return protocolMessage
}

// metadataFromDirectiveHeaders rebuilds relay metadata entries from already-parsed directive
// headers, so they can be re-fed through ParseRelay (which re-splits metadata into directives).
// Used to carry directives across a re-parse without losing them.
func metadataFromDirectiveHeaders(directiveHeaders map[string]string) []pairingtypes.Metadata {
	if len(directiveHeaders) == 0 {
		return nil
	}
	metadata := make([]pairingtypes.Metadata, 0, len(directiveHeaders))
	for name, value := range directiveHeaders {
		metadata = append(metadata, pairingtypes.Metadata{Name: name, Value: value})
	}
	return metadata
}

// directRelayTransport resolves which registry transport a direct-RPC connection speaks, so an
// error can be classified with the same Tier-2 matchers the sender would have used.
//
// Shared by the two disable sites in relayInnerDirect. It used to be inlined at the first of them
// only, which is how the second site ended up deciding a reason from the raw HTTP status instead —
// splitting one upstream 5xx incident into two disable reasons by api-interface.
func (rpcss *RPCSmartRouterServer) directRelayTransport(directConnection routersession.DirectRPCConnection) common.TransportType {
	switch directConnection.GetProtocol() {
	case routersession.DirectRPCProtocolGRPC:
		return common.TransportGRPC
	case routersession.DirectRPCProtocolHTTP, routersession.DirectRPCProtocolHTTPS:
		// HTTP could be JSON-RPC, REST or GraphQL — use the endpoint's API interface
		if common.ApiInterfaceToTransport(rpcss.listenEndpoint.ApiInterface) == common.TransportREST {
			return common.TransportREST
		}
	}
	return common.TransportJsonRPC
}

// directRelayChainFamily resolves the chain family for Tier 2 matchers, or ChainFamily(-1) when the
// chain is not one the registry knows.
func (rpcss *RPCSmartRouterServer) directRelayChainFamily() common.ChainFamily {
	if family, ok := common.GetChainFamily(rpcss.listenEndpoint.ChainID); ok {
		return family
	}
	return common.ChainFamily(-1)
}

// directRelayChainScope is the listener's chain as the classifier reads its JSON-RPC replies: its
// family, and whether it serves EVM JSON-RPC (common.ChainScopeOf), as the sender reads them.
func (rpcss *RPCSmartRouterServer) directRelayChainScope() common.ChainScope {
	return common.ChainScopeOf(rpcss.listenEndpoint.ChainID)
}

// classifyHTTPStatus decides endpoint health for a bare HTTP status. classified is the registry's
// verdict for that status, the same one the disable reason is named from, and it decides here too,
// as it does for every other health decision. Two places where the registry disagrees with the
// status rule this function used to be are held as overrides, pending the owners' decision
// (MAG-4278 item 4):
//   - a 4xx other than 429 never marks the endpoint unhealthy here. The registry blames a 408
//     (NODE_SERVICE_UNAVAILABLE) and every 4xx it has no row for (UNKNOWN_ERROR).
//   - a 501 marks it unhealthy here, where the registry reads NODE_UNIMPLEMENTED, a capability
//     answer. Both callers turn a 501 away before asking.
//
// For every other status the registry already gives the rule's answer: a 5xx is unhealthy and
// backed off, a 429 backed off only (TestClassifyHTTPStatus_GivesTheStatusRulesAnswerForEveryStatus).
func classifyHTTPStatus(code int, classified *common.RouterError) (shouldMarkUnhealthy, needsBackoff bool) {
	switch {
	case code == http.StatusNotImplemented:
		return true, true
	case code < http.StatusInternalServerError && code != http.StatusTooManyRequests:
		return false, false
	}
	return classifyEndpointHealth(classified, false)
}

// relayHoldoffOverride, when set, replaces the process-wide rate-limit hold-off registry
// (docs/RATE-LIMIT-HOLDOFF.md) on the hot path. It is a package variable rather than a server
// field so tests can swap in a clock-pinned registry and restore it, and it is atomic because a
// relay can outlive the call that started it: a stateful broadcast's other delivery keeps running
// for up to statefulDeliveryLinger after the answer (MAG-4032) and records its outcome here while
// the next test may already be swapping the registry. As a plain variable, that swap was a data
// race the race detector reported on pull requests that never touched this code.
var relayHoldoffOverride atomic.Pointer[holdoff.Registry]

// relayHoldoff is the hot path's handle on the rate-limit hold-off registry: a test's override
// when one is set, the process-wide registry otherwise.
func relayHoldoff() *holdoff.Registry {
	if registry := relayHoldoffOverride.Load(); registry != nil {
		return registry
	}
	return holdoff.Shared
}

// holdoffProviderKey is the hold-off registry key of a provider on this server's chain and
// api-interface (holdoff.ProviderKey), the key relay selection reads.
func (rpcss *RPCSmartRouterServer) holdoffProviderKey(provider string) string {
	if rpcss.listenEndpoint == nil {
		return holdoff.ProviderKey("", "", provider)
	}
	return holdoff.ProviderKey(rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface, provider)
}

// isRateLimitedRelayOutcome reports whether the relay attempt was refused for rate, in
// any shape it arrives: a typed HTTP 429 error, a 2xx-body / gRPC classification that set
// IsRateLimited, or the transport's own rate refusal, a server's HTTP/2 ENHANCE_YOUR_CALM, which
// has neither: it ends the attempt as a transport error the connection rows read as a rate limit
// (common.DetectConnectionError, MAG-5487).
func isRateLimitedRelayOutcome(err error, relayResult *common.RelayResult) bool {
	if relayResult != nil && relayResult.IsRateLimited {
		return true
	}
	return common.RefusedForRate(err)
}

// isDataScopeRelayOutcome reports an answer that the endpoint does not hold the requested data
// (SubCategoryDataScope: block not found, pruned state, unknown transaction): a node error the
// availability gate already keeps off the failure path, such as one inside a 2xx. A JSON-RPC 5xx
// whose body is data scope arrives in that shape too: the dispatcher reads the answer inside it
// (answerInsideStatusError), with no error, before it asks. Any other 5xx stays a failure.
func isDataScopeRelayOutcome(err error, relayResult *common.RelayResult) bool {
	return relayResult != nil && relayResult.IsNodeError && relayResult.IsDataScope &&
		!shouldFailSessionForResult(err, relayResult)
}

// isUnscoredRelayOutcome reports a node error whose verdict leaves the provider's score untouched
// (common.UnscoredReply: an unknown reply, a refusal, a well-formed request the node turned down)
// and that the availability gate does not already count as a failure.
func isUnscoredRelayOutcome(err error, relayResult *common.RelayResult) bool {
	return relayResult != nil && relayResult.IsNodeError && relayResult.Unscored != common.ScoredAsBefore &&
		!shouldFailSessionForResult(err, relayResult)
}

// httpStatusRelayError is the error relayInnerDirect fails a relay with when the upstream
// answered a >=500/429 status. It carries the upstream's answer (status, body, Content-Type,
// Content-Encoding) so the client can be given it as is when the relay fails (MAG-4481, MAG-6466);
// Error() is one canonical text per status, so the classification is the same as for the plain
// "HTTP <code>" this used to be. A 429 unwraps to the typed sentinel with the upstream's
// Retry-After attached, so errors.Is(err, common.StatusCodeError429) and common.RetryAfterFrom read
// the same on the relay path as on every other transport.
func httpStatusRelayError(statusCode int, reply *pairingtypes.RelayReply) error {
	return httpStatusRelayErrorDecodedFrom(statusCode, reply, "")
}

// httpStatusRelayErrorDecodedFrom is httpStatusRelayError for a reply its sender decoded from the
// Content-Encoding decodedFrom names (common.RelayResult.UpstreamContentEncoding): the reply no
// longer names it, and the error keeps it for the log.
func httpStatusRelayErrorDecodedFrom(statusCode int, reply *pairingtypes.RelayReply, decodedFrom string) error {
	header := http.Header{}
	if reply != nil {
		for _, md := range reply.Metadata {
			header.Add(md.Name, md.Value)
		}
	}
	httpErr := routersession.NewHTTPStatusError(statusCode, "", header, reply.GetData())
	if httpErr.ContentEncoding == "" {
		httpErr.ContentEncoding = decodedFrom
	}
	return httpErr
}

// identifiedNodeError reports whether a reply carries router-identified-node-error: the header says
// the node answered with an error, so it is set only when the reply shows that. On JSON-RPC and
// Tendermint RPC a node always answers in JSON-RPC, so a body that is not a JSON-RPC reply (a
// gateway's 401, 403 or 404 page, an empty body) is not the node's answer: it is forwarded as is,
// without the header (MAG-5072, Omer 12 Nov), as a refused 429 already is (MAG-3030). A batch the
// sender read element by element (common.RelayResult.BatchReading: its count and ids are the
// batch's) is the node's answer to the batch, and carries the header when it is a node error, also
// when an element holds neither result nor error: the rulebook's header table puts it "on a
// composite, when any element is not C1" (Part I; Avi 2026-12-15, 956-6 J2), and MAG-5072's check
// that every element is a JSON-RPC reply is for a body that may not be the node's. So does a read
// batch's 2xx reply that is not the batch's shape (common.RelayResult.UnpairedReply, 956-8): a JSON
// array the node sent, served as its reply when no provider answers, whatever its elements hold
// ([], a short array, an element with neither result nor error). An error a
// node reports inside a JSON-RPC result (a Tendermint broadcast's response code, XRPL's engine
// result) is still its answer and keeps the header. An abci_query whose response code is not 0 is
// an answer (C1, MAG-5248 item 10) and goes without it. On REST (MAG-5254 item 10) the header goes only on a reply
// whose body is a JSON error document, an object or an array, the shape every REST node writes its
// errors in, and never on a 401, 402 or 403: those are the provider refusing the router, not the node
// answering the request (a 429 is never a node error). An HTML page, plain text or an empty body is
// forwarded without it. The body read is the one the client gets: a read's 5xx the relay failed by
// its status (a 502, a 504, a 5xx no row names) goes back as the upstream's own body, from the failed
// relay's client-facing verdict and not from a reply. A write's goes back as the router's own
// unclear-write reply (withUnclearWriteStatus), which is no node's answer.
//
// On every interface, a vendor's 401, 402, 403 or 429 never carries it, whatever the body holds: the
// gateway speaking, not the node (rulebook Part I, the header table: "Never on a vendor's 429, 401,
// 402 or 403 [...]: one rule on every interface (Omer, 16 Nov; Part IV decision 2 and J-D2)"). That
// ruling replaces MAG-5072's, which kept the header on a node's JSON-RPC error under one of them.
// A gRPC status is 0 to 16 and never one of these.
func identifiedNodeError(protocolMessage chainlib.ProtocolMessage, relayResult *common.RelayResult) bool {
	// A batch the sender did not file as a node error, though an element is not an answer (a success
	// masked it, or a write batch's accepted send made the batch an answer), is not retried (Part I
	// R-O); it still carries the header ("on a composite, when any element is not C1"), so the failed
	// element shows wherever the header is read (MAG-5061 item 3; markFailedBatchElement).
	if relayResult == nil || (!relayResult.IsNodeError && !relayResult.HasFailedBatchElement) {
		return false
	}
	if common.RESTStatusRefusesRouter(relayResult.StatusCode) || relayResult.StatusCode == http.StatusTooManyRequests {
		return false
	}
	if protocolMessage == nil || protocolMessage.GetApiCollection() == nil {
		return true
	}
	switch protocolMessage.GetApiCollection().CollectionData.ApiInterface {
	case spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC:
		return relayResult.BatchReading != nil || relayResult.UnpairedReply != nil ||
			rpcInterfaceMessages.IsJsonrpcReply(relayResult.GetReply().GetData())
	case spectypes.APIInterfaceRest:
		body := relayResult.GetReply().GetData()
		if cf := relayResult.GetClientFacing(); cf != nil && cf.UpstreamStatus != 0 {
			if restMessage, ok := protocolMessage.GetRPCMessage().(*rpcInterfaceMessages.RestMessage); ok && restMessage.IsRead() {
				body = cf.UpstreamBody
			}
		}
		return isJSONErrorDocument(body)
	}
	return true
}

// isJSONErrorDocument reports whether a REST reply's body is a JSON object or array: an error
// document a node wrote, and not a gateway's page, text or nothing.
func isJSONErrorDocument(body []byte) bool {
	trimmed := bytes.TrimSpace(bytes.TrimPrefix(bytes.TrimSpace(body), []byte("\xef\xbb\xbf")))
	return len(trimmed) > 0 && (trimmed[0] == '{' || trimmed[0] == '[') && json.Valid(trimmed)
}

// redactNodeReply withholds the secrets in a node's error reply (utils.RedactSecrets). A reply
// that holds none is left as it is.
func redactNodeReply(reply *pairingtypes.RelayReply) {
	if reply != nil {
		reply.Data = utils.RedactSecretsBytes(reply.Data)
	}
}

// isRefusedGRPCBroadcast reports whether a node error's reply is a Cosmos BroadcastTx refusing the
// transaction under gRPC OK (MAG-5323), read by the method and the status its sender read it by
// (GrpcMessage.CheckResponseError). It is not redacted: the reply is the node's own protobuf
// message, whose strings are framed by their lengths, so rewriting one breaks the message and the
// client cannot read the refusal at all. A failed gRPC status's reply is the router's JSON, which
// is. The exemption is keyed on the refusal, not on "the body is not JSON", so a node error that
// carries a node's own bytes any other way is redacted rather than let through.
func isRefusedGRPCBroadcast(connection routersession.DirectRPCConnection, chainMessage chainlib.ChainMessage, result *common.RelayResult) bool {
	if connection == nil || connection.GetProtocol() != routersession.DirectRPCProtocolGRPC || result.StatusCode != http.StatusOK {
		return false
	}
	grpcMessage, ok := chainMessage.GetRPCMessage().(*rpcInterfaceMessages.GrpcMessage)
	return ok && strings.TrimPrefix(grpcMessage.Path, "/") == cosmosGRPCBroadcastMethod
}
