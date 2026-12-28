// Package rpcsmartrouter provides the RPC routing solution for the Smart Router.
//
// # Architecture Overview
//
// The smart router routes RPC requests to statically configured provider endpoints.
//
//   - Uses pre-configured static providers from configuration files
//   - Provider selection based on configured weights (static providers get 10x multiplier)
//   - Direct RPC connections to provider nodes
//
// # Provider Selection
//
// Static providers are configured in YAML files and automatically receive a 10x weight
// multiplier. This ensures static providers are preferred in routing decisions.
// See StaticProviderDummyCoin for implementation details.
package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"net/http"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	cachecore "github.com/magma-Devs/smart-router/ecosystem/cache/core"
	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointstate"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/performance"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/protocol/staticspec"
	"github.com/magma-Devs/smart-router/protocol/tracing"
	epochstoragetypes "github.com/magma-Devs/smart-router/types/epoch"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	scoreutils "github.com/magma-Devs/smart-router/utils/score"
	"github.com/magma-Devs/smart-router/version"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	DefaultRPCSmartRouterFileName = "rpcsmartrouter.yml"
	DebugRelaysFlagName           = "debug-relays"
	DebugProbesFlagName           = "debug-probes"

	// appName names the binary's dot-directory under $HOME.
	appName = "smart-router"
	// defaultNodeHome is the last of the config search paths (~/.smart-router).
	defaultNodeHome = "$HOME/." + appName
)

var (
	Yaml_config_properties         = []string{"network-address", "chain-id", "api-interface"}
	RelaysHealthEnableFlagDefault  = true
	RelayHealthIntervalFlagDefault = 5 * time.Minute
	// Probe cadence while a chain is unhealthy. A pod whose /readyz is 503 is out
	// of the Service, so recovery is only ever discovered by the crafted-relay
	// probe — at the healthy cadence that is up to 5 minutes of refusing traffic
	// the chain can already serve. 15s bounds recovery detection tightly while
	// costing probes only on chains that are actually down.
	RelayHealthUnhealthyIntervalFlagDefault = 15 * time.Second

	// StaticProviderDummyStake is used for stake-based provider selection weighting.
	// For static providers that do NOT specify an explicit stake, we keep this at 0 so CalcWeightsByStake
	// can apply the legacy "static provider boost" behavior (see routersession package).
	StaticProviderDummyStake = int64(0)
)

// staticPolicy is a simple implementation of chainlib.PolicyInf
// used to configure the chain parser with allowed extensions and addons
// derived from static provider configurations.
type staticPolicy struct {
	addons       []string
	extensions   []string
	apiInterface string
}

func (p staticPolicy) GetSupportedAddons(string) ([]string, error) {
	return p.addons, nil
}

func (p staticPolicy) GetSupportedExtensions(string) ([]epochstoragetypes.EndpointService, error) {
	services := make([]epochstoragetypes.EndpointService, 0, len(p.extensions))
	for _, ext := range p.extensions {
		services = append(services, epochstoragetypes.EndpointService{
			Extension:    ext,
			ApiInterface: p.apiInterface,
		})
	}
	return services, nil
}

type strategyValue struct {
	provideroptimizer.Strategy
}

var strategyNames = []string{
	"balanced",
	"latency",
	"sync-freshness",
	"cost",
	"privacy",
	"accuracy",
	"distributed",
}

var strategyFlag strategyValue = strategyValue{Strategy: provideroptimizer.StrategyBalanced}

func (s *strategyValue) String() string {
	return strategyNames[int(s.Strategy)]
}

func (s *strategyValue) Set(str string) error {
	for i, name := range strategyNames {
		if strings.EqualFold(str, name) {
			s.Strategy = provideroptimizer.Strategy(i)
			return nil
		}
	}
	return fmt.Errorf("invalid strategy: %s", str)
}

func (s *strategyValue) Type() string {
	return "string"
}

// newUsageSinkFromOptions builds the UsageEventSink for the run. Returns a
// NoopUsageSink (inlinable no-op on every Emit) when usage-otel-enabled is
// false or the OTel sink fails to construct, so the relay/QoS hot paths never
// pay for telemetry that isn't configured.
func newUsageSinkFromOptions(options *rpcSmartRouterStartOptions) metrics.UsageEventSink {
	a := options.analyticsServerAddresses
	if !a.UsageOTelEnabled {
		return metrics.NoopUsageSink{}
	}
	if otelSink := metrics.NewOTelUsageSink(metrics.OTelUsageSinkConfig{
		Endpoint:          a.UsageOTelEndpoint,
		Insecure:          a.UsageOTelInsecure,
		QueueSize:         a.UsageOTelQueueSize,
		BatchSize:         a.UsageOTelBatchSize,
		FlushInterval:     a.UsageOTelFlushInterval,
		ExportTimeout:     a.UsageOTelExportTimeout,
		ServiceName:       a.UsageOTelServiceName,
		ServiceInstanceID: a.UsageOTelInstanceID,
	}); otelSink != nil {
		return otelSink
	}
	utils.FormatWarning("usage-otel-enabled but OTel sink failed to construct; falling back to no-op sink", nil)
	return metrics.NoopUsageSink{}
}

type AnalyticsServerAddresses struct {
	MetricsListenAddress string
	// AdditionalCacheMetrics is --additional-cache-metrics: the metrics manager registers the
	// cache decision families and counts every reason a reply was not written, and each listener
	// records the cache step of its requests for them and for relay_end's cache object.
	AdditionalCacheMetrics bool
	// Usage telemetry (OTel). Off by default via UsageOTelEnabled=false.
	UsageOTelEnabled       bool
	UsageOTelEndpoint      string
	UsageOTelInsecure      bool
	UsageOTelQueueSize     int
	UsageOTelBatchSize     int
	UsageOTelFlushInterval time.Duration
	UsageOTelExportTimeout time.Duration
	UsageOTelServiceName   string
	UsageOTelInstanceID    string
}

// analyticsServerAddressesFrom reads the metrics and usage-telemetry settings the command was
// started with.
func analyticsServerAddressesFrom(v *viper.Viper) AnalyticsServerAddresses {
	return AnalyticsServerAddresses{
		MetricsListenAddress:   v.GetString(metrics.MetricsListenFlagName),
		AdditionalCacheMetrics: v.GetBool(common.AdditionalCacheMetricsFlagName),
		UsageOTelEnabled:       v.GetBool(metrics.UsageOTelEnabledFlagName),
		UsageOTelEndpoint:      v.GetString(metrics.UsageOTelEndpointFlagName),
		UsageOTelInsecure:      v.GetBool(metrics.UsageOTelInsecureFlagName),
		UsageOTelQueueSize:     v.GetInt(metrics.UsageOTelQueueSizeFlagName),
		UsageOTelBatchSize:     v.GetInt(metrics.UsageOTelBatchSizeFlagName),
		UsageOTelFlushInterval: v.GetDuration(metrics.UsageOTelFlushIntervalFlagName),
		UsageOTelExportTimeout: v.GetDuration(metrics.UsageOTelExportTimeoutFlagName),
		UsageOTelServiceName:   v.GetString(metrics.UsageOTelServiceNameFlagName),
		UsageOTelInstanceID:    v.GetString(metrics.UsageOTelInstanceIDFlagName),
	}
}

type RPCSmartRouter struct {
	// Smart router doesn't need blockchain state tracking
	epochTimer             *common.EpochTimer
	mu                     sync.Mutex                                            // protects the maps below during parallel endpoint setup and retry
	sessionManagers        map[string]*routersession.SessionManager              // key: chainID-apiInterface
	providerSessions       map[string]map[uint64]*routersession.ProviderSessions // key: chainID-apiInterface
	backupProviderSessions map[string]map[uint64]*routersession.ProviderSessions // key: chainID-apiInterface

	// failedStaticProviders holds providers that failed verification at startup,
	// keyed by sessionManagerKey (chainID-apiInterface). The retry loop reads this
	// to periodically re-validate and re-register recovered providers.
	failedStaticProviders map[string][]*routersession.RPCStaticProviderEndpoint

	// failedBackupProviders is the backup-tier counterpart. Backups used to recover
	// only on the 15m epoch reverification, five times slower than the static tier's
	// retry loop. That gap did not matter while a chain could never boot on backups
	// alone; since MAG-2525 it can, so a failed backup may be the only thing standing
	// between the chain and serving traffic.
	failedBackupProviders map[string][]*routersession.RPCStaticProviderEndpoint

	// Server references for per-endpoint ChainTracker cleanup on epoch updates
	rpcServers map[string]*RPCSmartRouterServer // key: chainID-apiInterface

	// relayErrors is the router's own count of node and protocol errors, shared by every endpoint
	// server and read by GET /debug/relay-errors (MAG-4718). Kept whether or not metrics are on.
	relayErrors *relaycore.RelayErrorTally

	// smartRouterMetricsManager is held here, not just passed down, because the
	// serving-tier gauge has to be republished from every path that mutates the
	// session maps — including epoch rotation, the periodic full pass and the retry
	// loop, which run long after CreateSmartRouterEndpoint has returned. Nil when
	// metrics are disabled.
	smartRouterMetricsManager *metrics.SmartRouterMetricsManager

	// reverifyInputs holds immutable configured lists plus the verdict/retry state
	// guarded by rpsr.mu. The periodic full pass and failing-check retries share it;
	// epoch rotation does no provider verification.
	reverifyInputs map[string]*chainReverifyInputs // key: chainID-apiInterface
	// checkRefusalSinks is each listener's way from its verification passes to its refusal path
	// (check_refusals.go, MAG-6269): key chainID-apiInterface, value *checkRefusalSink. A sync.Map,
	// so a pass that runs under mu or outside it reads it alike.
	checkRefusalSinks sync.Map

	// usageSink is the OTel usage emitter (or NoopUsageSink when telemetry is
	// off). It must outlive Start() — Start returns once endpoints are wired,
	// but the router keeps serving until ctx is cancelled — so Close() is
	// deferred to Stop()'s drain phase, not to Start(). Closing it in Start
	// would shut the BatchProcessor down while relays are still emitting.
	usageSink metrics.UsageEventSink

	// cacheBackend is the cache-be client handed to Start (typed-nil *Cache
	// when --cache-be is unset). Held here so Stop can Close it after the
	// client-facing drain — late async populator writes then fail fast
	// instead of holding a connection open past shutdown.
	cacheBackend performance.CacheBackend
}

type rpcSmartRouterStartOptions struct {
	rpcEndpoints             []*routersession.RPCEndpoint
	cache                    performance.CacheBackend
	secondaryCache           performance.CacheReader // optional read-only fallback tier (docs/SECONDARY-CACHE.md); nil when unconfigured
	secondaryCacheTimeout    time.Duration
	cacheMaxEntryBytes       int64 // largest reply body written to the cache; 0 = no cap
	strategy                 provideroptimizer.Strategy
	analyticsServerAddresses AnalyticsServerAddresses
	cmdFlags                 common.CmdFlags
	stateShare               bool
	staticProvidersList      []*routersession.RPCStaticProviderEndpoint // define static providers as primary providers
	backupProvidersList      []*routersession.RPCStaticProviderEndpoint // define backup providers as emergency fallback when no providers available
	// configuredProviderNames is every provider name in the config as written, before a gRPC node
	// url is refused for its config (refuseGRPCConfigs); nil reads the two lists above.
	configuredProviderNames []string
	upstreamSelectorConfig  provideroptimizer.UpstreamSelectorConfig
	// bootBarrier holds every endpoint at its configuration check until all have passed theirs, so one
	// refused configuration stops the router before any endpoint binds (MAG-3604; see
	// cross_validation_boot.go). Set by Start; nil when an endpoint is created on its own, in which case
	// the check still runs and the endpoint waits for nobody.
	bootBarrier *bootConfigBarrier
	// specCatalog is the specs every endpoint loads from, loaded once by Start when it is not given
	// one (MAG-5601). Nil when an endpoint is created on its own: it then loads its own from cmdFlags.
	specCatalog *staticspec.SpecCatalog
	// specsLoaded is called once by Start as soon as the specs have loaded, or failed to (nil then),
	// before any endpoint is created. The command writes config_effective in it. It runs after the
	// metrics listener binds, so /livez answers while a remote --use-static-spec source is fetched.
	specsLoaded func(*staticspec.SpecCatalog)
}

// loadSpecCatalog loads the specs every endpoint reads (staticspec.LoadSpecCatalog). Start and an
// endpoint created on its own call it through this variable, which a test replaces to count the
// loads.
var loadSpecCatalog = staticspec.LoadSpecCatalog

// Start sets up the RPCSmartRouter and all its processes, then returns once
// every endpoint is ready for traffic. Internal goroutines (chain listeners,
// the debug HTTP server, the WS subscription managers, etc.) are bound to the
// passed-in ctx — they run until the caller cancels it. The caller is expected
// to wait on <-ctx.Done() and then call Stop(gracePeriod) to drain in-flight
// requests gracefully before the process exits.
func (rpsr *RPCSmartRouter) Start(ctx context.Context, options *rpcSmartRouterStartOptions) (err error) {
	if common.IsTestMode(ctx) {
		testModeWarn("RPCSmartRouter running tests")
	}

	// Initialize session managers and provider sessions maps for epoch timer callbacks
	rpsr.sessionManagers = make(map[string]*routersession.SessionManager)
	rpsr.providerSessions = make(map[string]map[uint64]*routersession.ProviderSessions)
	rpsr.backupProviderSessions = make(map[string]map[uint64]*routersession.ProviderSessions)
	rpsr.failedStaticProviders = make(map[string][]*routersession.RPCStaticProviderEndpoint)
	rpsr.failedBackupProviders = make(map[string][]*routersession.RPCStaticProviderEndpoint)
	rpsr.rpcServers = make(map[string]*RPCSmartRouterServer)
	rpsr.relayErrors = relaycore.NewRelayErrorTally()
	rpsr.cacheBackend = options.cache
	rpsr.reverifyInputs = make(map[string]*chainReverifyInputs)

	// RPCSmartRouter always runs in standalone mode with time-based epochs
	epochDuration := options.cmdFlags.EpochDuration
	if epochDuration == 0 {
		epochDuration = common.StandaloneEpochDuration // 15 minutes default for standalone
	}

	rpsr.epochTimer = common.NewEpochTimer(epochDuration)
	currentEpoch := rpsr.epochTimer.GetCurrentEpoch()
	timeUntilNext := rpsr.epochTimer.GetTimeUntilNextEpoch()

	utils.FormatInfo("RPCSmartRouter: using time-based epochs (standalone mode)",
		utils.LogAttr("epochDuration", epochDuration),
		utils.LogAttr("currentEpoch", currentEpoch),
		utils.LogAttr("timeUntilNextEpoch", timeUntilNext),
		utils.LogAttr("nextEpochTime", time.Now().Add(timeUntilNext).Format("15:04:05 MST")),
	)

	metrics.InitErrorMetrics()
	metrics.InitSpecRowsMetrics()

	// Smart router doesn't need consumer address from blockchain
	// Using a static identifier for metrics and logging
	smartRouterIdentifier := "smart-router-" + strconv.FormatUint(rand.Uint64(), 10)

	// usageSink is the single fan-out for both relay_usage and optimizer_qos
	// events. With --usage-otel-enabled=false (default) it's a NoopUsageSink:
	// every Emit / EmitOptimizerQoS is an inlinable no-op, so the relay and
	// QoS paths pay nothing. Flip the flag on to ship OTLP/HTTP logs to a
	// local collector. It's stored on the struct (not deferred here) because
	// Start returns once endpoints are wired while the router keeps serving;
	// Stop() closes it so the BatchProcessor drains on real shutdown.
	usageSink := newUsageSinkFromOptions(options)
	rpsr.usageSink = usageSink

	// Always collect optimizer QoS reports so the rpc_optimizer_selection_score
	// metric is exposed on /metrics regardless of OTel. Each sampling tick also
	// fires the reports at usageSink (Noop when OTel is off).
	smartRouterOptimizerQoSClient := metrics.NewOptimizerQoSClient(smartRouterIdentifier, usageSink)
	smartRouterOptimizerQoSClient.StartOptimizersQoSReportsCollecting(ctx, metrics.OptimizerQosServerSamplingInterval)
	// SmartRouterMetricsManager is the single metrics owner for the smart router.
	// It serves its own HTTP endpoint and implements MetricsManagerInf so it
	// can be passed to RPCLogs, SessionManager, etc. — the interface
	// decouples those consumers from the concrete metrics sink.
	smartRouterMetricsManager := metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{
		NetworkAddress:         options.analyticsServerAddresses.MetricsListenAddress,
		OptimizerQoSClient:     smartRouterOptimizerQoSClient,
		AdditionalCacheMetrics: options.analyticsServerAddresses.AdditionalCacheMetrics,
	})

	rpsr.smartRouterMetricsManager = smartRouterMetricsManager

	rpcSmartRouterMetrics, err := metrics.NewRPCLogs(smartRouterMetricsManager, usageSink, smartRouterOptimizerQoSClient)
	if err != nil {
		utils.FormatFatal("failed creating RPCSmartRouter logs", err)
	}

	smartRouterMetricsManager.SetVersion(version.Version)
	smartRouterMetricsManager.StartSelectionStatsUpdater(ctx, metrics.OptimizerQosServerSamplingInterval)

	// we want one provider optimizer per chain so we will store them for reuse across rpcEndpoints
	chainMutexes := map[string]*sync.Mutex{}
	for _, endpoint := range options.rpcEndpoints {
		chainMutexes[endpoint.ChainID] = &sync.Mutex{} // create a mutex per chain for shared resources
	}

	optimizers := &common.SafeSyncMap[string, *provideroptimizer.ProviderOptimizer]{}

	// The specs every endpoint loads from, once for the process (MAG-5601): the bundle, with the
	// --use-static-spec sources over it, or the bundle alone when they fail. Loaded here, after the
	// metrics listener binds above, so /livez answers while a remote source is fetched. specsLoaded
	// (the command's config_effective) gets them, or nil when they fail, before the error returns.
	var specErr error
	if options.specCatalog == nil {
		options.specCatalog, specErr = loadSpecCatalog(ctx, options.cmdFlags.BundledSpecDir, options.cmdFlags.StaticSpecPaths, options.cmdFlags.GitHubToken, options.cmdFlags.GitLabToken)
	}
	if options.specsLoaded != nil {
		options.specsLoaded(options.specCatalog)
	}
	if specErr != nil {
		return utils.FormatError("failed loading specs", specErr)
	}
	publishSpecSource(smartRouterMetricsManager, options.specCatalog)
	publishBuildInfo(smartRouterMetricsManager, options.specCatalog)

	var wg sync.WaitGroup
	parallelJobs := len(options.rpcEndpoints)
	wg.Add(parallelJobs)

	errCh := make(chan error, parallelJobs)
	// Every endpoint boots in its own goroutine below with no concurrency limit, which is what lets them
	// all meet at the configuration barrier (see cross_validation_boot.go).
	options.bootBarrier = newBootConfigBarrier(parallelJobs)

	utils.FormatInfo("RPCSmartRouter identifier: " + smartRouterIdentifier)

	relaysMonitorAggregator := metrics.NewRelaysMonitorAggregator(options.cmdFlags.RelaysHealthIntervalFlag, smartRouterMetricsManager)
	for _, rpcEndpoint := range options.rpcEndpoints {
		go func(rpcEndpoint *routersession.RPCEndpoint) error {
			defer wg.Done()
			err := rpsr.CreateSmartRouterEndpoint(ctx, rpcEndpoint, errCh,
				optimizers, chainMutexes,
				options, smartRouterIdentifier, rpcSmartRouterMetrics, smartRouterOptimizerQoSClient,
				smartRouterMetricsManager, relaysMonitorAggregator)
			return err
		}(rpcEndpoint)
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		return err
	}

	// Start epoch timer after all endpoints are set up
	// Register ONE global epoch callback that updates ALL session managers
	// This prevents multiple UpdateAllProviders calls with the same epoch to the same session manager.
	// Capture ctx in the closure rather than stashing it on rpsr (storing context.Context in a struct is
	// idiomatically discouraged); the EpochTimer's callback signature is fixed at func(uint64).
	//
	// Boot may span a boundary. Each chain rotates only if the callback is
	// newer than its own installed pairing, including on the initial callback.
	rpsr.epochTimer.RegisterCallback(func(epoch uint64) {
		rpsr.updateEpoch(ctx, epoch)
	})

	// Start the epoch timer
	rpsr.epochTimer.Start(ctx)
	rpsr.startReverification(ctx, smartRouterIdentifier)

	relaysMonitorAggregator.StartMonitoring(ctx)

	// Start optional debug HTTP server for integration tests.
	// Only starts when --debug-address flag is provided. Off by default.
	if options.cmdFlags.DebugAddress != "" {
		enableDebugRecorders()
		var currentOffsetNano atomic.Int64
		debugMux := buildDebugMux(debugMuxDeps{
			optimizers: optimizers,
			offsetNano: &currentOffsetNano,
			router:     rpsr,
			cache:      options.cache,
			qosClient:  smartRouterOptimizerQoSClient,
			// TTL lifetimes are NOT read here. The expiration flags are registered on
			// the cache-server cobra command and never on the router's, so
			// viper.GetDuration returns zero on every deployment; each backend reports
			// the policy it is actually applying instead.
			secondaryCache: options.secondaryCache,
		})
		srv := &http.Server{Addr: options.cmdFlags.DebugAddress, Handler: debugMux}
		// Watcher goroutine: shuts the server down gracefully when ctx is cancelled
		// (i.e. when the caller cancels — typically on SIGINT/SIGTERM via NotifyContext).
		go func() {
			<-ctx.Done()
			srv.Shutdown(context.Background()) //nolint:errcheck
		}()
		go func() {
			utils.FormatInfo("Debug HTTP server started", utils.LogAttr("address", options.cmdFlags.DebugAddress))
			if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				utils.FormatError("Debug HTTP server stopped", err)
			}
		}()
	}

	utils.FormatInfo("RPCSmartRouter done setting up all endpoints, ready for requests")

	return nil
}

// Stop drains the client-facing listeners within shutdownGracePeriod, calls onDrained with what
// router_shutdown reports of the drain, then closes the upstream connections, the cache client and
// the usage sink.
func (rpsr *RPCSmartRouter) Stop(shutdownGracePeriod time.Duration, onDrained func(routerDrain)) {
	utils.FormatInfo("RPCSmartRouter: shutdown signal received, draining",
		utils.LogAttr("gracePeriod", shutdownGracePeriod),
	)

	drain := routerDrain{deadline: shutdownGracePeriod, atStop: rpsr.openWork()}
	drainStart := time.Now()
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), shutdownGracePeriod)
	defer cancelShutdown()

	// Phase 1: drain client-facing layer in parallel.
	// WS goroutines have already started reacting to the cancelled Serve ctx
	// (sending 1001 close frames via ListenToMessages); Shutdown waits for them
	// to drain (via wsWG) and then drains in-flight HTTP via app.ShutdownWithContext.
	var drainWG sync.WaitGroup
	for key, server := range rpsr.rpcServers {
		drainWG.Add(1)
		go func(k string, s *RPCSmartRouterServer) {
			defer drainWG.Done()
			if s.chainListener == nil {
				return
			}
			if err := s.chainListener.Shutdown(shutdownCtx); err != nil {
				utils.FormatWarning("listener shutdown returned error", err, utils.LogAttr("endpoint", k))
			}
		}(key, server)
	}
	drainWG.Wait()
	// Read before Phase 2, which releases every subscription, and before the closes below spend
	// the rest of the deadline.
	drain.duration = time.Since(drainStart)
	drain.completed = shutdownCtx.Err() == nil
	drain.afterDrain = rpsr.openWork()
	onDrained(drain)

	// Phase 2: close upstream connections (provider WS pools, gRPC streaming pools).
	// This must run AFTER Phase 1 so in-flight relays don't lose their pools mid-call.
	for _, server := range rpsr.rpcServers {
		if server.wsSubscriptionManager != nil {
			if dwsm, ok := server.wsSubscriptionManager.(*DirectWSSubscriptionManager); ok {
				dwsm.Close()
			}
		}
		if server.grpcSubscriptionManager != nil {
			server.grpcSubscriptionManager.Stop()
		}
	}

	// Close the cache-be client after the client-facing drain: in-flight relays
	// are done, so the only remaining callers are stray async populator writes,
	// which now fail fast (NotConnectedError) instead of holding a connection
	// open past shutdown. Nil-safe for routers started without a cache.
	if rpsr.cacheBackend != nil {
		if err := rpsr.cacheBackend.Close(); err != nil {
			utils.FormatWarning("cache backend close returned error", err)
		}
	}

	// Phase 3: drain the usage sink last — after every relay has finished, so
	// the BatchProcessor flushes its pending OTLP records (bounded by the
	// export timeout) instead of dropping them. NoopUsageSink.Close is a no-op.
	if rpsr.usageSink != nil {
		rpsr.usageSink.Close()
	}

	utils.FormatInfo("RPCSmartRouter: graceful shutdown complete")
}

// debugMuxDeps bundles the state the debug HTTP handlers reach into. Bundling
// rather than positional args lets us add stores (router-wide caches,
// session managers, etc.) without breaking the existing test fixtures, which
// can leave router=nil and exercise just the optimizer+offset surface.
type debugMuxDeps struct {
	optimizers *common.SafeSyncMap[string, *provideroptimizer.ProviderOptimizer]
	offsetNano *atomic.Int64
	// router is optional. When provided, /debug/reset-all also flushes
	// per-CSM transient failure state and the blocked-providers list.
	router *RPCSmartRouter
	// qosClient is the optional optimizer-QoS sampler. When provided,
	// GET /debug/provider-scores reads the live per-provider quality scores
	// through it (MAG-2707). Without it that endpoint reports the scores as
	// unavailable rather than answering with an empty list.
	qosClient *metrics.OptimizerQoSClient
	// cache is the optional external cache-be client. When non-nil and
	// CacheActive(), /debug/reset-all also flushes the cache-be pod via
	// RelayerCache.FlushCache — without it the in-process Ristretto reset is a
	// lie on any deployment running with --cache-be (MAG-1764). Reached
	// through cacheFlusher rather than the concrete *performance.Cache so
	// tests can inject a fake without standing up a gRPC client.
	cache cacheFlusher
	// secondaryCache is the read-only second tier, for /debug/cache-state only.
	// The primary is NOT duplicated here: it is deps.cache above. Holding it twice
	// let a fixture wire one and leave the other zero, so on the same mux
	// /debug/reset-all would flush a live cache while /debug/cache-state reported
	// no cache configured — two endpoints on one router contradicting each other.
	secondaryCache performance.CacheReader
}

// debugPollNowTimeout caps how long POST /debug/poll-now waits per request (MAG-2649). A single
// poll is already bounded by the tracker's own fetch timeout (max(10s, MinimumTimePerRelayDelay)),
// but a trigger arriving mid-cycle queues behind the in-flight poll first — so the ceiling is
// roughly two fetch timeouts plus slack. Reaching it returns 504 rather than hanging the caller;
// the poll itself, once started, still completes and records — the response simply cannot report
// what it recorded, which is why that case answers Polled=false rather than claiming the poll.
const debugPollNowTimeout = 25 * time.Second

// maxDebugOffsetSeconds caps the forward warp both time-warp endpoints accept to exactly 24 h
// (86 400 s). Upper: +24 h crosses a calendar-day boundary; ResetState() — called automatically
// whenever the offset decreases — purges future-dated ScoreStore entries so real-time samples are
// accepted immediately after reset. Lower: negative offsets are rejected — a backward shift puts
// po.now() in the past, so existing ScoreStore entries (from real/forward time) are newer than the
// new sampleTime, triggering the same TimeConflictingScoresError freeze as an uncleared forward warp.
const maxDebugOffsetSeconds = float64(24 * 3600) // 86400 s

// cacheFlusher is the minimal surface /debug/reset-all needs from the cache-be
// client. *performance.Cache satisfies it; tests substitute a fake that
// records the Flush call.
type cacheFlusher interface {
	CacheActive() bool
	Flush(ctx context.Context) error
}

// withRouterLocked runs fn with the router's lock held. Every /debug/* walk over the router's
// servers and session managers goes through it, so a test fixture without a wired router is a
// no-op (fn is not called) rather than a nil dereference.
func withRouterLocked(deps debugMuxDeps, fn func(router *RPCSmartRouter)) {
	if deps.router == nil {
		return
	}
	deps.router.mu.Lock()
	defer deps.router.mu.Unlock()
	fn(deps.router)
}

// forEachServer calls fn for every non-nil per-chain server, under the router's lock.
func forEachServer(deps debugMuxDeps, fn func(chainKey string, server *RPCSmartRouterServer)) {
	withRouterLocked(deps, func(router *RPCSmartRouter) {
		for chainKey, server := range router.rpcServers {
			if server != nil {
				fn(chainKey, server)
			}
		}
	})
}

// sumOverServers adds up what count returns for every non-nil per-chain server, under the
// router's lock; the reset handlers report that total.
func sumOverServers(deps debugMuxDeps, count func(server *RPCSmartRouterServer) int) int {
	total := 0
	forEachServer(deps, func(_ string, server *RPCSmartRouterServer) {
		total += count(server)
	})
	return total
}

// resetAllChainTrackers walks the router's per-server EndpointMonitors
// and zeroes every cached latest-block, so consistency pre-validation skips the
// lag check until the next poll repopulates the value. Returns the total number
// of trackers reset across all servers. Nil-safe at every level so test fixtures
// without a fully-wired router still get a useful no-op (count == 0).
func resetAllChainTrackers(deps debugMuxDeps) int {
	return sumOverServers(deps, func(server *RPCSmartRouterServer) int {
		if server.endpointChainTrackerManager == nil {
			return 0
		}
		return server.endpointChainTrackerManager.ResetAllLatestBlocks()
	})
}

// resetInflightMerges empties every server's in-flight merge table: its holds, and the flights a
// new arrival could join. /debug/reset-all and /debug/reset-cache call it beside the cache flush,
// which empties the store the table stands in front of.
func resetInflightMerges(deps debugMuxDeps) {
	forEachServer(deps, func(_ string, server *RPCSmartRouterServer) {
		server.inflightMerge.reset()
	})
}

// resetAllProbeBackoff walks every server's EndpointMonitor and clears the per-endpoint poll
// back-off so each provider returns to its base poll cadence (MAG-2395). Without it a provider that
// failed before a reset keeps its stretched schedule (up to BACKOFF_MAX_TIME) after it. Called by
// /debug/reset-probe-backoff and, since MAG-4278, by /debug/reset-scores and /debug/reset-all.
// Nil-safe at every level; returns the total number of trackers signalled across all servers.
func resetAllProbeBackoff(deps debugMuxDeps) int {
	return sumOverServers(deps, func(server *RPCSmartRouterServer) int {
		if server.endpointChainTrackerManager == nil {
			return 0
		}
		return server.endpointChainTrackerManager.ResetAllBackoff()
	})
}

// reregisterChainTrackerRows re-registers every currently-configured direct-RPC endpoint that lost
// its ChainTracker row — the recovery tool for MAG-2445, where the epoch cleanup (cleanupStaleTrackers)
// can delete the row of a provider that was only briefly unhealthy, after which no reset recreates it
// and the provider returns only on a later ~15-minute rebuild.
//
// Since MAG-2622 the server's own reconcile loop (initializeChainTrackers) re-registers a missing
// row within chainTrackerReconcileInterval from this SAME source, so this handler is no longer the
// only way back — its remaining value is being on-demand and auditable: an operator gets the row
// back immediately (e.g. right after /debug/reset-pairing re-admits a demoted provider) instead of
// waiting out a tick, and the action is explicit in the support record.
//
// Neither path shortens MAG-2445's EXCLUSION window, because both read the LIVE PAIRING: there the
// periodic re-verify demotes the endpoint OUT of the pairing (applyReverification sees a 503) before
// cleanupStaleTrackers drops its row, so until a later pass promotes it back it is absent from
// GetAllDirectRPCEndpoints entirely. Shortening that means keeping the endpoint paired, not
// re-registering its tracker. What both paths DO fix is what happens after the promote: the row
// comes back instead of waiting on a relay to trigger lazy creation.
//
// The source is the config/pairing set
// (GetAllDirectRPCEndpoints, the same source initializeChainTrackers uses at startup), NOT the live
// health-filtered set cleanupStaleTrackers deletes from — so a temporarily-disabled provider is
// restored while a genuinely config-removed one is correctly left out. GetOrCreateTracker is
// idempotent (no-op for a live row) and non-blocking (it registers synchronously and starts the poll
// goroutine via startTrackerWithRetry), so the handler never blocks on a down endpoint's init fetch.
//
// Holding router.mu does NOT exclude the epoch cleanup: cleanupStaleTrackers deliberately runs
// outside that lock, so a cleanup pass that already built its keep-set can delete a row this handler
// just recreated. Acceptable for a recovery tool — the operator re-POSTs, and MAG-2445 is the root
// fix — but do not assume the lock provides that exclusion.
// Returns (ensured, created): endpoints processed, and rows that did not previously exist.
func reregisterChainTrackerRows(deps debugMuxDeps) (ensured, created int) {
	withRouterLocked(deps, func(router *RPCSmartRouter) {
		ensured, created = reregisterChainTrackerRowsLocked(router)
	})
	return ensured, created
}

func reregisterChainTrackerRowsLocked(router *RPCSmartRouter) (ensured, created int) {
	for chainKey, server := range router.rpcServers {
		if server == nil || server.endpointChainTrackerManager == nil {
			continue
		}
		csm := router.sessionManagers[chainKey]
		if csm == nil {
			continue
		}
		// Count creations against a snapshot of the pre-existing rows rather than a
		// GetEndpointCount before/after delta: a concurrent cleanupStaleTrackers removal between
		// the two reads would skew the delta (even negative).
		existing := make(map[string]bool)
		for _, url := range server.endpointChainTrackerManager.GetAllEndpoints() {
			existing[url] = true
		}
		for _, ep := range csm.GetAllDirectRPCEndpoints() {
			if ep == nil || ep.Endpoint == nil {
				continue
			}
			ensured++
			tracker, err := server.endpointChainTrackerManager.GetOrCreateTracker(ep.ProviderAddress, ep.Endpoint, ep.DirectConnection)
			if err != nil {
				utils.FormatWarning("reset-chaintracker-rows: failed to re-register endpoint", metrics.NodeError(err, ep.ProviderAddress, ep.Endpoint.NetworkAddress),
					utils.LogAttr("endpoint", metrics.NodeLogName(ep.ProviderAddress, ep.Endpoint.NetworkAddress)),
					utils.LogAttr("chainKey", chainKey),
				)
				continue
			}
			// The url's series were deleted with its row; the tracking flag is written here, as
			// on the other two paths that bring a url back (MAG-5349).
			server.publishBlockTracking(ep.Endpoint.NetworkAddress)
			// A url held as not tracked by design has no row to create: it is not counted.
			if tracker != nil && !existing[ep.Endpoint.NetworkAddress] {
				created++
				existing[ep.Endpoint.NetworkAddress] = true
			}
		}
	}
	return ensured, created
}

// pollNowTarget is one endpoint /debug/poll-now will poll: the EndpointMonitor that owns its
// ChainTracker, plus the chain identity used to label the response row.
type pollNowTarget struct {
	chainID      string
	apiInterface string
	monitor      *endpointstate.EndpointMonitor
}

// resolvePollNowTargets finds every registered ChainTracker for networkAddress, optionally narrowed
// by chainID / apiInterface (both optional; empty means "any", matched case-insensitively). The
// same URL can legitimately be registered on more than one chain or interface — the endpointtip
// store keys on all three — so this returns a slice rather than a single hit and the handler polls
// each match.
//
// It resolves ONLY: the router lock is taken to walk the servers and released before any polling
// happens. A poll can block for up to the tracker's fetch timeout, and holding router.mu across it
// would stall epoch updates, relay bookkeeping and every other /debug endpoint for that long.
// Nil-safe at every level so test fixtures without a wired router simply match nothing.
func resolvePollNowTargets(deps debugMuxDeps, networkAddress, chainID, apiInterface string) []pollNowTarget {
	if deps.router == nil || networkAddress == "" {
		return nil
	}
	targets := []pollNowTarget{}
	forEachServer(deps, func(_ string, server *RPCSmartRouterServer) {
		if server.endpointChainTrackerManager == nil || server.listenEndpoint == nil {
			return
		}
		if chainID != "" && !strings.EqualFold(chainID, server.listenEndpoint.ChainID) {
			return
		}
		if apiInterface != "" && !strings.EqualFold(apiInterface, server.listenEndpoint.ApiInterface) {
			return
		}
		// Only servers that actually track this URL — otherwise a multi-chain router would answer
		// with a row of "no tracker" noise per unrelated chain.
		if _, ok := server.endpointChainTrackerManager.GetTracker(networkAddress); !ok {
			return
		}
		targets = append(targets, pollNowTarget{
			chainID:      server.listenEndpoint.ChainID,
			apiInterface: server.listenEndpoint.ApiInterface,
			monitor:      server.endpointChainTrackerManager,
		})
	})
	return targets
}

// providerScoresResponse is the body of GET /debug/provider-scores (MAG-2707).
//
// It is an ENVELOPE rather than the bare array the other /debug state endpoints return, because a
// partial answer has to be able to say what is missing. On a router serving several chains, one
// chain can have providers while another has none: the rows alone would then be a 200 that looks
// complete, and a caller reading the empty chain would conclude "this provider has no score" rather
// than "this chain produced nothing" — the same silent pass this endpoint exists to end, narrowed
// from the whole router to a single chain.
//
// chains_unavailable names every matched chain that produced no rows; it is empty (never null) when
// the answer is complete. Rows keep the bare Go-identifier keys the other debug rows use; the
// envelope keys are snake_case like the other non-row debug responses.
type providerScoresResponse struct {
	Rows              []map[string]any `json:"rows"`
	ChainsUnavailable []string         `json:"chains_unavailable"`
}

// providerEndpointURLs maps each provider address to the direct-RPC endpoint URLs configured for it,
// so a /debug/provider-scores row can be joined to /debug/endpoint-state (MAG-2707).
//
// The two views key on different identities and neither can be derived from the other: the optimizer
// — and therefore every score — is keyed by provider address (PublicAddress, the same identity
// /debug/provider-routing reports), while per-endpoint health is keyed by NetworkAddress. Carrying
// the URLs on the score row is what lets the automation ask "this provider's score moved, was its
// endpoint healthy?" from two reads instead of needing a third mapping call.
//
// Nil-safe at every level; returns an empty map when no router or session managers are wired.
func providerEndpointURLs(deps debugMuxDeps) map[string][]string {
	urls := map[string][]string{}
	withRouterLocked(deps, func(router *RPCSmartRouter) {
		for _, csm := range router.sessionManagers {
			if csm == nil {
				continue
			}
			for _, ep := range csm.GetAllDirectRPCEndpoints() {
				if ep == nil || ep.Endpoint == nil || ep.ProviderAddress == "" {
					continue
				}
				urls[ep.ProviderAddress] = append(urls[ep.ProviderAddress], ep.Endpoint.NetworkAddress)
			}
		}
	})
	for _, list := range urls {
		sort.Strings(list) // stable output; the map iteration above is unordered
	}
	return urls
}

// setAllChainStateDebugOffset shifts every per-server ChainState's effective clock by offset, aging
// its TTL/staleness/consensus windows without waiting real time; offset 0 clears the warp. It backs
// /debug/chain-state-time-warp — deliberately SEPARATE from /debug/time-warp (the optimizer/QoS
// clock) so a routine QoS warp-then-reset never disturbs ChainState (MAG-2307 review). Only freshness
// EVALUATION is warped; stored observation timestamps stay on the real clock (see
// ChainState.effectiveNow), so the warp ages state without leaving future-dated timestamps. Nil-safe
// at every level (test fixtures without a wired router are a no-op). Returns the number of
// ChainStates the offset was applied to.
func setAllChainStateDebugOffset(deps debugMuxDeps, offset time.Duration) int {
	return sumOverServers(deps, func(server *RPCSmartRouterServer) int {
		if server.chainState == nil {
			return 0
		}
		server.chainState.SetDebugClockOffset(offset)
		return 1
	})
}

// resetAllChainStates clears every server's ChainState tip and consensus baseline back to cold
// start. This is the operator recovery for a poisoned tip that cannot self-heal — a within-band
// lie kept fresh by the liar's own traffic, or a cold-start lie before any peer baseline forms.
// Recompute and stale-tip re-adoption bound most poisoning to ~one TTL, but neither can drop a
// within-band value while the liar keeps reporting it, so /debug/reset-* is the only immediate
// path down. Returns the number of ChainStates reset. Nil-safe at every level.
func resetAllChainStates(deps debugMuxDeps) int {
	return sumOverServers(deps, func(server *RPCSmartRouterServer) int {
		if server.chainState == nil {
			return 0
		}
		server.chainState.Reset()
		return 1
	})
}

// resetEndpointHealth re-enables every endpoint across all session managers
// (SessionManager.ResetEndpointHealth — clears ConnectionRefusals, sets
// Enabled=true), without the verification evidence the periodic full pass needs
// before its own reset. Returns the number of endpoints actually re-enabled.
//
// Endpoints disabled after MaxConsecutiveConnectionAttempts consecutive failures (e.g. an
// all-providers-down stress burst) otherwise stay disabled until a successful relay, the
// health prober or a full pass that verifies their url — contaminating later tests.
// Shared by /debug/reset-all and /debug/reset-endpoint-health.
func resetEndpointHealth(deps debugMuxDeps) (total int) {
	withRouterLocked(deps, func(router *RPCSmartRouter) {
		total = resetEndpointHealthLocked(router)
	})
	return total
}

func resetEndpointHealthLocked(router *RPCSmartRouter) int {
	total := 0
	for chainKey, csm := range router.sessionManagers {
		if csm == nil {
			continue
		}
		total += csm.ResetEndpointHealth()

		// The operator reset is the one route allowed to clear STATE reasons too (MAG-3986, D8).
		// The stall counters go with them, or the next probe cycle would re-add head-stalled from
		// the evidence the operator just discarded (H11). verification-inconclusive stays: the reset
		// runs no check, so a url verification held is still held, and its replies are still never
		// cached (MAG-5134).
		for _, ep := range csm.GetAllDirectRPCEndpoints() {
			if ep != nil && ep.Endpoint != nil {
				ep.Endpoint.ClearStateReasons()
			}
		}
		if server := router.rpcServers[chainKey]; server != nil {
			server.headStall.reset()
			if server.endpointChainTrackerManager != nil {
				server.endpointChainTrackerManager.ResetStallCounters()
			}
		}
	}
	return total
}

// resolveSelectionWeights turns --qos-selection-priority plus the individual
// --qos-*-weight flags into the four QoS weights the endpoint selector scores on.
//
// Precedence: the priority preset sets the weights, then any weight the operator set by
// hand overrides it — so the preset is a starting point, never a cage.
//
// "Set by hand" deliberately checks the config file as well as the command line.
// Changed() only reports flags typed on the CLI, so a weight set in config.yml would
// otherwise lose silently to the preset; viper.InConfig covers that half.
//
// Only the four weights are decided here. Every other field is left at its default for
// the caller to fill in, so a priority can never move something it does not own.
//
// The weights are normalised to sum to 1.0 before returning. A preset sums to 1.0 by
// construction, so ANY partial override breaks the sum — --qos-selection-priority fastest
// with --qos-latency-weight 0.5 gives 0.80 — and NewUpstreamSelector would then rescale it
// while logging "weights do not sum to 1.0, normalizing" at WARN. That reads as the
// operator's mistake on a combination this flag explicitly advertises, and it left three
// disagreeing accounts of one config: this Info line reported the typed 0.5, the WARN said
// the config was wrong, and the selector ran 0.625.
//
// Normalising here does the identical arithmetic one step earlier, in the code that knows
// the override was deliberate, so the selector receives a set that already sums to 1.0 and
// stays quiet. Nothing about routing changes: scaling preserves ratios, so 0.5/0.8 and
// 0.625/1.0 are the same share. Reported by @avitenzer.
//
// Genuinely broken input is deliberately NOT handled here — negative, NaN, Inf, or an
// all-zero set falls through untouched so NewUpstreamSelector's existing validation still
// rejects it loudly and falls back to defaults. This only quiets the case we decided is
// legitimate: correct proportions that happen not to total 1.
func resolveSelectionWeights(flags *pflag.FlagSet) (provideroptimizer.UpstreamSelectorConfig, error) {
	config := provideroptimizer.DefaultUpstreamSelectorConfig()

	priority, err := provideroptimizer.ParseSelectionPriority(viper.GetString(common.ProviderOptimizerSelectionPriority))
	if err != nil {
		return config, err
	}
	config = priority.ApplyTo(config)

	overridden := []string{}
	for _, w := range []struct {
		flagName string
		target   *float64
	}{
		{common.ProviderOptimizerAvailabilityWeight, &config.AvailabilityWeight},
		{common.ProviderOptimizerLatencyWeight, &config.LatencyWeight},
		{common.ProviderOptimizerSyncWeight, &config.SyncWeight},
		{common.ProviderOptimizerStakeWeight, &config.StakeWeight},
	} {
		if (flags != nil && flags.Changed(w.flagName)) || viper.InConfig(w.flagName) {
			*w.target = viper.GetFloat64(w.flagName)
			overridden = append(overridden, w.flagName)
		}
	}

	rescaled := normalizeSelectionWeights(&config)

	// Stay quiet on the default path so an untouched deployment logs nothing new. The
	// weights logged are the EFFECTIVE ones — what the selector will actually score on,
	// after any rescale — because the typed number is not what runs and an operator who
	// reads this line should not have to work that out.
	if priority != provideroptimizer.SelectionPriorityBalanced || len(overridden) > 0 {
		utils.FormatInfo("Working with provider selection priority: "+priority.String(),
			utils.LogAttr("availabilityWeight", config.AvailabilityWeight),
			utils.LogAttr("latencyWeight", config.LatencyWeight),
			utils.LogAttr("syncWeight", config.SyncWeight),
			utils.LogAttr("stakeWeight", config.StakeWeight),
			utils.LogAttr("manuallyOverridden", strings.Join(overridden, ",")),
			utils.LogAttr("rescaledToSumToOne", rescaled),
		)
	}

	return config, nil
}

// normalizeSelectionWeights scales the four QoS weights so they sum to 1.0, and reports
// whether it had to. Returns false when the set is already normalised or when it is invalid
// and must be left for NewUpstreamSelector to reject.
//
// The 0.001 tolerance mirrors NewUpstreamSelector's own check exactly. That is the point:
// matching it is what guarantees the selector's "weights do not sum to 1.0" warning cannot
// fire on a set that came through here.
func normalizeSelectionWeights(config *provideroptimizer.UpstreamSelectorConfig) bool {
	weights := []*float64{
		&config.AvailabilityWeight,
		&config.LatencyWeight,
		&config.SyncWeight,
		&config.StakeWeight,
	}

	total := 0.0
	for _, w := range weights {
		// A negative or non-finite weight is a config error, not a scaling problem. Leave
		// the whole set alone so the selector's validation still sees it as handed in.
		if math.IsNaN(*w) || math.IsInf(*w, 0) || *w < 0 {
			return false
		}
		total += *w
	}

	if total <= 0 || math.Abs(total-1.0) <= 0.001 {
		return false
	}

	for _, w := range weights {
		*w /= total
	}
	return true
}

// routerConfigOptimizerWeights is the JSON shape for a single provider-optimizer's
// active selection weights, used for each per-chain entry in the PerChainOptimizer map
// returned by GET /debug/runtime-config. Fields carry no json tags, so each key marshals
// as the bare Go identifier — tests grep the same string in test code and router source.
type routerConfigOptimizerWeights struct {
	AvailabilityWeight float64
	LatencyWeight      float64
	SyncWeight         float64
	StakeWeight        float64
	MinSelectionChance float64
	SelectionMode      string
}

// debugCacheStateResponse is the JSON body of GET /debug/cache-state: which cache
// backend is actually serving this router, and the state of each tier.
//
// A package-level type with explicit json tags, matching routerConfigResponse below,
// so a consumer can unmarshal into a shared type and a contract test can assert the
// wire keys. Declaring it inside the handler would leave every reader re-deriving the
// shape from a map literal.
type debugCacheStateResponse struct {
	SchemaVersion int `json:"schema_version"`

	// Engine is a convenience: the engine of the tier that is serving. It reads from
	// the primary, falling back to the SECONDARY when no primary is configured —
	// a secondary-only router is a documented topology (reads work, nothing
	// backfills), and reporting "none" there would tell a reader no cache is in play
	// while one is serving every read. "none" means neither tier is configured.
	//
	// Prefer the per-tier engine below when the two could differ. This field cannot
	// express that case, and the case is real: each tier is gRPC or RESP on its own
	// configuration (cache-be or resp-cache; secondary-cache-be or
	// secondary-resp-cache), so nothing stops a RESP tier beside a gRPC one. That
	// pairing is documented as unsupported, and startup only warns about it
	// (MAG-4777) rather than refusing it, so the endpoint must be able to show it
	// rather than average it away.
	Engine string          `json:"engine"`
	Tiers  debugCacheTiers `json:"tiers"`
}

type debugCacheTiers struct {
	Primary   debugCacheTier `json:"primary"`
	Secondary debugCacheTier `json:"secondary"`
}

// debugCacheTier is one cache tier on the wire.
//
// No omitempty anywhere: this endpoint's whole job is telling states apart, and
// omitempty erases the difference between "the router cannot name this" and "the
// field does not apply". A missing address on a configured tier is a real and
// distinct condition, not an absence.
type debugCacheTier struct {
	Configured bool   `json:"configured"`
	Engine     string `json:"engine"`
	Address    string `json:"address"`
	// Reachable is a pointer for its THIRD state: null means reachability has not
	// been determined — a RESP backend before its first probe returns, a gRPC
	// connection mid-dial. Collapsing that into false reports a healthy backend as
	// down to anything that polls at startup. Always present; "is this tier
	// configured" is answered by Configured, not by this field's absence.
	Reachable *bool `json:"reachable"`
	// ReachableCheckedAt stamps a reachability value that is a periodic snapshot
	// rather than a live read (the RESP tier's probe cadence), so a consumer can see
	// how stale it is. Empty when the value was read live.
	ReachableCheckedAt string `json:"reachable_checked_at"`
	ReachableDetail    string `json:"reachable_detail"`
	// WhenUnreachable is what the router DOES when this tier is unreachable:
	// "skipped" (bypassed before any I/O, costs nothing) or "attempted" (every
	// lookup still runs against the dead backend and pays the full timeout). The two
	// engines sit on opposite sides of this, so reachable:false alone does not tell
	// an operator whether their relays are being taxed.
	WhenUnreachable string `json:"when_unreachable"`
	// Lifetimes is null when this tier cannot answer for its own TTLs — a cache-be
	// tier's expirations are configured in, and applied by, a different pod. It was
	// previously read from the router's own viper, which returns zero on every
	// deployment because those flags are registered on the cache-server command.
	Lifetimes *performance.CacheLifetimes `json:"lifetimes"`
	// Breaker is null for a tier without one (cache-be); the RESP tier reports
	// which side of the relay path is being skipped, since with a read/write
	// split reachable:false alone cannot say whether it is lookups or writes.
	Breaker *performance.CacheBreakerState `json:"breaker"`
}

// buildCacheStateResponse renders both tiers. Split out of the handler so the shape
// is testable without an HTTP round-trip.
func buildCacheStateResponse(deps debugMuxDeps) debugCacheStateResponse {
	// deps.cache is the same value the flush handler uses. Reading it here rather
	// than keeping a second copy is what stops one endpoint from being wired in a
	// fixture while the other silently reports "no cache".
	primary := debugCacheTierFrom(deps.cache)
	secondary := debugCacheTierFrom(deps.secondaryCache)

	engine := "none"
	switch {
	case primary.Configured:
		engine = primary.Engine
	case secondary.Configured:
		engine = secondary.Engine
	}
	return debugCacheStateResponse{
		SchemaVersion: 1,
		Engine:        engine,
		Tiers:         debugCacheTiers{Primary: primary, Secondary: secondary},
	}
}

// debugCacheTierFrom renders one tier from whatever the router holds for it.
//
// The `any` parameter is deliberate: the two tiers have different static types
// (CacheBackend and CacheReader) and either may be absent, so the assertion is the
// only thing they have in common.
//
// Note what is NOT used to decide "configured": the interface being non-nil. An
// unconfigured cache travels as a TYPED-nil *Cache inside a non-nil interface, which
// still satisfies the reporter — that is why a router with no cache at all used to
// report engine "grpc" and configured true, on the default deployment. The backend
// decides its own Configured on its own receiver.
func debugCacheTierFrom(backend any) debugCacheTier {
	reporter, ok := backend.(performance.DebugCacheStateReporter)
	if !ok {
		return debugCacheTier{}
	}
	state := reporter.DebugCacheState()
	if !state.Configured {
		// Report nothing about a tier that is not there — not even the engine name
		// of the type that happened to be carrying the nil.
		return debugCacheTier{}
	}
	return debugCacheTier{
		Configured:         true,
		Engine:             state.Engine,
		Address:            state.Address,
		Reachable:          state.Reachable,
		ReachableCheckedAt: debugTimeRFC3339(state.CheckedAt),
		ReachableDetail:    state.Detail,
		WhenUnreachable:    state.WhenUnreachable,
		Lifetimes:          state.Lifetimes,
		Breaker:            state.Breaker,
	}
}

// routerConfigResponse is the JSON body of GET /debug/runtime-config. It exposes the
// router's live tuning values so the test suite can read them at runtime instead of
// hardcoding copies that silently drift when the source changes (e.g. when
// MaxConsecutiveConnectionAttempts was raised from 5 to 50). Each field carries no json
// tag, so every key marshals as the exact Go identifier of its source symbol (no
// snake_case, no package prefix) — a test greps the same string in test code and router
// source. Durations are integer milliseconds.
type routerConfigResponse struct {
	SchemaVersion int

	// routersession
	MaxConsecutiveConnectionAttempts                 uint64 // the --bench-after setting
	TimeoutForEstablishingAConnection                int64  // milliseconds
	MaximumNumberOfFailuresAllowedPerConsumerSession int

	// relaycore (flag-bound package vars — these report the live value)
	RelayRetryLimit          int
	DisableBatchRequestRetry bool

	// rpcsmartrouter retry/attempt ceilings
	MaximumNumberOfTickerRelayRetries int
	SendRelayAttempts                 int

	// SmartRouter state-machine config (read from SmartRouterStateMachineConfig())
	EnableCircuitBreaker    bool
	CircuitBreakerThreshold int
	EnableTimeoutPriority   bool

	// timeouts (integer milliseconds)
	TimePerCU                int64
	MinimumTimePerRelayDelay int64
	DefaultTimeout           int64
	CacheTimeout             int64

	// score config
	ProbeUpdateWeight         float64
	DefaultProbeUpdateWeight  float64
	MinAcceptableAvailability float64
	HighCuThreshold           uint64
	MidCuThreshold            uint64

	// optimizer selection weights from DefaultUpstreamSelectorConfig(), as flat
	// top-level keys (the ticket's Phase 2 shape rule).
	AvailabilityWeight float64
	LatencyWeight      float64
	SyncWeight         float64
	StakeWeight        float64
	MinSelectionChance float64

	// Live per-chain optimizer weights — extension beyond the ticket. Keyed by chainID,
	// so it is inherently nested and sits alongside the flat defaults above.
	PerChainOptimizer map[string]routerConfigOptimizerWeights
}

// sharedStickyReason spells out why SharedSticky reads as it does on GET /debug/sticky-claims. False on
// its own conflates a router that never asked for the claim registry with one that asked and could not
// get it, and the two call for different fixes: the first is a values change, the second a cache backend
// that cannot hold claims (NewCacheStickyStore warned once at boot and left stickiness pod-local).
func sharedStickyReason(wired, requested bool) string {
	switch {
	case wired:
		return "registry wired"
	case requested:
		return "--shared-state set, but the cache backend cannot hold claims"
	default:
		return "--shared-state not set"
	}
}

// enableDebugRecorders installs what the debug server reads and a router without --debug-address
// never keeps. Start calls it with the debug server. TestEnableDebugRecorders_InstallsTheRelayEndStore
// pins what it installs; that Start calls it is exercised only where a router boots with
// --debug-address (k3d), since no unit test runs Start.
//   - The in-memory ring-buffer log sink, so /debug/logs can serve recent logs to the test harness.
//   - Cross-validation dissent, so /debug/cross-validation-events can serve it (MAG-2772). Until this
//     call the recorder is a nil check on the relay path, so a production router stores nothing.
//   - Each relay's relay_end, for /debug/relay-end (MAG-4899), on the same terms.
//   - The answers each request received, in the order they reached it, for /debug/relay-answers
//     (MAG-4358), named as relay_end names a request (relayAnswerMethod).
func enableDebugRecorders() {
	utils.EnableDebugLogBuffer(debugLogBufferCapacity)
	enableCrossValidationEventRing(crossValidationEventRingCapacity)
	enableRelayEndStore(debugLogBufferCapacity, relayEndStoreByteBudget)
	relaycore.EnableRelayAnswerRecording(relaycore.RelayAnswerRingCapacity, relayAnswerMethod)
}

// buildDebugMux builds every /debug/* route the --debug-address server serves. Each
// route is documented on its handler.
func buildDebugMux(deps debugMuxDeps) *http.ServeMux {
	optimizers := deps.optimizers
	currentOffsetNano := deps.offsetNano

	mux := http.NewServeMux()
	// GET /debug/cache-state — which cache backend is serving, per tier. Read-only
	// and nil-router safe like the rest of /debug/*, and read-only in the strict
	// sense: it never touches a connection. The obvious liveness accessor does
	// (CacheActive -> getClient spawns a reconnect), so both backends answer through
	// DebugCacheState, which is contractually side-effect free. A monitoring scrape
	// must not be able to change the state it is measuring.
	mux.HandleFunc("/debug/cache-state", debugMethod(http.MethodGet, func(w http.ResponseWriter, r *http.Request) {
		// Scalars and fixed structs only — Marshal cannot realistically fail.
		writeDebugJSONValue(w, buildCacheStateResponse(deps), "failed to marshal cache state")
	}))

	mux.HandleFunc("/debug/time-warp", debugMethod(http.MethodPost, func(w http.ResponseWriter, r *http.Request) {
		offsetSeconds, ok := decodeDebugOffset(w, r)
		if !ok {
			return
		}

		newNano := int64(offsetSeconds * float64(time.Second))
		prevNano := currentOffsetNano.Swap(newNano)
		needsReset := newNano < prevNano

		offset := time.Duration(newNano)
		optimizers.Range(func(chainID string, opt *provideroptimizer.ProviderOptimizer) bool {
			if offset == 0 {
				opt.NowFunc = nil
			} else {
				opt.NowFunc = func() time.Time { return time.Now().Add(offset) }
			}
			if needsReset {
				opt.ResetState()
			}
			return true
		})
		// /debug/time-warp is the optimizer/QoS clock ONLY. ChainState's TTL/staleness clock is driven
		// by the separate /debug/chain-state-time-warp endpoint, so a routine QoS warp-then-reset here
		// never disturbs ChainState (MAG-2307 review). The per-user seen-block cache this reset used to
		// flush was retired in T2 (consistency now reads the self-healing tip), so there is nothing to
		// flush here; /debug/reset-all and /debug/reset-scores reset ChainState instead (T11).
		writeDebugJSONf(w, `{"offset_seconds":%v,"applied_to_chains":true}`, offsetSeconds)
	}))

	// POST /debug/chain-state-time-warp — ages the per-chain ChainState TTL/staleness/consensus clock
	// WITHOUT waiting real time, so black-box tests can cross a ~130 s ETH staleness window in seconds.
	// Deliberately SEPARATE from /debug/time-warp (the optimizer/QoS clock): a routine QoS
	// warp-then-reset must never disturb ChainState (MAG-2307 review). offset_seconds is relative to
	// real time; 0 returns ChainState to real time. Same validation as /debug/time-warp (finite, >= 0,
	// <= 24 h). Responds with chain_states_warped (a count) — a distinct key from /debug/time-warp's
	// boolean applied_to_chains, so the two responses never collide on JSON type. The effect is
	// observable via TipFresh / BaselineFresh in /debug/chain-state.
	//
	// Semantic note: because stored observation timestamps use the real clock while freshness is
	// evaluated against the warp (see ChainState.effectiveNow), a block/consensus write that arrives
	// DURING an active >TTL warp reads as already aged — live traffic cannot refresh TipFresh while the
	// warp is held. That is the intended "age out state while endpoints are quiesced" behavior; for a
	// clean result, warp with the target endpoints quiesced.
	mux.HandleFunc("/debug/chain-state-time-warp", debugMethod(http.MethodPost, func(w http.ResponseWriter, r *http.Request) {
		offsetSeconds, ok := decodeDebugOffset(w, r)
		if !ok {
			return
		}
		offset := time.Duration(int64(offsetSeconds * float64(time.Second)))
		applied := setAllChainStateDebugOffset(deps, offset)
		writeDebugJSONf(w, `{"offset_seconds":%v,"chain_states_warped":%d}`, offsetSeconds, applied)
	}))

	// GET /debug/time — returns real and effective time so callers can verify the clock moved.
	mux.HandleFunc("/debug/time", func(w http.ResponseWriter, r *http.Request) {
		now := time.Now()
		nano := currentOffsetNano.Load()
		effective := now.Add(time.Duration(nano))
		writeDebugJSONf(w, `{"real_time":%q,"effective_time":%q,"offset_seconds":%v}`,
			now.UTC().Format(time.RFC3339),
			effective.UTC().Format(time.RFC3339),
			float64(nano)/float64(time.Second))
	})

	// POST /debug/reset-scores — clears optimizer score state without changing
	// current time offset or NowFunc. Also zeroes per-endpoint chain-tracker
	// latest-block values, clears the probe back-off (MAG-4278; reported as
	// probe_backoff_reset) and resets the per-chain ChainState tip/baseline. (It
	// used to flush the per-chain seen-block caches too; that store was retired by
	// Topic C C-G, and the ChainState tip that replaced it is what the reset below
	// now clears.) Gives a recovery path that does not touch session-manager state
	// — which trips a separate BTC-router regression on /debug/reset-all.
	mux.HandleFunc("/debug/reset-scores", debugMethod(http.MethodPost, func(w http.ResponseWriter, r *http.Request) {
		count := 0
		optimizers.Range(func(chainID string, opt *provideroptimizer.ProviderOptimizer) bool {
			opt.ResetState()
			count++
			return true
		})
		trackersReset := resetAllChainTrackers(deps)
		chainStatesReset := resetAllChainStates(deps)
		probeBackoffReset := resetAllProbeBackoff(deps)
		writeDebugJSONf(w, `{"reset":true,"chains_reset":%d,"trackers_reset":%d,"chainstates_reset":%d,"probe_backoff_reset":%d}`,
			count, trackersReset, chainStatesReset, probeBackoffReset)
	}))

	// POST /debug/reset-all — flush every state store the test framework
	// cares about in a single call: in-process Ristretto, optimizer scores,
	// sticky sessions, reported providers, cross-epoch blocked-provider memory,
	// and — when --cache-be is configured — the external cache-be pod
	// (MAG-1764). Equivalent to the legacy time-warp(+3600) → time-warp(0)
	// → reset-scores dance plus the surviving state above.
	//
	// "Live pairing" (pairing tables, valid/backup addresses) is intentionally
	// left intact: we want the next relay to route normally without waiting
	// for an epoch transition.
	//
	// Returns 500 if cache-be is configured and its flush RPC fails — a
	// silent failure here would advertise a capability the deployment did
	// not actually fulfill.
	mux.HandleFunc("/debug/reset-all", debugMethod(http.MethodPost, func(w http.ResponseWriter, r *http.Request) {
		// 1. Optimizers: drop score caches, T-Digests, latest-sync data, and
		//    the local Ristretto response cache. Also clear any active NowFunc
		//    and zero the offset so a stale forward-warp doesn't reappear after
		//    new samples come in.
		currentOffsetNano.Store(0)
		optimizers.Range(func(chainID string, opt *provideroptimizer.ProviderOptimizer) bool {
			opt.NowFunc = nil
			opt.ResetState()
			return true
		})
		// ChainState's debug warp is intentionally NOT cleared here: it is independent of the
		// optimizer/QoS state this endpoint resets, and is cleared only via its own
		// /debug/chain-state-time-warp endpoint (offset 0), so a QoS reset never disturbs ChainState
		// (MAG-2307 review).

		// 2. The per-chain seen-block consistency caches used to be flushed here. Topic C C-G
		//    retired that store entirely — consistency now measures against the anti-lie-guarded
		//    chain tip. The tip self-heals from most poisoning (Recompute snaps an out-of-band tip
		//    down; stale-tip re-adoption drops a frozen one within a TTL), but a WITHIN-BAND lie
		//    kept fresh by the liar's own traffic, and a cold-start lie before any peer baseline
		//    forms, have no automatic downward path. So the tip that replaced the seen-block store
		//    IS reset here explicitly — this is the operator big-hammer that self-heal can't cover.
		//    Surfaced in the response body as the "chain-state" capability below.
		resetAllChainStates(deps)
		// reset-scores resets the chain trackers and the probe back-off too; reset-all claims to be
		// the superset, so it does the same (the tip used to re-seed from the trackers after a reset).
		resetAllChainTrackers(deps)
		resetAllProbeBackoff(deps)
		//
		// 3. Per-CSM transient failure state, and 3b. per-CSM blocked-providers
		//    list. Both require the router to be present; test fixtures without a
		//    router still get a useful partial reset above and we report which
		//    stores actually moved.
		//
		//    Why ResetBlockedProviders runs separately from
		//    ResetTransientFailureState:
		//    ResetTransientFailureState deliberately preserves
		//    currentlyBlockedProviderAddresses because in pairing-network
		//    mode unblocking is an epoch-boundary operation. In direct-rpc mode
		//    (this fork's default) there are no epoch transitions, so blocked
		//    providers can only accumulate across test runs unless we mass-
		//    restore here. ResetBlockedProviders is the explicit escape hatch
		//    for /debug/* paths; production relay paths never reach it.
		withRouterLocked(deps, func(router *RPCSmartRouter) {
			for _, csm := range router.sessionManagers {
				if csm != nil {
					csm.ResetTransientFailureState()
					csm.ResetBlockedProviders()
				}
			}
		})

		// 5. External cache-be pod (MAG-1764). When --cache-be is configured,
		//    the in-process Ristretto reset above is not the cache callers
		//    actually hit — the real cache lives in a separate pod. Flush it
		//    via RPC; on real failure return 500 so the test framework fails
		//    loud instead of trusting a misleading capability advertisement.
		//
		//    The codes.Unimplemented branch is the rolling-deploy escape:
		//    a new router talking to an old cache pod (no FlushCache RPC
		//    yet) must not break /debug/reset-all. We degrade quietly —
		//    in-process Ristretto cleared, "cache-be" omitted from cleared
		//    so the advertisement stays honest.
		//
		//    Bounded by a short context: a slow cache pod must not stall the
		//    debug handler. CacheActive() gates both the call and the
		//    capability advertisement so deployments without --cache-be don't
		//    advertise a key they didn't fulfill.
		//
		//    The in-flight merge's table goes with the cache it stands in front
		//    of, whether or not a backend is flushed. The reply names no key for
		//    it: the table is part of the cache step, and the keys are a
		//    contract an out-of-repo prober reads.
		resetInflightMerges(deps)
		cacheBeFlushed := false
		if deps.cache != nil && deps.cache.CacheActive() {
			flushCtx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
			err := deps.cache.Flush(flushCtx)
			cancel()
			switch {
			case err == nil:
				cacheBeFlushed = true
			case status.Code(err) == codes.Unimplemented:
				utils.FormatWarning("cache-be does not implement FlushCache; treating as legacy pod", err)
			default:
				http.Error(w, fmt.Sprintf("cache-be flush failed: %v", err), http.StatusInternalServerError)
				return
			}
		}

		// MAG-2186: additionally recover endpoint health and cold-rebuild pairing so a
		// single /debug/reset-all returns the router to a serving state after an
		// all-providers-down stress burst. Disabled endpoints (Endpoint.Enabled=false from
		// MaxConsecutiveConnectionAttempts) and demoted providers otherwise persist across
		// tests and contaminate later runs. rebuildPairingFromConfig is a cold rebuild (no
		// re-probing) and a no-op when the pairing is already whole, so the historical
		// "leave pairing intact" stance no longer applies — and every existing
		// /debug/reset-all caller inherits the fix for free, with no test migration.
		if deps.router != nil {
			deps.router.rebuildPairingFromConfig()
		}
		resetEndpointHealth(deps)

		// Capability advertisement — hardcoded for in-process stores, plus a
		// conditional "cache-be" key when the external pod was actually
		// flushed. The test framework probes this body to decide between this
		// endpoint and the legacy 4-call dance. "seen-block" is retained for
		// external probers that still require the key: the per-user store it
		// named was retired by Topic C C-G, but reset-all now clears the
		// ChainState tip that replaced it (also advertised as "chain-state"), so
		// the key is honest again — a reset genuinely drops the tip. "cache-be"
		// signals MAG-1764 end-to-end coverage, "blocked-providers" signals
		// MAG-1810, and "endpoint-health" + "pairing" signal the MAG-2186
		// endpoint-health reset and cold pairing rebuild added above.
		//
		// "retries-manager" is retained on the same grounds as "seen-block": the
		// store it named is gone (the relay-retries hash cache went with the
		// speculative archive retry, which was its only writer), and the key is
		// part of the contract an out-of-repo prober reads. Its postcondition —
		// "no retry hash bans survive this call" — still holds, vacuously. Drop
		// the key only together with the prober that requires it.
		if cacheBeFlushed {
			writeDebugJSONf(w, `{"reset":true,"cleared":["optimizer","ristretto","retries-manager","session-manager","reported-providers","sticky-sessions","seen-block","chain-state","blocked-providers","endpoint-health","pairing","chain-trackers","probe-backoff","cache-be"]}`)
		} else {
			writeDebugJSONf(w, `{"reset":true,"cleared":["optimizer","ristretto","retries-manager","session-manager","reported-providers","sticky-sessions","seen-block","chain-state","blocked-providers","endpoint-health","pairing","chain-trackers","probe-backoff"]}`)
		}
	}))

	// POST /debug/reset-cache — flushes only the cache backend, the --cache-be pod
	// or the resp-cache store (MAG-2454): the BTC-safe, cache-only companion to
	// /debug/reset-all. A cache-behavior test previously had only reset-all, which
	// also resets session-manager state that trips a documented BTC-router
	// regression (MAG-2395) and resets optimizer scores, pairing, endpoint health
	// and chain-tracker state along with it — none of which a cache test wants
	// disturbed. Same pattern as /debug/reset-scores: a focused reset added
	// because reset-all's bundle is unsafe for one kind of test.
	//
	// CacheActive() gates it exactly as it gates reset-all's own cache-be step: a
	// deployment with no cache backend has nothing to flush, and this reports
	// that honestly (cleared: []) rather than erroring.
	//
	// Nothing else in this router is touched, but the backend holds more than
	// replies: under --shared-state it also carries the fleet's sticky-session
	// claims and the fleet tracker gate's endpoint observations, and Flush drops
	// those with the replies (the RESP backend every key under the router's
	// prefix, the sidecar its whole store). This pod's own sticky pins stay, where
	// reset-all clears them with the session-manager state.
	//
	// This does NOT call ProviderOptimizer.ResetState — reset-all's own comments
	// call that "the in-process Ristretto [response] reset", but what it actually
	// clears is providersStorage, the optimizer's QoS/score cache
	// (provider_optimizer.go's ResetState: "Discard all per-provider score
	// caches"), not a response cache. The Ristretto store is the cache-be pod's
	// own (ecosystem/cache), which Flush empties; every relay reply this router
	// caches lives in the backend flushed below. Clearing providersStorage here
	// would reset scores, which this endpoint's one job is to leave alone.
	mux.HandleFunc("/debug/reset-cache", debugMethod(http.MethodPost, func(w http.ResponseWriter, r *http.Request) {
		// The in-flight merge's table is this router's own part of the cache step, and goes with
		// the cache: its holds would otherwise outlive the flush by up to 30 s.
		resetInflightMerges(deps)
		if deps.cache == nil || !deps.cache.CacheActive() {
			writeDebugJSONf(w, `{"reset":true,"cleared":[]}`)
			return
		}
		flushCtx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		err := deps.cache.Flush(flushCtx)
		cancel()
		switch {
		case err == nil:
			writeDebugJSONf(w, `{"reset":true,"cleared":["cache-be"]}`)
		case status.Code(err) == codes.Unimplemented:
			utils.FormatWarning("cache-be does not implement FlushCache; treating as legacy pod", err)
			writeDebugJSONf(w, `{"reset":true,"cleared":[]}`)
		default:
			http.Error(w, fmt.Sprintf("cache-be flush failed: %v", err), http.StatusInternalServerError)
		}
	}))

	// POST /debug/reset-pairing — cold-rebuild every chain's pairing table from
	// the startup provider config, re-admitting providers the periodic spec
	// re-verifier (applyReverification) demoted. Additive companion to
	// /debug/reset-all, which intentionally leaves pairing intact (see the comment
	// above): long test runs accumulate demotions faster than the full passes
	// recover them, and a pod restart is otherwise the only way to readmit a
	// demoted primary. Cold — no re-probing; the simulator controls provider
	// behaviour in the tests this serves. No-op 200 (empty restored) when the
	// router is absent (test fixtures) so callers can probe it unconditionally.
	mux.HandleFunc("/debug/reset-pairing", debugMethod(http.MethodPost, func(w http.ResponseWriter, r *http.Request) {
		restored := map[string][]string{}
		if deps.router != nil {
			restored = deps.router.rebuildPairingFromConfig()
		}
		setDebugJSONHeader(w)
		body, err := json.Marshal(map[string]any{"reset": true, "restored": restored})
		if err != nil {
			// restored is map[string][]string — Marshal can't realistically fail;
			// emit a minimal valid body rather than a half-written response.
			fmt.Fprint(w, `{"reset":true,"restored":{}}`)
			return
		}
		w.Write(body)
	}))

	// GET /debug/verification — per chain, what each configured provider is failing, with
	// the start times smartrouter_provider_verification_failed publishes, and when its next
	// verification retry is due (MAG-3950). Read-only. It is what an automated test reads
	// instead of the logs or the metric.
	mux.HandleFunc("/debug/verification", debugMethod(http.MethodGet, func(w http.ResponseWriter, r *http.Request) {
		state := map[string]any{"chains": []verificationDebugChain{}}
		if deps.router != nil {
			state = deps.router.verificationDebugState()
		}
		writeDebugJSONValue(w, state, "failed to marshal verification state")
	}))

	// GET /debug/logs — return recent in-memory log records, optionally scoped
	// by request_id and/or a [from,to] time window, so an external test harness
	// can attach the router's logs to failing tests. The ring buffer is enabled
	// only in debug mode (see enableDebugRecorders); when it was never
	// enabled this returns an empty set. It holds the lines at or above
	// --log-level and every event utils.LogEvent writes (utils.EnableDebugLogBuffer).
	// Each line is an already-valid JSON object (zerolog JSON record); we
	// assemble the array by joining the raw bytes with commas rather than
	// re-marshalling.
	mux.HandleFunc("/debug/logs", debugMethod(http.MethodGet, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		requestID := q.Get("request_id")

		// from/to are RFC3339; empty or unparseable → zero time (ignored).
		var from, to time.Time
		if v := q.Get("from"); v != "" {
			if parsed, err := time.Parse(time.RFC3339, v); err == nil {
				from = parsed
			}
		}
		if v := q.Get("to"); v != "" {
			if parsed, err := time.Parse(time.RFC3339, v); err == nil {
				to = parsed
			}
		}

		// limit defaults to 5000, capped at the ring capacity.
		limit := 5000
		if v := q.Get("limit"); v != "" {
			if n, err := strconv.Atoi(v); err == nil && n > 0 {
				limit = n
			}
		}
		limit = min(limit, debugLogBufferCapacity)

		lines := utils.ReadDebugLogBuffer(requestID, from, to, limit)

		writeDebugJSONf(w, `{"count":%d,"lines":[`, len(lines))
		for i, line := range lines {
			if i > 0 {
				w.Write([]byte{','})
			}
			// Strip a trailing newline zerolog appends to each record so the
			// assembled array stays compact and valid.
			w.Write([]byte(strings.TrimRight(string(line), "\n")))
		}
		fmt.Fprint(w, "]}")
	}))

	// POST /debug/logs/clear — drop every buffered log record so a test can
	// start from a clean slate before exercising a scenario.
	mux.HandleFunc("/debug/logs/clear", debugMethod(http.MethodPost, func(w http.ResponseWriter, r *http.Request) {
		utils.ClearDebugLogBuffer()
		writeDebugJSONf(w, `{"cleared":true}`)
	}))

	// GET /debug/relay-end?guid=<Router-Guid> — the relay_end event of one request (MAG-4899), the object
	// its log line carries (docs/RELAY-END-EVENT.md), so a test asserts on the router's record of the
	// request it sent rather than searching the log. guid is the decimal Router-Guid of the reply.
	// X-Relay-End-Records says how many events were written with that GUID: 1 for every relay, a
	// retried one included, so a higher count is the router breaking that contract, and the body is
	// then the last of them. The store keeps the newest GUIDs, up to debugLogBufferCapacity of them and
	// relayEndStoreByteBudget bytes of records.
	//   200  the record
	//   400  no guid
	//   404  a GUID the store does not hold: never written, or dropped as older than the rest
	//   503  the store is not installed, which a router serving this mux never is
	mux.HandleFunc("/debug/relay-end", debugMethod(http.MethodGet, func(w http.ResponseWriter, r *http.Request) {
		guid := r.URL.Query().Get("guid")
		if guid == "" {
			http.Error(w, "guid is required: the Router-Guid of a reply", http.StatusBadRequest)
			return
		}
		line, writes, enabled := readRelayEnd(guid)
		if !enabled {
			http.Error(w, "relay_end records are not kept on this router", http.StatusServiceUnavailable)
			return
		}
		if writes == 0 {
			http.Error(w, "no relay_end record for guid "+guid, http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Relay-End-Records", strconv.Itoa(writes))
		_, _ = w.Write(line)
	}))

	// GET /debug/endpoint-state — per-endpoint poll-health + enable/recovery state (MAG-2202 endpoint 1).
	// Returns a flat array of self-describing records (ChainID + ApiInterface + NetworkAddress identify
	// each row; no object nesting), joining the per-endpoint observation record
	// (EndpointMonitor.SnapshotObservations: LatestBlock/ObservedAt/Source + poll-health) with the
	// endpoint's enable/recovery state (Endpoint.HealthSnapshot: Enabled/DisabledAt/
	// ConsecutiveHealthyProbes). Lets the automation suite verify F1 re-enable, recovery latency, the
	// relay-vs-poll Source gate, and failure-streak reset from the wire. Read-only; nil-router safe.
	mux.HandleFunc("/debug/endpoint-state", debugRowsHandler(deps, func(router *RPCSmartRouter) []map[string]any {
		rows := []map[string]any{}
		for chainKey, server := range router.rpcServers {
			if server == nil || server.endpointChainTrackerManager == nil || server.listenEndpoint == nil {
				continue
			}
			csm := router.sessionManagers[chainKey]
			if csm == nil {
				continue
			}
			observations := server.endpointChainTrackerManager.SnapshotObservations()
			backoffByURL := server.endpointChainTrackerManager.BackoffSnapshot()
			idle := server.endpointChainTrackerManager.IdleSnapshot(time.Now())
			for _, ep := range csm.GetAllDirectRPCEndpoints() {
				if ep == nil || ep.Endpoint == nil {
					continue
				}
				url := ep.Endpoint.NetworkAddress
				health := ep.Endpoint.HealthSnapshot()
				obs := observations[url] // zero value when no observation recorded yet
				trackerState, _, _ := server.endpointChainTrackerManager.GetTrackerState(url)
				rows = append(rows, map[string]any{
					"ChainID":        server.listenEndpoint.ChainID,
					"ApiInterface":   server.listenEndpoint.ApiInterface,
					"NetworkAddress": url,
					// The url label of rpc_endpoint_url_latest_block and its siblings, which
					// carry no part of the url: how an alert's url maps back to this row.
					"URLFingerprint":           metrics.URLFingerprint(url),
					"Enabled":                  health.Enabled,
					"DisabledAt":               debugTimeRFC3339(health.DisabledAt),
					"DisableReason":            string(health.DisableReason),
					"ConsecutiveHealthyProbes": health.ConsecutiveHealthyProbes,
					"ConsecutivePollFailures":  obs.ConsecutivePollFailures,
					"LastSuccessfulPoll":       debugTimeRFC3339(obs.LastSuccessfulPoll),
					"LatestBlock":              obs.LatestBlock,
					"ObservedAt":               debugTimeRFC3339(obs.ObservedAt),
					"Source":                   obs.Source.String(),
					"ReenableProbeFlaps":       health.ReenableProbeFlaps,
					// MAG-3986: Enabled is the event slot only. Usable is what selection
					// sees — Enabled AND no state reason. StateReasons lists head-stalled
					// with when it was added and the block it was stuck on; SameBlockCycles
					// and HighestBlockSince (how long the highest block has stood still,
					// MAG-5243) are the evidence that adds it, and a HighestBlockSeen or a
					// LastAnsweredBlock above the stuck block removes it. A LastAnsweredBlock
					// above HighestBlockSeen is an answer too far above the chain tip to be
					// taken as the url's highest block (MAG-6848).
					"Usable":            health.Usable,
					"StateReasons":      debugStateReasons(health.StateReasons),
					"SameBlockCycles":   obs.SameBlockCycles,
					"LastAnsweredBlock": obs.LastAnsweredBlock,
					"HighestBlockSeen":  obs.HighestBlockSeen,
					"HighestBlockSince": debugTimeRFC3339(obs.HighestBlockSince),
					"Provider":          ep.ProviderAddress,
					"Backup":            ep.Backup,
					// PollIntervalMs is the live dedicated-poll cadence: base when healthy,
					// exponentialBackoff-stretched when the endpoint has been failing. This is the
					// observable /debug/reset-probe-backoff returns to base (MAG-2395).
					"PollIntervalMs": backoffByURL[url].Milliseconds(),
					// TrackerState is the lifecycle state of the url's tracker. "not_tracked_by_design"
					// is a url with no tracker on purpose (MAG-5349): it serves only add-on collections
					// and none declares a way to read the head, so the poll fields above stay empty
					// for good and say nothing about its health.
					"TrackerState": string(trackerState),
					// HashPolling says whether this chain's tracker does block-hash work
					// (fork detection) and, when it does not, WHY — "off-operator-choice"
					// (--enable-fork-detection not set) vs "off-spec-no-block-by-num" (the
					// chain cannot serve hashes at all, so the flag would not help).
					"HashPolling": server.endpointChainTrackerManager.HashPollingMode().String(),
					// Idle mode (endpointstate/idle.go) — chain-level like HashPolling, repeated
					// per row so a row stands alone: "off" (not configured), "active", or "idle"
					// (no client relay within --chain-tracker-idle-after; polls paused, so the
					// poll-health fields above stop moving). WakeInProgress is the burst that
					// follows the relay ending an idle period, until its first poll lands.
					"IdleMode":        idleModeString(idle),
					"LastClientRelay": debugTimeRFC3339(idle.LastClientRelay),
					"IdleSince":       debugTimeRFC3339(idle.IdleSince),
					"WakeInProgress":  idle.WakeInProgress,
					// Parked backups (endpointstate/park.go): Parked is a backup nobody uses,
					// polled once per --chain-tracker-park-poll-interval. ReadingPredatesPark is
					// the block above being older than a poll that parking skipped, so nothing
					// judges the url by it.
					"Parked":              server.endpointChainTrackerManager.IsParked(url, time.Now()),
					"ReadingPredatesPark": server.endpointChainTrackerManager.ReadingPredatesPark(url),
				})
			}
		}
		return rows
	}))

	// GET /debug/chain-state — per-chain consensus/tip state (MAG-2202 endpoint 2). Flat array of
	// self-describing records (ChainID + ApiInterface). Raw, NON-TTL-gated snapshot
	// (ChainState.DebugSnapshot) so the suite can assert anti-lie outlier rejection, downward
	// realignment, TTL expiry, empty-snapshot baseline clearing, and cold-start bootstrap from the raw
	// (block, timestamp) pairs — a TTL-gated getter would hide exactly those transitions. Read-only;
	// nil-router safe.
	mux.HandleFunc("/debug/chain-state", debugRowsHandler(deps, func(router *RPCSmartRouter) []map[string]any {
		rows := []map[string]any{}
		for _, server := range router.rpcServers {
			if server == nil || server.chainState == nil || server.listenEndpoint == nil {
				continue
			}
			s := server.chainState.DebugSnapshot()
			rows = append(rows, map[string]any{
				"ChainID":           server.listenEndpoint.ChainID,
				"ApiInterface":      server.listenEndpoint.ApiInterface,
				"ObservedTip":       s.ObservedTip,
				"LastObservedAt":    debugTimeRFC3339(s.LastObservedAt),
				"ConsensusBaseline": s.ConsensusBaseline,
				"HasBaseline":       s.HasBaseline,
				"BaselineSince":     debugTimeRFC3339(s.BaselineSince),
				"Initialized":       s.Initialized,
				"TipFresh":          s.TipFresh,
				"BaselineFresh":     s.BaselineFresh,
				"Provisional":       s.Provisional,
			})
		}
		return rows
	}))

	// GET /debug/provider-routing — per-CSM routing-pool state (MAG-2202 endpoint 3). Flat array of
	// self-describing records (ChainID + ApiInterface): ValidAddresses / CurrentlyBlockedProviderAddresses
	// / BlockedBackupProviders, so the suite can confirm a re-enabled provider is actually back in the
	// routing pool rather than enabled-but-unroutable (F2). Read-only; nil-router safe.
	mux.HandleFunc("/debug/provider-routing", debugRowsHandler(deps, func(router *RPCSmartRouter) []map[string]any {
		rows := []map[string]any{}
		for _, csm := range router.sessionManagers {
			if csm == nil {
				continue
			}
			ep := csm.RPCEndpoint()
			s := csm.ProviderRoutingSnapshot()
			rows = append(rows, map[string]any{
				"ChainID":                           ep.ChainID,
				"ApiInterface":                      ep.ApiInterface,
				"ValidAddresses":                    s.ValidAddresses,
				"CurrentlyBlockedProviderAddresses": s.CurrentlyBlockedProviderAddresses,
				"BlockedBackupProviders":            s.BlockedBackupProviders,
				// Blocked answers WHY each of the above is out (MAG-2599); HeldOff covers the
				// providers that are eligible and healthy but are not being asked yet because
				// they rate-limited us. The three original keys are unchanged on purpose — the
				// MAG-2202 suite reads them by name.
				"Blocked": s.Blocked,
				"HeldOff": s.HeldOff,
			})
		}
		return rows
	}))

	// GET /debug/sticky-claims — per-endpoint cross-pod sticky-session claim outcomes (MAG-3860). Flat
	// array of self-describing records (ChainID + ApiInterface). SharedSticky says whether the fleet-wide
	// claim registry is wired (--shared-state with a cache backend that holds claims), and
	// SharedStickyReason says why when it is not: never requested, or requested and refused by the backend.
	// Outcomes holds the seven counts smartrouter_csm_sticky_claims_total carries, cumulative since the
	// process started, every outcome present. The counts are this process's alone: PodID names the process
	// that answered (endpointstate.LocalPodID: the host name and a per-process suffix), and the debug
	// Service balances across a router's pods, so a reader pins one pod (a port-forward) or compares two
	// readings only when their PodID matches. "adopted" is how a peer's claim shows up, which
	// Router-Provider-Address cannot show, because it reads the same whether a pod used its own claim or a
	// peer's; a pod that dropped its local copy of its own claim (invalidated) reads it back as adopted
	// too, and the registry does not say whose claim it holds, so the two cannot be split here.
	// /debug/reset-all is not such a case: it clears this pod's local pins and flushes the shared claims
	// with them (one cache backs both), so the next request re-claims (claimed), while peers keep their
	// confirmed local pins and keep serving the old upstream from local_hit until those pins age out.
	// That reset drops the pins through Clear(), so invalidated does not move on it. Without the registry
	// every count stays 0, so SharedSticky is what tells "off" from "never fired". Read-only; nil-router
	// safe.
	mux.HandleFunc("/debug/sticky-claims", debugRowsHandler(deps, func(router *RPCSmartRouter) []map[string]any {
		rows := []map[string]any{}
		podID := endpointstate.LocalPodID()
		for _, csm := range router.sessionManagers {
			if csm == nil {
				continue
			}
			ep := csm.RPCEndpoint()
			shared, outcomes := csm.StickyClaimCounts()
			rows = append(rows, map[string]any{
				"ChainID":            ep.ChainID,
				"ApiInterface":       ep.ApiInterface,
				"PodID":              podID,
				"SharedSticky":       shared,
				"SharedStickyReason": sharedStickyReason(shared, csm.SharedStickyRequested()),
				"Outcomes":           outcomes,
			})
		}
		return rows
	}))

	// GET /debug/relay-errors — the router's own count of node errors and protocol errors (MAG-4718).
	// One row per chain, interface, provider and method with a count above zero. The counts are the
	// router's record of each attempt it classified (relaycore.RelayErrorTally), kept beside the
	// Prometheus counters rather than read from them, so the route works on a router run without
	// --metrics-listen-address and its Method is the API name as relayed. NodeErrors and
	// ProtocolErrors stay two numbers: failover treats a node error and a protocol error
	// differently. Both are per attempt, so this is where an attempt the caller never saw (a retry
	// answered) shows its classification. Cumulative since the process started and cleared by no
	// /debug/reset-* route; PodID names the process, as on /debug/sticky-claims. Optional chain_id,
	// api_interface and provider narrow the rows.
	mux.HandleFunc("/debug/relay-errors", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "GET only", http.StatusMethodNotAllowed)
			return
		}
		rows := []map[string]any{}
		if deps.router != nil {
			q := r.URL.Query()
			chainID, apiInterface, provider := q.Get("chain_id"), q.Get("api_interface"), q.Get("provider")
			podID := endpointstate.LocalPodID()
			for _, count := range deps.router.relayErrors.Counts() {
				if (chainID != "" && count.ChainID != chainID) ||
					(apiInterface != "" && count.ApiInterface != apiInterface) ||
					(provider != "" && count.ProviderAddress != provider) {
					continue
				}
				rows = append(rows, map[string]any{
					"ChainID":         count.ChainID,
					"ApiInterface":    count.ApiInterface,
					"ProviderAddress": count.ProviderAddress,
					"Method":          count.Method,
					"NodeErrors":      count.NodeErrors,
					"ProtocolErrors":  count.ProtocolErrors,
					"PodID":           podID,
				})
			}
		}
		writeDebugRows(w, rows)
	})

	// GET /debug/relay-answers?request_id=<Router-Guid> — the answers one request's attempts handed
	// back, in the order they reached the router (MAG-4358, relaycore/relay_answers.go). One row per
	// answer, oldest first: which provider, the status it answered with, and the router's verdict
	// (success / node-error / protocol-error), or "unread" for an answer that arrived after the
	// router stopped reading for its reply, such as a write's other deliveries. ElapsedMs is the time
	// from the start of the request's relay processing to the answer. Seq is the order key, as on
	// /debug/cross-validation-events, so the rows are not sorted. Optional limit keeps the most
	// recent N rows. 503 when the recorder is not installed, so "nothing was recorded" never reads
	// as "nothing answered"; X-Relay-Answers-Dropped reports the answers the bounded ring evicted.
	mux.HandleFunc("/debug/relay-answers", debugMethod(http.MethodGet, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		limit, _ := strconv.Atoi(q.Get("limit"))
		answers, dropped, enabled := relaycore.ReadRelayAnswers(q.Get("request_id"), limit)
		if !enabled {
			http.Error(w, "relay answer recording is not enabled on this router", http.StatusServiceUnavailable)
			return
		}
		rows := make([]map[string]any, 0, len(answers))
		for _, answer := range answers {
			rows = append(rows, map[string]any{
				"Seq":             answer.Seq,
				"ArrivedAt":       debugTimeRFC3339(answer.ArrivedAt),
				"ElapsedMs":       answer.Elapsed.Milliseconds(),
				"ChainID":         answer.ChainID,
				"ApiInterface":    answer.ApiInterface,
				"RequestID":       answer.RequestID,
				"Method":          answer.Method,
				"ProviderAddress": answer.ProviderAddress,
				"StatusCode":      answer.StatusCode,
				"Outcome":         answer.Outcome,
			})
		}
		w.Header().Set("X-Relay-Answers-Dropped", strconv.FormatUint(dropped, 10))
		encodeDebugJSON(w, rows, "failed encoding relay answers response")
	}))

	// GET /debug/probe-loop — per-chain proactive-prober cycle telemetry (MAG-2202 endpoint 4). Flat
	// array of self-describing records (ChainID + ApiInterface): the configured --probe-loop-interval
	// cadence (CycleIntervalMs) plus a snapshot of the last completed runProbeCycle — start/duration,
	// endpoints scored, endpoints re-enabled (F1), and providers whose QoS sample fed no sync evidence
	// (F5). CyclesCompleted is the monotonic liveness counter for verifying the prober ticks on its own
	// cadence (F6). Read-only; nil-router safe. Timestamps/durations: RFC3339 + integer milliseconds.
	mux.HandleFunc("/debug/probe-loop", debugRowsHandler(deps, func(router *RPCSmartRouter) []map[string]any {
		rows := []map[string]any{}
		for _, server := range router.rpcServers {
			if server == nil || server.listenEndpoint == nil {
				continue
			}
			s := server.probeStats.snapshot()
			rows = append(rows, map[string]any{
				"ChainID":             server.listenEndpoint.ChainID,
				"ApiInterface":        server.listenEndpoint.ApiInterface,
				"CycleIntervalMs":     s.CycleIntervalMs,
				"CyclesCompleted":     s.CyclesCompleted,
				"LastCycleStartedAt":  debugTimeRFC3339(s.LastCycleStartedAt),
				"LastCycleDurationMs": s.LastCycleDurationMs,
				"EndpointsScored":     s.EndpointsScored,
				"ReEnabledCount":      s.ReEnabledCount,
				"SyncOmittedCount":    s.SyncOmittedCount,
				// Idle mode: the last cycle withheld its QoS feed / ran the head-stall step
				// remove-only (no new marks, releases still run) because the chain was idle or a
				// wake burst was still re-polling.
				"QoSFeedPausedIdle":   s.QoSFeedPausedIdle,
				"HeadStallPausedIdle": s.HeadStallPausedIdle,
				// MAG-3986 head-stall transitions, cumulative since process start.
				"StalledAdded":    s.StalledAdded,
				"StalledRemoved":  s.StalledRemoved,
				"StalledKept":     s.StalledKept,
				"StalledReleased": s.StalledReleased,
			})
		}
		return rows
	}))

	// POST /debug/poll-now — force ONE endpoint's ChainTracker to run its dedicated poll right now,
	// and answer only once that poll's result has been recorded (MAG-2649). Without it a test that
	// checks what a poll records has to sit out the per-endpoint cadence (avgBlockTime/divisor —
	// ~6-12 s on Ethereum) before it can look; with it the sequence becomes set up state →
	// trigger → read.
	//
	// Fidelity is the whole point: this triggers the production poll cycle
	// (chaintracker.ChainTracker.PollNow → fetchAllPreviousBlocksIfNecessary) on the tracker's own
	// poll goroutine — the same function the cadence timer calls. Nothing about the poll is
	// reimplemented here, so what the caller reads back is real router behavior with only the wait
	// removed: same parse, same observation write (LatestBlock/Source, ConsecutivePollFailures,
	// LastSuccessfulPoll), same endpoint-tip and per-chain tip updates, all completed before this
	// handler responds.
	//
	// Body: {"network_address": "<url>"} — required; optional "chain_id" / "api_interface" narrow
	// the match when the same URL is registered on more than one chain or interface. The response is
	// a row per matched endpoint (see /debug/endpoint-state for the shared field vocabulary), plus:
	//   Polled       — the record in this row IS this poll's, and may be trusted as fresh. False
	//                  means the record predates the call and says nothing about now: either nothing
	//                  was polled (tracker still starting, retrying its init, or stopped), or a poll
	//                  was started and did not finish inside the handler's budget. Assert on this
	//                  before reading any other field.
	//   PollError    — the poll ran and failed upstream. That is a legitimate outcome to assert on
	//                  (it is what increments ConsecutivePollFailures), so it answers 200, not 5xx.
	//                  Only ever set alongside Polled=true, so the pair cannot describe a failure
	//                  streak that was never recorded.
	//   TriggerError — why this row carries no trustworthy record, including the tracker's lifecycle
	//                  state. Set whenever Polled is false.
	//
	// Two deliberate limits, both to keep this from lying to a test:
	//   - It bypasses the relay traffic gate, so a fresh relay tip cannot silently turn the trigger
	//     into a no-op — but it therefore resets the gate's skip budget. Do not call it from a test
	//     that measures poll cadence, the idle-poll ceiling, the gate's skip behaviour, or failure
	//     backoff growth; those must measure real elapsed time (the poll's cadence state is
	//     untouched here precisely so they stay measurable).
	//   - It records ONE endpoint's poll. The per-chain consensus baseline is recomputed on its own
	//     tick, so /debug/chain-state's ConsensusBaseline is NOT guaranteed to have moved when this
	//     returns; the endpoint's own record and the chain's ObservedTip are.
	//
	// Two consequences worth knowing before writing a test against it.
	//
	// Assert Polled before reading any other field in a row. A false Polled with a "not awaited"
	// TriggerError is not a broken tracker: the poll is running and will record, this response just
	// could not wait for it. Retry, or narrow the match with chain_id / api_interface so fewer
	// endpoints share the budget — do not treat it as an endpoint fault.
	//
	// A head moved BACKWARD is not visible here. The poll runs and is recorded, but the endpoint tip
	// is block-monotonic — a lower block is held off as a late straggler until the stored tip goes
	// stale (StalenessWindow, ~120 s on Ethereum) — and the tracker does not walk its own head down
	// either. So a setup that rewinds a simulator's head and then triggers a poll reads back the
	// previous, higher block. That is the production anti-flap rule faithfully applied, not a failed
	// trigger.
	mux.HandleFunc("/debug/poll-now", debugMethod(http.MethodPost, func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			NetworkAddress string `json:"network_address"`
			ChainID        string `json:"chain_id"`
			ApiInterface   string `json:"api_interface"`
		}
		if !decodeDebugBody(w, r, &body) {
			return
		}
		if body.NetworkAddress == "" {
			http.Error(w, "network_address is required", http.StatusBadRequest)
			return
		}

		targets := resolvePollNowTargets(deps, body.NetworkAddress, body.ChainID, body.ApiInterface)
		if len(targets) == 0 {
			http.Error(w, "no ChainTracker registered for that endpoint", http.StatusNotFound)
			return
		}

		// Ceiling on the whole handler: one poll is bounded by the tracker's own fetch timeout, but
		// a request that arrives mid-cycle also waits for the in-flight poll first. Cap the sum so
		// this can never hang a test harness; the poll itself is unaffected and still completes.
		//
		// Deliberately ONE budget for all matched targets rather than one each, so a multi-target
		// address cannot multiply the worst-case hang by the number of matches. The cost is that a
		// late target can inherit a nearly-spent budget and report Polled=false with TriggerError set
		// — honest, and the reason PollNow reports the not-awaited case that way instead of claiming
		// a poll it did not witness. Narrow with chain_id / api_interface when a test needs every
		// matched endpoint to get a full budget.
		ctx, cancel := context.WithTimeout(r.Context(), debugPollNowTimeout)
		defer cancel()

		rows := []map[string]any{}
		polledAny := false
		for _, target := range targets {
			start := time.Now()
			obs, polled, err := target.monitor.PollNow(ctx, body.NetworkAddress)
			row := map[string]any{
				"ChainID":                 target.chainID,
				"ApiInterface":            target.apiInterface,
				"NetworkAddress":          body.NetworkAddress,
				"Polled":                  polled,
				"DurationMs":              time.Since(start).Milliseconds(),
				"PollError":               "",
				"TriggerError":            "",
				"LatestBlock":             obs.LatestBlock,
				"ObservedAt":              debugTimeRFC3339(obs.ObservedAt),
				"Source":                  obs.Source.String(),
				"ConsecutivePollFailures": obs.ConsecutivePollFailures,
				"LastSuccessfulPoll":      debugTimeRFC3339(obs.LastSuccessfulPoll),
			}
			switch {
			case polled:
				polledAny = true
				if err != nil {
					row["PollError"] = err.Error()
				}
			case err != nil:
				row["TriggerError"] = err.Error()
			}
			rows = append(rows, row)
		}
		// No matched endpoint produced a record this response can vouch for: say so in the status
		// line as well as the rows, so a harness that only checks the code does not read "nothing
		// usable happened" as success.
		//
		// 504 covers two causes, and TriggerError is what separates them — the code alone must not be
		// read as "the tracker is broken". Either no poll could be STARTED (still starting, retrying
		// its init, stopped — the lifecycle state is named), or one was started and outlived the
		// budget above, which says nothing about the tracker and everything about the upstream's
		// latency or the budget being shared across matched targets.
		if !polledAny {
			setDebugJSONHeader(w) // must precede WriteHeader
			w.WriteHeader(http.StatusGatewayTimeout)
		}
		writeDebugRows(w, rows)
	}))

	// GET /debug/provider-scores — the per-provider quality scores the router is holding RIGHT NOW:
	// the values it uses to decide where the next request goes (MAG-2707). Read-only.
	//
	// The router could already RESET these scores (/debug/reset-scores) but never read them: their
	// only exposure was Prometheus gauges on the metrics port, which is not published, so reading
	// them meant a hand-held tunnel — impossible from an automated run, and worse, when the tunnel
	// was down the read came back empty and the test passed having measured nothing.
	//
	// That failure mode dictates the error design here, and it is why this endpoint deliberately
	// breaks the convention of the other /debug state endpoints (which answer 200 [] when unwired):
	//   200  scores follow, in {"rows": [...], "chains_unavailable": [...]}. A provider that exists
	//        but has not been sampled yet IS included, with zero scores — that is a real answer, not
	//        an omission. chains_unavailable names any matched chain that produced NO rows, so a
	//        partly-populated multi-chain router cannot answer 200 while quietly omitting a chain
	//        (which would read as "that provider has no score" rather than "nothing was measured").
	//   404  chain_id was given and no optimizer is registered for it.
	//   503  NO scores could be obtained: no QoS sampler wired, no optimizer registered, or every
	//        matched chain has no providers known yet. The body names the chains, so a failing test
	//        says WHY rather than just "empty".
	// Never 200 with an empty, unexplained result — that is precisely the silent pass this endpoint
	// exists to end.
	//
	// Scores are computed ON DEMAND rather than served from the sampler's cache: that cache is empty
	// until the first tick and after /debug/reset-scores, so "not sampled yet" would be
	// indistinguishable from "no providers". Computing here also lets one test reset the scores, send
	// traffic, and read the result back in sequence. It publishes nothing — the usage-sink emit
	// belongs to the periodic sampler alone — so reading changes nothing about how the router behaves.
	//
	// Each row carries both score families, because they answer different questions: the RAW EWMA
	// values (AvailabilityScore, LatencyScore in seconds, SyncScore as lag in seconds) are what a
	// test asserting "this provider was not marked down" should read, while the Selection* values are
	// those same signals after normalisation, with Composite the number selection actually ranks on.
	// NetworkAddresses joins the row to /debug/endpoint-state (see providerEndpointURLs).
	mux.HandleFunc("/debug/provider-scores", debugMethod(http.MethodGet, func(w http.ResponseWriter, r *http.Request) {
		chainIDFilter := r.URL.Query().Get("chain_id")

		snapshot := deps.qosClient.SnapshotReports(chainIDFilter) // nil-receiver safe
		if len(snapshot.ChainsRegistered) == 0 {
			if chainIDFilter != "" {
				http.Error(w, fmt.Sprintf("no optimizer registered for chain_id %q", chainIDFilter), http.StatusNotFound)
				return
			}
			http.Error(w, "provider scores unavailable: no optimizer registered (or no QoS sampler wired)", http.StatusServiceUnavailable)
			return
		}
		if len(snapshot.Reports) == 0 {
			http.Error(w, fmt.Sprintf("provider scores unavailable: no providers known yet for %v", snapshot.ChainsUnavailable), http.StatusServiceUnavailable)
			return
		}

		urlsByProvider := providerEndpointURLs(deps)
		rows := make([]map[string]any, 0, len(snapshot.Reports))
		for _, report := range snapshot.Reports {
			addresses := urlsByProvider[report.ProviderAddress]
			if addresses == nil {
				addresses = []string{} // marshal as [] rather than null
			}
			rows = append(rows, map[string]any{
				"ChainID":          report.ChainId,
				"ProviderAddress":  report.ProviderAddress,
				"NetworkAddresses": addresses,
				"Epoch":            report.Epoch,
				"EntryIndex":       report.EntryIndex,
				"Timestamp":        debugTimeRFC3339(report.Timestamp),
				// Raw EWMA values, as stored: availability 0-1 (higher better), latency seconds and
				// sync lag seconds (lower better).
				"AvailabilityScore": report.AvailabilityScore,
				"LatencyScore":      report.LatencyScore,
				"SyncScore":         report.SyncScore,
				// The same signals normalised for weighted random selection, and the composite the
				// selection actually ranks on.
				"SelectionAvailability": report.SelectionAvailability,
				"SelectionLatency":      report.SelectionLatency,
				"SelectionSync":         report.SelectionSync,
				"SelectionStake":        report.SelectionStake,
				"SelectionComposite":    report.SelectionComposite,
				// How much each parameter contributed to the composite.
				"AvailabilityContribution": report.AvailabilityContribution,
				"LatencyContribution":      report.LatencyContribution,
				"SyncContribution":         report.SyncContribution,
				"StakeContribution":        report.StakeContribution,
				// Traffic-side context for interpreting the scores above.
				"ProviderStake":     report.ProviderStake,
				"NodeErrorRate":     report.NodeErrorRate,
				"SelectionCount":    report.SelectionCount,
				"SelectionRate":     report.SelectionRate,
				"SelectionQoSScore": report.SelectionQoSScore,
				"SelectionRNGValue": report.SelectionRNGValue,
			})
		}
		sortDebugRows(rows)

		encodeDebugJSON(w, providerScoresResponse{
			Rows:              rows,
			ChainsUnavailable: snapshot.ChainsUnavailable,
		}, "failed encoding provider scores response")
	}))

	// GET /debug/cross-validation-events — the cross-validation dissent the router actually recorded
	// (MAG-2772). Read-only.
	//
	// Same reason /debug/provider-scores exists (MAG-2707): the two surfaces that already held this
	// information could not be asserted on from an automated run. The info logs are diagnostic
	// evidence only by team rule, and smartrouter_cross_validation_mismatch_total sits on the
	// unpublished metrics port, where a down tunnel returns empty and the test passes having measured
	// nothing.
	//
	// It is EVENT-shaped rather than counter-shaped because the questions are per-request: which
	// provider dissented on THIS request, in which group. The counter's labels are
	// {spec, apiInterface, method, group, finality} — no provider, no request id — so counts can be
	// derived from these rows but these rows cannot be derived from the counter.
	//
	// One row per recorded comparison outcome, oldest first, from both recording paths (Source):
	//   reply-time  a content outlier seen before the reply — it is in the request's
	//               router-cross-validation-disagreeing-providers header.
	//   straggler   a provider that lost the race to quorum (it is in pending-providers) and whose
	//               late answer the async watcher resolved. EVERY resolution is recorded, not only
	//               dissent: an "agreed" row is the positive control a test asserting "no dissent
	//               happened" anchors on, and node-error / protocol-error / not-received rows say a
	//               late answer arrived broken or never arrived.
	//
	// Filters (all optional, ANDed): request_id (the Router-Guid response header value — NOT
	// /debug/logs' request_id, which is the caller's X-Request-Id), chain_id, outcome, limit (keeps
	// the most recent N). Status codes:
	//   200  the rows follow, as a flat JSON array; [] means the recorder was live and saw no dissent.
	//   503  the recorder is not installed, so nothing was being recorded and an empty answer would
	//        mean nothing. Structurally impossible on a router that serves this endpoint at all (the
	//        ring is installed by the same --debug-address condition that registers this mux), and
	//        answered anyway so the impossible case can never read as "no dissent".
	//
	// The ring is bounded; X-Cross-Validation-Events-Dropped reports how many events were evicted
	// since it was installed (or since the last clear), so truncation cannot pass for absence.
	mux.HandleFunc("/debug/cross-validation-events", debugMethod(http.MethodGet, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		limit := 0 // 0 = the whole ring
		if v := q.Get("limit"); v != "" {
			if n, err := strconv.Atoi(v); err == nil && n > 0 {
				limit = n
			}
		}
		events, dropped, enabled := readCrossValidationEvents(crossValidationEventFilter{
			RequestID: q.Get("request_id"),
			ChainID:   q.Get("chain_id"),
			Outcome:   q.Get("outcome"),
			Limit:     limit,
		})
		if !enabled {
			http.Error(w, "cross-validation event recording is not enabled on this router", http.StatusServiceUnavailable)
			return
		}
		rows := make([]map[string]any, 0, len(events))
		for _, event := range events {
			rows = append(rows, crossValidationEventRow(event))
		}
		// Deliberately NOT sortDebugRows: these are events, not state, and recording order is the
		// meaningful one — it is what pairs a reply-time dissent with the straggler that followed it.
		// Seq makes that order explicit for a caller that re-sorts.
		w.Header().Set("X-Cross-Validation-Events-Dropped", strconv.FormatUint(dropped, 10))
		encodeDebugJSON(w, rows, "failed encoding cross-validation events response")
	}))

	// POST /debug/cross-validation-events/clear — drop every recorded event so a test can isolate
	// itself from earlier traffic (MAG-2772). Optional for correctness — the rows are filterable by
	// request_id, which every test already holds — and provided because it is the same one-liner
	// /debug/logs/clear already offers. 503 when the recorder is not installed, so a clear that
	// cleared nothing is never reported as success.
	mux.HandleFunc("/debug/cross-validation-events/clear", debugMethod(http.MethodPost, func(w http.ResponseWriter, r *http.Request) {
		cleared, enabled := clearCrossValidationEvents()
		if !enabled {
			http.Error(w, "cross-validation event recording is not enabled on this router", http.StatusServiceUnavailable)
			return
		}
		writeDebugJSONf(w, `{"cleared":true,"events_cleared":%d}`, cleared)
	}))

	// POST /debug/reset-endpoint-health — focused companion to /debug/reset-all (MAG-2186):
	// re-enable every provider endpoint disabled by MaxConsecutiveConnectionAttempts
	// (Endpoint.Enabled=false), nothing else. The name mirrors Endpoint.ResetHealth() in the
	// source for discoverability.
	mux.HandleFunc("/debug/reset-endpoint-health", debugMethod(http.MethodPost, func(w http.ResponseWriter, r *http.Request) {
		reenabled := resetEndpointHealth(deps)
		writeDebugJSONf(w, `{"reset":true,"endpoints_reenabled":%d}`, reenabled)
	}))

	// POST /debug/reset-probe-backoff — clear the ChainTracker probe back-off on every endpoint so
	// each provider's poll schedule returns to base cadence (MAG-2395). reset-all and reset-scores
	// clear the back-off (fetchFails streak) too since MAG-4278; reset-endpoint-health and
	// reset-pairing do not, so without this a provider that failed before one of those keeps its
	// stretched schedule (up to BACKOFF_MAX_TIME = 1m) after it. Cadence only — nothing else is
	// touched here. The effect is observable as PollIntervalMs returning to base in
	// /debug/endpoint-state.
	mux.HandleFunc("/debug/reset-probe-backoff", debugMethod(http.MethodPost, func(w http.ResponseWriter, r *http.Request) {
		reset := resetAllProbeBackoff(deps)
		writeDebugJSONf(w, `{"reset":true,"endpoints_reset":%d}`, reset)
	}))

	// POST /debug/reset-chaintracker-rows — re-register every configured endpoint that lost its
	// ChainTracker row (MAG-2395). The epoch cleanup can delete a briefly-unhealthy provider's row
	// (MAG-2445); no other reset recreates it, so it returns only on a later ~15-minute rebuild or a
	// pod restart. This re-adds any missing row from the config/pairing set and is a no-op for rows
	// that already exist. "rows_ensured" is the number of configured endpoints checked;
	// "rows_created" is how many rows were actually (re)created.
	mux.HandleFunc("/debug/reset-chaintracker-rows", debugMethod(http.MethodPost, func(w http.ResponseWriter, r *http.Request) {
		ensured, created := reregisterChainTrackerRows(deps)
		writeDebugJSONf(w, `{"reset":true,"rows_ensured":%d,"rows_created":%d}`, ensured, created)
	}))

	// GET /debug/runtime-config — expose the router's live tuning values as JSON so the
	// test suite can read them at runtime instead of hardcoding copies that silently
	// drift when the source changes. Read-only; registered only in debug mode like the
	// rest of /debug/*. Values are read straight from their source symbols (and, for the
	// flag-bound vars, report the live value); the per-chain optimizer section is read
	// from the same optimizers map /debug/reset-scores uses.
	mux.HandleFunc("/debug/runtime-config", debugMethod(http.MethodGet, func(w http.ResponseWriter, r *http.Request) {
		toWeights := func(c provideroptimizer.UpstreamSelectorConfig) routerConfigOptimizerWeights {
			return routerConfigOptimizerWeights{
				AvailabilityWeight: c.AvailabilityWeight,
				LatencyWeight:      c.LatencyWeight,
				SyncWeight:         c.SyncWeight,
				StakeWeight:        c.StakeWeight,
				MinSelectionChance: c.MinSelectionChance,
				SelectionMode:      c.SelectionMode.String(),
			}
		}

		// Non-nil so the JSON is {} rather than null when no optimizers are wired
		// (e.g. test fixtures).
		perChain := map[string]routerConfigOptimizerWeights{}
		if optimizers != nil {
			optimizers.Range(func(chainID string, opt *provideroptimizer.ProviderOptimizer) bool {
				perChain[chainID] = toWeights(opt.GetUpstreamSelectorConfig())
				return true
			})
		}

		smConfig := SmartRouterStateMachineConfig()

		optimizerDefaults := provideroptimizer.DefaultUpstreamSelectorConfig()

		resp := routerConfigResponse{
			SchemaVersion: 1,

			MaxConsecutiveConnectionAttempts:                 routersession.BenchAfter(),
			TimeoutForEstablishingAConnection:                routersession.TimeoutForEstablishingAConnection.Milliseconds(),
			MaximumNumberOfFailuresAllowedPerConsumerSession: routersession.MaximumNumberOfFailuresAllowedPerConsumerSession,

			RelayRetryLimit:          relaycore.RelayRetryLimit,
			DisableBatchRequestRetry: relaycore.DisableBatchRequestRetry,

			MaximumNumberOfTickerRelayRetries: MaximumNumberOfTickerRelayRetries,
			SendRelayAttempts:                 SendRelayAttempts,

			EnableCircuitBreaker:    smConfig.EnableCircuitBreaker,
			CircuitBreakerThreshold: smConfig.CircuitBreakerThreshold,
			EnableTimeoutPriority:   smConfig.EnableTimeoutPriority,

			// TimePerCU is a uint64 of nanoseconds (not a time.Duration), so it is
			// divided by time.Millisecond rather than using .Milliseconds().
			TimePerCU:                int64(common.TimePerCU) / int64(time.Millisecond),
			MinimumTimePerRelayDelay: common.MinimumTimePerRelayDelay.Milliseconds(),
			DefaultTimeout:           common.DefaultTimeout.Milliseconds(),
			CacheTimeout:             common.CacheTimeout.Milliseconds(),

			ProbeUpdateWeight:         scoreutils.ProbeUpdateWeight,
			DefaultProbeUpdateWeight:  scoreutils.DefaultProbeUpdateWeight,
			MinAcceptableAvailability: scoreutils.MinAcceptableAvailability,
			HighCuThreshold:           scoreutils.HighCuThreshold,
			MidCuThreshold:            scoreutils.MidCuThreshold,

			AvailabilityWeight: optimizerDefaults.AvailabilityWeight,
			LatencyWeight:      optimizerDefaults.LatencyWeight,
			SyncWeight:         optimizerDefaults.SyncWeight,
			StakeWeight:        optimizerDefaults.StakeWeight,
			MinSelectionChance: optimizerDefaults.MinSelectionChance,

			PerChainOptimizer: perChain,
		}

		// resp is a flat struct of scalars + a string-keyed map — Marshal can't realistically fail.
		writeDebugJSONValue(w, resp, "failed to marshal router config")
	}))

	return mux
}

// idleModeString renders a chain's idle-mode state for /debug/endpoint-state: "off" when idle
// mode is not configured (so a reader cannot mistake an unconfigured chain for an active one),
// else "idle" or "active".
func idleModeString(snap endpointstate.IdleSnapshot) string {
	switch {
	case !snap.Enabled:
		return "off"
	case snap.Idle:
		return "idle"
	default:
		return "active"
	}
}

// debugTimeRFC3339 formats a timestamp for the read-only /debug/* state endpoints, matching the
// /debug/time convention (UTC RFC3339). A zero time renders as the empty string rather than the
// Go zero-date ("0001-01-01T00:00:00Z"), so a test can cheaply distinguish "never happened"
// (e.g. DisabledAt on an enabled endpoint) from a real instant.
func debugTimeRFC3339(t time.Time) string {
	return utils.FormatUTCRFC3339(t, "")
}

// debugRowKey is the deterministic sort key for a /debug/* state row: ChainID, then ApiInterface,
// then NetworkAddress (absent on chain/CSM rows → ""). comma-ok avoids a panic on the missing key.
func debugRowKey(m map[string]any) string {
	cid, _ := m["ChainID"].(string)
	api, _ := m["ApiInterface"].(string)
	na, _ := m["NetworkAddress"].(string)
	// ProviderAddress is the tiebreaker for rows keyed by provider rather than by endpoint
	// (/debug/provider-scores, MAG-2707). Without it every row of one chain shares a key and
	// sort.Slice — which is NOT stable — leaves their order to chance. Absent on every other row
	// type, where comma-ok yields "" and the key is unchanged.
	pa, _ := m["ProviderAddress"].(string)
	// Method splits one provider's rows on /debug/relay-errors (MAG-4718).
	method, _ := m["Method"].(string)
	return cid + "\x00" + api + "\x00" + na + "\x00" + pa + "\x00" + method
}

// sortDebugRows orders rows by debugRowKey in place, so Go map-iteration order never leaks into a
// response. Split out of writeDebugRows for the responses that wrap their rows in an envelope
// (/debug/provider-scores) and so cannot go through it.
func sortDebugRows(rows []map[string]any) {
	sort.Slice(rows, func(i, j int) bool { return debugRowKey(rows[i]) < debugRowKey(rows[j]) })
}

// writeDebugRows sorts the records deterministically (so Go map-iteration order never leaks into the
// response, keeping output stable for test fixtures and humans) and encodes them as a JSON array.
// rows is always non-nil, so an empty result encodes as [] rather than null.
func writeDebugRows(w http.ResponseWriter, rows []map[string]any) {
	sortDebugRows(rows)
	encodeDebugJSON(w, rows, "failed encoding debug response")
}

// setDebugJSONHeader marks a /debug/* response as JSON. Every debug body is JSON; the writers
// below call it, and the two handlers that stream or pick a status first call it directly.
func setDebugJSONHeader(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
}

// writeDebugJSONf writes a fixed-shape JSON body. The format is the whole body, so a handler's
// response shape stays readable at its call site.
func writeDebugJSONf(w http.ResponseWriter, format string, args ...any) {
	setDebugJSONHeader(w)
	fmt.Fprintf(w, format, args...)
}

// writeDebugJSONValue marshals v and writes it with no trailing newline, answering 500 with
// failMessage rather than a half-written body if v cannot be marshalled.
func writeDebugJSONValue(w http.ResponseWriter, v any, failMessage string) {
	setDebugJSONHeader(w)
	body, err := json.Marshal(v)
	if err != nil {
		http.Error(w, failMessage, http.StatusInternalServerError)
		return
	}
	w.Write(body)
}

// encodeDebugJSON streams v through a json.Encoder (which ends the body with a newline). The
// status line is already out by the time an encode can fail, so a failure is only logged, as
// failMessage.
func encodeDebugJSON(w http.ResponseWriter, v any, failMessage string) {
	setDebugJSONHeader(w)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		utils.FormatWarning(failMessage, err)
	}
}

// debugMethod answers 405 "<METHOD> only" to any request that is not method, the guard every
// /debug/* handler but GET /debug/time carries.
func debugMethod(method string, handler http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != method {
			http.Error(w, method+" only", http.StatusMethodNotAllowed)
			return
		}
		handler(w, r)
	}
}

// debugRowsHandler serves a read-only GET /debug/* state endpoint: collect builds the rows with the
// router's lock held, and a fixture without a router answers [] without calling it.
func debugRowsHandler(deps debugMuxDeps, collect func(router *RPCSmartRouter) []map[string]any) http.HandlerFunc {
	return debugMethod(http.MethodGet, func(w http.ResponseWriter, r *http.Request) {
		rows := []map[string]any{}
		withRouterLocked(deps, func(router *RPCSmartRouter) {
			rows = append(rows, collect(router)...)
		})
		writeDebugRows(w, rows)
	})
}

// decodeDebugBody decodes a small JSON request body into v, answering 400 "invalid JSON" when it
// does not parse. The body is capped at 1 KiB — orders of magnitude over any legitimate debug
// payload — so a caller cannot stream an unbounded body into the decoder.
func decodeDebugBody(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 1024)
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return false
	}
	return true
}

// decodeDebugOffset reads the {"offset_seconds": N} body both time-warp endpoints take and rejects
// what they cannot apply, answering 400 itself; ok is false once that response is written.
func decodeDebugOffset(w http.ResponseWriter, r *http.Request) (offsetSeconds float64, ok bool) {
	var body struct {
		OffsetSeconds float64 `json:"offset_seconds"`
	}
	if !decodeDebugBody(w, r, &body) {
		return 0, false
	}
	// Reject NaN / ±Inf — these cast to math.MinInt64 when converted to
	// time.Duration (int64), producing a huge negative offset.
	if math.IsNaN(body.OffsetSeconds) || math.IsInf(body.OffsetSeconds, 0) {
		http.Error(w, "offset_seconds must be a finite number", http.StatusBadRequest)
		return 0, false
	}
	// Reject negative offsets — backward shifts freeze the optimizer.
	if body.OffsetSeconds < 0 {
		http.Error(w, "offset_seconds must be >= 0 (no travel to the past)", http.StatusBadRequest)
		return 0, false
	}
	// Reject values above 24 h.
	if body.OffsetSeconds > maxDebugOffsetSeconds {
		http.Error(w, fmt.Sprintf("offset_seconds must be <= %g (24h)", maxDebugOffsetSeconds), http.StatusBadRequest)
		return 0, false
	}
	return body.OffsetSeconds, true
}

// subscriptionCollectionProbe reports whether the collection at `internalPath`
// carries a SUBSCRIBE api, for the addons a node-url declares. It is the
// transport half of the chain router's rule for generating per-path urls
// (chainlib/chain_router.go): a subscription collection is served over ws, and
// everything else over http.
func subscriptionCollectionProbe(chainParser chainlib.ChainParser) func(internalPath string, declaredAddons []string) bool {
	return func(internalPath string, declaredAddons []string) bool {
		// A name the spec does not define is ignored, as admission ignores it
		// (MAG-3950): addons holds the add-ons the spec does define.
		addons, _, _ := chainParser.SeparateAddonsExtensions(context.Background(), declaredAddons)
		if len(addons) == 0 {
			addons = append(addons, "")
		}
		for _, connectionType := range []string{"POST", ""} {
			for _, addon := range addons {
				collectionKey := chainlib.CollectionKey{
					InternalPath:   internalPath,
					Addon:          addon,
					ConnectionType: connectionType,
				}
				if chainParser.IsTagInCollection(spectypes.FUNCTION_TAG_SUBSCRIBE, collectionKey) {
					return true
				}
			}
		}
		return false
	}
}

// dialedNodeUrls is every url the router dials for these configured node urls:
// expandInternalPaths over the spec's internal paths. Verification, admission and
// the session build all read this one list, so a generated per-path url is checked
// with its own path's verifications rather than riding on the configured url's —
// on TON a bare base url has no root collection and so no checks at all, while the
// `/v2` url generated from it carries the chain-id check (MAG-4214).
func dialedNodeUrls(nodeUrls []common.NodeUrl, chainParser chainlib.ChainParser, apiInterface string) []common.NodeUrl {
	servesRoot := chainParser.IsInternalPathEnabled("", apiInterface, "")
	return expandInternalPaths(nodeUrls, chainParser.GetAllInternalPaths(), servesRoot, subscriptionCollectionProbe(chainParser))
}

// expandInternalPaths resolves each configured node-url into the set of urls
// the router will actually dial, one per internal path the spec serves.
//
// A relay for an api under an internal path has to reach the url that serves
// that path: a chain serving two API versions over two urls (TON: toncenter v2
// and tonindex v3) answers v3 apis out of the v2 upstream otherwise, which shows
// up as that vendor's 404 rather than as a routing fault.
//
//   - a url declaring `internal-path` IS that path's root and is taken as it
//     stands;
//   - a url declaring none is the shared root: it yields one url per other
//     internal path, with the path put under the url's own path and its query
//     kept after it (common.NodeURLWithInternalPath, the join the chain router
//     uses too, MAG-5259). A url whose path already ends in one of the spec's
//     paths serves that path as it stands and the others in its place, not
//     under it: toncenter's `.../api/v2` serves `/v3` at `.../api/v3`
//     (common.NodeURLForInternalPath, MAG-6275) — and stays
//     itself only when the spec serves a root collection (servesRoot). On a
//     spec with none (TON) no relay is ever routed to it, while its tracker
//     polled the spec-wide head request at the bare base, got a 404 every
//     poll, and pulled the provider's availability down (MAG-4214). It also
//     stays when the transport filter below skipped a path for it: that path
//     gets no url of its own, so its relays fall back to this one, as on main.
//     AVAX `/C/rpc` is such a path — it inherits ETH1's eth_subscribe, so an
//     https url never generates it, and a bare `.../ext/bc/C/rpc` url is the
//     only endpoint C-chain traffic reaches. A websocket url, and a url no path
//     could be generated from, stay as before;
//   - a path is generated only on the transport that serves it. A ws url
//     yields the spec's subscription collections and an http url yields the
//     rest, so STRK's `/ws/rpc/v0_8` is a wss endpoint and its `/rpc/v0_8` an
//     https one — never the crossed pair, which no upstream answers.
//
// A spec with no internal paths at all (almost every chain) returns the input
// unchanged.
func expandInternalPaths(nodeUrls []common.NodeUrl, internalPaths []string, servesRoot bool, servesSubscriptions func(internalPath string, declaredAddons []string) bool) []common.NodeUrl {
	nonRoot := make([]string, 0, len(internalPaths))
	for _, internalPath := range internalPaths {
		// A path is appended to a url, so only a url path can be expanded.
		// Specs also use the internal-path field as a plain collection LABEL
		// for inheritance ingredients — STRK's "HTTP-ONLY" / "WS-ONLY". Those
		// are disabled today, so the parser never reports them, but the idiom
		// is in the spec repo and an enabled one would otherwise generate
		// `https://host` + `HTTP-ONLY`. Skipping it leaves the provider with no
		// endpoint for that path, which the selection filter reads as "not
		// populated for this provider" and falls back to today's behaviour.
		if strings.HasPrefix(internalPath, "/") {
			nonRoot = append(nonRoot, internalPath)
		}
	}
	if len(nonRoot) == 0 {
		return nodeUrls
	}
	// Deterministic: the endpoint list feeds session selection, and a map's
	// iteration order would reshuffle it every boot.
	sort.Strings(nonRoot)

	expanded := make([]common.NodeUrl, 0, len(nodeUrls))
	// An operator can declare the base url AND a pinned url that happens to
	// equal base+path. Both are legitimate; emitting the same entry twice would
	// just probe it twice and register it twice in the metrics. Only an entry
	// equal in full is a duplicate: two entries on one url that differ in their
	// key, timeout or add-ons are verified and dialed each on its own, as they
	// are configured (MAG-4214 review).
	add := func(nodeUrl common.NodeUrl) {
		if slices.ContainsFunc(expanded, func(e common.NodeUrl) bool { return reflect.DeepEqual(e, nodeUrl) }) {
			return
		}
		expanded = append(expanded, nodeUrl)
	}
	for _, nodeUrl := range nodeUrls {
		if nodeUrl.InternalPath != "" {
			add(nodeUrl)
			continue
		}
		// gRPC node-urls are a bare host:port and do not parse as a url; the
		// chain router reads those as non-ws too.
		isWs, err := chainlib.IsUrlWebSocket(nodeUrl.Url)
		if err != nil {
			isWs = false
		}
		var generatedUrls []common.NodeUrl
		skippedPath := false
		for _, internalPath := range nonRoot {
			// The transport has to serve the collection: a ws url answers the
			// spec's subscription collections and an http url the rest. On every
			// scheme, a STRK config carrying both `https://` and `wss://` would
			// also get the crossed pair (`https://host/ws/rpc/v0_8`,
			// `wss://host/rpc/v0_9`) — urls no upstream serves, which relays for
			// that path would then be routed onto.
			if isWs != servesSubscriptions(internalPath, nodeUrl.Addons) {
				skippedPath = true
				continue
			}
			generated := nodeUrl
			if common.NodeURLEndsInPath(nodeUrl.Url, internalPath) {
				// The url's path already ENDS in this path — an operator who baked
				// the version into the url instead of declaring `internal-path`
				// (`https://vendor/rpc/v0_8`, no field), a key in its query or a
				// trailing slash after it included (MAG-5259). It is the endpoint
				// for that path as it stands; appending would ask the vendor for
				// `/rpc/v0_8/rpc/v0_8`. On a spec with a root collection it also
				// stays the root endpoint, added below, which is what that config
				// serves today.
				generated.InternalPath = internalPath
				generatedUrls = append(generatedUrls, generated)
				continue
			}
			// A url whose path ends in another of the spec's paths serves this one in that one's
			// place (`.../api/v2` serves `/v3` at `.../api/v3`), not under it (MAG-6275).
			generated.Url = common.NodeURLForInternalPath(nodeUrl.Url, internalPath, nonRoot)
			generated.InternalPath = internalPath
			generatedUrls = append(generatedUrls, generated)
		}
		if servesRoot || isWs || skippedPath || len(generatedUrls) == 0 {
			add(nodeUrl)
		}
		for _, generated := range generatedUrls {
			add(generated)
		}
	}
	return expanded
}

// registerEndpointMetrics registers one node url of a provider with the metrics manager: the raw
// url, used for URL->name resolution in the ChainTracker callbacks and never exported (the per-url
// series carry its fingerprint); the provider name, the endpoint_id of every Prometheus metric; and the spec path the url
// serves, the internal_path label of its per-url series (MAG-4204).
func registerEndpointMetrics(mm *metrics.SmartRouterMetricsManager, rpcEndpoint *routersession.RPCEndpoint, url common.NodeUrl, providerName string) {
	if mm == nil {
		return
	}
	mm.RegisterEndpoint(rpcEndpoint.ChainID, rpcEndpoint.ApiInterface, url.Url, providerName)
	mm.RegisterEndpointInternalPath(url.Url, url.InternalPath)
}

// observeConnections reports the connections conn opens as those of the provider entry named
// providerName (rpc_endpoint_connection*).
func observeConnections(mm *metrics.SmartRouterMetricsManager, rpcEndpoint *routersession.RPCEndpoint, providerName string, conn routersession.DirectRPCConnection) {
	if mm == nil {
		return
	}
	switch conn := conn.(type) {
	case *routersession.HTTPDirectRPCConnection:
		conn.SetConnObserver(mm.EndpointConnections(rpcEndpoint.ChainID, rpcEndpoint.ApiInterface, providerName,
			metrics.ConnTransportHTTP, conn.GetProtocol() == routersession.DirectRPCProtocolHTTPS))
	case *routersession.WebSocketDirectRPCConnection:
		conn.SetConnObserver(mm.EndpointConnections(rpcEndpoint.ChainID, rpcEndpoint.ApiInterface, providerName,
			metrics.ConnTransportWebSocket, conn.GetProtocol() == routersession.DirectRPCProtocolWSS))
	case *routersession.GRPCDirectRPCConnection:
		// The pool can find that a grpc:// url serves TLS and use it, so every gRPC url may.
		conn.SetConnObserver(mm.EndpointConnections(rpcEndpoint.ChainID, rpcEndpoint.ApiInterface, providerName,
			metrics.ConnTransportGRPC, true))
	}
}

func (rpsr *RPCSmartRouter) CreateSmartRouterEndpoint(
	ctx context.Context,
	rpcEndpoint *routersession.RPCEndpoint,
	errCh chan error,
	optimizers *common.SafeSyncMap[string, *provideroptimizer.ProviderOptimizer],
	chainMutexes map[string]*sync.Mutex,
	options *rpcSmartRouterStartOptions,
	smartRouterIdentifier string,
	rpcSmartRouterMetrics *metrics.RPCLogs,
	smartRouterOptimizerQoSClient *metrics.OptimizerQoSClient,
	smartRouterMetricsManager *metrics.SmartRouterMetricsManager,
	relaysMonitorAggregator *metrics.RelaysMonitorAggregator,
) (err error) {
	// Configuration barrier (MAG-3604): the endpoint arrives once its spec-backed policy checks have a
	// verdict, and holds until every sibling has arrived. Arrival is idempotent and also deferred, so no
	// return before that point — nor a panic — can leave a sibling waiting; such a return counts as a
	// failure, which every return before the checks is. err is the named result so the deferred arrival
	// carries the error the early return carried.
	arrived := false
	arriveAtBarrier := func(verdict error) {
		if arrived {
			return
		}
		arrived = true
		if options.bootBarrier != nil {
			options.bootBarrier.arrive(verdict)
		}
	}
	defer func() {
		verdict := err
		if verdict == nil {
			verdict = errBootAbortedBeforeConfigCheck
		}
		arriveAtBarrier(verdict)
	}()

	chainParser, err := chainlib.NewChainParser(rpcEndpoint.ApiInterface)
	if err != nil {
		err = utils.FormatError("failed creating chain parser", err, utils.Attribute{Key: "endpoint", Value: rpcEndpoint})
		errCh <- err
		return err
	}
	chainID := rpcEndpoint.ChainID
	// A client gRPC request whose block the parser could not read for want of a method
	// definition is counted per chain, with the reason (MAG-4563).
	if grpcParser, ok := chainParser.(*chainlib.GrpcChainParser); ok {
		grpcParser.SetUnreadBlockObserver(func(reason string) {
			smartRouterMetricsManager.RecordGRPCRequestBlockUnread(rpcEndpoint.ChainID, rpcEndpoint.ApiInterface, reason)
		})
	}
	// The chain's gRPC method definitions, from any of its providers, one store per way its urls
	// resolve them (MAG-5134): nil on other interfaces.
	chainDescriptors := chainlib.GrpcChainDescriptors(chainParser)

	// The spec, from the catalog Start loaded once (MAG-5601): the bundle, with the --use-static-spec
	// sources over it. An endpoint created on its own loads its own catalog.
	specCatalog := options.specCatalog
	if specCatalog == nil {
		specCatalog, err = loadSpecCatalog(ctx, options.cmdFlags.BundledSpecDir, options.cmdFlags.StaticSpecPaths, options.cmdFlags.GitHubToken, options.cmdFlags.GitLabToken)
		if err != nil {
			err = utils.FormatError("failed loading specs", err, utils.Attribute{Key: "endpoint", Value: rpcEndpoint})
			errCh <- err
			return err
		}
	}
	specLoad, err := staticspec.LoadSpecFromCatalog(chainParser, specCatalog, *rpcEndpoint)
	if err != nil {
		err = utils.FormatError("failed loading static spec", err, utils.Attribute{Key: "endpoint", Value: rpcEndpoint})
		errCh <- err
		return err
	}
	// The write-method lock's gauge, written for every endpoint, 0 included (MAG-5593): the lock ran
	// before the first scrape, so an alert reads the value, not an increase.
	smartRouterMetricsManager.SetSpecLockEnforced(chainID, rpcEndpoint.ApiInterface, metrics.SpecLockRuleStateful, specLoad.WriteLock.Count(rpcEndpoint.ApiInterface))
	// The error policy's boot check, the same way: every reason for every endpoint, 0 included
	// (PRD §5.6, MAG-5847), a failed source file's among them (MAG-5601).
	smartRouterMetricsManager.SetSpecPolicyFallback(chainID, rpcEndpoint.ApiInterface, staticspec.PolicyFallbackReasons, specLoad.PolicyFallbackReason())
	// The chain's route words on REST, whose requests name their api by URL: a request that matches
	// no api is labelled by its own path, and a segment of 16 or more characters is kept only when
	// the spec names it (MAG-5258).
	if rpcEndpoint.ApiInterface == spectypes.APIInterfaceRest {
		smartRouterMetricsManager.RegisterRouteWords(chainID, rpcEndpoint.ApiInterface, chainlib.RouteWords(chainParser, rpcEndpoint.ApiInterface))
	}
	// Whether the chain's write rows act on this interface (PRD §2.1, MAG-5609), 0 included: the
	// chain's unknown-write alert reads it.
	chainPolicy := common.ChainErrorPolicyOf(chainID)
	smartRouterMetricsManager.SetSpecWriteRows(chainID, rpcEndpoint.ApiInterface, chainPolicy.WriteRowsAct(rpcEndpoint.ApiInterface))
	if stage := common.CurrentSpecRowsStage(); stage != common.SpecRowsStageShadow && chainPolicy != nil && !chainPolicy.MayAct() {
		utils.FormatWarning("The spec error rows stage lets spec rows act, but not every spec source this router loaded is pinned to one lava-specs commit: the chain's rows are counted, never used", nil,
			utils.LogAttr("chain_id", chainID), utils.LogAttr("api_interface", rpcEndpoint.ApiInterface), utils.LogAttr("stage", string(stage)))
	}

	// The spec is loaded: check the cross-validation policies this endpoint is held to against it, then
	// hold here until every endpoint has done the same (MAG-3604; see cross_validation_boot.go). A refusal
	// returns before a provider is dialed or a listener bound — on this endpoint, and through the barrier
	// on every other — instead of after the siblings have started serving.
	if err = crossValidationBootCheck(rpcEndpoint, chainParser); err != nil {
		err = utils.FormatError("invalid cross-validation configuration", err, utils.Attribute{Key: "endpoint", Value: rpcEndpoint})
		errCh <- err
		return err
	}
	arriveAtBarrier(nil)
	if options.bootBarrier != nil {
		if abort := options.bootBarrier.wait(); abort != nil {
			// The endpoint that failed reported its own error; this one is not repeated into errCh, so the
			// first error Start reads is the cause.
			return utils.FormatWarning("startup aborted before this endpoint bound a listener: another endpoint refused its configuration", abort, utils.Attribute{Key: "endpoint", Value: rpcEndpoint})
		}
	}

	// Filter the relevant static providers.
	// IMPORTANT: filter on both ChainID *and* ApiInterface. A single chain (e.g. COSMOSHUB)
	// can expose several api-interfaces (rest, grpc, tendermintrpc); selecting only by
	// ChainID would let, say, the grpc endpoint pick a rest provider as its chain
	// tracker source. The chain tracker would then craft a grpc-shaped GET_BLOCKNUM
	// message (from the grpc chainParser) but dispatch it through the rest proxy,
	// which fails with "invalid message type in rest" and aborts startup.
	//
	// Backup providers are filtered the same way (they are needed for policy derivation).
	relevantStaticProviderList := providersServing(options.staticProvidersList, rpcEndpoint)
	relevantBackupProviderList := providersServing(options.backupProvidersList, rpcEndpoint)

	if len(relevantStaticProviderList) == 0 && len(relevantBackupProviderList) == 0 {
		err = utils.FormatError("no static or backup providers configured for chain", nil,
			utils.Attribute{Key: "chainID", Value: chainID})
		errCh <- err
		return err
	}

	// Auto-derive policy from BOTH static and backup providers' addons
	// This configures the extension parser and allowed addons based on what ALL providers support
	addonsMap := make(map[string]struct{})
	extensionsMap := make(map[string]struct{})

	// IMPORTANT: Always allow the default addon (empty string) for standard APIs
	// Without this, all standard requests without explicit addons will fail validation
	addonsMap[""] = struct{}{}

	// Scan both tiers' providers for addons
	for _, provider := range slices.Concat(relevantStaticProviderList, relevantBackupProviderList) {
		for _, nodeUrl := range provider.NodeUrls {
			for _, addon := range nodeUrl.Addons {
				// Add the addon itself to policy
				addonsMap[addon] = struct{}{}
				// If provider has "archive" addon, also allow "archive" extension
				// This enables the archive retry mechanism to work correctly
				if addon == "archive" {
					extensionsMap["archive"] = struct{}{}
				}
				// Future addon->extension mappings can be added here
			}
		}
	}

	// Convert maps to slices for the policy struct
	addons := make([]string, 0, len(addonsMap))
	for addon := range addonsMap {
		addons = append(addons, addon)
	}
	extensions := make([]string, 0, len(extensionsMap))
	for ext := range extensionsMap {
		extensions = append(extensions, ext)
	}

	// Apply the derived policy to the chain parser if we found any addons or extensions
	if len(addons) > 0 || len(extensions) > 0 {
		policy := staticPolicy{
			addons:       addons,
			extensions:   extensions,
			apiInterface: rpcEndpoint.ApiInterface,
		}
		err = chainParser.SetPolicy(policy, chainID, rpcEndpoint.ApiInterface)
		if err != nil {
			utils.FormatWarning("Failed to set auto-derived policy", err,
				utils.Attribute{Key: "chainID", Value: chainID},
				utils.Attribute{Key: "apiInterface", Value: rpcEndpoint.ApiInterface})
		} else {
			utils.FormatInfo("Auto-derived policy from static providers",
				utils.Attribute{Key: "chainID", Value: chainID},
				utils.Attribute{Key: "apiInterface", Value: rpcEndpoint.ApiInterface},
				utils.Attribute{Key: "addons", Value: addons},
				utils.Attribute{Key: "extensions", Value: extensions})
		}
	}

	_, averageBlockTime, _, _ := chainParser.ChainBlockStats()
	var optimizer *provideroptimizer.ProviderOptimizer

	// Create chain assets with mutex protection
	chainMutexes[chainID].Lock()
	defer chainMutexes[chainID].Unlock()

	// Create / Use existing optimizer
	// Smart-router serves each relay from a single selected provider (cross-validation
	// aside), so the optimizer's wanted-concurrency is always 1. The legacy
	// --concurrent-providers flag fed a write-only optimizer field and is removed.
	newOptimizer := provideroptimizer.NewProviderOptimizer(options.strategy, averageBlockTime, 1, smartRouterOptimizerQoSClient, chainID)
	newOptimizer.ConfigureUpstreamSelector(options.upstreamSelectorConfig)
	optimizer, loaded, err := optimizers.LoadOrStore(chainID, newOptimizer)
	if err != nil {
		errCh <- err
		return utils.FormatError("failed loading optimizer", err, utils.LogAttr("endpoint", rpcEndpoint.Key()))
	}

	if !loaded && smartRouterOptimizerQoSClient != nil {
		// if this is a new optimizer, register it in the smartRouterOptimizerQoSClient
		smartRouterOptimizerQoSClient.RegisterOptimizer(optimizer, chainID)
	}

	// Create active subscription provider storage for each unique chain
	activeSubscriptionProvidersStorage := routersession.NewActiveSubscriptionProvidersStorage()
	sessionManager := routersession.NewSessionManager(rpcEndpoint, optimizer, smartRouterMetricsManager, smartRouterIdentifier, activeSubscriptionProvidersStorage)
	// Every name in the router's config, verified or not, on any chain or interface, so a
	// router-select-provider name that a provider out of rotation carries is not answered as not
	// configured (MAG-3800). The session manager's own lists hold the verified providers only. A
	// provider configured only for another chain or interface has no URL for this route, which is
	// the provider-unavailable reply, not the caller's mistake: only a name the router does not
	// have at all is (Part I R-Q).
	// A provider every url of which was refused for its config is still a configured name
	// (configuredProviderNames, read before the refusal): pinning it is unavailable, not unknown.
	configuredNames := options.configuredProviderNames
	if configuredNames == nil {
		configuredNames = configuredProviderNames(options.staticProvidersList, options.backupProvidersList)
	}
	sessionManager.SetConfiguredProviderNames(configuredNames)
	// Cross-pod sticky sessions. Gated on --shared-state, the same operator signal the chain-tip
	// and tracker-gate sharing use: "this chain runs on several replicas behind one cache". A
	// single-replica router needs no registry, and its absence leaves stickiness pod-local.
	// Claim lifetime is sized in epochs, which every pod derives from wall clock identically, so
	// no clock agreement is needed between them.
	if options.stateShare {
		epochDuration := rpsr.epochTimer.GetEpochDuration()
		// Readers honour a claim for two epochs, so the store must keep it at least that long.
		// The store clamps what it is asked for, and a long epoch can push the request past the
		// ceiling — leaving a window where the claim is gone while pods still route on their
		// local copies, which is the split this feature removes. A pod that is told how long the
		// store still holds a claim follows the store and has no such window (MAG-4128); behind a
		// cache server too old to say, it still does. Warn rather than fail: the feature still
		// helps, and refusing to start over a tuning choice is worse.
		if wanted := epochDuration * routersession.StickyClaimEpochSpan; wanted > cachecore.MaxStickyTTL {
			utils.FormatWarning("cross-pod sticky sessions: epoch duration exceeds the claim TTL ceiling; a claim lives no longer than the ceiling, and behind a cache server that does not report a claim's remaining life it may expire while pods still honour it", nil,
				utils.LogAttr("epochDuration", epochDuration),
				utils.LogAttr("requestedClaimTTL", wanted),
				utils.LogAttr("ceiling", cachecore.MaxStickyTTL),
				utils.LogAttr("chain", rpcEndpoint.ChainID),
			)
		}
		sessionManager.SetSharedStickyStore(performance.NewCacheStickyStore(options.cache), epochDuration)
	}

	// Read per manager rather than once for the process: one manager serves one chain +
	// api-interface, so the value is already scoped where a per-chain override would need it.
	sessionManager.SetStatefulToBackup(viper.GetBool(common.StatefulToBackupFlag))

	// Store session manager in router for epoch timer callbacks
	sessionManagerKey := rpcEndpoint.Key() // chainID-apiInterface
	rpsr.mu.Lock()
	rpsr.sessionManagers[sessionManagerKey] = sessionManager
	rpsr.mu.Unlock()

	admissions := newAdmissionRegistry()
	admissionFor, recordAdmission := admissions.admissionFor, admissions.record

	// Helper function to convert provider endpoints to sessions
	convertProvidersToSessions := func(providerList []*routersession.RPCStaticProviderEndpoint) map[uint64]*routersession.ProviderSessions {
		sessions := make(map[uint64]*routersession.ProviderSessions)
		// Every connection built below, so the readiness step at the end of this
		// function can run before any of them is reachable by a relay (MAG-2860).
		createdConnections := []routersession.DirectRPCConnection{}
		for idx, provider := range providerList {
			// Only process providers matching this endpoint's API interface
			if provider.ApiInterface != rpcEndpoint.ApiInterface || provider.ChainID != rpcEndpoint.ChainID {
				continue
			}

			endpoints := []*routersession.Endpoint{}
			// The dialed list is the one admission verified (dialedNodeUrls), expanded
			// with each url's declared add-ons: its subscription probe resolves a
			// collection from them to decide ws-vs-http, so narrowing them first would
			// move endpoints in or out per internal path as a side effect of admission
			// (MAG-3326 review). Each url, generated ones included, was verified on its
			// own path and is dropped alone when refused (MAG-4214). Service admission
			// is applied per endpoint below.
			admission := admissionFor(provider)
			dialed := dialedNodeUrls(provider.NodeUrls, chainParser, provider.ApiInterface)
			for _, url := range admittedNodeUrls(provider, dialed, admission) {
				admittedServices, keep := admittedServicesFor(chainParser, admission, url)
				if !keep {
					// A url that serves only its add-ons and kept none has nothing left.
					// Building it anyway would empty its service list, flip
					// ServesBaseCollection() to true, and hand a node its operator
					// declared cannot answer the base collection back to base traffic.
					utils.FormatWarning("dropping node url: every add-on it declared was refused", nil,
						utils.LogAttr("endpoint", metrics.NodeLogName(provider.Name, url.Url)),
						utils.LogAttr("addons", url.Addons),
						utils.LogAttr("provider", provider.Name),
					)
					continue
				}
				extensions := map[string]struct{}{}
				for _, extension := range admittedServices {
					extensions[extension] = struct{}{}
				}

				// standalone-addons only means anything for a url that declares an
				// actual add-on COLLECTION. Addons here is the raw config list, which
				// mixes add-ons and extensions, and Endpoint.Addons/.Extensions are
				// both populated from it above. So on a url whose entries are all
				// extension names the opt-out would make the endpoint eligible for
				// nothing at all: extension traffic carries addon "" with the
				// extension in a separate slice, and CheckSupportForServices would
				// fail the base check before reaching the extension loop. Admission
				// passes (no verifications), and the endpoint silently serves no
				// traffic — a config typo with no diagnostic.
				standaloneAddons := url.StandaloneAddons
				if standaloneAddons {
					declaredAddons, _, sepErr := chainParser.SeparateAddonsExtensions(ctx, admittedServices)
					if sepErr != nil || len(declaredAddons) == 0 {
						utils.FormatWarning("ignoring standalone-addons: url declares no add-on collection", sepErr,
							utils.LogAttr("endpoint", metrics.NodeLogName(provider.Name, url.Url)),
							utils.LogAttr("addons", url.Addons),
							utils.LogAttr("provider", provider.Name),
							utils.LogAttr("hint", "standalone-addons names add-on collections; extension names belong in addons but do not opt a url out of the base collection"),
						)
						standaloneAddons = false
					}
				}

				// Create DirectRPCConnection for smart router (direct mode)
				// Use default parallel connections for HTTP connection pooling
				// Pass ApiInterface for proper protocol detection (bare host:port → gRPC when interface is gRPC)
				directConn, err := routersession.NewDirectRPCConnection(
					ctx,
					url,
					uint(routersession.MaximumStreamsOverASingleConnection),
					provider.ApiInterface, // Used for protocol detection when URL has no scheme
				)
				if err != nil {
					utils.FormatWarning("failed to create direct RPC connection", metrics.NodeError(err, provider.Name, url.Url),
						utils.LogAttr("endpoint", metrics.NodeLogName(provider.Name, url.Url)),
						utils.LogAttr("provider", provider.Name),
					)
					continue
				}

				observeConnections(smartRouterMetricsManager, rpcEndpoint, provider.Name, directConn)

				utils.FormatDebug("created direct RPC connection",
					utils.LogAttr("endpoint", metrics.NodeLogName(provider.Name, url.Url)),
					utils.LogAttr("protocol", directConn.GetProtocol()),
					utils.LogAttr("provider", provider.Name),
				)
				// A check verification could not run, for want of a method definition no provider
				// of the chain has given, proves nothing either way: the url serves only as a
				// route's last url, and its replies are never cached (MAG-5134). A later pass that
				// runs the check moves the admission, and the rebuilt endpoint is not held.
				held := admission.HoldsURL(url)
				// A gRPC connection reads the method definitions the chain's other providers
				// gave when its own node gives none (MAG-5134), from the urls that resolve
				// definitions as this one does, and its reflection work is counted as the router's
				// own (MAG-4563). Only an admitted url's connection adds its node's definitions for
				// the others: a held url's node is not settled on. Both are set before the prewarm
				// below runs its first lookup.
				if grpcConn, ok := directConn.(*routersession.GRPCDirectRPCConnection); ok {
					grpcConn.SetChainDescriptors(chainDescriptors.For(url.GrpcConfig), !held)
					endpointURL := url.Url
					grpcConn.SetReflectionObserver(func(err error) {
						smartRouterMetricsManager.RecordInternalOperation(rpcEndpoint.ChainID, rpcEndpoint.ApiInterface, endpointURL, metrics.InternalOperationReflection, err)
					})
				}

				// rippled's WebSocket API ignores a nested "params"; it reads a request's
				// fields from the top level (MAG-5452). The chain family is only known here,
				// not inside NewDirectRPCConnection, so the WS connection opts in after the fact.
				if wsConn, ok := directConn.(*routersession.WebSocketDirectRPCConnection); ok &&
					common.GetChainFamilyOrDefault(provider.ChainID) == common.ChainFamilyXRP {
					wsConn.SetXRPLWebSocketFlattening()
				}

				createdConnections = append(createdConnections, directConn)

				endpoint := &routersession.Endpoint{
					NetworkAddress: url.Url,
					Enabled:        true,
					Addons:         extensions,
					Extensions:     extensions,
					// Carry the url's opt-out through, so session selection keeps
					// base-collection traffic off an endpoint that only serves its
					// add-ons (MAG-3296). Downgraded to false above for a url that
					// names no add-on collection.
					StandaloneAddons:  standaloneAddons,
					InternalPath:      url.InternalPath,
					Methods:           nodeUrlMethods(url),
					Connections:       nil,
					DirectConnections: []routersession.DirectRPCConnection{directConn}, // Smart router uses direct RPC
				}
				if held {
					endpoint.AddStateReason(routersession.EndpointDisableVerificationInconclusive, time.Now(), 0)
					utils.FormatWarning("holding node url out of rotation: a verification check decided nothing about it", nil,
						utils.LogAttr("endpoint", metrics.NodeLogName(provider.Name, url.Url)),
						utils.LogAttr("provider", provider.Name),
					)
				}
				endpoints = append(endpoints, endpoint)

				// Register endpoint with metrics manager for info metric visibility
				registerEndpointMetrics(smartRouterMetricsManager, rpcEndpoint, url, provider.Name)
			}

			// Skip provider entirely if every URL failed direct-connection creation.
			// Registering a provider with no usable endpoints would silently poison
			// the session manager: UpdateAllProviders makes it selectable, but any
			// relay attempt against it fails because there are no endpoints to dial.
			if len(endpoints) == 0 {
				utils.FormatWarning("skipping static provider: all URL connections failed, no usable endpoints",
					nil,
					utils.LogAttr("provider", provider.Name),
					utils.LogAttr("chain", rpcEndpoint.ChainID),
					utils.LogAttr("apiInterface", provider.ApiInterface),
					utils.LogAttr("urlCount", len(provider.NodeUrls)),
				)
				continue
			}
			warnMethodOnlyPaths(provider.Name, endpoints)
			routersession.LinkProviderSiblings(endpoints)

			// Create provider session with static configuration.
			// If stake is specified in the static provider config, use it.
			// Otherwise keep stake=0 so CalcWeightsByStake applies the legacy static-provider boost.
			stake := provider.Stake
			if stake < 0 {
				stake = 0
			}
			stakeAmount := StaticProviderDummyStake
			if stake > 0 {
				stakeAmount = stake
			}
			providerEntry := routersession.NewProviderSessions(
				provider.Name,
				endpoints,
				999999999, // High compute units for availability
				1,         // Fixed epoch (smart router doesn't track blockchain epochs)
				stakeAmount,
			)
			providerEntry.StaticProvider = true
			providerEntry.GroupLabel = provider.GroupLabel // cross-validation group-diversity label (may be empty)
			providerEntry.KeyOwner = provider.EffectiveKeyOwner()
			providerEntry.UnservedInternalPaths = unservedInternalPaths(dialed, endpoints)
			sessions[uint64(idx)] = providerEntry
		}

		// The readiness boundary (MAG-2860). Direct connections are lazy — a gRPC one
		// has made no network call at all when NewDirectRPCConnection returns — so
		// without this the first RELAY to an endpoint is what dials it and resolves
		// its protobuf descriptors. Reflection on a slow node outlasts a relay
		// timeout, and cross-validation needs N successes in one request, so that
		// first relay failing is the whole defect rather than a slow start.
		//
		// Here is the one place that covers every lifecycle which produces a
		// connection — boot, the failed-provider retry, periodic re-verification and
		// /debug/reset-pairing all funnel through this closure — and it runs before
		// the caller hands any of these sessions to UpdateAllProviders, which is what
		// makes an endpoint selectable.
		//
		// Bounded and never fatal, in keeping with MAG-2525: a connection that does
		// not finish is published anyway and falls back to on-demand resolution.
		routersession.PrewarmDirectConnections(ctx, createdConnections, routersession.DirectRPCPrewarmBudget)

		return sessions
	}

	// ============================================================================
	// PHASE 1: Provider Validation — both tiers, neither fatal
	// ============================================================================
	// Validate both tiers BEFORE converting to sessions or registering, so only
	// healthy providers ever reach the session manager.
	//
	// Neither tier is fatal (MAG-2525, and MAG-2532 for the backup-rescue case).
	// Provider health is a runtime condition, not a configuration error: the router
	// already tolerates every provider dropping while it is running — it stays up,
	// returns 5xx, and re-adopts providers as they recover. Boot now behaves the
	// same way instead of exiting, which turned a restart during a failover into an
	// outage precisely when a restart was most likely. The only fatal case is a
	// chain with nothing CONFIGURED, checked far above.
	//
	// What replaces the old fail-fast signal: a chain with no healthy provider in
	// either tier boots but reports unhealthy on its health endpoint (see the
	// relaysMonitor seeding below), so it is pulled from rotation rather than
	// silently accepting traffic it cannot serve.
	// The boot checks' errors are the router's own, counted with source="boot" (MAG-5598). The
	// refusals they meet reach the listener's refusal path once it exists (MAG-6269).
	checkRefusals := newCheckRefusalSink()
	rpsr.checkRefusalSinks.Store(sessionManagerKey, checkRefusals)
	bootCtx := withCheckRefusalSink(common.WithErrorSource(ctx, common.ErrorSourceBoot), checkRefusals)
	// verification_end reports the run (docs/VERIFICATION-END-EVENT.md).
	failedStaticSet, failedStaticEndpoints, failedBackupSet, failedBackupEndpoints := verifyProvidersAtStartup(
		bootCtx, relevantStaticProviderList, relevantBackupProviderList, rpcEndpoint, chainParser, recordAdmission)

	// A provider admitted only on urls held for checks that decided nothing stays in the pairing, a
	// route's last url (Q156), but counts out of the serving tier and the health seed (bootServing).
	serving := bootServingOf(relevantStaticProviderList, relevantBackupProviderList, failedStaticSet, failedBackupSet, admissionFor)
	healthyStaticCount, healthyBackupCount := serving.static, serving.backup
	heldStatic, heldBackup := serving.heldStatic, serving.heldBackup

	// chainServable drives the initial health verdict. The retry loop reads the same thing off the
	// live pairing (servesNothing), and runs on the dark cadence while the chain is dark, also
	// while providers served only by held urls are paired (MAG-6424).
	servingTier := serving.tier()
	chainServable := servingTier > metrics.ServingTierDark

	switch {
	case !chainServable && len(heldStatic)+len(heldBackup) > 0:
		utils.FormatWarning("ATTENTION: no provider passed verification — serving only from node urls held for checks that decided nothing, each a route's last url, until a check passes", nil,
			utils.LogAttr("chain", rpcEndpoint.ChainID),
			utils.LogAttr("apiInterface", rpcEndpoint.ApiInterface),
			utils.LogAttr("staticConfigured", len(relevantStaticProviderList)),
			utils.LogAttr("backupConfigured", len(relevantBackupProviderList)),
			utils.LogAttr("heldOnlyProviders", append(heldStatic, heldBackup...)),
			utils.LogAttr("hint", "endpoint reports unhealthy; the held checks are retried in the background, and a url whose check passes enters rotation"),
		)
	case !chainServable:
		utils.FormatWarning("ATTENTION: no healthy providers for endpoint — serving unavailable until one recovers", nil,
			utils.LogAttr("chain", rpcEndpoint.ChainID),
			utils.LogAttr("apiInterface", rpcEndpoint.ApiInterface),
			utils.LogAttr("staticConfigured", len(relevantStaticProviderList)),
			utils.LogAttr("backupConfigured", len(relevantBackupProviderList)),
			utils.LogAttr("hint", "endpoint reports unhealthy; providers are retried in the background and adopted when they recover"),
		)
	case servingTier == metrics.ServingTierDegraded:
		utils.FormatWarning("ATTENTION: no healthy static providers — serving from backup providers only", nil,
			utils.LogAttr("chain", rpcEndpoint.ChainID),
			utils.LogAttr("apiInterface", rpcEndpoint.ApiInterface),
			utils.LogAttr("staticFailed", len(failedStaticSet)),
			utils.LogAttr("staticHeldOnly", heldStatic),
			utils.LogAttr("healthyBackups", healthyBackupCount),
			utils.LogAttr("hint", "degraded: static providers are retried in the background"),
		)
	default:
		utils.FormatInfo("Providers validated for api-interface",
			utils.LogAttr("chain", rpcEndpoint.ChainID),
			utils.LogAttr("apiInterface", rpcEndpoint.ApiInterface),
			utils.LogAttr("healthyStatic", healthyStaticCount),
			utils.LogAttr("staticFailed", len(failedStaticSet)),
			utils.LogAttr("healthyBackups", healthyBackupCount),
			utils.LogAttr("backupFailed", len(failedBackupSet)),
		)
	}

	// Register the configured lists and admissions for the periodic full pass and
	// the failing-check retry loop. Neither runs on the wall-clock epoch boundary.
	rpsr.mu.Lock()
	inputs := &chainReverifyInputs{
		chainParser:                chainParser,
		rpcEndpoint:                rpcEndpoint,
		convertProvidersToSessions: convertProvidersToSessions,
		recordAdmission:            recordAdmission,
		recordReverifiedAdmission:  admissions.recordReverified,
		admissionFor:               admissionFor,
		urlStriking:                admissions.striking,
		countFailedCheck: func(tier reverifyTier, provider string, failure metrics.ProviderVerificationFailure) {
			rpsr.smartRouterMetricsManager.CountVerificationCheckFailure(rpcEndpoint.ChainID, rpcEndpoint.ApiInterface, provider, tier.String(), failure)
		},
		refusedFor: func(p *routersession.RPCStaticProviderEndpoint) []metrics.ProviderVerificationFailure {
			return refusalsOf(chainParser, p, admissionFor(p))
		},
		configuredStatic: relevantStaticProviderList,
		configuredBackup: relevantBackupProviderList,
		retries:          newRetrySchedule(),
	}
	for p, err := range failedStaticSet {
		inputs.noteFailure(reverifyTierStatic, p.Name, err)
		inputs.rescheduleFailed(reverifyTierStatic, p, nil, chainlib.ProviderAdmission{}, err, true)
	}
	for p, err := range failedBackupSet {
		inputs.noteFailure(reverifyTierBackup, p.Name, err)
		inputs.rescheduleFailed(reverifyTierBackup, p, nil, chainlib.ProviderAdmission{}, err, true)
	}
	// What boot refused a provider it admitted, as recorded unmerged by PHASE 1.
	for _, tier := range []struct {
		tier      reverifyTier
		providers []*routersession.RPCStaticProviderEndpoint
		failed    map[*routersession.RPCStaticProviderEndpoint]error
	}{
		{reverifyTierStatic, relevantStaticProviderList, failedStaticSet},
		{reverifyTierBackup, relevantBackupProviderList, failedBackupSet},
	} {
		for _, p := range tier.providers {
			if _, failed := tier.failed[p]; !failed {
				inputs.countRefusals(tier.tier, p, admissionFor(p))
				inputs.retries.reconcile(tier.tier, p.Name, nil, inputs.retriesOf(p, admissionFor(p), nil), heldOffUntil(nil, p, inputs.chainParser), true)
			}
		}
	}
	rpsr.reverifyInputs[sessionManagerKey] = inputs
	rpsr.mu.Unlock()

	// ============================================================================
	// Session Registration (after validation — only healthy providers)
	// ============================================================================
	// Filter to only healthy providers before converting to sessions.
	// This ensures the session manager and rpsr.providerSessions never contain
	// failed providers, so updateEpoch won't recreate sessions for dead nodes.
	healthyStaticProviders := withoutFailed(relevantStaticProviderList, failedStaticSet)
	healthyBackupProviders := withoutFailed(relevantBackupProviderList, failedBackupSet)

	// Convert only healthy providers to ProviderSessions format
	providerSessions := convertProvidersToSessions(healthyStaticProviders)

	var backupProviderSessions map[uint64]*routersession.ProviderSessions
	if len(healthyBackupProviders) > 0 {
		backupProviderSessions = convertProvidersToSessions(healthyBackupProviders)
		utils.FormatInfo("Configured backup providers for endpoint",
			utils.Attribute{Key: "chainID", Value: chainID},
			utils.Attribute{Key: "apiInterface", Value: rpcEndpoint.ApiInterface},
			utils.Attribute{Key: "backupCount", Value: len(backupProviderSessions)})
	}

	// Get current epoch for initial provider session setup
	currentEpoch := rpsr.epochTimer.GetCurrentEpoch()

	// Update PairingEpoch for all provider sessions to current epoch
	for _, tier := range []map[uint64]*routersession.ProviderSessions{providerSessions, backupProviderSessions} {
		for _, session := range tier {
			session.Lock.Lock()
			session.PairingEpoch = currentEpoch
			session.Lock.Unlock()
		}
	}

	// Register with session manager — one call, correct from the start
	err = sessionManager.UpdateAllProviders(currentEpoch, providerSessions, backupProviderSessions)
	if err != nil {
		errCh <- err
		return utils.FormatError("failed updating static providers", err)
	}

	// Store provider sessions and failed providers for epoch updates and background retry
	rpsr.mu.Lock()
	rpsr.providerSessions[sessionManagerKey] = providerSessions
	if len(backupProviderSessions) > 0 {
		rpsr.backupProviderSessions[sessionManagerKey] = backupProviderSessions
	}
	if len(failedStaticEndpoints) > 0 {
		rpsr.failedStaticProviders[sessionManagerKey] = failedStaticEndpoints
	}
	if len(failedBackupEndpoints) > 0 {
		rpsr.failedBackupProviders[sessionManagerKey] = failedBackupEndpoints
	}
	rpsr.publishServingTierLocked(sessionManagerKey)
	rpsr.mu.Unlock()

	// The retry loop runs for every chain, failures at boot or not: a provider the epoch
	// demotes later is retried by it too (MAG-3950). Backups are included because a chain
	// can be serving on them alone, or waiting on them to serve at all.
	if len(failedStaticEndpoints) > 0 || len(failedBackupEndpoints) > 0 {
		failedNames := make([]string, 0, len(failedStaticEndpoints)+len(failedBackupEndpoints))
		for _, p := range failedStaticEndpoints {
			failedNames = append(failedNames, p.Name)
		}
		for _, p := range failedBackupEndpoints {
			failedNames = append(failedNames, p.Name)
		}
		utils.FormatInfo("Launching background retry goroutine for failed providers",
			utils.LogAttr("chain", rpcEndpoint.ChainID),
			utils.LogAttr("apiInterface", rpcEndpoint.ApiInterface),
			utils.LogAttr("failedStatic", len(failedStaticEndpoints)),
			utils.LogAttr("failedBackup", len(failedBackupEndpoints)),
			utils.LogAttr("failedProviders", failedNames),
			utils.LogAttr("initialRetryInterval", retryIntervalFor(!chainServable).String()),
		)
	}
	go rpsr.runVerificationRetries(ctx, sessionManagerKey, chainParser, rpcEndpoint, convertProvidersToSessions)

	var relaysMonitor *metrics.RelaysMonitor
	if options.cmdFlags.RelaysHealthEnableFlag {
		relaysMonitor = metrics.NewRelaysMonitor(options.cmdFlags.RelaysHealthIntervalFlag, options.cmdFlags.RelaysHealthUnhealthyIntervalFlag, rpcEndpoint.ChainID, rpcEndpoint.ApiInterface)
		// Boot validation already knows whether anything can serve, so don't let the
		// monitor's optimistic default claim health for a chain that came up dark.
		relaysMonitor.SeedInitialHealth(chainServable)
		relaysMonitorAggregator.RegisterRelaysMonitor(rpcEndpoint.String(), relaysMonitor)
	}

	rpcSmartRouterServer := &RPCSmartRouterServer{
		relayErrors:      rpsr.relayErrors,
		checkRefusals:    checkRefusals,
		configuredRoutes: configuredRoutes(slices.Concat(relevantStaticProviderList, relevantBackupProviderList), chainParser),
	}

	// Create WebSocket subscription manager. Interface-typed so a chain with no
	// WebSocket endpoint gets the NoOp implementation instead of a real one.
	var wsSubscriptionManager chainlib.WSSubscriptionManager

	// Collect WebSocket-capable endpoints for direct subscriptions.
	// Primary tier serves all selections; backup tier is consulted on primary exhaustion.
	// Tiers hold only healthy providers — republishSubscriptionEndpointsLocked keeps them
	// in step with the live pairing from here on.
	wsEndpoints := collectEndpoints(wsSubscriptions, healthyStaticProviders, admissionFor, "primary")
	wsBackupEndpoints := collectEndpoints(wsSubscriptions, healthyBackupProviders, admissionFor, "backup")

	// Whether a real manager is installed is decided from the CONFIGURED providers, not
	// the healthy ones. Since MAG-2525 a chain can boot with nothing healthy, and keying
	// this off the healthy lists would install the NoOp manager permanently: every
	// eth_subscribe would fail for the process lifetime even after every provider
	// recovered and HTTP relays were serving, because nothing re-creates the manager.
	// A Direct manager with empty tiers refuses each subscribe with its own "no WebSocket
	// endpoints available" refusal, which the client is told, and can be filled in on
	// recovery.
	wsConfigured := len(collectEndpoints(wsSubscriptions, relevantStaticProviderList, nil, "")) > 0 ||
		len(collectEndpoints(wsSubscriptions, relevantBackupProviderList, nil, "")) > 0

	if wsConfigured {
		directWSManager := NewDirectWSSubscriptionManager(
			smartRouterMetricsManager,
			spectypes.APIInterfaceJsonRPC, // WebSocket subscriptions use JSON-RPC
			rpcEndpoint.ChainID,
			rpcEndpoint.ApiInterface,
			wsEndpoints,
			wsBackupEndpoints,
			optimizer, // Pass optimizer for endpoint selection
			directWSConfig(),
		)
		// Start background cleanup goroutine
		directWSManager.SetEndpointNames(providerNamesByURL(relevantStaticProviderList, relevantBackupProviderList))
		directWSManager.SetConnObservers(func(providerName string, secure bool) common.UpstreamConnObserver {
			return smartRouterMetricsManager.EndpointConnections(rpcEndpoint.ChainID, rpcEndpoint.ApiInterface, providerName, metrics.ConnTransportWebSocket, secure)
		})
		directWSManager.SetURLLendRank(sessionManager.URLLendRank)
		directWSManager.Start(ctx)
		wsSubscriptionManager = directWSManager
		utils.FormatInfo("Using DirectWSSubscriptionManager for direct WebSocket subscriptions",
			utils.LogAttr("chainID", rpcEndpoint.ChainID),
			utils.LogAttr("apiInterface", rpcEndpoint.ApiInterface),
			utils.LogAttr("wsEndpointCount", len(wsEndpoints)),
			utils.LogAttr("wsBackupEndpointCount", len(wsBackupEndpoints)),
			utils.LogAttr("optimizerEnabled", optimizer != nil),
		)
	} else {
		// Nothing ws:// or wss:// in the config at all — no amount of recovery can
		// produce a WebSocket endpoint here, so the NoOp manager is permanent by
		// definition and its error is the honest answer.
		wsSubscriptionManager = NewNoOpWSSubscriptionManager(rpcEndpoint.ChainID, rpcEndpoint.ApiInterface)
		utils.FormatInfo("No WebSocket endpoints configured for direct subscriptions",
			utils.LogAttr("chainID", rpcEndpoint.ChainID),
			utils.LogAttr("apiInterface", rpcEndpoint.ApiInterface),
			utils.LogAttr("hint", "Add ws:// or wss:// URLs to static-providers-list to enable subscriptions"),
		)
	}

	// This supports Cosmos Event Streaming, Solana Geyser, and other gRPC streaming protocols.
	// Primary tier from healthy static providers; backup tier from healthy backup providers.
	var grpcEndpoints, grpcBackupEndpoints []*common.NodeUrl
	grpcConfigured := false
	if rpcEndpoint.ApiInterface == spectypes.APIInterfaceGrpc {
		grpcEndpoints = collectEndpoints(grpcSubscriptions, healthyStaticProviders, admissionFor, "primary")
		grpcBackupEndpoints = collectEndpoints(grpcSubscriptions, healthyBackupProviders, admissionFor, "backup")
		// Same reasoning as wsConfigured above: keyed off the configured providers so a
		// dark boot still gets a manager.
		grpcConfigured = len(collectEndpoints(grpcSubscriptions, relevantStaticProviderList, nil, "")) > 0 ||
			len(collectEndpoints(grpcSubscriptions, relevantBackupProviderList, nil, "")) > 0
	}

	if grpcConfigured {
		grpcSubManager := NewDirectGRPCSubscriptionManager(
			smartRouterMetricsManager, // Metrics manager for tracking
			rpcEndpoint.ChainID,
			rpcEndpoint.ApiInterface,
			grpcEndpoints,
			grpcBackupEndpoints,
			optimizer, // Pass optimizer for endpoint selection (same as WS manager)
			nil,       // Use default GRPCStreamingConfig
		)
		// Its pools read the chain's method definitions (MAG-5134) and count their lookups as
		// the router's own (MAG-4563).
		grpcSubManager.SetChainDescriptors(chainDescriptors, func(endpointURL string, err error) {
			smartRouterMetricsManager.RecordInternalOperation(rpcEndpoint.ChainID, rpcEndpoint.ApiInterface, endpointURL, metrics.InternalOperationReflection, err)
		})
		// Start background cleanup goroutine
		grpcSubManager.SetEndpointNames(providerNamesByURL(relevantStaticProviderList, relevantBackupProviderList))
		grpcSubManager.SetConnObservers(func(providerName string) common.UpstreamConnObserver {
			return smartRouterMetricsManager.EndpointConnections(rpcEndpoint.ChainID, rpcEndpoint.ApiInterface, providerName, metrics.ConnTransportGRPC, true)
		})
		// A node's trailers on a refused stream pass the filter a single-reply call's do (MAG-5853).
		grpcSubManager.SetReplyHeaderDirectives(rpcSmartRouterServer.replyHeaderDirectives)
		grpcSubManager.SetURLLendRank(sessionManager.URLLendRank)
		grpcSubManager.Start(ctx)
		rpcSmartRouterServer.grpcSubscriptionManager = grpcSubManager
		utils.FormatInfo("Using DirectGRPCSubscriptionManager for gRPC streaming subscriptions",
			utils.LogAttr("chainID", rpcEndpoint.ChainID),
			utils.LogAttr("apiInterface", rpcEndpoint.ApiInterface),
			utils.LogAttr("grpcEndpointCount", len(grpcEndpoints)),
			utils.LogAttr("grpcBackupEndpointCount", len(grpcBackupEndpoints)),
			utils.LogAttr("optimizerEnabled", optimizer != nil),
		)
	}

	// The redundant global ChainTracker (bound to healthyStaticProviders[0]) was removed in
	// MAG-2160 / Topic C: the per-chain tip now comes from ChainState (fed by per-endpoint
	// relay + poll observations, with strict-majority consensus), constructed inside
	// ServeRPCRequests. No single-node tip, no fire-and-forget poller per pod.

	// Convert smartRouterIdentifier string to empty sdk.AccAddress for smart router
	// The group layout goes from the CONFIGURED primaries: the session manager holds only the ones that
	// passed verification above, and the cross-validation startup check must not judge the config by them.
	err = rpcSmartRouterServer.ServeRPCRequests(ctx, rpcEndpoint, chainParser, sessionManager, staticProviderGroupAssignments(relevantStaticProviderList), options.cache, options.secondaryCache, options.secondaryCacheTimeout, options.cacheMaxEntryBytes, options.analyticsServerAddresses.AdditionalCacheMetrics, rpcSmartRouterMetrics, relaysMonitor, options.cmdFlags, options.stateShare, wsSubscriptionManager, smartRouterMetricsManager)
	if err != nil {
		err = utils.FormatError("failed serving rpc requests", err, utils.Attribute{Key: "endpoint", Value: rpcEndpoint})
		errCh <- err
		return err
	}

	// Logged AFTER ServeRPCRequests returns, not before it (MAG-3022). Everything ServeRPCRequests
	// validates synchronously — the cross-validation startup guards, the chain listener construction —
	// happens before this line now, so the message is only written once the endpoint has actually been
	// brought up. Previously it was written first, which meant any synchronous failure inside
	// ServeRPCRequests produced a router that announced itself and then exited.
	//
	// Not a bind confirmation: ServeRPCRequests starts the listener with `go chainListener.Serve(...)`,
	// so the socket may still be a moment away. It does mean the endpoint was accepted and serving is
	// underway, which is what the line is read as.
	utils.FormatInfo("RPCSmartRouter Listening", utils.Attribute{Key: "endpoints", Value: rpcEndpoint.String()})

	// Store server reference for per-endpoint ChainTracker cleanup on epoch updates
	rpsr.mu.Lock()
	rpsr.rpcServers[sessionManagerKey] = rpcSmartRouterServer
	rpsr.mu.Unlock()

	return nil
}

func ParseEndpoints(viper_endpoints *viper.Viper) (endpoints []*routersession.RPCEndpoint, err error) {
	err = viper_endpoints.UnmarshalKey(common.EndpointsConfigName, &endpoints)
	if err != nil {
		// The key, not the settings: they hold every node-url and auth header in the file, and
		// none of them is registered for redaction yet (MAG-4863).
		utils.FormatFatal("could not unmarshal endpoints", err, utils.Attribute{Key: "config_key", Value: common.EndpointsConfigName})
	}
	for _, endpoint := range endpoints {
		if endpoint.HealthCheckPath == "" {
			endpoint.HealthCheckPath = common.DEFAULT_HEALTH_PATH
		}
	}
	return endpoints, err
}

// bindFlagsToViper binds every flag of cmd to viper, so viper.Get* reads a flag's value, or its
// registered default, under the flag's name. RunE calls it before it reads any setting, and it is
// the only bind for the keys that once carried their own viper.BindPFlag (MAG-4876). Without it,
// viper would see only the config file: a key left unset, or set on the command line, would read
// its zero value. An unset bench-after, for one, would read 0, which SetBenchAfter rejects.
func bindFlagsToViper(cmd *cobra.Command) error {
	return viper.BindPFlags(cmd.Flags())
}

func CreateRPCSmartRouterCobraCommand() *cobra.Command {
	cmdRPCSmartRouter := &cobra.Command{
		Use:   "rpcsmartrouter [config-file] | { {listen-ip:listen-port spec-chain-id api-interface} ... }",
		Short: `rpcsmartrouter sets up a centralized server with static providers to perform api requests`,
		// On startup failure (now only configuration errors — a chain with no
		// provider configured, an unresolvable spec — since MAG-2525 made provider
		// health non-fatal) cobra otherwise dumps the full --help text after the
		// error line, swamping kubectl logs in a CrashLoopBackOff. Operators need
		// to see the error, not the flag catalogue.
		SilenceUsage: true,
		Long: `rpcsmartrouter runs a server that routes api requests across the static and backup providers in its config.
		if no arguments are passed, assumes default config file: ` + DefaultRPCSmartRouterFileName + `
		if one argument is passed, it is the config to load. An absolute path names the file
		outright; anything else — a relative path, or a bare name — is looked up in the
		local running directory, ./config, then ` + defaultNodeHome + `.
		An argument without a recognized extension has the supported ones appended, so
		"akash" and "config/akash" both find config/akash.yml.
		`,
		Example: `required: --direct-rpc ...
rpcsmartrouter <flags>
rpcsmartrouter rpcsmartrouter_conf <flags>
rpcsmartrouter 127.0.0.1:3333 OSMOSIS tendermintrpc 127.0.0.1:3334 OSMOSIS rest <flags>
rpcsmartrouter smartrouter_examples/smartrouter_eth.yml --cache-be "127.0.0.1:7778" [--debug-relays] --log_level <debug|warn|...>`,
		Args: func(cmd *cobra.Command, args []string) error {
			// Optionally run one of the validators provided by cobra
			if err := cobra.RangeArgs(0, 1)(cmd, args); err == nil {
				// zero or one argument is allowed
				return nil
			}
			if len(args)%len(Yaml_config_properties) != 0 {
				return fmt.Errorf("invalid number of arguments, either its a single config file or repeated groups of 3 HOST:PORT chain-id api-interface")
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, args []string) (runErr error) {
			// router_shutdown's uptime counts from here, and a FATAL line or a panic on this goroutine
			// from here on writes it.
			shutdownReport := newRouterShutdownReport(time.Now())
			defer shutdownReport.writeOnPanic()
			restoreFatalLine := shutdownReport.writeBeforeFatalLine()
			defer restoreFatalLine()

			utils.FormatInfo(common.ProcessStartLogText)
			common.ValidateAndCapMinRelayTimeout()
			if err := validateReverificationSchedule(SpecReVerifyInterval, SpecReVerifyJitter); err != nil {
				return err
			}

			ctx, cancel := notifyStopSignals(context.Background())
			defer cancel()

			var err error
			// set viper — the argument is a config file path (absolute or relative) or a
			// bare name resolved against the search paths; see config_source.go.
			configTarget, configIsFile := pointViperAtConfig(args)

			// Bind all cobra flags to viper so viper.GetString/GetBool works.
			// Previously Cosmos SDK's AddTxFlagsToCmd did this automatically.
			if err := bindFlagsToViper(cmd); err != nil {
				return err
			}

			// Apply the probe debug toggle to its atomic global once, at startup (after flag parse).
			routersession.SetDebugProbes(viper.GetBool(DebugProbesFlagName))

			// set log format
			logFormat := viper.GetString("log-format")
			utils.JsonFormat = logFormat == "json"
			// set rolling log.
			closeLoggerOnFinish := common.SetupRollingLogger()
			defer closeLoggerOnFinish()

			utils.FormatInfo("RPCSmartRouter started:", utils.Attribute{Key: "args", Value: strings.Join(args, ",")})

			// setting the insecure option on provider dial, this should be used in development only!
			routersession.AllowInsecureConnectionToProviders = viper.GetBool(routersession.AllowInsecureConnectionToProvidersFlag)
			if routersession.AllowInsecureConnectionToProviders {
				utils.FormatWarning("AllowInsecureConnectionToProviders is set to true, this should be used only in development", nil, utils.Attribute{Key: routersession.AllowInsecureConnectionToProvidersFlag, Value: routersession.AllowInsecureConnectionToProviders})
			}

			var rpcEndpoints []*routersession.RPCEndpoint
			var viper_endpoints *viper.Viper
			if len(args) > 1 {
				viper_endpoints, err = common.ParseEndpointArgs(args, Yaml_config_properties, common.EndpointsConfigName)
				if err != nil {
					return utils.FormatError("invalid endpoints arguments", err, utils.Attribute{Key: "endpoint_strings", Value: strings.Join(args, "")})
				}
				viper.MergeConfigMap(viper_endpoints.AllSettings())
				err := viper.SafeWriteConfigAs(DefaultRPCSmartRouterFileName)
				if err != nil {
					utils.FormatInfo("did not create new config file, if it's desired remove the config file", utils.Attribute{Key: "file_name", Value: viper.ConfigFileUsed()})
				} else {
					utils.FormatInfo("created new config file", utils.Attribute{Key: "file_name", Value: DefaultRPCSmartRouterFileName})
				}
			} else if err = viper.ReadInConfig(); err != nil {
				// A missing config file is the most common operator mistake (e.g.
				// running `smartrouter` with no args in the wrong directory). Treat
				// it as a clean, actionable error instead of a fatal stack-trace
				// dump — reserve the loud path for genuinely unexpected read
				// failures like malformed YAML.
				if isConfigNotFound(err) {
					return utils.FormatError(
						configNotFoundMessage(configTarget, configIsFile),
						err,
						configLocationAttributes(configTarget, configIsFile)...,
					)
				}
				utils.FormatFatal("could not load config file", err, utils.Attribute{Key: "expected_config_name", Value: viper.ConfigFileUsed()})
			} else {
				utils.FormatInfo("read config file successfully", utils.Attribute{Key: "expected_config_name", Value: viper.ConfigFileUsed()})
			}

			// consistency-relief: set the process-wide consistency override AFTER the config
			// file is merged into viper (above), so the flag resolves from CLI *or* config.yml
			// (viper precedence: CLI-if-passed > config file > default). Still set before any
			// consistency config is built. Zero = no relief; out-of-range values warn-and-revert
			// to the built-in default (not silent clamp).
			if f := viper.GetInt(relaycore.ConsistencyBlockGapFactorFlagName); f != 0 {
				if f < 2 || f > 8 {
					utils.FormatWarning("--"+relaycore.ConsistencyBlockGapFactorFlagName+" out of allowed range [2,8]; reverting to default", nil, utils.LogAttr("provided", f))
				} else {
					relaycore.ConsistencyBlockGapFactorOverride = int64(f)
				}
			}
			if relaycore.ConsistencyBlockGapFactorOverride != 0 {
				utils.FormatInfo("consistency-relief active",
					utils.LogAttr("consistencyBlockGapFactor", relaycore.ConsistencyBlockGapFactorOverride))
			}

			rpcEndpoints, err = ParseEndpoints(viper.GetViper())
			if err != nil || len(rpcEndpoints) == 0 {
				return utils.FormatError("invalid endpoints definition", err)
			}

			// Reject a self-contradictory cross-validation config here, alongside the endpoints check,
			// rather than per-endpoint inside ServeRPCRequests (MAG-3022). Both are pure config-shape
			// checks and both are decidable from viper alone. Doing it here means the process exits
			// before the metrics port binds, before any provider is dialed, and before the router logs
			// that it is listening — so a bad config is a clean startup error instead of a crash loop
			// from a router that has already announced itself.
			if err := PreflightValidateCrossValidationConfig(viper.GetViper(), rpcEndpoints); err != nil {
				return utils.FormatError("invalid cross-validation configuration", err)
			}

			// Smart router doesn't need blockchain chain ID
			utils.FormatInfo("Running Smart Router")

			logLevel, err := cmd.Flags().GetString("log-level")
			if err != nil {
				utils.FormatFatal("failed to read log level flag", err)
			}
			utils.SetGlobalLoggingLevel(logLevel)

			test_mode, err := cmd.Flags().GetBool(common.TestModeFlagName)
			if err != nil {
				utils.FormatFatal("failed to read test_mode flag", err)
			}
			ctx = context.WithValue(ctx, common.Test_mode_ctx_key{}, test_mode)
			// check if the command includes --pprof-address
			pprofAddressFlagUsed := cmd.Flags().Lookup("pprof-address").Changed
			if pprofAddressFlagUsed {
				// get pprof server ip address (default value: "")
				pprofServerAddress, err := cmd.Flags().GetString("pprof-address")
				if err != nil {
					utils.FormatFatal("failed to read pprof address flag", err)
				}

				// start pprof HTTP server
				err = performance.StartPprofServer(pprofServerAddress)
				if err != nil {
					return utils.FormatError("failed to start pprof HTTP server", err)
				}
			}
			// check if the command includes --pyroscope-address
			if err := performance.StartPyroscopeFromFlags(cmd.Flags(), "smartrouter"); err != nil {
				return err
			}

			// Parse direct RPC endpoints
			var directRPCEndpoints []*routersession.RPCStaticProviderEndpoint
			directRPCConfigKey := common.DirectRPCConfigName
			if viper.IsSet(directRPCConfigKey) {
				directRPCEndpoints, err = ParseStaticProviderEndpoints(viper.GetViper(), directRPCConfigKey)
				if err != nil {
					return utils.FormatError("invalid direct-rpc endpoints definition", err)
				}
				for _, endpoint := range directRPCEndpoints {
					logConfiguredProvider("Direct RPC Endpoint:", endpoint, true)
				}
			}

			// Parse backup direct RPC endpoints
			var backupDirectRPCEndpoints []*routersession.RPCStaticProviderEndpoint
			backupConfigKey := common.BackupDirectRPCConfigName
			if viper.IsSet(backupConfigKey) {
				utils.FormatInfo("Backup direct-rpc config found", utils.Attribute{Key: "configKey", Value: backupConfigKey})
				backupDirectRPCEndpoints, err = ParseStaticProviderEndpoints(viper.GetViper(), backupConfigKey)
				if err != nil {
					return utils.FormatError("invalid backup-direct-rpc endpoints definition", err)
				}
				for _, endpoint := range backupDirectRPCEndpoints {
					logConfiguredProvider("Backup Direct RPC Endpoint:", endpoint, false)
				}
			}

			// Refuse to start on a config that cannot be routed unambiguously (MAG-2724). A
			// provider's name is its routing identity — the key of csm.pairing and of the retry
			// skip-list — so two providers sharing one on a chain+api-interface collapse into a
			// single entry: one upstream serves everything, the other sits idle, and setting that
			// name aside after a failure leaves nothing to retry against.
			//
			// Both lists are checked together, which is the only complete check: static and backup
			// land in separate maps but are looked up across both by address, so a name shared
			// between the two is as ambiguous as one shared within either. Failing here means it
			// fails before any listener binds, and the error names every collision so one edit to
			// the config fixes it.
			if err := routersession.ValidateUniqueProviderNames(directRPCEndpoints, backupDirectRPCEndpoints); err != nil {
				return utils.FormatError("invalid direct-rpc endpoints definition", err)
			}
			// A gRPC node url the router cannot run as configured is refused on its own, and the rest of
			// the config boots (MAG-5134, MAG-6219). See bootDirectRPCLists. The names as configured are
			// kept, so a pinned provider that lost every url is unavailable, not unknown.
			var providerNames []string
			directRPCEndpoints, backupDirectRPCEndpoints, providerNames = bootDirectRPCLists(directRPCEndpoints, backupDirectRPCEndpoints)

			if len(directRPCEndpoints) == 0 {
				return utils.FormatError(
					"smart router requires direct-rpc endpoints configuration",
					nil,
					utils.Attribute{Key: "hint", Value: "add 'direct-rpc' section to config file"},
				)
			}

			for _, endpoint := range rpcEndpoints {
				hasDirectRPC := false
				for _, directEndpoint := range directRPCEndpoints {
					if directEndpoint.ChainID == endpoint.ChainID &&
						directEndpoint.ApiInterface == endpoint.ApiInterface {
						hasDirectRPC = true
						break
					}
				}

				if !hasDirectRPC {
					return utils.FormatError(
						"no direct-rpc endpoints configured for listener",
						nil,
						utils.Attribute{Key: "chainID", Value: endpoint.ChainID},
						utils.Attribute{Key: "apiInterface", Value: endpoint.ApiInterface},
						utils.Attribute{Key: "hint", Value: "add endpoint in 'direct-rpc' section"},
					)
				}
			}

			// config_effective, once for the process (MAG-5996). A router that gets to Start writes it
			// there as soon as the specs load (specsLoaded), with the urls each chain's spec derives
			// from a configured url. A router refused from here on, with its provider lists checked
			// and before Start loads the specs (its cache, another setting), writes it on its way out
			// without specs, as one whose specs do not load does. The once keeps an error Start
			// returns after the specs load from writing it again.
			var configEffectiveOnce sync.Once
			writeConfigEffectiveOnce := func(catalog *staticspec.SpecCatalog) {
				configEffectiveOnce.Do(func() {
					writeConfigEffective(cmd.Flags(), viper.GetViper(), directRPCEndpoints, backupDirectRPCEndpoints, catalog)
				})
			}
			defer func() {
				if runErr != nil {
					writeConfigEffectiveOnce(nil)
				}
			}()

			rpcSmartRouter := RPCSmartRouter{}
			utils.FormatInfo("smart-router Binary Version: " + version.Version + " commit " + version.Commit)
			rand.InitRandomSeed()

			// Backend selection (viper, not cmd.Flags, so every knob can also
			// come from the config file): the resp-cache block wins over
			// cache-be, which stays preserved as the rollback path; neither
			// yields an inert typed-nil backend. Configuration errors abort
			// startup.
			cache, err := performance.SelectCacheBackend(ctx, viper.GetViper())
			if err != nil {
				return utils.FormatError("invalid cache backend configuration", err)
			}
			cacheMaxEntryBytes, err := cacheMaxEntryBytesFrom(viper.GetViper())
			if err != nil {
				return utils.FormatError("invalid cache configuration", err)
			}
			cacheLatestBlockShare, err := cacheLatestBlockShareFrom(viper.GetViper())
			if err != nil {
				return utils.FormatError("invalid cache configuration", err)
			}

			// Optional read-only secondary cache tier (docs/SECONDARY-CACHE.md).
			// Deliberately independent of the primary: valid with cache-be unset.
			// It is a gRPC cache (secondary-cache-be) or a RESP backend (the
			// secondary-resp-cache block, MAG-4778), never both.
			secondaryCacheConfig := performance.SecondaryCacheConfig{
				Address: viper.GetString(performance.SecondaryCacheFlagName),
				Timeout: viper.GetDuration(performance.SecondaryCacheTimeoutFlagName),
				Mode:    viper.GetString(performance.SecondaryCacheModeFlagName),
				// Named rather than left empty, so the startup line below says which
				// engine a secondary-cache-be tier is.
				Engine: performance.CacheEngineGRPC,
			}
			secondaryRespConfig, secondaryRespEnabled, err := performance.LoadSecondaryRespCacheConfig(viper.GetViper())
			if err != nil {
				return utils.FormatError("invalid secondary cache configuration", err)
			}
			if secondaryRespEnabled {
				// Refused rather than ranked: which store a router reads its second
				// tier from is not something to settle by a precedence rule nobody
				// asked for, and the RESP block is new, so no deployed router has
				// both.
				if secondaryCacheConfig.Address != "" {
					return utils.FormatError("invalid secondary cache configuration", fmt.Errorf("both %s and the %s block are set; a router reads one secondary cache, so keep one of them", performance.SecondaryCacheFlagName, performance.SecondaryRespCacheViperKey))
				}
				secondaryCacheConfig.Address = strings.Join(secondaryRespConfig.Addresses, ",")
				secondaryCacheConfig.Engine = performance.CacheEngineRESP
				secondaryCacheConfig.KeyPrefix = performance.RespKeyPrefixInForce(secondaryRespConfig.KeyPrefix)
			}
			// The secondary tier's advisory warnings key on whether a PRIMARY
			// exists — which, since the RESP backend landed, is no longer
			// synonymous with cache-be: with resp-cache configured the RESP
			// backend IS the primary the backfill writes through (tryCacheWrite
			// goes through the CacheBackend seam), so "secondary without a
			// primary: nothing backfills" would be false there. LoadRespCacheConfig
			// is a pure read of the same viper the selection above used.
			primaryForSecondary := performance.SecondaryCachePrimary{Address: viper.GetString(performance.CacheFlagName)}
			if primaryForSecondary.Address != "" {
				primaryForSecondary.Engine = performance.CacheEngineGRPC
			}
			if respConfig, respEnabled, _ := performance.LoadRespCacheConfig(viper.GetViper()); respEnabled {
				primaryForSecondary = performance.SecondaryCachePrimary{
					Address:   strings.Join(respConfig.Addresses, ","),
					Engine:    performance.CacheEngineRESP,
					KeyPrefix: performance.RespKeyPrefixInForce(respConfig.KeyPrefix),
				}
			}
			secondaryWarnings, secondaryErr := secondaryCacheConfig.Validate(
				primaryForSecondary,
				viper.IsSet(performance.SecondaryCacheTimeoutFlagName),
				viper.IsSet(performance.SecondaryCacheModeFlagName),
			)
			if secondaryErr != nil {
				return utils.FormatError("invalid secondary cache configuration", secondaryErr)
			}
			for _, warning := range secondaryWarnings {
				utils.FormatWarning(warning, nil)
			}
			var secondaryCacheReader performance.CacheReader
			if secondaryCacheConfig.Enabled() {
				if secondaryRespEnabled {
					// The lookup budget doubles as the round trip a probe must answer
					// within for the tier's breaker to close (NewSecondaryRespCache).
					secondaryRespCache, openErr := performance.OpenSecondaryRespCache(secondaryRespConfig, secondaryCacheConfig.Timeout)
					if openErr != nil {
						// A configuration the store refuses (an unreadable credential
						// file) fails startup, as it does for the primary; an
						// unreachable backend does not, it degrades each lookup to a
						// miss and the health probe reports it.
						return utils.FormatError("invalid secondary cache configuration", openErr)
					}
					secondaryCacheReader = secondaryRespCache
				} else {
					secondaryCache, err := performance.InitCache(ctx, secondaryCacheConfig.Address)
					if err != nil {
						// Same contract as the primary: never fatal — the client reconnects
						// in the background and the tier is skipped until it is live.
						utils.FormatError("Failed To Connect to secondary cache at address", err, utils.Attribute{Key: "address", Value: secondaryCacheConfig.Address})
					} else {
						utils.FormatInfo("secondary cache service connected", utils.Attribute{Key: "address", Value: secondaryCacheConfig.Address})
					}
					secondaryCacheReader = secondaryCache
				}
				// Startup visibility (PRD nice-to-have): one line with the
				// full secondary configuration.
				utils.FormatInfo("secondary cache configured",
					utils.Attribute{Key: "engine", Value: secondaryCacheConfig.Engine},
					utils.Attribute{Key: "address", Value: secondaryCacheConfig.Address},
					utils.Attribute{Key: "key-prefix", Value: secondaryCacheConfig.KeyPrefix},
					utils.Attribute{Key: "mode", Value: secondaryCacheConfig.Mode},
					utils.Attribute{Key: "timeout", Value: secondaryCacheConfig.Timeout},
				)
			}
			if strategyFlag.Strategy != provideroptimizer.StrategyBalanced {
				utils.FormatInfo("Working with selection strategy: " + strategyFlag.String())
			}

			analyticsServerAddresses := analyticsServerAddressesFrom(viper.GetViper())

			if err := scoreutils.SetProbeUpdateWeight(viper.GetFloat64(common.ProbeUpdateWeightFlagName)); err != nil {
				return err
			}
			routersession.SetBenchAfter(viper.GetUint64(common.BenchAfterFlagName))
			upstreamSelectorConfig, err := resolveSelectionWeights(cmd.Flags())
			if err != nil {
				return err
			}
			upstreamSelectorConfig.MinSelectionChance = viper.GetFloat64(common.ProviderOptimizerMinSelectionChance)
			upstreamSelectorConfig.Strategy = strategyFlag.Strategy

			selectionMode, err := provideroptimizer.ParseSelectionMode(viper.GetString(common.ProviderOptimizerSelectionMode))
			if err != nil {
				return err
			}
			upstreamSelectorConfig.SelectionMode = selectionMode
			if selectionMode != provideroptimizer.SelectionModeWeightedRandom {
				utils.FormatInfo("Working with provider selection mode: " + selectionMode.String())
			}

			// RPCSmartRouter always runs in standalone mode
			epochDuration := viper.GetDuration(common.EpochDurationFlag)
			if err := common.ValidateEpochDuration(epochDuration); err != nil {
				return err
			}
			if epochDuration == 0 {
				epochDuration = common.StandaloneEpochDuration // 15 minutes default for standalone
				utils.FormatInfo("RPCSmartRouter: using default epoch duration for standalone mode",
					utils.LogAttr("epochDuration", epochDuration),
				)
			}

			// Both of these are durations sitting next to a plain seconds count
			// (LimitWebsocketIdleTimeFlag), and a bare number in the config file would be
			// read as nanoseconds. Refuse to start rather than ping every connection at
			// 30ns.
			if err := common.ValidateDurationConfigValues(viper.GetViper(),
				common.WebsocketKeepAliveIntervalFlag, common.WebsocketWriteTimeoutFlag); err != nil {
				return err
			}

			trustedProxies, err := chainlib.ParseTrustedProxies(viper.GetString(common.WebsocketTrustedProxiesFlag))
			if err != nil {
				return utils.FormatError("invalid --"+common.WebsocketTrustedProxiesFlag, err)
			}
			if err := setWebsocketUpstreamConnectionsPerURL(viper.GetInt(common.WebsocketUpstreamConnectionsPerURLFlag)); err != nil {
				return err
			}
			chainlib.SetWebSocketTrustedProxies(trustedProxies)
			specRowsStage, err := common.ParseSpecRowsStage(viper.GetString(common.SpecErrorRowsStageFlag))
			if err != nil {
				return utils.FormatError("invalid --"+common.SpecErrorRowsStageFlag, err)
			}
			common.SetSpecRowsStage(specRowsStage)
			utils.FormatInfo("Spec error rows stage", utils.LogAttr("stage", string(specRowsStage)))
			chainlib.SetWebSocketKeepAliveInterval(viper.GetDuration(common.WebsocketKeepAliveIntervalFlag))
			chainlib.SetMaxIdleTimeInSeconds(viper.GetInt64(common.LimitWebsocketIdleTimeFlag))
			chainlib.SetWebSocketWriteTimeout(viper.GetDuration(common.WebsocketWriteTimeoutFlag))
			if chainlib.WebSocketKeepAliveOutlivesIdleReaper(chainlib.GetWebSocketKeepAliveInterval(), chainlib.GetMaxIdleTimeInSeconds()) {
				utils.FormatWarning("websocket keep-alive is on with no idle limit: a quiet connection stays open for as long as its client keeps the socket, and a client that vanished is noticed only once its pings stop being acknowledged", nil,
					utils.LogAttr(common.WebsocketKeepAliveIntervalFlag, chainlib.GetWebSocketKeepAliveInterval()),
					utils.LogAttr(common.LimitWebsocketIdleTimeFlag, chainlib.GetMaxIdleTimeInSeconds()),
				)
			}
			if chainlib.WebSocketWriteTimeoutUnbounded(chainlib.GetWebSocketWriteTimeout()) {
				utils.FormatWarning("websocket write deadline is off: a client that stops reading blocks its writer forever, and the connection's handler goroutine, read buffer and per-ip limiter slot are held for the life of the process", nil,
					utils.LogAttr(common.WebsocketWriteTimeoutFlag, chainlib.GetWebSocketWriteTimeout()),
				)
			}

			inflightMergeMode, inflightMergeWait, err := inflightMergeFrom(viper.GetViper())
			if err != nil {
				return utils.FormatError("invalid cache configuration", err)
			}
			if inflightMergeMode != inflightMergeOff {
				for _, warning := range inflightMergeWarnings(inflightMergeMode, primaryForSecondary.Engine, cache.CacheActive()) {
					utils.FormatWarning(warning, nil, utils.LogAttr(common.InflightMergeFlagName, inflightMergeMode))
				}
				if primaryForSecondary.Engine != "" {
					utils.FormatInfo("In-flight merge enabled",
						utils.LogAttr(common.InflightMergeFlagName, inflightMergeMode),
						utils.LogAttr(common.InflightMergeWaitFlagName, inflightMergeWait),
					)
				}
			}

			propagatedFlags := common.CmdFlags{
				HeadersFlag:                       viper.GetString(common.CorsHeadersFlag),
				CredentialsFlag:                   viper.GetString(common.CorsCredentialsFlag),
				OriginFlag:                        viper.GetString(common.CorsOriginFlag),
				MethodsFlag:                       viper.GetString(common.CorsMethodsFlag),
				ExposeHeadersFlag:                 viper.GetString(common.CorsExposeHeadersFlag),
				CDNCacheDuration:                  viper.GetString(common.CDNCacheDurationFlag),
				RelaysHealthEnableFlag:            viper.GetBool(common.RelaysHealthEnableFlag),
				RelaysHealthIntervalFlag:          viper.GetDuration(common.RelayHealthIntervalFlag),
				RelaysHealthUnhealthyIntervalFlag: viper.GetDuration(common.RelayHealthUnhealthyIntervalFlag),
				DebugRelays:                       viper.GetBool(DebugRelaysFlagName),
				StaticSpecPaths:                   viper.GetStringSlice(common.UseStaticSpecFlag),
				BundledSpecDir:                    viper.GetString(common.BundledSpecDirFlag),
				GitHubToken:                       viper.GetString(common.GitHubTokenFlag),
				GitLabToken:                       viper.GetString(common.GitLabTokenFlag),
				EpochDuration:                     epochDuration,
				EnableSelectionStats:              viper.GetBool(common.EnableSelectionStatsHeaderFlag),
				DebugAddress:                      viper.GetString("debug-address"),
				ResponseCompression:               viper.GetString(common.ResponseCompressionFlag),
				ShutdownGracePeriod:               viper.GetDuration(common.ShutdownGracePeriodFlag),
				ReadYourWritesWindow:              viper.GetDuration(common.ReadYourWritesWindowFlag),
				RefusalEpisodeQuietWindow:         viper.GetDuration(common.RefusalEpisodeQuietWindowFlag),
				InflightMerge:                     inflightMergeMode,
				InflightMergeWait:                 inflightMergeWait,
				CacheLatestBlockShare:             cacheLatestBlockShare,
			}

			rpcSmartRouterSharedState := viper.GetBool(common.SharedStateFlag)

			// Initialise OTel tracing. Standard OTel SDK environment variables drive
			// all configuration (endpoint, sampler, service name, etc.); see the
			// tracing.TraceBodyFlag doc-comment for the full list. The SDK is enabled
			// unless OTEL_SDK_DISABLED=true or OTEL_TRACES_EXPORTER=none; when no OTLP
			// endpoint is configured the SDK falls back to the spec default
			// (localhost:4317 for gRPC, localhost:4318 for HTTP).
			traceCfg := tracing.TraceConfig{
				TraceBody: viper.GetBool(tracing.TraceBodyFlag),
			}
			traceManager, err := tracing.New(ctx, traceCfg)
			if err != nil {
				return err
			}
			defer traceManager.Shutdown()

			err = rpcSmartRouter.Start(ctx, &rpcSmartRouterStartOptions{
				rpcEndpoints:             rpcEndpoints,
				cache:                    cache,
				secondaryCache:           secondaryCacheReader,
				secondaryCacheTimeout:    secondaryCacheConfig.Timeout,
				cacheMaxEntryBytes:       cacheMaxEntryBytes,
				strategy:                 strategyFlag.Strategy,
				analyticsServerAddresses: analyticsServerAddresses,
				cmdFlags:                 propagatedFlags,
				stateShare:               rpcSmartRouterSharedState,
				staticProvidersList:      directRPCEndpoints,
				backupProvidersList:      backupDirectRPCEndpoints,
				configuredProviderNames:  providerNames,
				upstreamSelectorConfig:   upstreamSelectorConfig,
				// config_effective, written once Start has loaded the specs: the event names the urls
				// each chain's spec derives from a configured url. A router whose specs do not load
				// writes it without them, and Start returns the spec error.
				specsLoaded: writeConfigEffectiveOnce,
			})
			if err != nil {
				return err
			}

			shutdownReport.stopOnSignal(ctx, cancel, &rpcSmartRouter, propagatedFlags.ShutdownGracePeriod)
			return nil
		},
	}

	// RPCSmartRouter command flags - no blockchain flags needed
	cmdRPCSmartRouter.Flags().Bool(routersession.AllowInsecureConnectionToProvidersFlag, false, "allow insecure provider-dialing. used for development and testing")
	cmdRPCSmartRouter.Flags().String(common.ResponseCompressionFlag, common.DefaultResponseCompression, "client-facing response compression: gzip (default), brotli, or off")
	cmdRPCSmartRouter.Flags().Uint64Var(&routersession.MaximumStreamsOverASingleConnection, routersession.MaximumStreamsOverASingleConnectionFlag, routersession.DefaultMaximumStreamsOverASingleConnection, "maximum number of parallel streams over a single provider connection")
	cmdRPCSmartRouter.Flags().Bool(common.TestModeFlagName, false, "test mode sends dummy data and prints all metadata in listeners")
	cmdRPCSmartRouter.Flags().String(performance.PprofAddressFlagName, "", "pprof server address, used for code profiling")
	cmdRPCSmartRouter.Flags().String("debug-address", "", "debug HTTP server for integration tests, e.g. :9999 — exposes /debug/time-warp (QoS clock) and /debug/chain-state-time-warp (per-chain ChainState TTL/staleness)")
	cmdRPCSmartRouter.Flags().String(performance.PyroscopeAddressFlagName, "", "pyroscope server address for continuous profiling (e.g., http://pyroscope:4040)")
	cmdRPCSmartRouter.Flags().String(performance.PyroscopeAppNameFlagName, "smartrouter", "pyroscope application name for identifying this service")
	cmdRPCSmartRouter.Flags().Int(performance.PyroscopeMutexProfileFractionFlagName, performance.DefaultMutexProfileFraction, "mutex profile sampling rate (1 in N mutex events)")
	cmdRPCSmartRouter.Flags().Int(performance.PyroscopeBlockProfileRateFlagName, performance.DefaultBlockProfileRate, "block profile rate in nanoseconds (1 records all blocking events)")
	cmdRPCSmartRouter.Flags().String(performance.PyroscopeTagsFlagName, "", "comma-separated list of tags in key=value format (e.g., instance=router-1,region=us-east)")
	cmdRPCSmartRouter.Flags().String(performance.CacheFlagName, "", "address for a cache server to improve performance")
	cmdRPCSmartRouter.Flags().String(performance.RespCacheAddressesFlagName, "", "RESP-compatible (Redis/Valkey) cache backend address(es), comma-separated — enables the RESP backend, which takes precedence over cache-be. Standalone: the node address; sentinel: the sentinel addresses; cluster: the configuration endpoint. The full surface (TLS, credentials, read/write split) lives in the resp-cache config block")
	cmdRPCSmartRouter.Flags().String(performance.RespCacheTopologyFlagName, "", "RESP cache topology: standalone (default), sentinel, or cluster")
	cmdRPCSmartRouter.Flags().String(performance.RespCacheKeyPrefixFlagName, "", "RESP cache key prefix — the keyspace this router occupies on the backend ([A-Za-z0-9._-]+, default sr). Routers that share a keyspace serve each other's cached answers and resolve latest off one chain tip, so give every deployment that reads a different node set its own prefix (docs/RESP-CACHE.md, 'Sharing a backend between routers'). Outranks resp-cache.key-prefix in the config block")
	cmdRPCSmartRouter.Flags().String(performance.CacheKeyPrefixFlagName, "", "cache-be key prefix — the keyspace this router occupies on the gRPC cache server ([A-Za-z0-9._-]+, empty = the shared keyspace every router used before this setting). Routers that share a keyspace serve each other's cached answers and resolve latest off one chain tip, so give every deployment that reads a different node set its own prefix. Needs a cache server from this version or newer: an older one drops the field and isolates nothing, which the router reports once per connection and marks on /debug/cache-state. The RESP backend's counterpart is resp-cache.key-prefix")
	cmdRPCSmartRouter.Flags().String(performance.SecondaryCacheFlagName, "", "address for an optional read-only secondary cache, queried when the primary cache produces no hit (docs/SECONDARY-CACHE.md)")
	cmdRPCSmartRouter.Flags().Duration(performance.SecondaryCacheTimeoutFlagName, performance.DefaultSecondaryCacheTimeout, "per-lookup time budget for the secondary cache; an exceeded lookup is treated as a miss")
	cmdRPCSmartRouter.Flags().String(performance.SecondaryCacheModeFlagName, performance.SecondaryCacheModeReadOnly, "secondary cache access mode; only read-only is supported")
	cmdRPCSmartRouter.Flags().String(performance.SecondaryRespCacheAddressesFlagName, "", "RESP-compatible (Redis/Valkey) address(es) for a read-only secondary cache, comma-separated, instead of secondary-cache-be (the two cannot be combined). The full surface (TLS, credentials) lives in the secondary-resp-cache config block (docs/SECONDARY-CACHE.md)")
	cmdRPCSmartRouter.Flags().String(performance.SecondaryRespCacheTopologyFlagName, "", "RESP secondary cache topology: standalone (default), sentinel, or cluster")
	cmdRPCSmartRouter.Flags().String(performance.SecondaryRespCacheKeyPrefixFlagName, "", "RESP secondary cache key prefix: the keyspace the writing zone's routers occupy on that backend (their resp-cache key-prefix, default sr). Outranks secondary-resp-cache.key-prefix in the config block")
	cmdRPCSmartRouter.Flags().Int(relaycore.ConsistencyBlockGapFactorFlagName, 0, "consistency-relief: widen the consistency endpoint-lag gate (blockLagForQosSync x factor; default 2). Allowed [2,8]; out-of-range reverts to default.")
	// Block-hash polling (fork detection) is OFF by default — see EnableForkDetectionFlagName
	// for why. Process-wide, which matters because one process can serve several chains (see
	// smartrouter_multichain.yml): there is no per-chain form of this switch, so a deployment
	// that wants fork detection on exactly one chain has to run that chain in its own process.
	cmdRPCSmartRouter.Flags().Bool(endpointstate.EnableForkDetectionFlagName, false, "turn ON per-endpoint block-hash polling (fork detection). OFF by default: the chain tracker then asks each upstream only for its latest block. Process-wide -- it applies to EVERY chain this process serves and cannot be scoped to one of them. The live state per endpoint is reported as HashPolling on /debug/endpoint-state, and the request volume as rpc_endpoint_internal_operations_total{operation=\"block_hash\"}.")
	// Dedicated-poll cadence. A ratio rather than an absolute interval, so ONE value stays
	// correct across every chain this process serves (each divides its own spec block time).
	// Validation lives in endpointstate so config.yml and embedded servers get it too.
	// Process-wide in the same sense as the flag above.
	cmdRPCSmartRouter.Flags().Float64(endpointstate.PollDivisorFlagName, 0, fmt.Sprintf("polling-relief: per-endpoint chain tracker polls every avgBlockTime/divisor, but at least once a minute and never more often than every %s (default %g). Below 1 polls SLOWER than the chain produces blocks — %g is one poll per four block times (or one a minute, if that is more often), the largest relief available. Allowed [%g,%g]; out-of-range reverts to default. Applies to EVERY chain this process serves.", endpointstate.MinPollInterval, endpointstate.DefaultPollDivisor, endpointstate.MinPollDivisor, endpointstate.MinPollDivisor, endpointstate.MaxPollDivisor))
	// Idle mode (endpointstate/idle.go). Once a chain+interface has served no client relay for
	// idle-after, its dedicated polls pause — or drop to idle-poll-interval — until the next client
	// relay, which polls every endpoint once and waits up to one round trip before it is routed.
	// Process-wide like the two flags above; the STATE is per chain+interface (an unused websocket
	// interface goes idle on its own), reported as IdleMode on /debug/endpoint-state and as
	// smartrouter_chain_idle. The crafted health relay never counts as traffic and keeps running.
	cmdRPCSmartRouter.Flags().Duration(endpointstate.IdleAfterFlagName, 0, fmt.Sprintf("idle mode: pause the per-endpoint chain tracker polls of a chain that has served no client request for this long, and resume them on the next request (which is held up to %s while every endpoint is polled once). 0 (default) = never pause. Minimum %s. Applies to EVERY chain this process serves; the state is per chain+interface.", wakeWaitCap, endpointstate.MinIdleAfter))
	cmdRPCSmartRouter.Flags().Duration(endpointstate.IdlePollIntervalFlagName, 0, "idle mode heartbeat: while a chain is idle, still poll each endpoint once per this interval so a dead upstream is noticed and the tip at wake is at most this old. 0 (default) = poll nothing while idle. Needs --"+endpointstate.IdleAfterFlagName+"; a value below the normal poll cadence is raised to it.")
	// Parked backups (endpointstate/park.go). Process-wide like idle mode; the state is per backup.
	cmdRPCSmartRouter.Flags().Duration(endpointstate.ParkBackupsAfterFlagName, 0, fmt.Sprintf("parked backups: poll a backup provider that has served no client request for this long only once per --%s, and poll it again before the request that picks it (which waits up to %s for the answer). Two providers of a chain whose heads move always stay on the normal cadence. 0 (default) = never. Minimum %s. Applies to EVERY chain this process serves.", endpointstate.ParkPollIntervalFlagName, parkCheckWaitCap, endpointstate.MinIdleAfter))
	cmdRPCSmartRouter.Flags().Duration(endpointstate.ParkPollIntervalFlagName, endpointstate.DefaultParkPollInterval, "parked backups: how often a parked backup is still polled, so one that dies unused is noticed. Needs --"+endpointstate.ParkBackupsAfterFlagName+"; a value below the normal poll cadence is raised to it. Keep it at 8m or less while an alert calls a provider stuck once its block has stood still for 10 minutes.")
	cmdRPCSmartRouter.Flags().Var(&strategyFlag, "strategy", fmt.Sprintf("the strategy to use to pick providers (%s)", strings.Join(strategyNames, "|")))
	defaultSelectorConfig := provideroptimizer.DefaultUpstreamSelectorConfig()
	cmdRPCSmartRouter.Flags().Float64(common.ProviderOptimizerAvailabilityWeight, defaultSelectorConfig.AvailabilityWeight, "weight assigned to provider availability when computing selection scores")
	cmdRPCSmartRouter.Flags().Float64(common.ProviderOptimizerLatencyWeight, defaultSelectorConfig.LatencyWeight, "weight assigned to provider latency when computing selection scores")
	cmdRPCSmartRouter.Flags().Float64(common.ProviderOptimizerSyncWeight, defaultSelectorConfig.SyncWeight, "weight assigned to provider sync freshness when computing selection scores")
	cmdRPCSmartRouter.Flags().Float64(common.ProviderOptimizerStakeWeight, defaultSelectorConfig.StakeWeight, "weight assigned to provider stake when computing selection scores")
	cmdRPCSmartRouter.Flags().Float64(common.ProviderOptimizerMinSelectionChance, defaultSelectorConfig.MinSelectionChance, "minimum selection probability for any provider regardless of score")
	cmdRPCSmartRouter.Flags().String(common.ProviderOptimizerSelectionMode, defaultSelectorConfig.SelectionMode.String(), fmt.Sprintf("how the winner is picked from the scored providers (%s): weighted_random draws proportionally to score, best always takes the highest scorer", strings.Join(provideroptimizer.SelectionModeNames(), "|")))
	cmdRPCSmartRouter.Flags().String(common.ProviderOptimizerSelectionPriority, provideroptimizer.SelectionPriorityBalanced.String(), fmt.Sprintf("what to optimise for (%s) — a preset over the four qos-*-weight flags above; any weight set by hand overrides the preset", strings.Join(provideroptimizer.SelectionPriorityNames(), "|")))
	cmdRPCSmartRouter.Flags().String(metrics.MetricsListenFlagName, metrics.DisabledFlagOption, "the address to expose prometheus metrics (such as localhost:7779)")
	// Usage telemetry (OTel) — off by default. When enabled, per-relay and
	// optimizer-qos events are emitted as OTLP/HTTP logs to a local collector
	// that fans out to the operator's chosen backend(s).
	cmdRPCSmartRouter.Flags().Bool(metrics.UsageOTelEnabledFlagName, false, "emit per-relay usage + optimizer-qos events as OTLP logs to a collector (off by default; relay path pays nothing when off)")
	cmdRPCSmartRouter.Flags().String(metrics.UsageOTelEndpointFlagName, "", "OTLP/HTTP endpoint for the local OTel collector (default: localhost:4318 / OTEL_EXPORTER_OTLP_ENDPOINT)")
	cmdRPCSmartRouter.Flags().Bool(metrics.UsageOTelInsecureFlagName, true, "skip TLS for the OTLP exporter (default true; expected target is a sidecar collector)")
	cmdRPCSmartRouter.Flags().Int(metrics.UsageOTelQueueSizeFlagName, 50000, "in-memory queue capacity for usage events; a full queue drops events")
	cmdRPCSmartRouter.Flags().Int(metrics.UsageOTelBatchSizeFlagName, 1000, "usage event batch-size flush trigger")
	cmdRPCSmartRouter.Flags().Duration(metrics.UsageOTelFlushIntervalFlagName, 500*time.Millisecond, "usage event time-based flush trigger")
	cmdRPCSmartRouter.Flags().Duration(metrics.UsageOTelExportTimeoutFlagName, 10*time.Second, "OTLP per-batch export timeout")
	cmdRPCSmartRouter.Flags().String(metrics.UsageOTelServiceNameFlagName, "smartrouter", "OTel service.name resource attribute")
	cmdRPCSmartRouter.Flags().String(metrics.UsageOTelInstanceIDFlagName, "", "OTel service.instance.id (default: hostname-pid); useful when running multiple processes per host")
	cmdRPCSmartRouter.Flags().Bool(DebugRelaysFlagName, false, "adding debug information to relays")
	cmdRPCSmartRouter.Flags().Bool(common.EnableSelectionStatsHeaderFlag, false, "enable selection stats header for debugging provider selection")
	// CORS related flags
	cmdRPCSmartRouter.Flags().String(common.CorsCredentialsFlag, "true", "Set up CORS allowed credentials,default \"true\"")
	cmdRPCSmartRouter.Flags().String(common.CorsHeadersFlag, "", "Set up CORS allowed headers, * for all, default simple cors specification headers")
	cmdRPCSmartRouter.Flags().String(common.CorsOriginFlag, "*", "Set up CORS allowed origin: * for all (default), one origin, or a comma separated list, in which case a listed request Origin is echoed back with Vary: Origin")
	cmdRPCSmartRouter.Flags().String(common.CorsMethodsFlag, "GET,POST,PUT,DELETE,OPTIONS", "set up Allowed OPTIONS methods, defaults to: \"GET,POST,PUT,DELETE,OPTIONS\"")
	cmdRPCSmartRouter.Flags().String(common.CorsExposeHeadersFlag, "", "Set up CORS Access-Control-Expose-Headers — response headers a browser may read (e.g. \"Router-Provider-Address\", or \"*\" for all). Empty by default (only simple response headers are readable from JS).")
	cmdRPCSmartRouter.Flags().String(common.CDNCacheDurationFlag, "86400", "set up preflight options response cache duration, default 86400 (24h in seconds)")
	cmdRPCSmartRouter.Flags().Bool(common.SharedStateFlag, false, "Share state across router replicas through the cache backend (cache-be or resp-cache). Three things travel through either: the consumer consistency seen-block, the per-endpoint chain-tracker poll observations (an upstream polled about once per interval fleet-wide instead of once per pod; on resp-cache, among routers on the same key-prefix, see docs/RESP-CACHE.md), and cross-pod sticky sessions (a router-stickiness id resolving to the same upstream on every replica). Without this flag stickiness stays pod-local")
	// relays health check related flags
	cmdRPCSmartRouter.Flags().Bool(common.RelaysHealthEnableFlag, RelaysHealthEnableFlagDefault, "enables relays health check; when false, /readyz and /metrics/overall-health report 503 unconditionally, so keep it on under a readiness probe")
	cmdRPCSmartRouter.Flags().Duration(common.RelayHealthIntervalFlag, RelayHealthIntervalFlagDefault, "interval between relay health checks")
	cmdRPCSmartRouter.Flags().Duration(common.RelayHealthUnhealthyIntervalFlag, RelayHealthUnhealthyIntervalFlagDefault, "probe interval while a chain is unhealthy, and the longest a client relay no upstream answered waits for the next probe; bounds how fast /readyz follows upstreams going away and coming back (clamped to relays-health-interval)")
	// Registered as a flagset-owned Bool (NOT BoolVar bound to the routersession global): BoolVar writes
	// the bound global at registration time, which raced probe goroutines reading it. Applied to the
	// atomic global in RunE via routersession.SetDebugProbes.
	cmdRPCSmartRouter.Flags().Bool(DebugProbesFlagName, false, "adding information to probes")
	cmdRPCSmartRouter.Flags().StringArray(common.UseStaticSpecFlag, nil, "load specs from file, directory, or remote URL (GitHub/GitLab, at a branch, tag or commit). Can be specified multiple times; later sources override earlier ones for same chain ID. Required without a bundle (--bundled-spec-dir), and a source that fails then stops the boot. Over a bundle it gives api definitions only, the error rows stay the bundled ones, and a source that fails leaves the bundled specs")
	cmdRPCSmartRouter.Flags().String(common.BundledSpecDirFlag, common.DefaultBundledSpecDir, "folder of one lava-specs commit, with its SPEC_COMMIT: the specs the router boots on with no --use-static-spec and falls back to. No folder there means no bundle; the released image has none")
	cmdRPCSmartRouter.Flags().String(common.SpecErrorRowsStageFlag, string(common.SpecRowsStageShadow), "which replies a chain's spec error rows decide (shadow|reads|all): shadow counts them beside the router's own rows (smartrouter_spec_error_rows_*), reads lets them decide reads, all reads and writes with each chain's write_rows. The rows act only when every spec source the router loaded is pinned to one lava-specs commit (smartrouter_spec_rows_may_act): otherwise they are counted, never used")
	cmdRPCSmartRouter.Flags().String(common.GitHubTokenFlag, "", "GitHub personal access token for accessing private repositories (public repos are fetched via unmetered tarball downloads and need no token)")
	cmdRPCSmartRouter.Flags().String(common.GitLabTokenFlag, "", "GitLab personal access token for accessing private repositories (supports gitlab.com and self-hosted instances)")
	cmdRPCSmartRouter.Flags().Duration(common.EpochDurationFlag, 0, "duration of each epoch for time-based epoch system (e.g., 30m, 1h). Epochs always run: unset or 0 uses the standalone default of 15m, and a negative value is refused at startup")
	cmdRPCSmartRouter.Flags().Duration(common.ShutdownGracePeriodFlag, common.DefaultShutdownGracePeriod, "graceful shutdown deadline for in-flight requests and WebSocket clients")
	cmdRPCSmartRouter.Flags().IntVar(&relaycore.RelayRetryLimit, common.SetRelayRetryLimitFlag, relaycore.DefaultRelayRetryLimit, "max total relay retry attempts across all error types (node and protocol errors combined; 0 disables retries). Also bounds a new WebSocket or gRPC subscription: it tries at most this many more endpoints after the first, so 0 means one endpoint per subscribe. A url whose own pool has no room for the subscription is passed without spending a retry")
	cmdRPCSmartRouter.Flags().Bool(common.StatefulToBackupFlag, false, "also broadcast stateful relays (transaction submission) to the backup tier. OFF by default: a stateful relay reaches every provider it selects, so this sends EVERY stateful request to the backup — including the ones the primaries serve fine — and a fast backup can answer the caller first. Turn it on to maximise the chance a transaction lands, accepting the backup spend. With it off, a write reaches the backup tier only when no primary of its route can take it: one copy to each backup and each ejected primary, 10 at most, when every primary of its route is ejected, and one backup when no primary serves its route at all. A write under the cost strategy, pinned with router-select-provider, sticky, or cross-validated is not broadcast that way")
	cmdRPCSmartRouter.Flags().Duration(common.ReadYourWritesWindowFlag, common.DefaultReadYourWritesWindow, "how long an eth_sendRawTransaction's sender and hash stay pinned to the upstream that accepted it: the sender's pending-nonce reads and lookups of the hash go there, so a wallet reads back its own write instead of an upstream the write has not reached yet. Pod-local, and a preference — an upstream that cannot take the read gives way to ordinary selection. 0 turns it off")
	cmdRPCSmartRouter.Flags().Duration(common.RefusalEpisodeQuietWindowFlag, common.DefaultRefusalEpisodeQuietWindow, "how long a provider has to go without refusing the router (HTTP 401, 402 or 403, gRPC 7 or 16) before its refusal episode can end, with every url it refused answered since: smartrouter_provider_refusal_episode and its alerts resolve then. 0 or less keeps the default")
	cmdRPCSmartRouter.Flags().BoolVar(&rpcInterfaceMessages.BatchNodeErrorOnAny, common.BatchNodeErrorOnAnyFlag, true, "if true (default), a read batch reply is a node error if ANY sub-request fails, and is read by its worst element (rulebook Part I R-O): served as the node sent it, never cached, and not sent again unless every element is a rate limit; if false, only if ALL fail, as before. A batch that holds a write is a node error only if ALL fail, under either value. Either way a 2xx batch reply with a failed element carries router-identified-node-error and is never cached, except that a Tendermint abci_query's application error (response code not 0) is the application's answer: never cached, and without the header")
	// optimizer qos sampling cadence — drives the in-memory /metrics
	// selection-score cache and the OTel optimizer_qos emit.
	cmdRPCSmartRouter.Flags().DurationVar(&metrics.OptimizerQosServerSamplingInterval, common.OptimizerQosServerSamplingIntervalFlag, time.Second*1, "interval to sample optimizer qos reports")
	// websocket flags
	cmdRPCSmartRouter.Flags().IntVar(&chainlib.WebSocketRateLimit, common.RateLimitWebSocketFlag, chainlib.WebSocketRateLimit, "rate limit (per second) websocket requests per user connection, default is unlimited")
	cmdRPCSmartRouter.Flags().Int64Var(&chainlib.MaximumNumberOfParallelWebsocketConnectionsPerIp, common.LimitParallelWebsocketConnectionsPerIpFlag, chainlib.MaximumNumberOfParallelWebsocketConnectionsPerIp, "limit number of parallel connections to websocket, per client address, default is unlimited (0). The client address is the connection's own, or the one X-Forwarded-For names through "+common.WebsocketTrustedProxiesFlag)
	cmdRPCSmartRouter.Flags().Int(common.WebsocketUpstreamConnectionsPerURLFlag, DefaultWebsocketConfig().UpstreamPoolMaxConnections, "the most WebSocket connections the router opens to one node url for its subscriptions. An XRP Ledger subscription that follows an account, a book or an account's history takes a connection of its own, and never the url's last free one, which is left to a subscription to streams: one url serves at most one fewer of them than this at once, or one when this is 1. XRP Ledger subscriptions that follow streams alone share one connection for each set of streams open, and may take the last one. One client holds at most half as many XRP Ledger subscriptions as this, and at least one, each distinct subscribe to streams alone counting as one subscription")
	cmdRPCSmartRouter.Flags().String(common.WebsocketTrustedProxiesFlag, chainlib.DefaultWebSocketTrustedProxies, "the proxies trusted to name the client in X-Forwarded-For, for "+common.LimitParallelWebsocketConnectionsPerIpFlag+" and the per-client cap on XRP Ledger subscriptions: a comma-separated list of IP addresses and CIDR ranges, empty to trust none. A connection from a trusted proxy is counted against the first address, read from the right of X-Forwarded-For, that is not one; any other connection against its own address. List only proxies that append to X-Forwarded-For the address they received the request from. The default trusts loopback and the private ranges, where a gateway in the router's cluster lives. Add the ranges of a CDN in front of that gateway, or every client behind one CDN edge shares one allowance and one cap")
	cmdRPCSmartRouter.Flags().Int64(common.LimitWebsocketIdleTimeFlag, chainlib.DefaultMaxIdleTimeInSeconds, "limit the idle time in seconds for a websocket connection, default is 20 minutes ( 20 * 60 )")
	cmdRPCSmartRouter.Flags().DurationVar(&chainlib.WebSocketBanDuration, common.BanDurationForWebsocketRateLimitExceededFlag, chainlib.WebSocketBanDuration, "once websocket rate limit is reached, user will be banned Xfor a duration, default no ban")
	cmdRPCSmartRouter.Flags().Duration(common.WebsocketKeepAliveIntervalFlag, chainlib.DefaultWebSocketKeepAliveInterval, "how often to ping an open websocket connection so proxies in front of the router do not reap it as idle, 0 disables. A duration with a unit (30s, 500ms) — unlike "+common.LimitWebsocketIdleTimeFlag+", a bare number here means nanoseconds and is rejected at startup")
	cmdRPCSmartRouter.Flags().Duration(common.WebsocketWriteTimeoutFlag, chainlib.DefaultWebSocketWriteTimeout, "how long one websocket frame write may take before the router closes the connection of a client that stopped reading, 0 disables the deadline. A duration with a unit (10s, 500ms) — a bare number here means nanoseconds and is rejected at startup")

	cmdRPCSmartRouter.Flags().BoolVar(&chainlib.SkipWebsocketVerificationDefault, common.SkipWebsocketVerificationFlag, chainlib.SkipWebsocketVerificationDefault, "dial ws(s) node urls without running any check over them")
	cmdRPCSmartRouter.Flags().BoolVar(&chainlib.SkipAllVerifications, common.SkipAllVerificationsFlag, chainlib.SkipAllVerifications, "skip ALL spec verifications for every provider this process serves, healthy ones included. An escape hatch for bringing a router up against upstreams that cannot survive being probed; prefer the per-node-url skip-verifications config (which accepts \"*\") for anything ongoing")

	cmdRPCSmartRouter.Flags().DurationVar(&routersession.ProbeLoopInterval, common.ProbeLoopIntervalFlagName, routersession.ProbeLoopInterval, "cadence of the proactive health prober (MAG-2161 Topic D); must be > 0, default 5s")
	cmdRPCSmartRouter.Flags().DurationVar(&SpecReVerifyInterval, common.VerificationsIntervalFlag, SpecReVerifyInterval, "interval between full provider verification passes; failing checks keep their own retry backoff")
	cmdRPCSmartRouter.Flags().DurationVar(&SpecReVerifyJitter, common.VerificationsJitterFlag, SpecReVerifyJitter, "window added to each full verification interval to spread checks across router instances; 0 disables jitter")
	cmdRPCSmartRouter.Flags().DurationVar(&VerificationRetryDelay, common.VerificationRetryDelayFlag, VerificationRetryDelay, "how long a spec verification a provider is failing waits for its first retry; each check has its own wait, and each retry that still finds it failing doubles it, up to --"+common.VerificationRetryMaxDelayFlag+" (MAG-3950)")
	cmdRPCSmartRouter.Flags().DurationVar(&VerificationRetryMaxDelay, common.VerificationRetryMaxDelayFlag, VerificationRetryMaxDelay, "the longest a spec verification a provider is failing waits between retries (MAG-3950)")
	cmdRPCSmartRouter.Flags().Float64(common.ProbeUpdateWeightFlagName, scoreutils.DefaultProbeUpdateWeight, "weight multiplier for provider-optimizer probe updates (liveness/latency); must be > 0")

	cmdRPCSmartRouter.Flags().DurationVar(&common.DefaultTimeout, common.DefaultProcessingTimeoutFlagName, common.DefaultTimeout, "default timeout for relay processing (e.g., 30s, 1m)")
	cmdRPCSmartRouter.Flags().DurationVar(&common.MinimumTimePerRelayDelay, common.MinRelayTimeoutFlagName, common.MinimumTimePerRelayDelay, "minimum relay timeout floor applied to all methods when CU-based timeout is lower (e.g., 1s, 5s)")
	cmdRPCSmartRouter.Flags().DurationVar(&common.MaxCallerRelayTimeout, common.MaxCallerRelayTimeoutFlagName, common.MaxCallerRelayTimeout, "longest a caller's router-relay-timeout header may make the router hold one request (e.g., 2m). It only lets the header extend a request past the budget the router gives it with no header, and never shortens a budget; the default 0 allows no extension. An extended request does not hedge, not even to the backup tier: its attempt window is its whole budget")
	cmdRPCSmartRouter.Flags().DurationVar(&common.CacheTimeout, common.CacheTimeoutFlagName, common.CacheTimeout, "per-relay cache lookup budget; must exceed the network round trip to the cache backend, so raise it for a remote (e.g. cross-region RESP) backend (e.g., 400ms)")
	cmdRPCSmartRouter.Flags().Int64(common.CacheMaxEntryBytesFlagName, common.DefaultCacheMaxEntryBytes, "largest reply body, in bytes, written to the cache (gRPC or RESP backend); a larger reply is served but not written, since encoding a multi-MB entry costs more than its rare hits save. Off by default (0); set a value to turn it on")
	cmdRPCSmartRouter.Flags().String(common.InflightMergeFlagName, inflightMergeOff, "merge identical reads that are in flight together: off, pod for the reads on this router process, or store for those and the reads on the other router processes that share its resp-cache store. A read that no cache tier served, while another request for the same cache key is out to a provider, waits for that request's answer instead of making a provider call of its own, and is answered with it when the cache write keeps it, or, on its own process, refuses it for its size alone. It needs a primary cache (cache-be or the resp-cache block); store needs the resp-cache block, and is pod without it. Counted by smartrouter_inflight_merge_total, and written as the merge object of relay_end")
	cmdRPCSmartRouter.Flags().Duration(common.InflightMergeWaitFlagName, defaultInflightMergeWait, "longest a read waits for another request's answer under --"+common.InflightMergeFlagName+", the oldest a provider call may be for a new read to wait on it, and the longest a claim in the store lives; a read never waits longer than half its own attempt window. It then goes to a provider itself")
	cmdRPCSmartRouter.Flags().Bool(common.AdditionalCacheMetricsFlagName, false, "export the additional cache series: why a lookup was skipped (smartrouter_cache_lookup_bypassed_total), what a primary lookup found by kind of key (smartrouter_cache_lookup_results_total), the looked-up requests whose key another spelling of the same call would share (smartrouter_cache_lookup_spellings_total), misses that had another request for the same key in flight (smartrouter_cache_misses_in_flight_total), what was written (smartrouter_cache_writes_total), every reason a reply was not written (smartrouter_cache_write_skipped_total, which counts reason=size alone without this flag), and on the RESP backend the bytes stored and the entry lifetimes (smartrouter_resp_cache_entry_*). It also adds the cache object to each request's relay_end event. Off by default: up to 96 series per (chain, interface, method) a pod serves and 7 per pod, and up to 191 bytes on each relay_end line")
	cmdRPCSmartRouter.Flags().Float64(common.CacheLatestBlockShareFlagName, 0, "share of the chain's average block time, between 0 and 1, an answer about the newest block is kept in the cache for: 0.5 is half a block, 1 a whole block. The answer is filed under the newest block the router knows, so it is passed over as soon as the router sees a newer one; the share is the oldest such an answer can be when the router has not. Off by default (0): the answer has the chain's short lifetime, an eighth of a block or the non-finalized floor, and a share that comes to less than that changes nothing. It covers every request the router files under the newest block, a fee estimate or a node's status too. The block time is the one the chain's spec states, not the pace the chain keeps. On a cache-be server of an older release the answer keeps the short lifetime. A value outside 0 to 1 is refused at startup")
	cmdRPCSmartRouter.Flags().Uint64(common.BenchAfterFlagName, routersession.DefaultBenchAfter,
		"consecutive failed requests to one endpoint address before it is taken out of rotation; a successful relay resets the count. A read whose reply is the node's own error document (a JSON-RPC error object, a REST JSON body, a GraphQL errors list) counts once another provider answers the same request, and not when none does. Must be > 0")
	cmdRPCSmartRouter.Flags().IntVar(&routersession.MaxSessionsAllowedPerProvider, common.MaxSessionsPerProviderFlagName, routersession.MaxSessionsAllowedPerProvider, "max number of sessions allowed per provider")

	// batch request size limit
	cmdRPCSmartRouter.Flags().IntVar(&chainlib.MaxBatchRequestSize, common.MaxBatchRequestSizeFlag, common.DefaultMaxBatchRequestSize, "max number of requests allowed within a batch request, 0 means unlimited")
	cmdRPCSmartRouter.Flags().BoolVar(&relaycore.DisableBatchRequestRetry, common.DisableBatchRequestRetryFlag, true, "disable retries for batch requests (JSON-RPC batches). A batch refused for rate is still retried, and one carrying a write only after an HTTP 429 (docs/RATE-LIMIT-HOLDOFF.md)")

	// OpenTelemetry tracing.
	// All standard OTel knobs (endpoint, sampler, service name, TLS, headers, etc.)
	// come from OTEL_* environment variables per the SDK spec — see the
	// tracing.TraceBodyFlag doc-comment for the full list. Tracing is enabled
	// unless OTEL_SDK_DISABLED=true or OTEL_TRACES_EXPORTER=none; when no OTLP
	// endpoint is configured the SDK falls back to the spec default
	// (localhost:4317 for gRPC, localhost:4318 for HTTP).
	// --otel-trace-body is the only router-specific knob, exposed as a CLI flag
	// because it's a per-invocation debug toggle rather than deployment
	// configuration. Body size is delegated to the SDK via
	// OTEL_SPAN_ATTRIBUTE_VALUE_LENGTH_LIMIT (SDK default: unlimited).
	cmdRPCSmartRouter.Flags().Bool(tracing.TraceBodyFlag, false, "record request/response bodies on trace spans (size limit delegated to OTel SDK via OTEL_SPAN_ATTRIBUTE_VALUE_LENGTH_LIMIT)")

	common.AddRollingLogConfig(cmdRPCSmartRouter)
	// Log level/format flags (previously provided by cosmos-sdk AddTxFlagsToCmd)
	cmdRPCSmartRouter.Flags().String("log-level", "info", "log level (debug|info|warn|error|fatal)")
	cmdRPCSmartRouter.Flags().String("log-format", "text", "log format (text|json)")
	return cmdRPCSmartRouter
}

func (rpsr *RPCSmartRouter) updateEpoch(_ context.Context, epoch uint64) {
	rpsr.mu.Lock()
	chainKeys := make([]string, 0, len(rpsr.sessionManagers))
	for key := range rpsr.sessionManagers {
		chainKeys = append(chainKeys, key)
	}
	rpsr.mu.Unlock()

	for _, chainKey := range chainKeys {
		rpsr.mu.Lock()
		if epoch <= rpsr.servingEpochLocked(chainKey) {
			rpsr.mu.Unlock()
			continue
		}
		static := freshenTier(rpsr.providerSessions[chainKey], epoch, "Created fresh provider session for epoch", chainKey)
		backup := freshenTier(rpsr.backupProviderSessions[chainKey], epoch, "Created fresh backup provider session for epoch", chainKey)
		after, err := rpsr.commitPairingLocked(chainKey, epoch, static, backup, nil)
		rpsr.mu.Unlock()
		if err != nil {
			utils.FormatError("Failed to update providers on epoch change", err,
				utils.LogAttr("epoch", epoch), utils.LogAttr("chainKey", chainKey))
		}
		after()
	}
}

// commitPairingLocked publishes the pairing and removes trackers for URLs it
// no longer serves while membership is stable. Tracker removal cancels local
// work without waiting for its upstream. Close retired connections after unlock.
func (rpsr *RPCSmartRouter) commitPairingLocked(
	chainKey string,
	epoch uint64,
	static, backup map[uint64]*routersession.ProviderSessions,
	demoted []*routersession.ProviderSessions,
) (after func(), err error) {
	server := rpsr.rpcServers[chainKey]
	err = rpsr.pushPairingLocked(chainKey, rpsr.sessionManagers[chainKey], epoch, static, backup)
	if err == nil && server != nil {
		rpsr.cleanupStaleTrackers(chainKey, server, static, backup)
	}
	return func() {
		if err == nil && len(demoted) > 0 {
			go closeDemotedDirectConnections(demoted)
		}
	}, err
}

// providersServing returns the configured providers for rpcEndpoint's chain and
// api-interface, in configured order (never nil).
func providersServing(configured []*routersession.RPCStaticProviderEndpoint, rpcEndpoint *routersession.RPCEndpoint) []*routersession.RPCStaticProviderEndpoint {
	relevant := []*routersession.RPCStaticProviderEndpoint{}
	for _, provider := range configured {
		if provider.ChainID == rpcEndpoint.ChainID && provider.ApiInterface == rpcEndpoint.ApiInterface {
			relevant = append(relevant, provider)
		}
	}
	return relevant
}

// withoutFailed returns providers minus the ones boot validation failed, in
// configured order; providers itself when none failed.
func withoutFailed(providers []*routersession.RPCStaticProviderEndpoint, failed map[*routersession.RPCStaticProviderEndpoint]error) []*routersession.RPCStaticProviderEndpoint {
	if len(failed) == 0 {
		return providers
	}
	healthy := make([]*routersession.RPCStaticProviderEndpoint, 0, len(providers)-len(failed))
	for _, p := range providers {
		if _, isFailed := failed[p]; !isFailed {
			healthy = append(healthy, p)
		}
	}
	return healthy
}

// freshenTier rotates session objects without changing endpoint health. A wall-clock
// epoch proves nothing about an upstream: only a completed verification pass or the
// endpoint health prober may revive a disabled url. Group labels and refused internal
// paths survive the session rotation.
func freshenTier(
	old map[uint64]*routersession.ProviderSessions,
	epoch uint64,
	debugMessage, chainKey string,
) map[uint64]*routersession.ProviderSessions {
	fresh := make(map[uint64]*routersession.ProviderSessions)
	for idx, oldSession := range old {
		freshSession := routersession.NewProviderSessions(
			oldSession.PublicAddress,
			oldSession.Endpoints,
			oldSession.MaxComputeUnits,
			epoch,
			oldSession.GetProviderStakeSize(),
		)
		freshSession.StaticProvider = oldSession.StaticProvider
		freshSession.GroupLabel = oldSession.GroupLabel
		freshSession.KeyOwner = oldSession.KeyOwner
		freshSession.UnservedInternalPaths = oldSession.UnservedInternalPaths
		fresh[idx] = freshSession

		utils.FormatDebug(debugMessage,
			utils.LogAttr("provider", freshSession.PublicAddress),
			utils.LogAttr("epoch", epoch),
			utils.LogAttr("chainKey", chainKey))
	}
	return fresh
}

// Dark-chain retry cadence for providers out of the pairing. A chain that still has a
// healthy provider is merely degraded, so each failed provider waits on its own backoff
// (VerificationRetryDelay doubling to VerificationRetryMaxDelay, MAG-3950): retries
// there buy redundancy, not availability. A chain that is dark cannot serve at all, so
// every second of delay is downtime: the whole failed list is retried from
// retryDarkBaseInterval, backing off to retryMaxInterval, which keeps recovery
// near-immediate for the common case (a brief all-down window at boot) without pinning
// a chain to a 2s poll forever. A chain whose paired providers are all served only by
// urls held for checks that decided nothing is dark too (servesNothing, MAG-6424): those
// providers are retried whole on this cadence with the failed list. Package-level vars,
// not consts, so tests can shorten them; a chain's retry schedule reads them once, when
// the schedule is made (retryIntervals).
var (
	retryDarkBaseInterval = 2 * time.Second
	retryMaxInterval      = 3 * time.Minute // same as SpecValidator's disabled-chain interval
)

// retryIntervalFor is how long a provider that failed at boot waits for its first retry.
func retryIntervalFor(dark bool) time.Duration {
	if dark {
		return retryDarkBaseInterval
	}
	return VerificationRetryDelay
}

// pushPairingLocked makes static and backup the chain's live pairing: it stores them,
// republishes the serving-tier gauge and the subscription managers' endpoint tiers
// from them, and hands them to the session manager. Callers must already hold rpsr.mu.
//
// Every path that changes the live pairing goes through here — the epoch refresh,
// the failed-provider retry and /debug/reset-pairing — so the stored maps, what is
// published and what the session manager serves cannot disagree. An empty backup
// tier clears the chain's entry, so the stored map never outlives what the session
// manager was handed.
//
// UpdateAllProviders runs under rpsr.mu so the (session-map write → csm push) pair is
// atomic across those callers: otherwise two of them can push snapshots to the csm in
// the opposite order they wrote the maps, silently dropping providers until the next
// epoch. Its synchronous body is a bounded map rebuild; probing is dispatched to a
// goroutine.
func (rpsr *RPCSmartRouter) pushPairingLocked(
	chainKey string,
	sessionManager *routersession.SessionManager,
	epoch uint64,
	static, backup map[uint64]*routersession.ProviderSessions,
) error {
	rpsr.providerSessions[chainKey] = static
	if len(backup) > 0 {
		rpsr.backupProviderSessions[chainKey] = backup
	} else {
		delete(rpsr.backupProviderSessions, chainKey)
	}
	rpsr.publishServingTierLocked(chainKey)
	rpsr.republishSubscriptionEndpointsLocked(chainKey)
	if sessionManager == nil {
		return nil // a test-constructed router with no session manager for the chain
	}
	return sessionManager.UpdateAllProviders(epoch, static, backup)
}

// publishServingTierLocked republishes the serving-tier gauge from the live
// session maps. Callers must already hold rpsr.mu.
//
// Every path that mutates those maps has to call this, not just boot. The gauge
// is what operators alert on now that a dark chain no longer crash-loops, and a
// stale reading is worse than none: left at 0 it pages forever after a recovery,
// left at 2 it stays silent after a demotion takes the last provider away.
func (rpsr *RPCSmartRouter) publishServingTierLocked(chainKey string) {
	// Labels come from reverifyInputs, the only per-chain record of the endpoint.
	// Absent in tests that build RPCSmartRouter directly; nothing to publish then.
	inputs := rpsr.reverifyInputs[chainKey]
	if inputs == nil || inputs.rpcEndpoint == nil {
		return
	}
	if rpsr.smartRouterMetricsManager != nil {
		rpsr.smartRouterMetricsManager.SetEndpointServingTier(
			inputs.rpcEndpoint.ChainID,
			inputs.rpcEndpoint.ApiInterface,
			inputs.servingSessions(reverifyTierStatic, rpsr.providerSessions[chainKey]),
			inputs.servingSessions(reverifyTierBackup, rpsr.backupProviderSessions[chainKey]),
		)
	}
	// Tracked whether or not metrics are published: the transition logs and
	// /debug/verification read the same record (MAG-3950).
	rpsr.publishVerificationFailedLocked(chainKey, inputs)
}

// servesOnlyHeld reports whether the admission last recorded for p serves it only as a route's
// last url, on urls held for checks that decided nothing (ProviderAdmission.ServesOnlyUndecided,
// MAG-6424). It reads the admission alone: the pairing, and what it routes, are unchanged.
func (inputs *chainReverifyInputs) servesOnlyHeld(p *routersession.RPCStaticProviderEndpoint) bool {
	return inputs.admissionFor != nil && inputs.admissionFor(p).ServesOnlyUndecided()
}

// servingSessions is how many of a tier's live sessions the serving tier counts: every one but a
// configured provider served only by held urls (servesOnlyHeld), which stays in the pairing.
func (inputs *chainReverifyInputs) servingSessions(tier reverifyTier, sessions map[uint64]*routersession.ProviderSessions) int {
	configured := make(map[string]*routersession.RPCStaticProviderEndpoint, len(inputs.configuredFor(tier)))
	for _, p := range inputs.configuredFor(tier) {
		configured[p.Name] = p
	}
	serving := 0
	for _, s := range sessions {
		if p := configured[s.PublicAddress]; p == nil || !inputs.servesOnlyHeld(p) {
			serving++
		}
	}
	return serving
}

// servesNothing reports whether no session of the chain serves from a url in rotation: there is none,
// or each is a provider served only by held urls (servesOnlyHeld). It is the dark serving tier
// (servingSessions), and the chain's retries run on the dark cadence then (MAG-6424). Without inputs
// (a test's router), only no session at all serves nothing.
func (inputs *chainReverifyInputs) servesNothing(static, backup map[uint64]*routersession.ProviderSessions) bool {
	if inputs == nil {
		return len(static) == 0 && len(backup) == 0
	}
	return inputs.servingSessions(reverifyTierStatic, static) == 0 && inputs.servingSessions(reverifyTierBackup, backup) == 0
}

// heldOnlyPaired is a tier's configured providers in sessions that their admission serves only as a
// route's last url, on urls held for checks that decided nothing (servesOnlyHeld): in the pairing,
// but counted out of the serving tier. A dark chain's retries verify them whole with the providers
// out of the pairing (MAG-6424). Callers hold RPCSmartRouter.mu.
func (inputs *chainReverifyInputs) heldOnlyPaired(tier reverifyTier, sessions map[uint64]*routersession.ProviderSessions) []*routersession.RPCStaticProviderEndpoint {
	if inputs == nil || len(sessions) == 0 {
		return nil
	}
	active := byName(sessions)
	var held []*routersession.RPCStaticProviderEndpoint
	for _, p := range inputs.configuredFor(tier) {
		if _, paired := active[p.Name]; paired && inputs.servesOnlyHeld(p) {
			held = append(held, p)
		}
	}
	return held
}

// bootServing is what boot's verdicts leave serving, per tier: the providers it admitted, less the
// ones admitted only on urls held for checks that decided nothing (heldStatic, heldBackup). Those stay
// in the pairing, each url a route's last (Q156), but nothing proves they serve: they count out of the
// serving tier, and so of the health seed, as they did when such a check refused them (MAG-6424). It
// routes nothing.
type bootServing struct {
	static, backup         int
	heldStatic, heldBackup []string
}

func bootServingOf(
	static, backup []*routersession.RPCStaticProviderEndpoint,
	failedStatic, failedBackup map[*routersession.RPCStaticProviderEndpoint]error,
	admissionFor func(*routersession.RPCStaticProviderEndpoint) chainlib.ProviderAdmission,
) bootServing {
	serving := bootServing{heldStatic: heldOnlyProviders(static, failedStatic, admissionFor), heldBackup: heldOnlyProviders(backup, failedBackup, admissionFor)}
	serving.static = len(static) - len(failedStatic) - len(serving.heldStatic)
	serving.backup = len(backup) - len(failedBackup) - len(serving.heldBackup)
	return serving
}

// tier is the serving tier boot leaves the listener on, as smartrouter_endpoint_serving_tier
// publishes it.
func (s bootServing) tier() int {
	return metrics.ServingTier(s.static, s.backup)
}

// heldOnlyProviders names the providers boot admitted only on urls held for checks that decided
// nothing (ProviderAdmission.ServesOnlyUndecided): in the pairing, but counted out of the serving
// tier and the health seed (MAG-6424).
func heldOnlyProviders(
	providers []*routersession.RPCStaticProviderEndpoint,
	failed map[*routersession.RPCStaticProviderEndpoint]error,
	admissionFor func(*routersession.RPCStaticProviderEndpoint) chainlib.ProviderAdmission,
) []string {
	var held []string
	for _, p := range providers {
		if _, refused := failed[p]; !refused && admissionFor(p).ServesOnlyUndecided() {
			held = append(held, p.Name)
		}
	}
	return held
}

// publishVerificationFailedLocked publishes, for every configured provider, the
// checks it is failing right now. Callers must already hold rpsr.mu.
//
// A provider missing from the live pairing gets one scope=provider series, named
// after the check it last failed. Verification is the only thing that leaves a
// configured provider out: failing it at boot, or being demoted by the epoch
// re-verifier. Reading "missing" off the session maps rather than the failed lists
// covers the demotion path too, which never writes those lists.
//
// A provider in the pairing that its admission serves only as a route's last url, on
// urls held for checks that decided nothing (ProviderAdmission.ServesOnlyUndecided),
// gets the same scope=provider series, named after the first check its first held url
// is held for: nothing proves it serves, as when such a check refused it (MAG-6424).
// It stays in the pairing; the series clears once a url's check passes.
//
// A provider in the pairing gets one scope=service series per add-on or extension
// it was refused, so losing archive while still serving the base chain shows too,
// and one scope=none series per Warning-severity check it fails. A provider with
// none of these has no series.
func (rpsr *RPCSmartRouter) publishVerificationFailedLocked(chainKey string, inputs *chainReverifyInputs) {
	if inputs == nil || inputs.rpcEndpoint == nil {
		return
	}
	now := time.Now()
	for _, tier := range []struct {
		tier       reverifyTier
		configured []*routersession.RPCStaticProviderEndpoint
		active     map[uint64]*routersession.ProviderSessions
	}{
		{reverifyTierStatic, inputs.configuredStatic, rpsr.providerSessions[chainKey]},
		{reverifyTierBackup, inputs.configuredBackup, rpsr.backupProviderSessions[chainKey]},
	} {
		admitted := make(map[string]struct{}, len(tier.active))
		for _, s := range tier.active {
			admitted[s.PublicAddress] = struct{}{}
		}
		for _, p := range tier.configured {
			var failures []metrics.ProviderVerificationFailure
			_, paired := admitted[p.Name]
			switch {
			case !paired:
				check := inputs.lastFailure[tier.tier.String()+"|"+p.Name]
				if check == "" {
					check = "unknown"
				}
				failures = append(failures, metrics.ProviderVerificationFailure{Scope: metrics.VerificationScopeProvider, Check: check})
			case inputs.servesOnlyHeld(p):
				check := inputs.admissionFor(p).HeldCheck()
				if check == "" {
					check = "unknown"
				}
				failures = append(failures, metrics.ProviderVerificationFailure{Scope: metrics.VerificationScopeProvider, Check: check})
			case inputs.refusedFor != nil:
				failures = append(failures, inputs.refusedFor(p)...)
			}
			tracked := inputs.trackFailures(tier.tier, p.Name, failures, now)
			rpsr.smartRouterMetricsManager.SetProviderVerificationFailuresSince(
				inputs.rpcEndpoint.ChainID, inputs.rpcEndpoint.ApiInterface, p.Name, tier.tier.String(), tracked)
		}
	}
}

// refusalsOf is what an admitted provider was refused, and the Warning checks it
// fails, as the metric publishes them. A provider keeps serving through all of it:
//   - scope=service: an add-on or extension no node url of the provider serves any more;
//   - scope=url with a service: a service one url lost while another url still serves it;
//   - scope=url with no service: an http(s) node url refused whole;
//   - scope=none: a check whose severity is Warning; nothing was switched off.
//
// The websocket is one of the provider's services here (MAG-3950). A ws(s) url carries
// no relay, only subscriptions (MAG-3477), so a refused one costs the provider its
// websocket: scope=service when no ws(s) url of it is left, scope=url while another
// serves. A refused url is read from the list the admission verified, the dialed one
// with its generated per-path urls (MAG-4214). A provider with no ws(s) url on a chain
// that subscribes is published as the websocket's missing-url; its configured urls say so
// as the dialed ones would, since expanding a url never changes its transport.
func refusalsOf(chainParser chainlib.ChainParser, provider *routersession.RPCStaticProviderEndpoint, admission chainlib.ProviderAdmission) []metrics.ProviderVerificationFailure {
	refused, refusedURLs := admission.Refused(), admission.RefusedURLs()
	failures := make([]metrics.ProviderVerificationFailure, 0, len(refused)+len(refusedURLs)+1)
	for _, r := range refused {
		scope := metrics.VerificationScopeService
		if servedElsewhere(chainParser, provider, admission, r.Service) {
			scope = metrics.VerificationScopeURL
		}
		failures = append(failures, metrics.ProviderVerificationFailure{Scope: scope, Service: r.Service, Check: r.Check})
	}
	urlFailures := make([]metrics.ProviderVerificationFailure, 0, len(refusedURLs))
	for _, index := range refusedURLs {
		failure := metrics.ProviderVerificationFailure{Scope: metrics.VerificationScopeURL, Check: failureCheck(admission.URLRefusal(index))}
		if url, ok := admission.URLAt(index); ok && chainlib.IsWebSocketURL(url.Url) {
			failure.Service = chainlib.WebSocketExtension
			if !websocketLeft(chainParser, provider, admission) {
				failure.Scope = metrics.VerificationScopeService
			}
		}
		if !slices.Contains(urlFailures, failure) {
			urlFailures = append(urlFailures, failure)
		}
	}
	slices.SortFunc(urlFailures, func(x, y metrics.ProviderVerificationFailure) int {
		if c := strings.Compare(x.Service, y.Service); c != 0 {
			return c
		}
		return strings.Compare(x.Check, y.Check)
	})
	failures = append(failures, urlFailures...)
	if chainlib.MissingWebsocket(provider.NodeUrls, chainParser) {
		failures = append(failures, metrics.ProviderVerificationFailure{
			Scope: metrics.VerificationScopeService, Service: chainlib.WebSocketExtension, Check: chainlib.CheckMissingURL,
		})
	}
	for _, w := range admission.Warnings() {
		failures = append(failures, metrics.ProviderVerificationFailure{
			Scope: metrics.VerificationScopeNone, Service: w.Service, Check: w.Check, Severity: metrics.VerificationSeverityWarning,
		})
	}
	return failures
}

// websocketLeft reports whether a ws(s) url the provider dials is still admitted. It
// reads the dialed list, generated per-path urls included, and finds each url's verdict
// by value, as servedElsewhere does (MAG-4214).
func websocketLeft(chainParser chainlib.ChainParser, provider *routersession.RPCStaticProviderEndpoint, admission chainlib.ProviderAdmission) bool {
	urls := provider.NodeUrls
	if chainParser != nil {
		urls = dialedNodeUrls(urls, chainParser, provider.ApiInterface)
	}
	for _, url := range urls {
		if chainlib.IsWebSocketURL(url.Url) && !admission.RefusesURL(url) {
			return true
		}
	}
	return false
}

// servedElsewhere reports whether a node url of the provider still serves service: a
// service refused on one url is not lost while another url keeps it.
func servedElsewhere(chainParser chainlib.ChainParser, provider *routersession.RPCStaticProviderEndpoint, admission chainlib.ProviderAdmission, service string) bool {
	urls := provider.NodeUrls
	if chainParser != nil {
		urls = dialedNodeUrls(urls, chainParser, provider.ApiInterface)
	}
	for _, url := range urls {
		if admission.RefusesURL(url) {
			continue
		}
		var services []string
		var keep bool
		if chainParser != nil {
			services, keep = admittedServicesFor(chainParser, admission, url)
		} else {
			services, keep = admission.AdmittedServices(url)
		}
		if keep && slices.Contains(services, service) {
			return true
		}
	}
	return false
}

// subscriptionEndpointSetter is the slice of the Direct WS/gRPC subscription managers
// republishSubscriptionEndpointsLocked needs. The NoOp WS manager deliberately does not
// implement it — a chain with no ws:// URL configured has nothing to republish.
type subscriptionEndpointSetter interface {
	SetEndpoints(primary, backup []*common.NodeUrl) bool
}

// republishSubscriptionEndpointsLocked pushes the currently-serving WS and gRPC
// endpoints into the subscription managers. Callers must already hold rpsr.mu.
//
// Companion to publishServingTierLocked, and it belongs on every path that mutates the
// live pairing for the same reason: the managers' tiers are built once at boot, and
// nothing else updates them. Left alone they are frozen for the process lifetime, which
// after MAG-2525 turns both of this fix's own scenarios into permanent subscription
// outages — a chain that booted dark keeps two empty tiers and fails every eth_subscribe
// forever, and a chain that booted on backups alone never promotes a recovered primary.
// HTTP relays recover in both cases, so nothing else surfaces the fault.
//
// The tiers are rebuilt from the configured providers filtered by what is live in the
// session maps, which is the same source of truth publishServingTierLocked reads. Only
// live endpoints go in: a configured-but-dead endpoint in the primary tier would be
// handed to a subscription with no fallback, and would suppress the primary→backup
// cascade, which only fires when the primary tier is empty or wholly out of rotation. The
// session manager knows nothing against a url it holds no endpoint for, so such an entry
// counts as in rotation (SessionManager.URLLendRank).
func (rpsr *RPCSmartRouter) republishSubscriptionEndpointsLocked(chainKey string) {
	server := rpsr.rpcServers[chainKey]
	if server == nil {
		return // not yet registered (boot seeds the tiers via the constructors)
	}
	inputs := rpsr.reverifyInputs[chainKey]
	if inputs == nil {
		return // no configured lists to filter — test-constructed router
	}

	liveStatic := activeProviders(inputs.configuredStatic, rpsr.providerSessions[chainKey])
	liveBackup := activeProviders(inputs.configuredBackup, rpsr.backupProviderSessions[chainKey])

	if setter, ok := server.wsSubscriptionManager.(subscriptionEndpointSetter); ok {
		primary := collectEndpoints(wsSubscriptions, liveStatic, inputs.admissionFor, "")
		backup := collectEndpoints(wsSubscriptions, liveBackup, inputs.admissionFor, "")
		if setter.SetEndpoints(primary, backup) {
			utils.FormatInfo("subscriptions: WebSocket endpoint tiers updated to match live pairing",
				utils.LogAttr("chainKey", chainKey),
				utils.LogAttr("primaryCount", len(primary)),
				utils.LogAttr("backupCount", len(backup)),
			)
		}
	}

	if server.grpcSubscriptionManager != nil {
		primary := collectEndpoints(grpcSubscriptions, liveStatic, inputs.admissionFor, "")
		backup := collectEndpoints(grpcSubscriptions, liveBackup, inputs.admissionFor, "")
		if server.grpcSubscriptionManager.SetEndpoints(primary, backup) {
			utils.FormatInfo("subscriptions: gRPC endpoint tiers updated to match live pairing",
				utils.LogAttr("chainKey", chainKey),
				utils.LogAttr("primaryCount", len(primary)),
				utils.LogAttr("backupCount", len(backup)),
			)
		}
	}
}

// activeProviders returns the configured providers that are currently in the pairing,
// in configured order. Sessions are keyed by index and carry the provider name as
// PublicAddress (see convertProvidersToSessions), so this is the bridge from "what
// is live" back to the RPCStaticProviderEndpoint records that own the NodeUrls.
func activeProviders(
	configured []*routersession.RPCStaticProviderEndpoint,
	sessions map[uint64]*routersession.ProviderSessions,
) []*routersession.RPCStaticProviderEndpoint {
	if len(configured) == 0 || len(sessions) == 0 {
		return nil
	}
	active := make(map[string]struct{}, len(sessions))
	for _, s := range sessions {
		active[s.PublicAddress] = struct{}{}
	}
	live := make([]*routersession.RPCStaticProviderEndpoint, 0, len(active))
	for _, p := range configured {
		if _, ok := active[p.Name]; ok {
			live = append(live, p)
		}
	}
	return live
}

// retryValidateFn is the probe the retry loop runs against a provider out of the
// pairing: the per-collection admission boot and the full pass use, so a
// provider comes back as soon as a path it serves has a url again. A
// package-level var purely so tests can substitute a fake without standing up
// upstreams — production never reassigns it. Mirrors the
// chainReverifyInputs.validateFn seam applyReverification uses. With only, it re-runs
// only those checks and keeps the other verdicts from previous, the pass that refused
// the provider (MAG-3950).
var retryValidateFn = func(ctx context.Context, provider *routersession.RPCStaticProviderEndpoint, chainParser chainlib.ChainParser, previous chainlib.ProviderAdmission, only []chainlib.CheckID) (chainlib.ProviderAdmission, error) {
	return revalidateProviderCollections(ctx, provider, chainParser, BootValidateTimeout, previous, only, nil)
}

// failedTierProbes carries one tier's retry results to the joint pairing update.
type failedTierProbes struct {
	passes uint64
	probes []reverifyProbe
}

func (rpsr *RPCSmartRouter) probeFailedTier(
	ctx context.Context,
	failed []*routersession.RPCStaticProviderEndpoint,
	chainParser chainlib.ChainParser,
	rpcEndpoint *routersession.RPCEndpoint,
	tier reverifyTier,
	only map[string][]chainlib.CheckID,
) failedTierProbes {
	if len(failed) == 0 {
		return failedTierProbes{}
	}
	previous := make([]chainlib.ProviderAdmission, len(failed))
	passes, ok := rpsr.lockBetweenFullPasses(ctx, rpcEndpoint.Key())
	if !ok {
		return failedTierProbes{}
	}
	if inputs := rpsr.reverifyInputs[rpcEndpoint.Key()]; inputs != nil {
		for i, provider := range failed {
			previous[i] = inputs.lastPass[retryKey(tier, provider.Name)]
		}
	}
	rpsr.mu.Unlock()
	probes := make([]reverifyProbe, len(failed))
	var wg sync.WaitGroup
	sem := make(chan struct{}, SpecReVerifyConcurrency)
	for i, provider := range failed {
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			started := time.Now()
			ran := only[provider.Name]
			admission, err := retryValidateFn(ctx, provider, chainParser, previous[i], ran)
			probes[i] = reverifyProbe{provider: provider, admission: admission, err: err, started: started, ran: ran}
		}()
	}
	wg.Wait()

	return failedTierProbes{passes: passes, probes: probes}
}

// applyLocked records the checks while the same lock protects the readmission that
// follows. A full pass can overtake either tier while the other is still probing.
func (batch failedTierProbes) applyLocked(inputs *chainReverifyInputs, rpcEndpoint *routersession.RPCEndpoint, tier reverifyTier, countAttempt bool) (recovered, stillFailed []*routersession.RPCStaticProviderEndpoint) {
	if inputs.fullPassSince(batch.passes) {
		return nil, nil
	}
	for _, result := range batch.probes {
		provider := result.provider
		if inputs != nil {
			if inputs.superseded(tier, provider.Name, result.started) {
				continue
			}
			inputs.appliedVerdict(tier, provider.Name, result.started, result.err)
		}
		if result.err != nil {
			stillFailed = append(stillFailed, provider)
			if inputs != nil {
				inputs.noteFailure(tier, provider.Name, result.err)
				inputs.rescheduleFailed(tier, provider, result.ran, result.admission, result.err, countAttempt)
			}
			utils.FormatWarning("retry: provider verification still failing", providerNodeError(result.err, provider),
				utils.LogAttr("chain", rpcEndpoint.ChainID),
				utils.LogAttr("tier", tier.String()),
				utils.LogAttr("provider", provider.Name),
			)
			continue
		}
		if result.admission.DecidedNothing() {
			// Every url it would serve from is held for a check that decided nothing (a 5xx, a
			// timeout): no evidence it serves, and none that it failed (Q156). It stays out as it
			// was, and its checks are run again on the backoff (MAG-6424).
			stillFailed = append(stillFailed, provider)
			if inputs != nil {
				inputs.rescheduleFailed(tier, provider, result.ran, result.admission, nil, countAttempt)
			}
			utils.FormatWarning("retry: provider's checks decided nothing; keeping it out of the pairing", nil,
				utils.LogAttr("chain", rpcEndpoint.ChainID),
				utils.LogAttr("tier", tier.String()),
				utils.LogAttr("provider", provider.Name),
			)
			continue
		}
		if inputs != nil {
			if inputs.recordAdmission != nil {
				inputs.recordAdmission(provider, result.admission)
			}
			inputs.countRefusals(tier, provider, result.admission)
			delete(inputs.lastPass, retryKey(tier, provider.Name))
			delete(inputs.configOnlyRefused, retryKey(tier, provider.Name))
			// One back with something still failing, a url still refused, stays on the
			// schedule for what still fails.
			inputs.retries.reconcile(tier, provider.Name, result.ran, inputs.retriesOf(provider, result.admission, nil),
				heldOffUntil(inputs.rateLimitHoldoff, provider, inputs.chainParser), countAttempt)
		}
		recovered = append(recovered, provider)
		utils.FormatInfo("[+] provider recovered and passed verification",
			utils.LogAttr("chain", rpcEndpoint.ChainID),
			utils.LogAttr("tier", tier.String()),
			utils.LogAttr("provider", provider.Name),
		)
	}
	return recovered, stillFailed
}

// readmitRecoveredProvidersLocked merges recovered providers of both tiers back into the
// live pairing and pushes the result to the session manager in one call. Only what
// recovered leaves the failed lists: a retry probes the providers that are due, not the
// whole list. One a full pass promoted while the retry probed is already in the
// pairing and is not built again: a second session would double its selection weight
// and leak the first one's connections.
//
// The merge is copy-on-write: the map it replaces is never edited in place. The
// caller holds rpsr.mu across the session-map write and the csm push, so the pair is
// atomic with every other writer's (epoch rotation, the periodic full pass,
// /debug/reset-pairing). Otherwise two writers could push to the csm in the opposite
// order they wrote the session maps, silently dropping recovered providers until the
// next pairing change.
func (rpsr *RPCSmartRouter) readmitRecoveredProvidersLocked(
	sessionManagerKey string,
	rpcEndpoint *routersession.RPCEndpoint,
	convertProvidersToSessions func([]*routersession.RPCStaticProviderEndpoint) map[uint64]*routersession.ProviderSessions,
	recoveredStatic, recoveredBackup []*routersession.RPCStaticProviderEndpoint,
) func() {
	pruneRestoredFromFailed(rpsr.failedStaticProviders, sessionManagerKey, endpointNames(recoveredStatic))
	pruneRestoredFromFailed(rpsr.failedBackupProviders, sessionManagerKey, endpointNames(recoveredBackup))
	recoveredStatic = notIn(rpsr.providerSessions[sessionManagerKey], recoveredStatic)
	recoveredBackup = notIn(rpsr.backupProviderSessions[sessionManagerKey], recoveredBackup)

	if len(recoveredStatic) == 0 && len(recoveredBackup) == 0 {
		// Nothing moved in the pairing, but a provider still out may now be
		// failing a different check than the one published.
		rpsr.publishVerificationFailedLocked(sessionManagerKey, rpsr.reverifyInputs[sessionManagerKey])
		return nil
	}

	currentEpoch := rpsr.servingEpochLocked(sessionManagerKey)
	mergedStatic := mergeRecoveredSessions(rpsr.providerSessions[sessionManagerKey], recoveredStatic, convertProvidersToSessions, currentEpoch)
	mergedBackup := mergeRecoveredSessions(rpsr.backupProviderSessions[sessionManagerKey], recoveredBackup, convertProvidersToSessions, currentEpoch)

	after, err := rpsr.commitPairingLocked(sessionManagerKey, currentEpoch, mergedStatic, mergedBackup, nil)

	if err != nil {
		utils.FormatWarning("retry: failed to re-register recovered providers", err,
			utils.LogAttr("chain", rpcEndpoint.ChainID),
		)
		return after
	}
	for _, tier := range []struct {
		name      reverifyTier
		recovered []*routersession.RPCStaticProviderEndpoint
	}{
		{reverifyTierStatic, recoveredStatic},
		{reverifyTierBackup, recoveredBackup},
	} {
		for _, p := range tier.recovered {
			utils.FormatDebug("[+] provider re-registered successfully",
				utils.LogAttr("chain", rpcEndpoint.ChainID),
				utils.LogAttr("tier", tier.name.String()),
				utils.LogAttr("provider", p.Name),
			)
		}
	}
	return after
}

// endpointNames is the set of the providers' names, as pruneRestoredFromFailed wants it.
func endpointNames(providers []*routersession.RPCStaticProviderEndpoint) map[string]struct{} {
	names := make([]string, 0, len(providers))
	for _, p := range providers {
		names = append(names, p.Name)
	}
	return nameSet(names)
}

// notIn is the providers that have no session in sessions.
func notIn(sessions map[uint64]*routersession.ProviderSessions, providers []*routersession.RPCStaticProviderEndpoint) []*routersession.RPCStaticProviderEndpoint {
	active := byName(sessions)
	var out []*routersession.RPCStaticProviderEndpoint
	for _, p := range providers {
		if _, isActive := active[p.Name]; !isActive {
			out = append(out, p)
		}
	}
	return out
}

// nameSet turns a provider-name slice into the set pruneRestoredFromFailed wants.
func nameSet(names []string) map[string]struct{} {
	if len(names) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(names))
	for _, n := range names {
		set[n] = struct{}{}
	}
	return set
}

// pruneRestoredFromFailed removes providers named in `restored` from one chain's
// failed list, deleting the entry entirely once nothing is left pending.
func pruneRestoredFromFailed(
	failedByChain map[string][]*routersession.RPCStaticProviderEndpoint,
	chainKey string,
	restored map[string]struct{},
) {
	failed := failedByChain[chainKey]
	if len(failed) == 0 {
		return
	}
	var kept []*routersession.RPCStaticProviderEndpoint
	for _, p := range failed {
		if _, ok := restored[p.Name]; !ok {
			kept = append(kept, p)
		}
	}
	if len(kept) > 0 {
		failedByChain[chainKey] = kept
		return
	}
	delete(failedByChain, chainKey)
}

// mergeRecoveredSessions returns a new map holding `existing` plus freshly built
// sessions for `recovered`, appended at indices past the current maximum.
func mergeRecoveredSessions(
	existing map[uint64]*routersession.ProviderSessions,
	recovered []*routersession.RPCStaticProviderEndpoint,
	convertProvidersToSessions func([]*routersession.RPCStaticProviderEndpoint) map[uint64]*routersession.ProviderSessions,
	currentEpoch uint64,
) map[uint64]*routersession.ProviderSessions {
	if len(recovered) == 0 {
		return existing
	}
	recoveredSessions := convertProvidersToSessions(recovered)
	merged := make(map[uint64]*routersession.ProviderSessions, len(existing)+len(recoveredSessions))
	maps.Copy(merged, existing)
	appendSessions(merged, recoveredSessions, currentEpoch)
	return merged
}

// appendSessions adds sessions to pairing at keys past its current maximum, stamping
// each with epoch. convertProvidersToSessions keys its result by its own list index,
// so its keys would collide with the pairing's; only the values are taken. pairing is
// written in place, so callers hand it a map no lock-free reader holds (the pairing
// maps are copy-on-write: cleanupStaleTrackers iterates the old ones without rpsr.mu).
func appendSessions(pairing, sessions map[uint64]*routersession.ProviderSessions, epoch uint64) {
	next := uint64(0)
	for idx := range pairing {
		if idx >= next {
			next = idx + 1
		}
	}
	for _, session := range sessions {
		session.Lock.Lock()
		session.PairingEpoch = epoch
		session.Lock.Unlock()
		pairing[next] = session
		next++
	}
}

// rebuildPairingFromConfig restores configured static/backup providers that are
// currently absent from the live pairing — e.g. ones the periodic spec
// re-verifier (applyReverification) demoted after they returned errors — without
// waiting for the next full verification pass or a pod restart. It backs the
// dev/test-only /debug/reset-pairing endpoint.
//
// COLD rebuild: absent providers are re-admitted straight from the startup config
// (reverifyInputs) with no spec re-probing — the simulator drives provider
// behaviour in the tests this serves, so verification is unnecessary. Only absent
// providers are converted (which opens fresh DirectRPCConnections); already-active
// sessions are reused untouched, so healthy providers are not churned. Mirrors
// the retry loop's copy-on-write merge. Returns the restored provider
// names per chainKey (chains needing no restore are omitted).
func (rpsr *RPCSmartRouter) rebuildPairingFromConfig() map[string][]string {
	restored := make(map[string][]string)

	rpsr.mu.Lock()
	defer rpsr.mu.Unlock()

	if rpsr.epochTimer == nil { // defensive: production always sets it in CreateSmartRouterEndpoint
		return restored
	}
	for chainKey, sessionManager := range rpsr.sessionManagers {
		inputs := rpsr.reverifyInputs[chainKey]
		if sessionManager == nil || inputs == nil {
			continue
		}
		// A full pass probing this chain now drops its verdicts, whether or not anything
		// is restored: they were probed before this reset (chainReverifyInputs.pairingResets).
		inputs.pairingResets++
		currentEpoch := sessionManager.PairingEpoch()

		mergedStatic, restoredStatic := mergeAbsentProviders(
			rpsr.providerSessions[chainKey], inputs.configuredStatic, inputs.convertProvidersToSessions, currentEpoch)
		mergedBackup, restoredBackup := mergeAbsentProviders(
			rpsr.backupProviderSessions[chainKey], inputs.configuredBackup, inputs.convertProvidersToSessions, currentEpoch)

		if len(restoredStatic) == 0 && len(restoredBackup) == 0 {
			continue // pairing already whole — don't churn the session manager
		}

		// A re-admitted provider supersedes any pending failed-init retry: drop it
		// from the failed lists so the retry loop won't later merge a duplicate
		// session for the same name (and can self-terminate once both are empty).
		// Both tiers are pruned — the retry loop retries backups too.
		restoredSet := make(map[string]struct{}, len(restoredStatic)+len(restoredBackup))
		for _, n := range restoredStatic {
			restoredSet[n] = struct{}{}
		}
		for _, n := range restoredBackup {
			restoredSet[n] = struct{}{}
		}
		pruneRestoredFromFailed(rpsr.failedStaticProviders, chainKey, restoredSet)
		pruneRestoredFromFailed(rpsr.failedBackupProviders, chainKey, restoredSet)

		if err := rpsr.pushPairingLocked(chainKey, sessionManager, currentEpoch, mergedStatic, mergedBackup); err != nil {
			utils.FormatError("reset-pairing: failed to push rebuilt pairing to session manager", err,
				utils.LogAttr("chainKey", chainKey))
			continue
		}

		restored[chainKey] = append(restoredStatic, restoredBackup...)
		utils.FormatInfo("reset-pairing: restored providers from config",
			utils.LogAttr("chainKey", chainKey),
			utils.LogAttr("restored", restored[chainKey]),
			utils.LogAttr("epoch", currentEpoch),
		)
	}

	return restored
}

// mergeAbsentProviders returns a copy-on-write merge of current plus fresh sessions
// for every configured provider whose Name is absent from current, and the list of
// restored names (in config order, deterministic). Absent providers are built via
// convert, which opens fresh connections — providers whose connections all fail are
// skipped by convert and so are not reported restored. Present providers are reused
// untouched. Returns (current, nil) when nothing is absent.
func mergeAbsentProviders(
	current map[uint64]*routersession.ProviderSessions,
	configured []*routersession.RPCStaticProviderEndpoint,
	convert func([]*routersession.RPCStaticProviderEndpoint) map[uint64]*routersession.ProviderSessions,
	epoch uint64,
) (map[uint64]*routersession.ProviderSessions, []string) {
	active := make(map[string]struct{}, len(current))
	for _, s := range current {
		active[s.PublicAddress] = struct{}{}
	}

	var absent []*routersession.RPCStaticProviderEndpoint
	for _, p := range configured {
		if _, ok := active[p.Name]; !ok {
			absent = append(absent, p)
		}
	}
	if len(absent) == 0 {
		return current, nil
	}

	// Copy-on-write: cleanupStaleTrackers may iterate the old map
	// without the lock, so never mutate it in place.
	merged := make(map[uint64]*routersession.ProviderSessions, len(current)+len(absent))
	maps.Copy(merged, current)
	sessions := convert(absent)
	appendSessions(merged, sessions, epoch)
	converted := make(map[string]struct{}, len(sessions))
	for _, session := range sessions {
		converted[session.PublicAddress] = struct{}{}
	}

	var restored []string
	for _, p := range absent { // config order → deterministic output
		if _, ok := converted[p.Name]; ok {
			restored = append(restored, p.Name)
		}
	}
	return merged, restored
}

// cleanupStaleTrackers removes ChainTrackers for endpoints that are no longer in the current provider sessions.
// This prevents resource leaks from trackers polling endpoints that have been removed during epoch updates.
func (rpsr *RPCSmartRouter) cleanupStaleTrackers(
	chainKey string,
	server *RPCSmartRouterServer,
	providerSessions map[uint64]*routersession.ProviderSessions,
	backupSessions map[uint64]*routersession.ProviderSessions,
) {
	if server.endpointChainTrackerManager == nil {
		return
	}

	// Build set of current endpoint URLs from both primary and backup providers
	currentEndpoints := make(map[string]bool)
	for _, provider := range providerSessions {
		for _, endpoint := range provider.Endpoints {
			currentEndpoints[endpoint.NetworkAddress] = true
		}
	}
	for _, provider := range backupSessions {
		for _, endpoint := range provider.Endpoints {
			currentEndpoints[endpoint.NetworkAddress] = true
		}
	}

	// Get all tracked endpoints and remove stale ones
	trackedEndpoints := server.endpointChainTrackerManager.GetAllEndpoints()
	for _, trackedURL := range trackedEndpoints {
		if !currentEndpoints[trackedURL] {
			utils.FormatInfo("removing stale ChainTracker on epoch update",
				utils.LogAttr("endpoint", metrics.NodeLogName("", trackedURL)),
				utils.LogAttr("chainKey", chainKey),
			)
			server.endpointChainTrackerManager.RemoveTracker(trackedURL)
			// Its per-url series would otherwise be left behind for the life of the pod (MAG-4204).
			// The stuck-provider alerts read such a series as down once its answered-until time
			// passes, so this prevents a leaked series, not a false alert.
			if server.smartRouterEndpointMetrics != nil && server.listenEndpoint != nil {
				server.smartRouterEndpointMetrics.ForgetEndpointURLLatestBlock(server.listenEndpoint.ChainID, server.listenEndpoint.ApiInterface, trackedURL)
			}
		}
	}
}

func testModeWarn(desc string) {
	utils.FormatWarning("------------------------------test mode --------------------------------\n\t\t\t"+
		desc+"\n\t\t\t"+
		"------------------------------test mode --------------------------------\n", nil)
}

// subscriptionTransport is what collectEndpoints picks node urls for: the WebSocket
// urls of any provider, or every url of a gRPC provider.
type subscriptionTransport struct {
	servesProvider func(*routersession.RPCStaticProviderEndpoint) bool
	servesURL      func(url string) bool
	foundMessage   string
}

var (
	wsSubscriptions = subscriptionTransport{
		servesProvider: func(*routersession.RPCStaticProviderEndpoint) bool { return true },
		servesURL: func(url string) bool {
			url = strings.ToLower(url)
			return strings.HasPrefix(url, "ws://") || strings.HasPrefix(url, "wss://")
		},
		foundMessage: "Found WebSocket endpoint for direct subscriptions",
	}
	grpcSubscriptions = subscriptionTransport{
		servesProvider: func(provider *routersession.RPCStaticProviderEndpoint) bool {
			return provider.ApiInterface == spectypes.APIInterfaceGrpc
		},
		servesURL:    func(string) bool { return true },
		foundMessage: "Found gRPC endpoint for streaming subscriptions",
	}
)

// collectEndpoints returns the providers' node urls the transport subscribes over,
// minus the urls their admission refused (nil admissionFor: every url).
// tierLabel ("primary" / "backup") is logged so operators can see which tier each
// endpoint came from; an empty tierLabel suppresses that per-endpoint line. Boot wants
// the full inventory, but the republish path runs on every pairing change and would
// otherwise re-log every endpoint of every chain each epoch — it logs deltas instead.
func collectEndpoints(transport subscriptionTransport, providers []*routersession.RPCStaticProviderEndpoint, admissionFor func(*routersession.RPCStaticProviderEndpoint) chainlib.ProviderAdmission, tierLabel string) []*common.NodeUrl {
	var endpoints []*common.NodeUrl
	for _, provider := range providers {
		if !transport.servesProvider(provider) {
			continue
		}
		refused := urlRefusal(provider, admissionFor)
		for i := range provider.NodeUrls {
			if !transport.servesURL(provider.NodeUrls[i].Url) || refused(i) {
				continue
			}
			endpoints = append(endpoints, &provider.NodeUrls[i])
			if tierLabel == "" {
				continue
			}
			utils.FormatInfo(transport.foundMessage,
				utils.LogAttr("tier", tierLabel),
				utils.LogAttr("endpoint", metrics.NodeLogName(provider.Name, provider.NodeUrls[i].Url)),
				utils.LogAttr("provider", provider.Name),
				utils.LogAttr("chainID", provider.ChainID),
			)
		}
	}
	return endpoints
}

// urlRefusal reports, per configured node-url position, whether the provider's
// admission refused it. Admission positions are into the dialed list, so the url
// is looked up by value.
func urlRefusal(provider *routersession.RPCStaticProviderEndpoint, admissionFor func(*routersession.RPCStaticProviderEndpoint) chainlib.ProviderAdmission) func(int) bool {
	if admissionFor == nil {
		return func(int) bool { return false }
	}
	admission := admissionFor(provider)
	return func(i int) bool { return admission.RefusesURL(provider.NodeUrls[i]) }
}

// admittedServicesFor is what the endpoint built for url may serve, and whether one is
// built at all. It reads the url's base traffic as verification and the provider's
// serving check do (chainlib.ServedAs): a standalone-addons url that names only
// extensions serves the base collection, so a refused extension does not cost it the url.
func admittedServicesFor(chainParser chainlib.ChainParser, admission chainlib.ProviderAdmission, url common.NodeUrl) ([]string, bool) {
	served, err := chainlib.ServedAs(chainParser, url)
	if err != nil {
		// A standalone-addons url that declares no add-on the spec defines keeps
		// nothing, as verification and the serving check read it.
		return nil, false
	}
	return admission.AdmittedServices(served)
}

// logConfiguredProvider writes the boot line that lists a configured provider, the stake with it
// when withStake is set. It names each of the provider's node urls under endpoints as every log line
// names a node (metrics.NodeLogName), never by the url: a vendor can put its key in any part of a
// node url, its host included.
func logConfiguredProvider(message string, provider *routersession.RPCStaticProviderEndpoint, withStake bool) {
	endpoints := make([]string, 0, len(provider.NodeUrls))
	for i := range provider.NodeUrls {
		endpoints = append(endpoints, metrics.NodeLogName(provider.Name, provider.NodeUrls[i].Url))
	}
	attributes := []utils.Attribute{{Key: "Name", Value: provider.Name}}
	if withStake {
		attributes = append(attributes, utils.Attribute{Key: "Stake", Value: provider.Stake})
	}
	attributes = append(attributes,
		utils.Attribute{Key: "endpoints", Value: endpoints},
		utils.Attribute{Key: "Chain ID", Value: provider.ChainID},
		utils.Attribute{Key: "API Interface", Value: provider.ApiInterface})
	utils.FormatInfo(message, attributes...)
}

// admittedNodeUrls is urls, the provider's dialed urls, minus the ones its
// admission refused, in order.
func admittedNodeUrls(provider *routersession.RPCStaticProviderEndpoint, urls []common.NodeUrl, admission chainlib.ProviderAdmission) []common.NodeUrl {
	if !admission.Any() {
		return urls
	}
	kept := make([]common.NodeUrl, 0, len(urls))
	for _, url := range urls {
		if admission.RefusesURL(url) {
			utils.FormatWarning("dropping node url: it failed verification", nil,
				utils.LogAttr("endpoint", metrics.NodeLogName(provider.Name, url.Url)),
				utils.LogAttr("provider", provider.Name),
			)
			continue
		}
		kept = append(kept, url)
	}
	return kept
}

// unservedInternalPaths lists the internal paths a provider dials a url for but
// built no endpoint on — every url there was refused, or could not be connected.
// Session selection passes the provider over for those paths' apis instead of
// sending them to a url of another path, where no node serves them (MAG-4214).
// Nil when every path has an endpoint.
func unservedInternalPaths(dialed []common.NodeUrl, endpoints []*routersession.Endpoint) map[string]struct{} {
	var unserved map[string]struct{}
	for _, url := range dialed {
		if slices.ContainsFunc(endpoints, func(e *routersession.Endpoint) bool { return e.InternalPath == url.InternalPath }) {
			continue
		}
		if unserved == nil {
			unserved = map[string]struct{}{}
		}
		unserved[url.InternalPath] = struct{}{}
	}
	return unserved
}

// debugStateReasons renders an endpoint's state reasons for /debug/endpoint-state.
func debugStateReasons(entries []routersession.StateReasonRecord) []map[string]any {
	out := make([]map[string]any, 0, len(entries))
	for _, r := range entries {
		out = append(out, map[string]any{
			"Reason": string(r.Reason),
			"Since":  debugTimeRFC3339(r.Since),
			"Block":  r.Block,
		})
	}
	return out
}
