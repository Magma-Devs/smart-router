package metrics

import (
	"context"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/prometheus/client_golang/prometheus"
)

// registerOrReuse is RegisterOrReuse into the manager's registry, panicking on any other failure:
// the manager's collectors are the metrics page, so a router without them must not start.
func registerOrReuse[T prometheus.Collector](registerer prometheus.Registerer, c T) T {
	return RegisterOrReuse(registerer, c, PanicOnRegisterFailure)
}

// Compile-time check: SmartRouterMetricsManager must satisfy MetricsManagerInf.
var _ MetricsManagerInf = (*SmartRouterMetricsManager)(nil)

// SmartRouterMetricsManager manages metrics for the RPC Smart Router.
// It follows the post-unification metric spec with:
// - Endpoint-scoped metrics: rpc_endpoint_*
// - Router-scoped metrics: smartrouter_*
//
// Relay/latency metrics include a `function` label so a single metric covers
// both the per-function breakdown and, via sum aggregation, the endpoint/router
// aggregate — no duplicate metrics needed.
type SmartRouterMetricsManager struct {
	// Endpoint-scoped metrics (labels: spec, apiInterface, endpoint_id, function)
	endpointTotalRelaysServiced *prometheus.CounterVec   // rpc_endpoint_total_relays_serviced
	endpointTotalErrored        *prometheus.CounterVec   // rpc_endpoint_total_errored
	endpointTotalCancelled      *prometheus.CounterVec   // rpc_endpoint_total_cancelled
	endpointEndToEndLatency     *prometheus.HistogramVec // rpc_endpoint_end_to_end_latency_milliseconds
	endpointInFlight            *prometheus.GaugeVec     // rpc_endpoint_requests_in_flight

	// Endpoint-scoped metrics (labels: spec, apiInterface, endpoint_id)
	endpointOverallHealthBreakdown *prometheus.GaugeVec       // rpc_endpoint_overall_health_breakdown {spec, apiInterface}
	endpointSelectionScore         *prometheus.GaugeVec       // rpc_endpoint_selection_score {spec, apiInterface, endpoint_id, score_type}
	optimizerSelectionScore        *prometheus.GaugeVec       // rpc_optimizer_selection_score {spec, endpoint_id, score_type}
	endpointLatestBlock            *prometheus.GaugeVec       // rpc_endpoint_latest_block
	endpointURLLatestBlock         *prometheus.GaugeVec       // rpc_endpoint_url_latest_block
	endpointURLAnsweredUntil       *prometheus.GaugeVec       // rpc_endpoint_url_answered_until_seconds
	endpointURLBlockTracking       *prometheus.GaugeVec       // rpc_endpoint_url_block_tracking
	endpointURLRelaysServiced      *prometheus.CounterVec     // rpc_endpoint_url_relays_serviced_total
	endpointURLOutOfRotation       *prometheus.GaugeVec       // rpc_endpoint_url_out_of_rotation
	endpointURLOutOfRotationExits  *prometheus.CounterVec     // rpc_endpoint_url_out_of_rotation_exits_total
	endpointFetchLatestFails       *prometheus.CounterVec     // rpc_endpoint_fetch_latest_fails
	endpointFetchBlockFails        *prometheus.CounterVec     // rpc_endpoint_fetch_block_fails
	endpointFetchLatestSuccess     *prometheus.CounterVec     // rpc_endpoint_fetch_latest_success
	endpointFetchBlockSuccess      *prometheus.CounterVec     // rpc_endpoint_fetch_block_success
	endpointTrackerRequests        *prometheus.CounterVec     // rpc_endpoint_tracker_requests_total
	endpointTrackerGateSkips       *prometheus.CounterVec     // rpc_endpoint_tracker_gate_skips_total
	endpointParked                 *prometheus.GaugeVec       // rpc_endpoint_parked
	endpointParkedChecks           *prometheus.CounterVec     // rpc_endpoint_parked_checks_total
	parkedBackups                  map[string]map[string]bool // spec|apiInterface -> the providers PublishParkedBackups last published
	publishedRoutes                map[string][]string        // spec|apiInterface -> the routes PublishRouteURLs last published
	endpointTrackerGateErrors      *prometheus.CounterVec     // rpc_endpoint_tracker_gate_errors_total
	endpointInternalOperations     *prometheus.CounterVec     // rpc_endpoint_internal_operations_total
	routerGRPCRequestBlockUnread   *prometheus.CounterVec     // smartrouter_grpc_request_block_unread_total

	// The router's connections to its providers (EndpointConnections)
	endpointConnectionsOpened  *prometheus.CounterVec   // rpc_endpoint_connections_opened_total {..., transport}
	endpointConnectionFailures *prometheus.CounterVec   // rpc_endpoint_connection_failures_total {..., transport, stage}
	endpointConnectionSetup    *prometheus.HistogramVec // rpc_endpoint_connection_setup_milliseconds {..., transport, stage}
	endpointHTTPRequests       *prometheus.CounterVec   // rpc_endpoint_http_requests_total {..., connection}

	// Router-scoped metrics (labels: spec, apiInterface, function)
	routerTotalRelaysServiced *prometheus.CounterVec   // smartrouter_total_relays_serviced
	routerTotalErrored        *prometheus.CounterVec   // smartrouter_total_errored
	routerEndToEndLatency     *prometheus.HistogramVec // smartrouter_end_to_end_latency_milliseconds
	routerOwnLatency          *prometheus.HistogramVec // smartrouter_own_latency_milliseconds {spec, apiInterface, served_from}
	requestSize               *prometheus.HistogramVec // smartrouter_request_size_bytes {spec, apiInterface}
	replySize                 *prometheus.HistogramVec // smartrouter_reply_size_bytes {spec, apiInterface}
	servedLag                 *prometheus.HistogramVec // smartrouter_served_lag_blocks {spec, apiInterface, endpoint_id}
	requestBytes              *prometheus.CounterVec   // smartrouter_request_bytes_total {spec, apiInterface, method}
	replyBytes                *prometheus.CounterVec   // smartrouter_reply_bytes_total {spec, apiInterface, method}

	// Router-scoped scalar metrics (no labels)
	routerOverallHealth          prometheus.Gauge
	routerOverallHealthBreakdown *prometheus.GaugeVec // smartrouter_overall_health_breakdown {spec, apiInterface}

	// Router-scoped metrics (labels: spec, apiInterface)
	routerLatestBlock            *prometheus.GaugeVec
	routerLatestBlockRegressions *prometheus.CounterVec // smartrouter_latest_block_regressions_total {spec, apiInterface, reason}
	routerChainIdle              *prometheus.GaugeVec   // smartrouter_chain_idle {spec, apiInterface}
	routerProtocolVersion        *prometheus.GaugeVec
	routerBuildInfo              *prometheus.GaugeVec // smartrouter_build_info
	routerWsConnectionsActive    *prometheus.GaugeVec
	routerWsSubscriptionsTotal   *prometheus.CounterVec
	routerWsSubscriptionErrors   *prometheus.CounterVec
	subscriptionClientsDropped   *prometheus.CounterVec
	// smartrouter_upstream_subscriptions_active and smartrouter_upstream_subscription_notifications_total
	// {spec, apiInterface, provider_address}, with endpoint_id beside provider_address.
	upstreamSubscriptionsActive       *prometheus.GaugeVec
	upstreamSubscriptionNotifications *prometheus.CounterVec

	// Cross-validation group metrics
	crossValidationRequestsTotalMetric              *prometheus.CounterVec // smartrouter_cross_validation_requests_total        {spec, apiInterface, method}
	crossValidationSuccessTotalMetric               *prometheus.CounterVec // smartrouter_cross_validation_success_total         {spec, apiInterface, method}
	crossValidationFailedTotalMetric                *prometheus.CounterVec // smartrouter_cross_validation_failed_total          {spec, apiInterface, method}
	crossValidationProviderAgreementsTotalMetric    *prometheus.CounterVec // smartrouter_cross_validation_provider_agreements_total    {spec, apiInterface, method, provider_address}
	crossValidationProviderDisagreementsTotalMetric *prometheus.CounterVec // smartrouter_cross_validation_provider_disagreements_total {spec, apiInterface, method, provider_address}
	crossValidationMismatchTotalMetric              *prometheus.CounterVec // smartrouter_cross_validation_mismatch_total {spec, apiInterface, method, group, finality} — bounded alerting surface
	crossValidationFailuresTotalMetric              *prometheus.CounterVec // smartrouter_cross_validation_failures_total {spec, apiInterface, method, reason} — bounded by the CrossValidationReason* enum
	crossValidationContainedTotalMetric             *prometheus.CounterVec // smartrouter_cross_validation_contained_agreement_total {spec, apiInterface, method} — a consensus no response hash reached, formed by the providers that contain the delivered reply
	crossValidationStragglerTotalMetric             *prometheus.CounterVec // smartrouter_cross_validation_straggler_total {spec, apiInterface, method, outcome} — bounded by the CrossValidationStragglerOutcome* enum
	crossValidationRecordDroppedTotalMetric         *prometheus.CounterVec // smartrouter_cross_validation_record_dropped_total {spec, apiInterface} — the async compliance-record write queue was full; the same gap is independently visible as a hole in the record Seq sequence itself (MAG-2787)

	// Incident group metrics
	incidentNodeErrorsTotalMetric    *prometheus.CounterVec   // smartrouter_node_errors_total         {spec, apiInterface, provider_address, method}
	providerRefusalsTotalMetric      *prometheus.CounterVec   // smartrouter_provider_refusals_total   {spec, apiInterface, provider_address, status}
	providerAccessRefusedTotal       *prometheus.CounterVec   // smartrouter_provider_access_refused_total {spec, apiInterface, provider, url, source, status} (R-I, MAG-6269)
	providerRefusalEpisode           *prometheus.GaugeVec     // smartrouter_provider_refusal_episode {spec, apiInterface, provider, key_owner, state} (R-I, MAG-6269)
	incidentNodeResultsTotalMetric   *prometheus.CounterVec   // smartrouter_node_results_total        {spec, apiInterface, provider_address, method}
	incidentRetriesTotalMetric       *prometheus.CounterVec   // smartrouter_retries_total             {spec, apiInterface, method}
	incidentRetriesSuccessMetric     *prometheus.CounterVec   // smartrouter_retries_success_total     {spec, apiInterface, method}
	incidentRetriesFailedMetric      *prometheus.CounterVec   // smartrouter_retries_failed_total      {spec, apiInterface, method}
	incidentRetryAttemptsHistogram   *prometheus.HistogramVec // smartrouter_retry_attempts            {spec, apiInterface, method}
	incidentConsistencyTotalMetric   *prometheus.CounterVec   // smartrouter_consistency_total         {spec, apiInterface, method}
	incidentConsistencySuccessMetric *prometheus.CounterVec   // smartrouter_consistency_success_total {spec, apiInterface, method}
	incidentConsistencyFailedMetric  *prometheus.CounterVec   // smartrouter_consistency_failed_total  {spec, apiInterface, method}
	incidentHedgeTotalMetric         *prometheus.CounterVec   // smartrouter_hedge_total               {spec, apiInterface, method}
	incidentHedgeSuccessMetric       *prometheus.CounterVec   // smartrouter_hedge_success_total       {spec, apiInterface, method}
	incidentHedgeFailedMetric        *prometheus.CounterVec   // smartrouter_hedge_failed_total        {spec, apiInterface, method}
	incidentHedgeAttemptsHistogram   *prometheus.HistogramVec // smartrouter_hedge_attempts            {spec, apiInterface, method}

	// Cache group metrics (labels: spec, apiInterface, method, cache_tier; failed adds outcome)
	cacheRequestsTotalMetric *prometheus.CounterVec   // smartrouter_cache_requests_total
	cacheSuccessTotalMetric  *prometheus.CounterVec   // smartrouter_cache_success_total
	cacheFailedTotalMetric   *prometheus.CounterVec   // smartrouter_cache_failed_total {…, outcome=miss|error|timeout}
	cacheLatencyHistogram    *prometheus.HistogramVec // smartrouter_cache_latency_milliseconds — observed on EVERY attempted lookup
	// Cache writes (labels: spec, apiInterface, method; skipped adds reason)
	cacheWriteSkippedTotalMetric *prometheus.CounterVec   // smartrouter_cache_write_skipped_total {…, reason}
	cacheEntryBytesHistogram     *prometheus.HistogramVec // smartrouter_cache_entry_bytes — body size of every entry handed to the backend
	cacheWritesTotalMetric       *prometheus.CounterVec   // smartrouter_cache_writes_total {…, key, store}
	// Cache lookups in detail (labels: spec, apiInterface, method, and the one each names)
	cacheLookupBypassedTotalMetric *prometheus.CounterVec   // smartrouter_cache_lookup_bypassed_total {…, reason}
	cacheLookupResultsTotalMetric  *prometheus.CounterVec   // smartrouter_cache_lookup_results_total {…, key, result}
	cacheMissesInFlightTotalMetric *prometheus.CounterVec   // smartrouter_cache_misses_in_flight_total
	cacheLookupSpellingsMetric     *prometheus.CounterVec   // smartrouter_cache_lookup_spellings_total {…, spelling}
	cacheHoldReplayMetric          *prometheus.CounterVec   // smartrouter_cache_hold_replay_total {…, share, result}
	cacheLatestHitAgeMetric        *prometheus.HistogramVec // smartrouter_cache_latest_hit_age_milliseconds {spec, apiInterface}
	additionalCacheMetrics         bool                     // --additional-cache-metrics: the families above are registered, and write_skipped counts every reason

	// The in-flight merge (--inflight-merge): the requests that waited for another request's answer
	inflightMergeTotalMetric *prometheus.CounterVec   // smartrouter_inflight_merge_total {spec, apiInterface, method, layer, ending}
	inflightMergeWaitMetric  *prometheus.HistogramVec // smartrouter_inflight_merge_wait_milliseconds {spec, apiInterface, layer, ending}
	// The requests that came to the merge and neither led nor waited.
	inflightMergeNotJoinedMetric *prometheus.CounterVec   // smartrouter_inflight_merge_not_joined_total {spec, apiInterface, method, layer, reason}
	inflightMergeClaimMetric     *prometheus.HistogramVec // smartrouter_inflight_merge_claim_milliseconds {spec, apiInterface, result}

	// CSM state-store size gauges (labels: spec, apiInterface). Expose otherwise
	// black-box internal state so integration tests can verify /debug/reset-all
	// emptied each store. See MAG-1762.
	csmBlockedProvidersCount       *prometheus.GaugeVec   // smartrouter_csm_blocked_providers
	csmPrevEpochBlockedProviders   *prometheus.GaugeVec   // smartrouter_csm_previous_epoch_blocked_providers
	csmProviderBlocked             *prometheus.GaugeVec   // smartrouter_csm_provider_blocked
	csmBlockedProvidersByReason    *prometheus.GaugeVec   // smartrouter_csm_blocked_providers_by_reason
	csmBlockedBackupProvidersCount *prometheus.GaugeVec   // smartrouter_csm_blocked_backup_providers
	endpointServingTier            *prometheus.GaugeVec   // smartrouter_endpoint_serving_tier
	routeURLs                      *prometheus.GaugeVec   // smartrouter_route_urls {spec, apiInterface, route, state}
	specLockEnforced               *prometheus.GaugeVec   // smartrouter_spec_lock_enforced
	specPolicyFallback             *prometheus.GaugeVec   // smartrouter_spec_policy_fallback
	specErrorsSectionDropped       *prometheus.CounterVec // smartrouter_spec_errors_section_dropped_total
	specWriteRows                  *prometheus.GaugeVec   // smartrouter_spec_write_rows
	specSourceInfo                 *prometheus.GaugeVec   // smartrouter_spec_source_info
	specRowsMayAct                 prometheus.Gauge       // smartrouter_spec_rows_may_act
	specSourceFallback             *prometheus.GaugeVec   // smartrouter_spec_source_fallback
	specSourceFallbackTotal        *prometheus.CounterVec // smartrouter_spec_source_fallback_total
	providerVerificationFailed     *prometheus.GaugeVec   // smartrouter_provider_verification_failed
	csmStickySessionsCount         *prometheus.GaugeVec   // smartrouter_csm_sticky_sessions
	csmStickyClaims                *prometheus.CounterVec // smartrouter_csm_sticky_claims_total
	csmReportedProvidersCount      *prometheus.GaugeVec   // smartrouter_csm_reported_providers
	// specSectionsDropped holds the "<chain_id>\x00<reason>" drops already counted: a chain loads
	// once per endpoint (chain × interface), and its section drops once.
	specSectionsDropped sync.Map
	// verificationFailuresMu guards verificationFailures, the failing series last
	// published per provider with when each failure started, so a republish deletes
	// only the ones that cleared and keeps each start.
	verificationFailuresMu sync.Mutex
	verificationFailures   map[string][]TimedVerificationFailure
	// verificationNow is the clock a failure's start is read from; nil is time.Now.
	verificationNow func() time.Time
	// verificationCheckFailures counts failed check runs: smartrouter_provider_verification_check_failures_total
	verificationCheckFailures *prometheus.CounterVec

	// Router-scoped request group metrics (labels: spec, apiInterface, provider_address, method)
	routerRequestsTotal      *prometheus.CounterVec
	routerRequestsSuccess    *prometheus.CounterVec
	routerRequestsFailed     *prometheus.CounterVec
	routerRequestsRead       *prometheus.CounterVec
	routerRequestsWrite      *prometheus.CounterVec
	routerRequestsDebugTrace *prometheus.CounterVec
	routerRequestsArchive    *prometheus.CounterVec
	routerRequestsBatch      *prometheus.CounterVec

	// extensionUnavailableTotal counts replies served without an extension the caller asked for
	// (MAG-3935). Labels: spec, apiInterface, extension — the extension label is bounded by the
	// spec's extension names, see RecordExtensionUnavailable.
	extensionUnavailableTotal *prometheus.CounterVec // smartrouter_extension_unavailable_total

	// Batch-request shape metrics. The `method` label on every family above is collapsed
	// for batches (see batch_method_label.go) — batchSize carries the element count the
	// collapse drops, and batchSignatureOverflow reports when the signature cap binds.
	batchSize              *prometheus.HistogramVec
	batchSignatureOverflow *prometheus.CounterVec
	// batchSignatures bounds how many distinct batch signatures may become label values.
	batchSignatures *batchSignatureRegistry

	// Unmatched-API ("Default-*") method names are bounded the same way (see
	// default_method_label.go) — defaultMethodOverflow reports when the cap binds.
	defaultMethodOverflow *prometheus.CounterVec
	// defaultMethods bounds how many distinct Default-* names may become label values.
	defaultMethods *batchSignatureRegistry
	// routeWords is each chain's route words per interface, which an unmatched name a request gave
	// by URL keeps (RegisterRouteWords, url_method_label.go).
	routeWords *routeWordRegistry

	// Per-customer request group (MAG-4081), recorded once per client request by
	// SetRelayMetrics. The customer label is the caller's customer-id header, bounded by
	// customers (see customer_label.go); customerOverflow reports when that cap binds.
	customerRequestsTotal   *prometheus.CounterVec   // smartrouter_customer_requests_total
	customerRequestsFailed  *prometheus.CounterVec   // smartrouter_customer_requests_failed_total
	customerEndToEndLatency *prometheus.HistogramVec // smartrouter_customer_end_to_end_latency_milliseconds
	requestsOutcomeTotal    *prometheus.CounterVec   // smartrouter_requests_outcome_total
	customerOverflow        *prometheus.CounterVec   // smartrouter_customer_overflow_total
	customers               *batchSignatureRegistry

	// Internal state
	lock                    sync.RWMutex
	endpointsHealthChecksOk uint64
	// urlToProviderNames maps an endpoint URL to every provider name configured to use it.
	// URL-keyed metric emissions (e.g. ChainTracker OnNewBlock callbacks) must fan out to
	// ALL provider names sharing the URL — otherwise only the last-registered provider gets
	// the metric label, leaving its peers stuck at the zero value on dashboards.
	urlToProviderNames map[string][]string
	// urlsOutOfRotation is the rpc_endpoint_url_out_of_rotation series published on the last
	// probe cycle, per "spec|apiInterface", keyed by the joined label values. The next cycle
	// deletes the ones that no longer hold. Guarded by lock.
	urlsOutOfRotation map[string]map[string][]string
	// urlInternalPaths maps a registered url to the spec path it serves ("/v2", or "" for the
	// root), for the internal_path label of the per-url series. Guarded by lock.
	urlInternalPaths map[string]string
	// urlFingerprints maps a registered url to its URLFingerprint, computed once at registration
	// rather than on every relay. Guarded by lock.
	urlFingerprints    map[string]string
	optimizerQoSClient *OptimizerQoSClient
}

// DefaultURLAnswerTimeout is the shortest time a url counts as answering after an answer. A chain
// server whose trackers can go longer between two answered polls (the traffic gate's skips plus
// the poll, and one poll interval more) passes that instead.
const DefaultURLAnswerTimeout = 2 * time.Minute

// SmartRouterMetricsManagerOptions contains configuration for the metrics manager.
//
// NetworkAddress selects the behaviour:
//   - "disabled"      → no manager is created (returns nil)
//   - "" (empty)      → manager is created and collectors are registered, but no
//     HTTP server is started (register-only; used by tests and
//     embedded callers)
//   - "host:port"     → manager is created and the metrics HTTP server listens there
//
// Registry is the registry the collectors go into, and the one the metrics page gathers from. Nil
// is the Prometheus default registry, which the router uses; a test passes a registry of its own,
// so its series start at zero and no other test's manager shares them.
type SmartRouterMetricsManagerOptions struct {
	NetworkAddress     string
	OptimizerQoSClient *OptimizerQoSClient
	Registry           *prometheus.Registry
	// Registerer, when set, is where the collectors are registered instead of Registry: the
	// telemetry catalog passes one that records each collector it is given.
	Registerer prometheus.Registerer
	// AdditionalCacheMetrics is --additional-cache-metrics. Off, the manager registers none of the
	// families that flag adds and smartrouter_cache_write_skipped_total counts reason=size alone.
	AdditionalCacheMetrics bool
}

// NewSmartRouterMetricsManager creates a new SmartRouterMetricsManager instance
func NewSmartRouterMetricsManager(options SmartRouterMetricsManagerOptions) *SmartRouterMetricsManager {
	if options.NetworkAddress == DisabledFlagOption {
		utils.FormatWarning("prometheus endpoint inactive, option is disabled", nil)
		return nil
	}

	registerer, gatherer := prometheus.DefaultRegisterer, prometheus.DefaultGatherer
	if options.Registry != nil {
		registerer, gatherer = options.Registry, options.Registry
	}
	if options.Registerer != nil {
		registerer = options.Registerer
	}

	// Every collector below is registered as it is built, into the manager's own field; on
	// duplicate registration registerOrReuse hands back the already-registered collector, so
	// the fields always point at what Prometheus actually exposes.
	m := &SmartRouterMetricsManager{
		batchSignatures: newBatchSignatureRegistry(),
		defaultMethods:  newDefaultMethodRegistry(),
		routeWords:      newRouteWordRegistry(),
		customers:       newCustomerRegistry(),
		// Start fail-closed (0 = not-ready) so /readyz reports 503 until the
		// RelaysMonitorAggregator's first health check confirms at least one
		// chain can serve relays and flips this to 1 via UpdateHealthCheckStatus.
		// This keeps a freshly-booted pod out of the k8s Service load-balancer
		// until it has actually verified a provider.
		endpointsHealthChecksOk: 0,
		urlToProviderNames:      make(map[string][]string),
		optimizerQoSClient:      options.OptimizerQoSClient,
	}

	// =========================================================================
	// Endpoint-scoped metrics (rpc_endpoint_*)
	// labels: spec, apiInterface, endpoint_id, function
	// Aggregate with sum by (...) to drop labels you don't need.
	// =========================================================================

	endpointFunctionLabels := []string{"spec", "apiInterface", "endpoint_id", "function"}
	endpointLabels := []string{"spec", "apiInterface", "endpoint_id"}

	m.endpointTotalRelaysServiced = registerAliased(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rpc_endpoint_total_relays_serviced",
		Help: "Total relays this RPC endpoint answered, by function, an answer carrying a node error included: smartrouter_node_results_total counts the reads it answered with a result.",
	}, endpointFunctionLabels), PanicOnRegisterFailure, AliasMethod)

	m.endpointTotalErrored = registerAliased(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rpc_endpoint_total_errored",
		Help: "Total errored relays for this RPC endpoint, by function.",
	}, endpointFunctionLabels), PanicOnRegisterFailure, AliasMethod)

	m.endpointTotalCancelled = registerAliased(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rpc_endpoint_total_cancelled",
		Help: "Relays cancelled by the router before completion, by function — relay-race losers on stateful broadcasts, and client disconnects. NOT an endpoint fault: these are deliberately excluded from rpc_endpoint_total_errored and from QoS/availability scoring. A high rate here is normal on write-heavy traffic (one winner, N-1 cancelled) and is the signal for tuning broadcast fan-out.",
	}, endpointFunctionLabels), PanicOnRegisterFailure, AliasMethod)

	m.endpointInFlight = registerAliased(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "rpc_endpoint_requests_in_flight",
		Help: "Current number of in-flight relays for this RPC endpoint, by function.",
	}, endpointFunctionLabels), PanicOnRegisterFailure, AliasMethod)

	m.endpointOverallHealthBreakdown = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "rpc_endpoint_overall_health_breakdown",
		Help: "Health check status per chain for RPC endpoints (1=healthy, 0=unhealthy).",
	}, []string{"spec", "apiInterface"}))

	m.endpointSelectionScore = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "rpc_endpoint_selection_score",
		Help: "Latest selection score for each RPC endpoint by score type (availability/latency/sync/stake/composite).",
	}, []string{"spec", "apiInterface", "endpoint_id", "score_type"}))

	m.optimizerSelectionScore = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "rpc_optimizer_selection_score",
		Help: "Periodic optimizer selection score per provider by score type (availability/latency/sync/stake/composite). Chain-level, not scoped to apiInterface.",
	}, []string{"spec", "endpoint_id", "score_type"}))

	m.endpointLatestBlock = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "rpc_endpoint_latest_block",
		Help: "Latest block known by this RPC endpoint.",
	}, endpointLabels))

	// One series per node url of a provider, for the stuck-provider alerts (MAG-4204). Every url
	// of a provider writes the provider series above, so that series cannot show a url that
	// froze while another url of the provider moves on.
	urlLabels := []string{"spec", "apiInterface", "endpoint_id", "url", "internal_path"}
	m.endpointURLLatestBlock = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "rpc_endpoint_url_latest_block",
		Help: "Latest block one node url of a provider answered with. url is a fingerprint of the node url: the first 8 hex digits of its sha256.",
	}, urlLabels))
	m.endpointURLAnsweredUntil = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "rpc_endpoint_url_answered_until_seconds",
		Help: "Unix time until which a node url counts as answering: its last answer, a poll or a relay, plus max(2m, 6 x the interval its tracker polls at). A url past it has stopped answering: it is down, not stuck.",
	}, urlLabels))
	m.endpointURLBlockTracking = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "rpc_endpoint_url_block_tracking",
		Help: "Whether the router tracks the head of a node url: 1 = tracked, 0 = not tracked by design (the url serves only add-on collections and none of them declares a way to read the head, its internal path's collections declare none while another path's do, or its methods list leaves out the head method while another url of its provider reads the head). A url at 0 has no block polls, so its health is known only from the relays it serves.",
	}, urlLabels))
	m.endpointURLRelaysServiced = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rpc_endpoint_url_relays_serviced_total",
		Help: "Relays one node url of a provider answered, an answer carrying a node error included.",
	}, urlLabels))

	// Why a url is out of rotation (MAG-5244). The provider block reason is always
	// all-endpoints-disabled, which says every url is out and nothing about why; the cause is
	// on the url.
	urlReasonLabels := append(slices.Clone(urlLabels), "reason")
	m.endpointURLOutOfRotation = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "rpc_endpoint_url_out_of_rotation",
		Help: "1 while one node url of a provider is out of rotation, labelled with why: unreachable (requests got no answer), node-error (the node answered with its own failure), access-refused (the url refused the router, 401/402/403 or gRPC 7/16, and so did the probe sent at once), head-stalled (it answers, but its block stopped moving while the chain moved on), unspecified (should not appear). A url out for two reasons has two series. The series exists only while the url is out. Written once per probe cycle. url and internal_path as rpc_endpoint_url_latest_block.",
	}, urlReasonLabels))
	// Not rpc_endpoint_url_out_of_rotation_total: OpenMetrics names a counter's family without
	// _total, which would declare the gauge's name a second time and make the page invalid.
	m.endpointURLOutOfRotationExits = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rpc_endpoint_url_out_of_rotation_exits_total",
		Help: "Times one node url of a provider went from in rotation to out, under the reason that took it out (one of rpc_endpoint_url_out_of_rotation's). Gaining a second reason while out adds nothing. Counts a hold shorter than a scrape too, which the gauge cannot show. Starts at 0 for unreachable, node-error, access-refused, head-stalled and verification-inconclusive.",
	}, urlReasonLabels))

	m.endpointFetchLatestFails = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rpc_endpoint_fetch_latest_fails",
		Help: "Total failed latest-block fetch operations for this RPC endpoint.",
	}, endpointLabels))

	m.endpointFetchBlockFails = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rpc_endpoint_fetch_block_fails",
		Help: "Total failed specific-block fetch operations for this RPC endpoint.",
	}, endpointLabels))

	m.endpointFetchLatestSuccess = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rpc_endpoint_fetch_latest_success",
		Help: "Total successful latest-block fetch operations for this RPC endpoint.",
	}, endpointLabels))

	m.endpointFetchBlockSuccess = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rpc_endpoint_fetch_block_success",
		Help: "Total successful specific-block fetch operations for this RPC endpoint.",
	}, endpointLabels))

	// Counts the actual upstream requests the per-endpoint ChainTracker sends, split by what
	// the request was for. It measures tracker REQUEST VOLUME, as
	// rpc_endpoint_internal_operations_total's latest_block and block_hash do:
	// rpc_endpoint_fetch_latest_{success,fails} count EVENTS (a new block was detected / the
	// latest-block fetch failed), so neither moves when the number of requests changes — which
	// is why the tracker's block-hash traffic was invisible until it was measured by hand.
	//
	// Deprecated (MAG-4563) in favour of rpc_endpoint_internal_operations_total, beside which it
	// is emitted with the same counts for at least one release.
	//
	// kind is bounded to trackerRequestKind* below. Watch kind="block_hash" go to zero when
	// fork detection is off (--enable-fork-detection), and kind="latest_block" stay flat.
	m.endpointTrackerRequests = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rpc_endpoint_tracker_requests_total",
		Help: "Deprecated: use rpc_endpoint_internal_operations_total{operation=~\"latest_block|block_hash\"} summed over outcome. Total upstream requests sent by the per-endpoint chain tracker, by kind (latest_block, block_hash).",
	}, []string{"spec", "apiInterface", "endpoint_id", "kind"}))

	// Counts the poll cycles the tracker's traffic gate suppressed, split by what made the
	// poll redundant: source="relay" (served traffic kept the tip fresh), source="peer"
	// (another pod's poll, borrowed through the cache backend — the fleet gate, MAG-2981),
	// source="idle" (the chain served no client relay for the idle window, so nobody needs
	// the poll's answer — idle mode), or source="parked" (a backup nobody uses, MAG-4275).
	// Together with rpc_endpoint_internal_operations_total{operation=~"latest_block|block_hash"}
	// (and the deprecated rpc_endpoint_tracker_requests_total) this shows both halves of the
	// tracker's cadence: requests sent, and ticks that sent nothing and why.
	m.endpointTrackerGateSkips = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rpc_endpoint_tracker_gate_skips_total",
		Help: "Total per-endpoint tracker poll cycles suppressed by the traffic gate, by source (relay, peer, idle, parked).",
	}, []string{"spec", "apiInterface", "endpoint_id", "source"}))

	// Parked backups (MAG-4275), present only while --chain-tracker-park-backups-after is set.
	m.endpointParked = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "rpc_endpoint_parked",
		Help: "Whether a backup provider is parked (1=unused within --chain-tracker-park-backups-after, polled on the slow heartbeat, its latest block up to one heartbeat old; 0=polled at the normal cadence).",
	}, []string{"spec", "apiInterface", "endpoint_id"}))
	m.endpointParkedChecks = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rpc_endpoint_parked_checks_total",
		Help: "Total times a request picked a backup whose latest block was from before it was parked, by what its poll had given when the request was routed (answered, failed, timeout, rate_limited, not_run, not_awaited).",
	}, []string{"spec", "apiInterface", "endpoint_id", "result"}))

	// Counts FAILED calls to the fleet observation store, by operation. Without it a broken
	// cache backend and a fleet with nothing to share are indistinguishable — both leave
	// rpc_endpoint_tracker_gate_skips_total{source="peer"} at zero.
	m.endpointTrackerGateErrors = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rpc_endpoint_tracker_gate_errors_total",
		Help: "Total failed fleet-observation-store calls made by the per-endpoint tracker gate, by op (fetch, publish).",
	}, []string{"spec", "apiInterface", "endpoint_id", "op"}))

	// Counts two kinds of request the router sends, or tries to send, an upstream on its own
	// behalf, by operation and outcome (MAG-4563): the chain tracker's latest_block and block_hash
	// requests (a poll can send more than one, and a Solana-family block fetch sends one per slot
	// it steps back over), and reflection, the gRPC method-definition sessions of the router's
	// connections and stream pools (the warm-up sweep, snapshot reads, lookups of names a snapshot
	// lacks, and on-demand definition lookups), each counted once it tried to open a stream. One
	// rule decides outcome for every operation: failed is a request that returned an error, a
	// node's error status included (for reflection, a session one of whose requests did, the
	// node's NotFound for a name included), success one that returned none. The one exception is
	// a hybrid url's node that serves no reflection, which fails no reflection session its
	// protoset answered for. The router's other own traffic is not here:
	// the relays monitor's health relay (counted with client relays), boot verification and its
	// re-verification, subscription restores, and verification's own reflection. It replaces
	// rpc_endpoint_tracker_requests_total, which is still emitted for one release so dashboards
	// and alerts can move: its kinds are this series' latest_block and block_hash summed over
	// outcome. Nothing here touches a customer failure counter or provider QoS.
	m.endpointInternalOperations = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rpc_endpoint_internal_operations_total",
		Help: "Total requests the per-endpoint chain tracker sent or tried to send (latest_block, block_hash), and gRPC reflection sessions the router tried on an upstream (reflection), on the router's own behalf, by operation and outcome (success, failed).",
	}, []string{"spec", "apiInterface", "endpoint_id", "operation", "outcome"}))

	// Counts the client gRPC requests whose block the router could not read for want of a
	// method definition, by reason (MAG-4563). The lookup runs in the parser, before an endpoint
	// is chosen, so it is per chain: no_snapshot (none held and no attempt to take one failed: after
	// boot), upstream_lookup_failed (the method's lookup failed, lately or now, or the attempts to
	// take a snapshot fail), not_in_snapshot (the node's reflection does not describe the method, or
	// the lookup was not sent); docs/METRICS.md has the detail. Such a request is still served, with
	// its method's default block (or none) in place of the one it names.
	m.routerGRPCRequestBlockUnread = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_grpc_request_block_unread_total",
		Help: "Total client gRPC requests whose block the router could not read for want of a method definition, by reason (no_snapshot, not_in_snapshot, upstream_lookup_failed).",
	}, []string{"spec", "apiInterface", "reason"}))

	// =========================================================================
	// Endpoint-scoped histogram (labels: spec, apiInterface, endpoint_id, function)
	// =========================================================================

	m.endpointEndToEndLatency = registerAliased(registerer, prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "rpc_endpoint_end_to_end_latency_milliseconds",
		Help:    "Distribution of end-to-end relay latency for this RPC endpoint by function in milliseconds. Use histogram_quantile() for percentiles.",
		Buckets: latencyBuckets,
	}, endpointFunctionLabels), PanicOnRegisterFailure, AliasMethod)

	// =========================================================================
	// The router's connections to its providers (EndpointConnections)
	// =========================================================================

	endpointTransportLabels := []string{"spec", "apiInterface", "endpoint_id", "transport"}
	endpointConnStageLabels := []string{"spec", "apiInterface", "endpoint_id", "transport", "stage"}

	m.endpointConnectionsOpened = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rpc_endpoint_connections_opened_total",
		Help: "Connections the router opened to this RPC endpoint, by transport (http, websocket, grpc), each counted once its TCP connect is done, and its TLS handshake where the url uses TLS.",
	}, endpointTransportLabels))
	m.endpointConnectionFailures = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rpc_endpoint_connection_failures_total",
		Help: "Connections to this RPC endpoint that failed to open, by transport and the stage that failed: dial (name lookup and TCP connect), tls, or handshake (the WebSocket upgrade, or gRPC's HTTP/2 preface). A connection the router gave up on is not counted.",
	}, endpointConnStageLabels))
	m.endpointConnectionSetup = registerOrReuse(registerer, prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "rpc_endpoint_connection_setup_milliseconds",
		Help:    "How long opening a connection to this RPC endpoint took in milliseconds, by transport and stage: dial (name lookup and TCP connect) or tls (the TLS handshake). Only a stage that succeeded is observed.",
		Buckets: latencyBuckets,
	}, endpointConnStageLabels))
	m.endpointHTTPRequests = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rpc_endpoint_http_requests_total",
		Help: "HTTP requests the router sent to this RPC endpoint, relays and its own block polls alike, by the connection each was sent on: new (the request waited for it to open) or reused (it was open already).",
	}, append(append([]string{}, endpointLabels...), "connection")))

	// =========================================================================
	// Router-scoped metrics (smartrouter_*)
	// labels: spec, apiInterface, function  — aggregate with sum by to drop function
	// =========================================================================

	routerFunctionLabels := []string{"spec", "apiInterface", "function"}

	m.routerTotalRelaysServiced = registerAliased(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_total_relays_serviced",
		Help: "Total relays the smart router's endpoints answered, by function, an answer carrying a node error included.",
	}, routerFunctionLabels), PanicOnRegisterFailure, AliasMethod)

	m.routerTotalErrored = registerAliased(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_total_errored",
		Help: "Total errored relays on the smart router, by function.",
	}, routerFunctionLabels), PanicOnRegisterFailure, AliasMethod)

	m.routerEndToEndLatency = registerAliased(registerer, prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "smartrouter_end_to_end_latency_milliseconds",
		Help:    "Distribution of end-to-end relay latency across all endpoints on the smart router by function in milliseconds. Use histogram_quantile() for percentiles.",
		Buckets: latencyBuckets,
	}, routerFunctionLabels), PanicOnRegisterFailure, AliasMethod)

	m.routerOwnLatency = registerOrReuse(registerer, prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "smartrouter_own_latency_milliseconds",
		Help:    "The part of each client request's time that is the router's own in milliseconds: its time without the time at least one provider was being waited on. By what served the reply: provider, cache, merged for another request's answer the request waited for, or none when no reply was served.",
		Buckets: ownLatencyBuckets,
	}, []string{"spec", "apiInterface", "served_from"}))

	sizeLabels := []string{"spec", "apiInterface"}
	methodBytesLabels := []string{"spec", "apiInterface", "method"}
	m.requestSize = registerOrReuse(registerer, prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "smartrouter_request_size_bytes",
		Help:    "Body size in bytes of each client request the router parsed, a batch as one.",
		Buckets: messageBytesBuckets,
	}, sizeLabels))
	m.replySize = registerOrReuse(registerer, prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "smartrouter_reply_size_bytes",
		Help:    "Body size in bytes of each reply served to a client request, from a provider or the cache, before it is compressed for the client.",
		Buckets: messageBytesBuckets,
	}, sizeLabels))
	m.servedLag = registerOrReuse(registerer, prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "smartrouter_served_lag_blocks",
		Help:    "Blocks between the chain head the router knew and the block of each provider reply served to a client request for the chain's latest block. 0 is a reply at or ahead of the router's head. A cache hit, a reply about a historical block and the Solana family are not observed.",
		Buckets: servedLagBuckets,
	}, endpointLabels))
	m.requestBytes = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_request_bytes_total",
		Help: "Bytes of client request bodies, by method: the sum of smartrouter_request_size_bytes, split by method.",
	}, methodBytesLabels))
	m.replyBytes = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_reply_bytes_total",
		Help: "Bytes of reply bodies served to client requests, by method: the sum of smartrouter_reply_size_bytes, split by method.",
	}, methodBytesLabels))

	m.routerOverallHealth = registerOrReuse(registerer, prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "smartrouter_overall_health",
		Help: "Overall health of the RPC smart router (1=healthy, 0=unhealthy).",
	}))
	// 0, not 1. This gauge is the reporting half of the same state /readyz
	// serves, and endpointsHealthChecksOk above starts fail-closed at 0 — so
	// setting it to 1 here made the two disagree from birth. Nothing has
	// verified a provider at construction time, and the first health check is a
	// full RelaysMonitorAggregator interval away, so a 1 here is a claim the
	// process cannot support: every router reported healthy for its first
	// minutes, and a router that never became healthy went on reporting it.
	m.routerOverallHealth.Set(0)

	m.routerOverallHealthBreakdown = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "smartrouter_overall_health_breakdown",
		Help: "Health check status per chain on the smart router (1=healthy, 0=unhealthy).",
	}, []string{"spec", "apiInterface"}))

	m.routerLatestBlock = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "smartrouter_latest_block",
		Help: "Latest block known by the RPC smart router for this chain/interface.",
	}, []string{"spec", "apiInterface"}))

	// Counts the chain tip moving DOWN (MAG-4153). smartrouter_latest_block is a per-pod gauge that
	// is also written on every relay, so a drop in it cannot be told apart from a pod restart; this
	// counter is the alertable signal. reason is chainstate.RegressionReason* — a closed set of three.
	m.routerLatestBlockRegressions = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_latest_block_regressions_total",
		Help: "Times the router's latest block for this chain/interface moved backwards, by reason (consensus, stale_tip, unconfirmed_start).",
	}, []string{"spec", "apiInterface", "reason"}))

	// Idle mode per chain/interface: 1 while the chain has served no client relay for the idle
	// window and its dedicated polls are paused (or on the idle heartbeat), 0 while active. Left
	// unset when idle mode is off, so a missing series means "not configured", not "active".
	m.routerChainIdle = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "smartrouter_chain_idle",
		Help: "Idle mode state for this chain/interface (1=idle: no client relay within --chain-tracker-idle-after, tracker polls paused; 0=active).",
	}, []string{"spec", "apiInterface"}))

	m.routerProtocolVersion = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "smartrouter_protocol_version",
		Help: "Protocol version of the RPC smart router encoded as major*1e6+minor*1e3+patch.",
	}, []string{"version"}))

	// One series per process naming the build: the release version and commit the binary was
	// stamped with (version.Version, version.Commit) and the lava-specs commit it booted on.
	m.routerBuildInfo = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "smartrouter_build_info",
		Help: "1, labelled with the router's build: version (the release tag, or git describe for a build past one), commit (the full commit the binary was built from), spec_version (the lava-specs commit the router's bundled specs name; unknown when the bundle names none, none when the router runs without a bundle).",
	}, []string{"version", "commit", "spec_version"}))

	m.routerWsConnectionsActive = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "smartrouter_ws_connections_active",
		Help: "Number of currently active WebSocket connections served by the smart router.",
	}, []string{"spec", "apiInterface"}))

	m.routerWsSubscriptionsTotal = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_ws_subscriptions_total",
		Help: "Total WebSocket subscription requests received by the smart router.",
	}, []string{"spec", "apiInterface"}))

	m.routerWsSubscriptionErrors = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_ws_subscription_errors_total",
		Help: "Total failed WebSocket subscription requests on the smart router.",
	}, []string{"spec", "apiInterface"}))

	m.subscriptionClientsDropped = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_subscription_clients_dropped_total",
		Help: "Clients dropped from a shared subscription (WebSocket or gRPC) because they did not keep up with its pushes.",
	}, []string{"spec", "apiInterface"}))
	// The upstream side of the subscriptions, per provider: what the router holds open on each, and
	// what each delivers. The families above count the client side. A provider that holds a
	// subscription and delivers nothing while the chain moves reads a gauge above 0 beside a flat
	// counter, which the counter's series existing at 0 from the first subscription keeps readable.
	m.upstreamSubscriptionsActive = registerAliased(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "smartrouter_upstream_subscriptions_active",
		Help: "Subscriptions the router holds open on a provider, WebSocket and gRPC: one per upstream subscription, however many clients share it. It rises when the provider acknowledges a subscribe and falls when the router ends the subscription (its last client left, the provider ended it, a restore failed, or its url stayed out of rotation for the head-stall grace). A subscription the router is restoring on its own url stays counted. Read it beside smartrouter_upstream_subscription_notifications_total: a provider that holds subscriptions and delivers no notification while the chain moves is silent.",
	}, []string{"spec", "apiInterface", "provider_address"}), PanicOnRegisterFailure, AliasEndpointID)
	m.upstreamSubscriptionNotifications = registerAliased(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_upstream_subscription_notifications_total",
		Help: "Notifications the router received on the subscriptions it holds open on a provider, WebSocket and gRPC, each counted once however many clients it goes to. The series exists at 0 from the provider's first subscription, so a provider that acknowledges subscribes and delivers nothing reads 0, not absent.",
	}, []string{"spec", "apiInterface", "provider_address"}), PanicOnRegisterFailure, AliasEndpointID)

	crossValidationLabels := []string{"spec", "apiInterface", "method"}
	crossValidationProviderLabels := []string{"spec", "apiInterface", "method", "provider_address"}
	m.crossValidationRequestsTotalMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_cross_validation_requests_total",
		Help: "Total number of cross-validated requests.",
	}, crossValidationLabels))
	m.crossValidationSuccessTotalMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_cross_validation_success_total",
		Help: "Total number of cross-validated requests that reached consensus.",
	}, crossValidationLabels))
	m.crossValidationFailedTotalMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_cross_validation_failed_total",
		Help: "Total number of cross-validated requests that failed to reach consensus.",
	}, crossValidationLabels))
	m.crossValidationProviderAgreementsTotalMetric = registerAliased(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_cross_validation_provider_agreements_total",
		Help: "Total number of times a provider agreed with the cross-validation consensus.",
	}, crossValidationProviderLabels), PanicOnRegisterFailure, AliasEndpointID)
	m.crossValidationProviderDisagreementsTotalMetric = registerAliased(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_cross_validation_provider_disagreements_total",
		Help: "Total number of times a provider's response disagreed with the cross-validation consensus.",
	}, crossValidationProviderLabels), PanicOnRegisterFailure, AliasEndpointID)
	// Bounded alerting surface: keyed by group (operator-defined, low cardinality) and finality
	// (finalized/not_finalized/unknown) instead of provider address. Post-finality divergence is the
	// high-signal alert. Records only SUCCESSFUL content outliers after a quorum was reached, on
	// deterministic methods — NOT quorum failures or node/protocol errors (see
	// SetCrossValidationMismatchMetric).
	m.crossValidationMismatchTotalMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_cross_validation_mismatch_total",
		Help: "Successful cross-validation content outliers (a successful response that disagreed with a reached consensus on a deterministic method), by provider group and finality. Excludes quorum failures and node/protocol errors.",
	}, []string{"spec", "apiInterface", "method", "group", "finality"}))
	// Bounded failure breakdown: the existing cross_validation_failed_total is unlabeled-by-reason, so a
	// dashboard cannot tell a structural capacity failure (fall back) from a quorum disagreement (retry may
	// help). This series adds the reason, drawn from the closed CrossValidationReason* enum (low cardinality),
	// without touching the existing series' label sets. Covers both quorum-time and request-time fail-fast.
	m.crossValidationFailuresTotalMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_cross_validation_failures_total",
		Help: "Cross-validation failures by reason (CrossValidationReason* enum: insufficient-responses, no-agreement, diversity-unmet, group-quorum-unmet, compare-field-missing, insufficient-capacity, insufficient-groups). Bounded — the reason set is a closed enum.",
	}, []string{"spec", "apiInterface", "method", "reason"}))
	// Straggler outcomes (MAG-2187): providers that were still in flight at the quorum early-exit reply
	// (surfaced in the pending-providers header) and how their late response resolved against the reached
	// consensus. Bounded — outcome is the closed CrossValidationStragglerOutcome* enum. A late confirmed
	// content dissent additionally feeds crossValidationMismatchTotalMetric (the alerting surface).
	m.crossValidationStragglerTotalMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_cross_validation_straggler_total",
		Help: "Cross-validation straggler resolutions (responses that arrived after the quorum early-exit reply), by outcome (agreed, disagreed, node-error, protocol-error, not-received). Bounded — the outcome set is a closed enum.",
	}, []string{"spec", "apiInterface", "method", "outcome"}))
	// A consensus that no response hash reached: the delivered reply is one that enough providers
	// contain in full (they carry fields it does not). A rising rate on a chain names providers whose
	// replies differ in shape there.
	m.crossValidationContainedTotalMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_cross_validation_contained_agreement_total",
		Help: "Successful cross-validations that no response hash reached: the delivered reply is one that enough providers contain in full, while they carry fields it does not.",
	}, []string{"spec", "apiInterface", "method"}))
	// The structured compliance record (MAG-2787) is written off an async, bounded queue so a slow or
	// unavailable log pipeline can never fail a relay. A full queue drops the record rather than
	// blocking; this counter makes that drop visible without needing to notice a gap in the record's
	// own Seq sequence. Deliberately unlabeled by method: it is a fact about the write pipeline's
	// capacity, not about any one request.
	m.crossValidationRecordDroppedTotalMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_cross_validation_record_dropped_total",
		Help: "Structured cross-validation compliance records (MAG-2787) dropped because the async write queue was full. Any non-zero value means the Seq sequence in the log stream has a gap.",
	}, []string{"spec", "apiInterface"}))

	// =========================================================================
	// Incident group metrics
	// =========================================================================
	incidentProviderLabels := []string{"spec", "apiInterface", "provider_address", "method"}
	incidentMethodLabels := []string{"spec", "apiInterface", "method"}

	m.incidentNodeErrorsTotalMetric = registerAliased(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_node_errors_total",
		Help: "Total node errors received from RPC endpoints by the smart router.",
	}, incidentProviderLabels), PanicOnRegisterFailure, AliasEndpointID)
	m.providerRefusalsTotalMetric = registerAliased(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_provider_refusals_total",
		Help: "Replies in which a provider refused the router itself (HTTP 401, 402 or 403: its key, plan or address), by provider and status. Reads and writes alike; the alert that a key is dead reads it.",
	}, []string{"spec", "apiInterface", "provider_address", "status"}), PanicOnRegisterFailure, AliasEndpointID)
	// The refusal path's counter and episode gauge, under the rulebook's names and labels (Part I
	// R-I, Metric; MAG-6269). provider is the provider's configured name, with endpoint_id beside it
	// as every per-provider family carries; url is the node url's fingerprint (URLFingerprint).
	m.providerAccessRefusedTotal = registerAliased(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_provider_access_refused_total",
		Help: "Replies in which one node url of a provider refused the router itself: HTTP 401, 402 or 403, or gRPC PERMISSION_DENIED (7) or UNAUTHENTICATED (16), whatever the body. source is the request that met it: client, poll, probe, boot, reverify or subscription. status is the HTTP status, or the gRPC code. Each opens or joins the provider's refusal episode (smartrouter_provider_refusal_episode).",
	}, []string{"spec", "apiInterface", "provider", "url", "source", "status"}), PanicOnRegisterFailure, AliasProviderEndpointID)
	m.providerRefusalEpisode = registerAliased(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "smartrouter_provider_refusal_episode",
		Help: "1 while a provider's refusal episode is open (state=open), and while one of its probes was refused in that episode (state=escalated). The series exists only while it is true. key_owner is the provider's configured key-owner: magma, customer or unknown. The warning alert reads state=open, the critical one state=escalated.",
	}, []string{"spec", "apiInterface", "provider", "key_owner", "state"}), PanicOnRegisterFailure, AliasProviderEndpointID)
	m.incidentNodeResultsTotalMetric = registerAliased(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_node_results_total",
		Help: "Client reads an RPC endpoint answered with a result rather than a node error. Not counted: a stateful request (a write, broadcast to every provider), the router's own health check, and an attempt that got no answer.",
	}, incidentProviderLabels), PanicOnRegisterFailure, AliasEndpointID)
	m.incidentRetriesTotalMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_retries_total",
		Help: "Total relay retries attempted by the smart router (extra attempts beyond the first).",
	}, incidentMethodLabels))
	m.incidentRetriesSuccessMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_retries_success_total",
		Help: "Retried relay requests on the smart router that ultimately succeeded.",
	}, incidentMethodLabels))
	m.incidentRetriesFailedMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_retries_failed_total",
		Help: "Retried relay requests on the smart router that ultimately failed.",
	}, incidentMethodLabels))
	m.incidentRetryAttemptsHistogram = registerOrReuse(registerer, prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "smartrouter_retry_attempts",
		Help:    "Distribution of how many provider attempts were needed per retried request.",
		Buckets: []float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
	}, incidentMethodLabels))
	m.incidentConsistencyTotalMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_consistency_total",
		Help: "Total relay requests on the smart router that enforced a minimum seen block (consistency).",
	}, incidentMethodLabels))
	m.incidentConsistencySuccessMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_consistency_success_total",
		Help: "Consistency-enforced relay requests on the smart router that succeeded.",
	}, incidentMethodLabels))
	m.incidentConsistencyFailedMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_consistency_failed_total",
		Help: "Consistency-enforced relay requests on the smart router that failed.",
	}, incidentMethodLabels))
	m.incidentHedgeTotalMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_hedge_total",
		Help: "Total relay requests on the smart router that triggered a hedge (batch ticker).",
	}, incidentMethodLabels))
	m.incidentHedgeSuccessMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_hedge_success_total",
		Help: "Hedged relay requests on the smart router that succeeded.",
	}, incidentMethodLabels))
	m.incidentHedgeFailedMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_hedge_failed_total",
		Help: "Hedged relay requests on the smart router that failed.",
	}, incidentMethodLabels))
	m.incidentHedgeAttemptsHistogram = registerOrReuse(registerer, prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "smartrouter_hedge_attempts",
		Help:    "Distribution of how many hedge relays were sent per hedged request.",
		Buckets: []float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
	}, incidentMethodLabels))

	// =========================================================================
	// CSM state-store size gauges (MAG-1762)
	// One gauge per black-box state store that /debug/reset-all promises to
	// clear. Tests scrape these via /metrics to verify the post-condition
	// without firing a probe relay (which could repopulate the same stores).
	// =========================================================================
	csmStateLabels := []string{"spec", "apiInterface"}
	m.csmBlockedProvidersCount = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "smartrouter_csm_blocked_providers",
		Help: "Number of providers currently blocked and receiving no traffic (ConsumerSessionManager.currentlyBlockedProviderAddresses). Non-zero means the chain is degraded. Goes to 0 after /debug/reset-all.",
	}, csmStateLabels))
	m.csmPrevEpochBlockedProviders = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "smartrouter_csm_previous_epoch_blocked_providers",
		Help: "Size of ConsumerSessionManager.previousEpochBlockedProviders (cross-epoch known-bad provider memory, briefly populated at an epoch boundary and cleared once the re-block pass runs). Goes to 0 after /debug/reset-all. This is what smartrouter_csm_blocked_providers reported before the metric was corrected.",
	}, csmStateLabels))
	m.csmProviderBlocked = registerAliased(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "smartrouter_csm_provider_blocked",
		Help: "Whether this specific provider is out of rotation (1=out: blocked by the router, or none of its urls can take a relay right now; 0=at least one url in rotation), in the regular pairing or the backup pool. Companion to the smartrouter_csm_blocked_providers and smartrouter_csm_blocked_backup_providers counts, for identifying WHICH provider went out. Republished in full on every state-size tick, so it converges even when the blocked list is drained wholesale.",
	}, []string{"spec", "apiInterface", "provider_address"}), PanicOnRegisterFailure, AliasEndpointID)
	m.csmBlockedProvidersByReason = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "smartrouter_csm_blocked_providers_by_reason",
		Help: "How many providers are currently blocked, split by WHY (MAG-2599): all-endpoints-disabled, explicit-block-signal, blocked-in-previous-epoch, unspecified. Counts both the regular and the backup pool, so it sums to smartrouter_csm_blocked_providers + smartrouter_csm_blocked_backup_providers. Those two count memberships and this one counts providers, so a provider blocked in both pools is counted twice there and once here. Deliberately carries no provider label — every reason is republished on every state-size tick, including the zeros, which is what keeps the series self-correcting; a provider label would leave the previous reason's series stuck at 1 after a provider is re-blocked for a different reason. Use smartrouter_csm_provider_blocked or /debug/provider-routing for WHICH provider.",
	}, []string{"spec", "apiInterface", "reason"}))
	m.csmBlockedBackupProvidersCount = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "smartrouter_csm_blocked_backup_providers",
		Help: "Size of ConsumerSessionManager.blockedBackupProviders (per-epoch backup-provider failure memory). Goes to 0 after /debug/reset-all.",
	}, csmStateLabels))
	m.csmStickySessionsCount = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "smartrouter_csm_sticky_sessions",
		Help: "Number of live sticky-session affinities tracked by the smart router. Goes to 0 after /debug/reset-all.",
	}, csmStateLabels))
	m.csmStickyClaims = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_csm_sticky_claims_total",
		Help: "Cross-pod sticky-session claim resolutions by outcome. " +
			"local_hit: answered from this pod's confirmed table, no round trip. " +
			"adopted: routed by a live claim read from the registry rather than one held in memory — normally another pod's, the signal that cross-pod stickiness is doing its job, and zero here on a multi-replica fleet means it is wired but never firing; a pod also reads back its own claim after dropping its local copy (see invalidated). " +
			"claimed: this pod's write created the claim, so the sum over a fleet's pods is the number of claims made. " +
			"lost_race: this pod found no live claim and wrote one, but a peer's write landed first, so this pod adopted the peer's claim, whichever upstream it names. " +
			"(A cache server too old to report whether a write created the claim leaves only the upstream names to compare; a peer's claim naming the upstream this pod picked then counts as claimed.) " +
			"confirmed: a claim this pod holds was 5s old, so it was read again and found unchanged. " +
			"moved: the claim's upstream was gone from the config, down or out of rotation, so this pod's write took its place with another upstream; a rise is sessions leaving an upstream that went away. " +
			"no_candidate: this pod had no upstream to offer, which is a pairing problem rather than a registry one. " +
			"invalidated: a request failed because its claim's upstream could not serve here and the claim could not be moved (a cache server too old to move one), or stopped serving while the request was being placed; the local copy was dropped. " +
			"error: the claim could not be established, and the request was failed rather than served off an unverified pin.",
	}, []string{"spec", "apiInterface", "outcome"}))
	m.csmReportedProvidersCount = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "smartrouter_csm_reported_providers",
		Help: "Number of providers currently in the ReportedProviders unresponsiveness register. Goes to 0 after /debug/reset-all.",
	}, csmStateLabels))
	m.endpointServingTier = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "smartrouter_endpoint_serving_tier",
		Help: "Which provider tier an endpoint is serving from: 2=primaries, 1=DEGRADED (backups only), 0=DARK (no healthy providers). Since MAG-2525 a dark chain no longer crash-loops, so this gauge — not pod restarts — is the signal that a chain cannot serve. While a chain is dark, at boot or after the periodic re-verifier demoted its last provider, its providers are retried from ~2s (doubling to a 3m ceiling). Size alert windows for the 3m ceiling.",
	}, csmStateLabels))
	m.routeURLs = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "smartrouter_route_urls",
		Help: "How many distinct node urls, primaries and backups, a route has in each state (MAG-6837). route is <add-on or extension, or ->/<internal path, or ->: -/- is the base route, archive/- the archive one, -/v3 the base collection on /v3. state=in_rotation: requests are sent to the url. state=fallback: a request is sent to it only while no url of the route is in rotation (paused after a rate limit, taken out for a reason rpc_endpoint_url_out_of_rotation names, or held after a check that decided nothing). A url verification refused, or whose provider is out of the pairing, takes no request and is in neither. A url several entries list counts once, in rotation when any of them is. Both states are written every probe cycle for every configured route, 0 included, so in_rotation == 0 finds a route that lost its last url. A ws/wss url is not counted.",
	}, []string{"spec", "apiInterface", "route", "state"}))
	m.specLockEnforced = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "smartrouter_spec_lock_enforced",
		Help: "How many of the chain's apis the router loaded under a rule the spec did not satisfy, as state since boot. rule=stateful: the write methods (eth_sendRawTransaction and its kin on every interface, utils/keeper/write_methods_table.go) the spec cleared or omitted stateful on, which the router relays stateful anyway (MAG-5593). Written at boot for every chain and interface, 0 included, so an alert reads the value rather than increase(): the enforcement happens before the first scrape. Non-zero means the spec is wrong: fix the spec and restart.",
	}, []string{"spec", "apiInterface", "rule"}))
	m.specPolicyFallback = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "smartrouter_spec_policy_fallback",
		Help: "1 while the chain runs on the router's own error rules (reduced coverage) because the boot check refused its spec's errors section or one it imports, or runs on an earlier spec because its file failed in a source (source_file_failed), 0 otherwise, per reason, as state since boot (PRD §5.6, MAG-5847). reason=schema_unknown: the router cannot read the section (an unknown schema_version or key). reason=rule_violation: the section breaks a validator rule (cmd/specvalidate, the validator lava-specs CI is to run as well, lava-specs #229). reason=dependency_invalid: a spec the chain imports, directly or not, has such a section, and its dependants fall back with it. reason=interface_not_bundled: the chain serves an interface its bundled spec does not declare; no check sets it yet, so it reads 0. reason=source_file_failed: the chain's file failed in a --use-static-spec source beside good ones and no later source loaded it, so the chain kept the spec it had before that source, its bundled one or an earlier source's, with the bundled errors section: no section is dropped, but the chain does not run on the spec that source meant to give it (MAG-5601). For the validator's reasons the section is dropped whole: the chain gets none of its spec rows or shapes, and the router's own rules decide. A chain with no errors section, its own or imported, is not reduced coverage and reads 0. A 1 for one of the validator's reasons leaves the chain no policy: its spec rows and shapes are neither counted (smartrouter_spec_error_rows_*) nor, once the switch acts, used (MAG-5606, MAG-5609). Written at boot for every chain, interface and reason, 0 included, so an alert reads the value: the check runs before the first scrape. The log lines \"Chain's errors section failed validation\" and \"Spec files failed beside good ones\" name each finding and failed file. Non-zero means the spec, or the source's file, is wrong: fix it and restart.",
	}, []string{"spec", "apiInterface", "reason"}))
	m.specErrorsSectionDropped = registerAliased(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_spec_errors_section_dropped_total",
		Help: "Chains whose errors section the boot check dropped, or whose file failed in a source (reason=source_file_failed: the chain keeps the bundled section, nothing is dropped; PRD §5.6 counts it here), once per chain and reason per process, whatever the number of interfaces it serves (PRD §5.6, MAG-5847). Reasons as smartrouter_spec_policy_fallback: schema_unknown, rule_violation, dependency_invalid, interface_not_bundled, source_file_failed. Every reason is written at 0 for every chain at boot. The check runs once, before the first scrape, so read the value or smartrouter_spec_policy_fallback rather than increase().",
	}, []string{"chain_id", "reason"}), PanicOnRegisterFailure, AliasSpec)
	m.specWriteRows = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "smartrouter_spec_write_rows",
		Help: "1 where the chain's write rows have shipped and act: the spec error rows stage is all (--spec-error-rows-stage), every spec source the router loaded is pinned (smartrouter_spec_rows_may_act), and the chain's own write_rows names the interface (PRD §2.1, §9; MAG-5609). write_rows is never inherited, so a child of a declaring chain reads 0. The chain's unknown-write alert reads it. Written at boot for every chain and interface, 0 included.",
	}, []string{"spec", "apiInterface"}))
	m.specSourceInfo = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "smartrouter_spec_source_info",
		Help: "1 for each spec source the router loaded at boot, as state since boot (PRD §6, MAG-5601). kind=bundled: a lava-specs folder a deployment mounts at --bundled-spec-dir (the released image carries none), which the router boots on with no --use-static-spec and whose errors sections win over a source's. kind=url: a GitHub or GitLab repository given with --use-static-spec, loaded over the bundle for its api definitions where there is one; kind=folder: a folder or file given the same way. commit: the bundle's SPEC_COMMIT, the commit a repository archive names, or unknown (a folder without SPEC_COMMIT, a repository the listing API served). A source that failed is not named: smartrouter_spec_source_fallback says so, and the bundle is.",
	}, []string{"kind", "source", "commit"}))
	m.specRowsMayAct = registerOrReuse(registerer, prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "smartrouter_spec_rows_may_act",
		Help: "1 when the chains' spec error rows may act at the stage --spec-error-rows-stage names, 0 when they are counted and never used at any stage, as state since boot (PRD §5.4, MAG-5609). 1: every spec source the router loaded is pinned: a github.com/magma-devs/lava-specs URL whose ref is a full commit (tree/<40 or 64 hex>/), or a folder whose SPEC_COMMIT names a commit (a folder mounted at --bundled-spec-dir included). A branch, a tag, an abbreviated commit, another repository (a fork included) and a folder without SPEC_COMMIT are not pinned. The router reads the ref from the URL only: that lava-specs main holds the commit is checked where the deployment pins it. The log line \"Spec source loaded\" names each source with pinned. Written once, before the first scrape.",
	}))
	m.specSourceFallback = registerOrReuse(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "smartrouter_spec_source_fallback",
		Help: "1 while the --use-static-spec sources failed as a whole and the router runs on its bundled specs for every chain, 0 otherwise, per reason, as state since boot (PRD §5.6, MAG-5601). reason=host_unreachable: no answer from the host, a status other than 404, a download cut off partway, or a local path the router may not read. reason=ref_not_found: a 404, or a local path that does not exist. reason=not_archive: what the host served is no archive. reason=no_spec_parsed: nothing in the source parsed. Written at boot for every reason, 0 included, so an alert reads the value. The log line \"Spec source failed\" names the source and the cause. Non-zero means the source is wrong or down: fix it and restart.",
	}, []string{"reason"}))
	m.specSourceFallbackTotal = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_spec_source_fallback_total",
		Help: "Times the --use-static-spec sources failed as a whole and the router fell back to its bundled specs, per reason (PRD §5.6, MAG-5601). Reasons as smartrouter_spec_source_fallback. Every reason is written at 0 at boot. The router loads its specs once, before the first scrape, so read the value or smartrouter_spec_source_fallback rather than increase().",
	}, []string{"reason"}))
	m.providerVerificationFailed = registerAliased(registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "smartrouter_provider_verification_failed",
		Help: "While a configured provider is failing a verification: the unix time in seconds the failure started, labelled with the check it fails. A provider that moves to another check in the same scope and service keeps its start. scope=provider: the provider is out of the pairing (failed at boot, or demoted by the periodic re-verifier), or is in it only through node urls held for checks that decided nothing, each asked only as a route's last url, so it serves no rotation. scope=service: the provider still serves but lost one add-on or extension (service) to that check; service=websocket: it serves no subscriptions, every ws(s) url refused or none configured (check missing-url). scope=url: the provider still serves but one of its node urls was refused, whole (no service) or for one service another url still serves; a refused ws(s) url is service=websocket. scope=none: a check the spec gives severity Warning is failing, and nothing was switched off. severity: Fail when the failure takes an http(s) url or the provider out, PartialFail when it switches off only that service (a ws(s) url carries only the websocket), Warning when it switches off nothing. The series exists only while the failure lasts. check is the spec verification's name, or latest-block, unsupported-addon, connect, config, missing-url, not-run, rate-limited, unknown. A failing provider, service or url is retried from --verification-retry-delay (30s), doubling to --verification-retry-max-delay (15m), and from 2s doubling to 3m while its chain is dark; a Warning check is re-checked on the independent full verification schedule. Not retried: missing-url, and a provider out of the pairing for config, or for unsupported-addon with no other url to retry. Only a config change fixes those, and the router reads its config once, at boot, so their series last until a restart; the full verification pass still re-checks them. Size alert windows for the configured interval and jitter.",
	}, verificationFailureLabels), PanicOnRegisterFailure, AliasProviderEndpointID)
	m.verificationCheckFailures = registerAliased(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_provider_verification_check_failures_total",
		Help: "Failed verification check runs, one per run that failed. Labels as smartrouter_provider_verification_failed: scope=provider when the failure costs the whole provider, scope=service when it costs one add-on or extension (service), scope=url when it costs one node url, scope=none when it costs nothing (severity Warning). A failing provider, service or url is re-run on its retry backoff (30s doubling to 15m, by default) and on each independent full verification pass; a provider out of the pairing for its configuration alone (config, or unsupported-addon with no other url to retry) only on the full pass. A rate-limited run is inconclusive and not counted, nor is a check that decided nothing about the node (a 5xx, a timeout, a transport failure: it holds its url at boot, and a re-verification leaves the url as it was), and a missing websocket url (check missing-url) ran nothing. A url that could not be dialed is counted under check connect, at boot and at each re-verification.",
	}, verificationFailureLabels), PanicOnRegisterFailure, AliasProviderEndpointID)

	// =========================================================================
	// Request group metrics
	// =========================================================================
	routerRequestLabels := []string{"spec", "apiInterface", "provider_address", "method"}

	m.routerRequestsTotal = registerAliased(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_requests_total",
		Help: "Total number of requests on the smart router.",
	}, routerRequestLabels), PanicOnRegisterFailure, AliasEndpointID)
	m.routerRequestsSuccess = registerAliased(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_requests_success_total",
		Help: "Total number of successful requests on the smart router.",
	}, routerRequestLabels), PanicOnRegisterFailure, AliasEndpointID)
	m.routerRequestsFailed = registerAliased(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_requests_failed_total",
		Help: "Total number of failed requests on the smart router.",
	}, routerRequestLabels), PanicOnRegisterFailure, AliasEndpointID)
	m.routerRequestsRead = registerAliased(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_requests_read_total",
		Help: "Total number of read (stateful=0) requests on the smart router.",
	}, routerRequestLabels), PanicOnRegisterFailure, AliasEndpointID)
	m.routerRequestsWrite = registerAliased(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_requests_write_total",
		Help: "Total number of write (stateful=1) requests on the smart router.",
	}, routerRequestLabels), PanicOnRegisterFailure, AliasEndpointID)
	m.routerRequestsDebugTrace = registerAliased(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_requests_debug_trace_total",
		Help: "Total number of debug/trace addon requests on the smart router.",
	}, routerRequestLabels), PanicOnRegisterFailure, AliasEndpointID)
	m.routerRequestsArchive = registerAliased(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_requests_archive_total",
		Help: "Total number of archive requests on the smart router.",
	}, routerRequestLabels), PanicOnRegisterFailure, AliasEndpointID)
	m.routerRequestsBatch = registerAliased(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_requests_batch_total",
		Help: "Total number of batch requests on the smart router.",
	}, routerRequestLabels), PanicOnRegisterFailure, AliasEndpointID)
	m.extensionUnavailableTotal = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_extension_unavailable_total",
		Help: "Requests served without an extension the caller asked for with router-extension, because no node on this router offers it, per extension. Counted once per request per such extension, on the same replies that carry the Router-Extension-Unavailable response header. An extension the router adds on its own (archive for a deep eth_call) is never counted. Non-zero means callers depend on an extension this deployment has no node for.",
	}, []string{"spec", "apiInterface", "extension"}))

	m.batchSize = registerOrReuse(registerer, prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "smartrouter_batch_size",
		Help: "Number of sub-requests per batch request. This carries the magnitude that the collapsed method label intentionally drops. Single-element batches are indistinguishable from single requests at this layer and are not observed.",
		// Batch sizes are small-and-clustered with a long tail; buckets start at 2
		// because a 1-element batch never reaches this histogram.
		Buckets: []float64{2, 3, 5, 10, 25, 50, 100, 250, 500},
	}, []string{"spec", "apiInterface"}))
	m.batchSignatureOverflow = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_batch_signature_overflow_total",
		Help: `Label normalizations that fell into method="batch:other". reason="cap": the spec exhausted its distinct-signature budget. reason="wide": one batch spanned more distinct methods than a signature may name. reason="invalid": the name was not valid UTF-8. Non-zero means per-batch-type breakdowns are lossy — raise the cap or accept the aggregation.`,
	}, []string{"spec", "reason"}))
	m.defaultMethodOverflow = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_default_method_overflow_total",
		Help: `Label normalizations that fell into method="Default-other": the spec exhausted its distinct unmatched-API name budget, or a name was not valid UTF-8. Sustained growth means clients are hitting URLs the spec does not match — concrete IDs in the path mint a new name per request — which usually indicates a spec gap (e.g. a path variant the templates miss).`,
	}, []string{"spec"}))

	// Per-customer request group (MAG-4081). Request-level, unlike smartrouter_requests_*,
	// which count every attempt (retries, hedges, cross-validation) and the router's own
	// tracker traffic. The latency histogram leaves method out: it is the family whose
	// series multiply, and per-customer latency is asked per chain.
	customerRequestLabels := []string{"spec", "apiInterface", "customer", "method"}
	m.customerRequestsTotal = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_customer_requests_total",
		Help: `Client requests, once each with their final outcome, by the caller's customer-id header. customer="DefaultDappID": no header. customer="other": past the per-spec customer cap (see smartrouter_customer_overflow_total). Subscription pushes are not counted; the subscribe request is.`,
	}, customerRequestLabels))
	m.customerRequestsFailed = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_customer_requests_failed_total",
		Help: "Client requests that ended in an error to the client, by the caller's customer-id header. Success rate = 1 - failed / smartrouter_customer_requests_total.",
	}, customerRequestLabels))
	// The per-request outcome counter (Part I R-D, MAG-5250): one increment per client request, by
	// the class of the reply the client got, from R-D's closed list. It sits beside the two families
	// above, which keep their meaning; whether they are retired, kept or dual-written is a release
	// step (R-D).
	m.requestsOutcomeTotal = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_requests_outcome_total",
		Help: `Client requests, once each, by the class of the reply the client got (Part I R-D). outcome="answer": a node's answer, a null or empty one or a cache hit included, and a forwarded not-found reply (not_found="true"). caller_error and over_limit: the caller's own mistake (C2), outside the success rate. cannot_serve, throttled, provider_fault, access_refused, unknown: the node reply's class (C3 other than not found, C4, C5, C6, unrecognised), failures. router:<code>: the router's own reply; router:REQUEST_REFUSED and router:CLIENT_RATE_LIMITED refuse the client's own request and are outside the success rate, the others are failures. write_outcome: the write's Router-Write-Outcome, none on a read. client_gone="true": the client hung up first, outside the success rate. method="unparsed": refused before the method could be read, or a gRPC call the listener's gate refused for a method the spec does not list. Success rate = answer / (answer + failures). Cross-validated, subscribe and unsubscribe requests are not counted here, nor a gRPC subscription the gate refuses; a cross-validated request refused because only the caller's own cross-validation headers make it impossible is counted router:REQUEST_REFUSED, and a WebSocket frame over its connection's rate limit is counted router:CLIENT_RATE_LIMITED, whatever it holds.`,
	}, []string{"spec", "apiInterface", "customer", "method", "outcome", "write_outcome", "write", "not_found", "client_gone"}))
	m.customerEndToEndLatency = registerOrReuse(registerer, prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "smartrouter_customer_end_to_end_latency_milliseconds",
		Help:    "End-to-end latency of successful client requests in milliseconds, by the caller's customer-id header. Use histogram_quantile() for percentiles.",
		Buckets: latencyBuckets,
	}, []string{"spec", "apiInterface", "customer"}))
	m.customerOverflow = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_customer_overflow_total",
		Help: `Label normalizations that fell into customer="other": the spec exhausted its distinct-customer budget, or the customer-id value was too long to be an id. Non-zero means per-customer numbers are lossy for this spec.`,
	}, []string{"spec"}))

	cacheLabels := []string{"spec", "apiInterface", "method", "cache_tier"}
	m.cacheRequestsTotalMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_cache_requests_total",
		Help: "Total number of cache lookup attempts, per cache tier (primary|secondary). Skipped/inactive tiers are not counted.",
	}, cacheLabels))
	m.cacheSuccessTotalMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_cache_success_total",
		Help: "Total number of cache lookups that returned a cached response (hits), per cache tier.",
	}, cacheLabels))
	m.cacheFailedTotalMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_cache_failed_total",
		Help: "Total number of cache lookups that did not produce a cached response, per cache tier, split by outcome (miss = clean not-found, error = transport/server error, or a JSON-RPC/Tendermint entry that is not a usable reply and was refused, timeout = lookup budget exceeded).",
	}, append(append([]string{}, cacheLabels...), "outcome")))
	m.cacheLatencyHistogram = registerOrReuse(registerer, prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "smartrouter_cache_latency_milliseconds",
		Help:    "Distribution of cache lookup latency in milliseconds, per cache tier, observed on every attempted lookup (hits and non-hits).",
		Buckets: latencyBuckets,
	}, cacheLabels))
	cacheWriteLabels := []string{"spec", "apiInterface", "method"}
	m.cacheWriteSkippedTotalMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_cache_write_skipped_total",
		Help: "Replies the router decided not to write to its cache, by reason (docs/METRICS.md#cache lists every value). reason=size, a reply body over --cache-max-entry-bytes, is always counted. The other reasons are counted with --additional-cache-metrics, one per write decision: each reply a provider gave without a relay error, a node error inside a normal reply included, outside cross-validation; a cross-validated request's winner; and each secondary-tier hit copied to the primary. With smartrouter_cache_writes_total it then counts every decision.",
	}, append(append([]string{}, cacheWriteLabels...), "reason")))
	// These families exist only with --additional-cache-metrics: their fields stay nil
	// without it, and their recorders return before they read a label.
	m.additionalCacheMetrics = options.AdditionalCacheMetrics
	if m.additionalCacheMetrics {
		m.cacheWritesTotalMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "smartrouter_cache_writes_total",
			Help: "Replies the router handed to its cache backend for writing, by the kind of key (identity|final_block|recent_block|latest|tag) and the store (finalized|non_finalized), which decides the entry's lifetime, except a block trace by hash, held for two minutes in the non-finalized store. Counted when the write is issued, whatever the backend then answers.",
		}, append(append([]string{}, cacheWriteLabels...), "key", "store")))
		m.cacheLookupBypassedTotalMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "smartrouter_cache_lookup_bypassed_total",
			Help: "Batches of a client request for which a cache tier was active and none was asked, by reason (cross_validation|stateful|node_bound|never_cache|force_refresh|node_steering|cached_error_retry|no_block|key_error). A batch is one attempt to serve the request, counted before a provider is chosen for it, so it may end in no send: the first, each retry and each hedge; a write's broadcast and a cross-validated round are one batch each. smartrouter_cache_requests_total counts none of them.",
		}, append(append([]string{}, cacheWriteLabels...), "reason")))
		m.cacheLookupResultsTotalMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "smartrouter_cache_lookup_results_total",
			Help: "Lookups on the primary cache tier, by the kind of key they used (identity|final_block|recent_block|latest|tag) and what they found (hit|not_found|stale|hash_mismatch|miss|passed_over|unusable|error|timeout). Sums to smartrouter_cache_requests_total{cache_tier=\"primary\"}.",
		}, append(append([]string{}, cacheWriteLabels...), "key", "result")))
		m.cacheMissesInFlightTotalMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "smartrouter_cache_misses_in_flight_total",
			Help: "Client requests that no cache tier served, the primary and then the secondary where one is active, while another such request for the same cache key had not ended on this router. Once per client request.",
		}, cacheWriteLabels))
		m.cacheLookupSpellingsMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "smartrouter_cache_lookup_spellings_total",
			Help: "Lookups on the primary cache tier whose request is written a way another client writes differently, by the spelling it holds (evm_hex_case|jsonrpc_empty_params|rest_query|evm_hex_prefix|evm_hex_leading_zero|jsonrpc_null_params|json_string_escape). A lookup is counted once under each spelling its request holds, and under none when it holds none. Counting changes no key.",
		}, append(append([]string{}, cacheWriteLabels...), "spelling")))
		m.cacheHoldReplayMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "smartrouter_cache_hold_replay_total",
			Help: "Answers about the newest block a provider gave, by what a longer hold would have done with the request: share (" + strings.Join(common.CacheHoldShares, "|") + ") is the hold as a share of the chain's average block time, the value --cache-latest-block-share would have, and result (" + strings.Join(common.CacheHoldResults, "|") + ") says whether the request would still have gone to a provider and, if not, whether the held answer is the one the provider gave. Each answer is counted once under every share. result=asked_on_hit is the other way round: a request the cache answered that would have gone to a provider under the hold. Replayed on this router's own answers alone; nothing is held or served by it.",
		}, append(append([]string{}, cacheWriteLabels...), "share", "result")))
		m.cacheLatestHitAgeMetric = registerOrReuse(registerer, prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "smartrouter_cache_latest_hit_age_milliseconds",
			Help:    "How long before the lookup the entry was written, in milliseconds, for each hit of the primary cache tier on an answer about the newest block. A hit on an entry that does not say when it was written is not observed.",
			Buckets: cacheLatestHitAgeBuckets,
		}, []string{"spec", "apiInterface"}))
	}
	m.inflightMergeTotalMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_inflight_merge_total",
		Help: "Client requests that waited for another request's answer to the same cache key instead of going to a provider at once (--inflight-merge), by where the other request was (layer: " + strings.Join(common.CacheMergeLayers, "|") + ") and how the wait ended (ending: " + strings.Join(common.CacheMergeEndings, "|") + "). Only ending=served was answered without a provider call of its own. Once per client request.",
	}, append(append([]string{}, cacheWriteLabels...), "layer", "ending")))
	m.inflightMergeWaitMetric = registerOrReuse(registerer, prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "smartrouter_inflight_merge_wait_milliseconds",
		Help:    "How long each request counted by smartrouter_inflight_merge_total waited, in milliseconds, by the same layer and ending.",
		Buckets: inflightMergeWaitBuckets,
	}, []string{"spec", "apiInterface", "layer", "ending"}))
	m.inflightMergeNotJoinedMetric = registerOrReuse(registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_inflight_merge_not_joined_total",
		Help: "Client requests that came to the in-flight merge (--inflight-merge) and neither led their cache key nor waited on it, so they went to a provider unmerged, by layer (" + strings.Join(common.CacheMergeLayers, "|") + ") and reason (" + strings.Join(common.CacheMergeNotJoinedReasons, "|") + "). Once per client request.",
	}, append(append([]string{}, cacheWriteLabels...), "layer", "reason")))
	m.inflightMergeClaimMetric = registerOrReuse(registerer, prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "smartrouter_inflight_merge_claim_milliseconds",
		Help:    "How long the call took that takes the in-flight merge's claim on a cache key in the RESP store (--inflight-merge store), in milliseconds, by result (" + strings.Join(common.CacheMergeClaimResults, "|") + "). On the path of each cache miss that is the first for its key on this router. A call the backend's breaker skipped is not observed.",
		Buckets: inflightMergeClaimBuckets,
	}, []string{"spec", "apiInterface", "result"}))
	m.cacheEntryBytesHistogram = registerOrReuse(registerer, prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "smartrouter_cache_entry_bytes",
		Help:    "Body size in bytes of every reply the router hands to its cache backend for writing, before the backend encodes it.",
		Buckets: cacheEntryBytesBuckets,
	}, cacheWriteLabels))

	// Start the HTTP server only when a listen address is configured. An empty
	// address leaves the manager in register-only mode (collectors registered, no
	// socket) — see SmartRouterMetricsManagerOptions.
	if options.NetworkAddress != "" {
		mux := m.metricsMux(registerer, gatherer)

		go func() {
			utils.FormatInfo("prometheus endpoint listening", utils.Attribute{Key: "Listen Address", Value: options.NetworkAddress})
			if err := http.ListenAndServe(options.NetworkAddress, mux); err != nil {
				utils.FormatError("metrics endpoint failed", err, utils.Attribute{Key: "Listen Address", Value: options.NetworkAddress})
			}
		}()
	}

	return m
}

// metricsMux is every route the metrics server answers: the page, gathered from the given registry,
// and the health routes.
func (m *SmartRouterMetricsManager) metricsMux(registerer prometheus.Registerer, gatherer prometheus.Gatherer) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("/metrics", newMetricsPageHandler(registerer, gatherer))
	m.registerHTTPHandlers(mux)
	return mux
}

// registerHTTPHandlers wires the health/readiness routes onto the given mux.
// Split out from the constructor so tests can exercise the handlers against a
// real manager without binding a socket or touching the Prometheus default
// registerer.
func (m *SmartRouterMetricsManager) registerHTTPHandlers(mux *http.ServeMux) {
	// Overall-health / readiness: 200 when at least one chain can serve relays
	// (endpointsHealthChecksOk == 1, maintained by the RelaysMonitorAggregator),
	// else 503.
	overallHealthHandler := func(w http.ResponseWriter, r *http.Request) {
		statusCode := http.StatusOK
		message := "Health status OK"
		if atomic.LoadUint64(&m.endpointsHealthChecksOk) == 0 {
			statusCode = http.StatusServiceUnavailable
			message = "Unhealthy"
		}
		w.WriteHeader(statusCode)
		w.Write([]byte(message))
	}

	mux.HandleFunc("/metrics/overall-health", overallHealthHandler)
	mux.HandleFunc("/metrics/health-overall", overallHealthHandler)

	// Kubernetes liveness probe. Deliberately dumb: a static 200 that only
	// proves the process is up and the mux is serving. No dependency checks —
	// a failing liveness probe restarts the pod, and a restart can't fix
	// "no healthy providers", so provider health belongs in /readyz, not here.
	mux.HandleFunc("/livez", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})

	// Kubernetes readiness probe. Reflects real serving capacity: 200 only when
	// at least one chain can serve relays, else 503 so k8s pulls the pod out of
	// the Service load-balancer without restarting it. Shares the flag with
	// /metrics/health-overall; this is the k8s-idiomatic alias.
	mux.HandleFunc("/readyz", overallHealthHandler)
}

// =============================================================================
// Setter helpers
// =============================================================================

// The setters below share one shape: name a series, then touch one collector. The helpers carry
// the collector's nil guard, so a manager without some collector never panics in a setter. Only a
// test that clears one (TestRecordTrackerRequest_PartialManagerIsSafe) leaves a collector nil:
// NewSmartRouterMetricsManager builds them all, and
// TestMetricsManager_EveryCollectorIsOnTheGivenRegistry fails on one it does not build. The
// setters keep the manager's own guard.

func incCounter(vec *prometheus.CounterVec, labels ...string) {
	if vec != nil {
		vec.WithLabelValues(labels...).Inc()
	}
}

func setGauge(vec *prometheus.GaugeVec, value float64, labels ...string) {
	if vec != nil {
		vec.WithLabelValues(labels...).Set(value)
	}
}

func observeHistogram(vec *prometheus.HistogramVec, value float64, labels ...string) {
	if vec != nil {
		vec.WithLabelValues(labels...).Observe(value)
	}
}

// incOutcome counts one event on total and on success or failed.
func incOutcome(total, success, failed *prometheus.CounterVec, ok bool, labels ...string) {
	incCounter(total, labels...)
	if ok {
		incCounter(success, labels...)
	} else {
		incCounter(failed, labels...)
	}
}

func addGauge(vec *prometheus.GaugeVec, delta float64, labels ...string) {
	if vec != nil {
		vec.WithLabelValues(labels...).Add(delta)
	}
}

// boolGauge is a gauge's value for a yes/no state: 1 or 0.
func boolGauge(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

// incForEveryProvider counts one event on vec for every provider configured with endpointID, on
// the {spec, apiInterface, endpoint_id, values...} series: values are vec's labels after those three.
func (m *SmartRouterMetricsManager) incForEveryProvider(vec *prometheus.CounterVec, spec, apiInterface, endpointID string, values ...string) {
	if vec == nil {
		return
	}
	for _, providerName := range m.resolveProviderNames(endpointID) {
		incCounter(vec, append([]string{spec, apiInterface, providerName}, values...)...)
	}
}

// =============================================================================
// Endpoint-scoped metric setters
// =============================================================================

// SetEndpointOverallHealthBreakdown sets the aggregate health for a spec/apiInterface across endpoints
func (m *SmartRouterMetricsManager) SetEndpointOverallHealthBreakdown(spec, apiInterface string, healthy bool) {
	if m == nil {
		return
	}
	setGauge(m.endpointOverallHealthBreakdown, boolGauge(healthy), spec, apiInterface)
}

// SetEndpointLatestBlock sets the latest block known by an RPC endpoint.
// When endpointID is a URL shared by multiple providers (typical for backup-primary pairs
// with identical node-urls), emits the metric once per provider so every dashboard row
// sees the update — not just the last-registered one.
func (m *SmartRouterMetricsManager) SetEndpointLatestBlock(spec, apiInterface, endpointID string, block int64) {
	if m == nil {
		return
	}
	for _, providerName := range m.resolveProviderNames(endpointID) {
		setGauge(m.endpointLatestBlock, float64(block), spec, apiInterface, providerName)
	}
}

// URLFingerprint is the url label of the per-url series: the first 8 hex digits of the node url's
// sha256, and nothing of the url itself. A node url can hold an api key in any part of it, so no
// part of it is exported. /debug/endpoint-state shows it beside each endpoint, on a router run
// with its debug server.
func URLFingerprint(rawURL string) string {
	return common.URLFingerprint(rawURL)
}

// NodeLogName names a node url in a log line: its provider's name and its fingerprint
// (URLFingerprint), as "node-a/7b58e34d", or the fingerprint alone when name is empty. It holds
// nothing of the url itself, and the fingerprint joins the line to the url's per-url series.
func NodeLogName(name, rawURL string) string {
	if name == "" {
		return URLFingerprint(rawURL)
	}
	return name + "/" + URLFingerprint(rawURL)
}

// NodeText is text with the node at rawURL named as NodeError names it in an error's text.
func NodeText(text, name, rawURL string) string {
	if name == "" {
		name = URLFingerprint(rawURL)
	}
	return common.RedactNodeAddressAs(text, rawURL, name)
}

// NodeError is err with the node at rawURL named in its text as relay_end names an upstream: the
// url's host as its provider's name, or as the url's fingerprint when name is empty, and an IP
// address as [address] (common.WithNodeAddressAs). errors.Is and errors.As still reach err.
func NodeError(err error, name, rawURL string) error {
	if name == "" {
		name = URLFingerprint(rawURL)
	}
	return common.WithNodeAddressAs(err, rawURL, name)
}

// RegisterEndpointInternalPath records the spec path a registered url serves ("/v2", or "" for
// the root), for the internal_path label of the per-url series. TON's /v2 and /v3 urls share a
// host, so the fingerprint alone does not tell an operator which of them an alert is about.
func (m *SmartRouterMetricsManager) RegisterEndpointInternalPath(endpointID, internalPath string) {
	if m == nil {
		return
	}
	m.lock.Lock()
	defer m.lock.Unlock()
	if m.urlInternalPaths == nil {
		m.urlInternalPaths = make(map[string]string)
	}
	m.urlInternalPaths[endpointID] = internalPath
}

// SetEndpointURLLatestBlock records the head one url answered with on rpc_endpoint_url_latest_block,
// for every provider configured with the url, and moves the url's answered-until time to
// answerTimeout from now (DefaultURLAnswerTimeout if answerTimeout is not positive). The server
// passes max(DefaultURLAnswerTimeout, 6 x its trackers' poll interval): up to 4 polls the traffic
// gate skips, the poll after them, and one interval for that poll's answer. So a url that answers
// every poll never reads as down between two answers, as long as the tip store accepts what it
// answers: a poll answering below a still-fresh higher tip (a peer pod's, or a relay's read at a
// fresher commitment) moves nothing. Every answered poll the tip store accepts calls it, a
// repeat of the same block included, so a url that keeps answering with one block stands still on
// its series while its answered-until time keeps moving: that is stuck. A url that stops answering
// stands still on both: that is down.
//
// Only a registered url gets a series: an unregistered one would name itself as its provider, and
// a url, even redacted, is not safe to export.
func (m *SmartRouterMetricsManager) SetEndpointURLLatestBlock(spec, apiInterface, endpointURL string, block int64, answerTimeout time.Duration) {
	if m == nil || m.endpointURLLatestBlock == nil || block <= 0 {
		return
	}
	answeredUntil := answeredUntilFrom(time.Now(), answerTimeout)
	m.lock.RLock()
	defer m.lock.RUnlock()
	for _, providerName := range m.urlToProviderNames[endpointURL] {
		m.setURLLatestBlockLocked(spec, apiInterface, providerName, endpointURL, block, answeredUntil)
	}
}

// SetProviderURLLatestBlock is SetEndpointURLLatestBlock for a caller that knows which provider the
// url belongs to: the relay-harvest path, which reports the provider it relayed to. Only that
// provider's series moves.
func (m *SmartRouterMetricsManager) SetProviderURLLatestBlock(spec, apiInterface, providerName, endpointURL string, block int64, answerTimeout time.Duration) {
	if m == nil || m.endpointURLLatestBlock == nil || block <= 0 {
		return
	}
	answeredUntil := answeredUntilFrom(time.Now(), answerTimeout)
	m.lock.RLock()
	defer m.lock.RUnlock()
	if _, registered := m.urlToProviderNames[endpointURL]; !registered {
		return
	}
	m.setURLLatestBlockLocked(spec, apiInterface, providerName, endpointURL, block, answeredUntil)
}

// SetEndpointURLBlockTracking records on rpc_endpoint_url_block_tracking whether a url's head is
// tracked, for every provider configured with the url. A reader of the per-url series cannot
// otherwise tell a url that has no head by design (MAG-5349) from one whose polls went missing:
// both show no block and no poll outcome. Only a registered url gets a series, as for the other
// per-url series; ForgetEndpointURLLatestBlock deletes it with them.
func (m *SmartRouterMetricsManager) SetEndpointURLBlockTracking(spec, apiInterface, endpointURL string, tracked bool) {
	if m == nil || m.endpointURLBlockTracking == nil {
		return
	}
	value := 0.0
	if tracked {
		value = 1
	}
	m.lock.RLock()
	defer m.lock.RUnlock()
	for _, providerName := range m.urlToProviderNames[endpointURL] {
		m.endpointURLBlockTracking.WithLabelValues(m.urlSeriesLabelValuesLocked(spec, apiInterface, providerName, endpointURL)...).Set(value)
	}
}

// answeredUntilFrom is the answered-until time of an answer at now.
func answeredUntilFrom(now time.Time, answerTimeout time.Duration) time.Time {
	if answerTimeout <= 0 {
		answerTimeout = DefaultURLAnswerTimeout
	}
	return now.Add(answerTimeout)
}

// setURLLatestBlockLocked writes one url series and its answered-until time. The caller holds lock,
// for reading.
func (m *SmartRouterMetricsManager) setURLLatestBlockLocked(spec, apiInterface, providerName, endpointURL string, block int64, answeredUntil time.Time) {
	values := m.urlSeriesLabelValuesLocked(spec, apiInterface, providerName, endpointURL)
	m.endpointURLLatestBlock.WithLabelValues(values...).Set(float64(block))
	if m.endpointURLAnsweredUntil != nil {
		m.endpointURLAnsweredUntil.WithLabelValues(values...).Set(float64(answeredUntil.Unix()))
	}
}

// AddEndpointURLRelayServiced counts a relay one url of a provider answered (a node error included), so a page
// about that url can ask whether customers' requests reach it, not just its provider.
func (m *SmartRouterMetricsManager) AddEndpointURLRelayServiced(spec, apiInterface, providerName, endpointURL string) {
	if m == nil || m.endpointURLRelaysServiced == nil {
		return
	}
	m.lock.RLock()
	defer m.lock.RUnlock()
	if _, registered := m.urlToProviderNames[endpointURL]; !registered {
		return
	}
	m.endpointURLRelaysServiced.WithLabelValues(m.urlSeriesLabelValuesLocked(spec, apiInterface, providerName, endpointURL)...).Inc()
}

// URLOutOfRotation is what one node url of a provider reports to PublishURLsOutOfRotation for one
// probe cycle: the reasons it is out of rotation for right now, and how many times it went from in
// rotation to out since the cycle before, under the reason that took it out.
type URLOutOfRotation struct {
	Provider string
	URL      string
	Reasons  []string
	WentOut  map[string]uint64
}

// PublishURLsOutOfRotation publishes, for one chain and interface, why each node url is out of
// rotation (MAG-5244). urls is every url the caller looked at this cycle, in or out. For each one
// it sets rpc_endpoint_url_out_of_rotation to 1 under every reason that holds, and adds the new
// times it left rotation to rpc_endpoint_url_out_of_rotation_exits_total. The url's counter series
// for each of exitReasons is created at 0 first, so its first exit is an increase Prometheus sees:
// a series born at 1 reads its first sample as its start, and increase() and rate() miss that exit.
// Then it deletes every gauge
// series it published for this chain and interface on an earlier cycle that no longer holds: a
// url that came back, and also a url that is no longer listed at all (its provider left the
// pairing), which would otherwise stay at 1 for ever.
//
// Only series that cleared are deleted, never all of them first, so a scrape between two cycles
// never reads a gap for a url that is still out. The counter is never deleted here; it goes with
// the url's other series in ForgetEndpointURLLatestBlock.
//
// Only a registered url gets a series, as for the other per-url metrics.
func (m *SmartRouterMetricsManager) PublishURLsOutOfRotation(spec, apiInterface string, urls []URLOutOfRotation, exitReasons []string) {
	if m == nil || m.endpointURLOutOfRotation == nil {
		return
	}
	m.lock.Lock()
	defer m.lock.Unlock()
	scope := spec + "|" + apiInterface
	// Keyed by the joined label values. The separator cannot appear in a label value here: a
	// provider name, a hex fingerprint, a spec path and a reason constant.
	now := make(map[string][]string)
	for _, u := range urls {
		if _, registered := m.urlToProviderNames[u.URL]; !registered {
			continue
		}
		base := m.urlSeriesLabelValuesLocked(spec, apiInterface, u.Provider, u.URL)
		for _, reason := range u.Reasons {
			values := append(slices.Clone(base), reason)
			m.endpointURLOutOfRotation.WithLabelValues(values...).Set(1)
			now[strings.Join(values, "\x00")] = values
		}
		if m.endpointURLOutOfRotationExits != nil {
			for _, reason := range exitReasons {
				m.endpointURLOutOfRotationExits.WithLabelValues(append(slices.Clone(base), reason)...)
			}
			for reason, n := range u.WentOut {
				if n > 0 {
					m.endpointURLOutOfRotationExits.WithLabelValues(append(slices.Clone(base), reason)...).Add(float64(n))
				}
			}
		}
	}
	for key, values := range m.urlsOutOfRotation[scope] {
		if _, still := now[key]; !still {
			m.endpointURLOutOfRotation.DeleteLabelValues(values...)
		}
	}
	if m.urlsOutOfRotation == nil {
		m.urlsOutOfRotation = make(map[string]map[string][]string)
	}
	m.urlsOutOfRotation[scope] = now
}

// ForgetEndpointURLLatestBlock deletes a url's per-url series for every provider configured with
// it. The caller is a removed tracker: a series left behind would stand still forever, which is
// what the stuck-provider alerts fire on.
func (m *SmartRouterMetricsManager) ForgetEndpointURLLatestBlock(spec, apiInterface, endpointURL string) {
	if m == nil || m.endpointURLLatestBlock == nil {
		return
	}
	m.lock.Lock()
	defer m.lock.Unlock()
	for _, providerName := range m.urlToProviderNames[endpointURL] {
		values := m.urlSeriesLabelValuesLocked(spec, apiInterface, providerName, endpointURL)
		m.endpointURLLatestBlock.DeleteLabelValues(values...)
		if m.endpointURLAnsweredUntil != nil {
			m.endpointURLAnsweredUntil.DeleteLabelValues(values...)
		}
		if m.endpointURLRelaysServiced != nil {
			m.endpointURLRelaysServiced.DeleteLabelValues(values...)
		}
		if m.endpointURLBlockTracking != nil {
			m.endpointURLBlockTracking.DeleteLabelValues(values...)
		}
		// The out-of-rotation series carry one more label, the reason, so they are matched by
		// the url's own labels. The gauge is also cleared by the next PublishURLsOutOfRotation;
		// the counter only here.
		byURL := prometheus.Labels{"spec": values[0], "apiInterface": values[1], "endpoint_id": values[2], "url": values[3], "internal_path": values[4]}
		if m.endpointURLOutOfRotation != nil {
			m.endpointURLOutOfRotation.DeletePartialMatch(byURL)
		}
		if m.endpointURLOutOfRotationExits != nil {
			m.endpointURLOutOfRotationExits.DeletePartialMatch(byURL)
		}
	}
}

// urlSeriesLabelValuesLocked names one url's per-url series: its label values in urlLabels
// order (spec, apiInterface, endpoint_id, url, internal_path). They are passed positionally,
// so this order and urlLabels must change together; TestPositionalLabels_EveryWrappedMetric
// fails if they drift. The caller holds lock.
func (m *SmartRouterMetricsManager) urlSeriesLabelValuesLocked(spec, apiInterface, providerName, endpointURL string) []string {
	fingerprint, ok := m.urlFingerprints[endpointURL]
	if !ok {
		fingerprint = URLFingerprint(endpointURL)
	}
	return []string{spec, apiInterface, providerName, fingerprint, m.urlInternalPaths[endpointURL]}
}

// AddEndpointRelayServiced increments the relay counter for an endpoint and function
func (m *SmartRouterMetricsManager) AddEndpointRelayServiced(spec, apiInterface, endpointID, function string) {
	if m == nil {
		return
	}
	incCounter(m.endpointTotalRelaysServiced, spec, apiInterface, endpointID, m.normalizeMethodLabelFor(spec, apiInterface, function))
}

// AddEndpointRelayCancelled increments the cancelled counter for an endpoint and function.
// Cancelled means WE stopped the relay — a relay-race loser or a client disconnect — so it
// is deliberately not an error (MAG-2648).
func (m *SmartRouterMetricsManager) AddEndpointRelayCancelled(spec, apiInterface, endpointID, function string) {
	if m == nil {
		return
	}
	incCounter(m.endpointTotalCancelled, spec, apiInterface, endpointID, m.normalizeMethodLabelFor(spec, apiInterface, function))
}

// AddEndpointRelayErrored increments the error counter for an endpoint and function
func (m *SmartRouterMetricsManager) AddEndpointRelayErrored(spec, apiInterface, endpointID, function string) {
	if m == nil {
		return
	}
	incCounter(m.endpointTotalErrored, spec, apiInterface, endpointID, m.normalizeMethodLabelFor(spec, apiInterface, function))
}

// SetEndpointEndToEndLatency observes a latency sample for an endpoint and function
func (m *SmartRouterMetricsManager) SetEndpointEndToEndLatency(spec, apiInterface, endpointID, function string, latencyMs float64) {
	if m == nil {
		return
	}
	observeHistogram(m.endpointEndToEndLatency, latencyMs, spec, apiInterface, endpointID, m.normalizeMethodLabelFor(spec, apiInterface, function))
}

// AddEndpointInFlightRequest increments the in-flight counter for an endpoint and function
func (m *SmartRouterMetricsManager) AddEndpointInFlightRequest(spec, apiInterface, endpointID, function string) {
	if m == nil {
		return
	}
	addGauge(m.endpointInFlight, 1, spec, apiInterface, endpointID, m.normalizeMethodLabelFor(spec, apiInterface, function))
}

// SubEndpointInFlightRequest decrements the in-flight counter for an endpoint and function
func (m *SmartRouterMetricsManager) SubEndpointInFlightRequest(spec, apiInterface, endpointID, function string) {
	if m == nil {
		return
	}
	addGauge(m.endpointInFlight, -1, spec, apiInterface, endpointID, m.normalizeMethodLabelFor(spec, apiInterface, function))
}

// AddEndpointFetchLatestFail increments the failed latest-block fetch counter
func (m *SmartRouterMetricsManager) AddEndpointFetchLatestFail(spec, apiInterface, endpointID string) {
	if m == nil {
		return
	}
	incCounter(m.endpointFetchLatestFails, spec, apiInterface, endpointID)
}

// AddEndpointFetchBlockFail increments the failed specific-block fetch counter
func (m *SmartRouterMetricsManager) AddEndpointFetchBlockFail(spec, apiInterface, endpointID string) {
	if m == nil {
		return
	}
	incCounter(m.endpointFetchBlockFails, spec, apiInterface, endpointID)
}

// AddEndpointFetchLatestSuccess increments the successful latest-block fetch counter
func (m *SmartRouterMetricsManager) AddEndpointFetchLatestSuccess(spec, apiInterface, endpointID string) {
	if m == nil {
		return
	}
	incCounter(m.endpointFetchLatestSuccess, spec, apiInterface, endpointID)
}

// AddEndpointFetchBlockSuccess increments the successful specific-block fetch counter
func (m *SmartRouterMetricsManager) AddEndpointFetchBlockSuccess(spec, apiInterface, endpointID string) {
	if m == nil {
		return
	}
	incCounter(m.endpointFetchBlockSuccess, spec, apiInterface, endpointID)
}

// =============================================================================
// Router-scoped metric setters
// =============================================================================

// SetRouterLatestBlock sets the latest block known by the smart router for a chain/interface
func (m *SmartRouterMetricsManager) SetRouterLatestBlock(spec, apiInterface string, block int64) {
	if m == nil {
		return
	}
	setGauge(m.routerLatestBlock, float64(block), spec, apiInterface)
}

// RecordRouterLatestBlockRegression counts ONE downward move of the router's latest block for a
// chain/interface (MAG-4153). reason is a chainstate.RegressionReason* value.
func (m *SmartRouterMetricsManager) RecordRouterLatestBlockRegression(spec, apiInterface, reason string) {
	if m == nil {
		return
	}
	incCounter(m.routerLatestBlockRegressions, spec, apiInterface, reason)
}

// SetChainIdle publishes a chain/interface's idle-mode state: 1 while it has served no client
// relay for the idle window and its tracker polls are paused, 0 once a client relay wakes it.
// Written by the probe loop every cycle (current state, not transitions), never on the relay hot path.
func (m *SmartRouterMetricsManager) SetChainIdle(spec, apiInterface string, idle bool) {
	if m == nil {
		return
	}
	setGauge(m.routerChainIdle, boolGauge(idle), spec, apiInterface)
}

// =============================================================================
// Health check methods
// =============================================================================

// UpdateOverallHealthStatus updates the overall health check status for the smart router
func (m *SmartRouterMetricsManager) UpdateOverallHealthStatus(healthy bool) {
	if m == nil {
		return
	}
	value := uint64(0)
	gaugeValue := 0.0
	if healthy {
		value = 1
		gaugeValue = 1.0
	}
	atomic.StoreUint64(&m.endpointsHealthChecksOk, value)
	m.routerOverallHealth.Set(gaugeValue)
}

// IsHealthy returns true if the smart router is healthy
func (m *SmartRouterMetricsManager) IsHealthy() bool {
	if m == nil {
		return true
	}
	return atomic.LoadUint64(&m.endpointsHealthChecksOk) == 1
}

// =============================================================================
// Endpoint registration and management
// =============================================================================

// RegisterEndpoint registers an endpoint with the metrics manager.
// endpointID is the raw URL (used internally for URL→name resolution via the chain tracker callbacks).
// providerName is used as endpoint_id in all Prometheus metrics.
func (m *SmartRouterMetricsManager) RegisterEndpoint(spec, apiInterface, endpointID, providerName string) {
	if m == nil {
		return
	}

	m.lock.Lock()
	// Append with dedup: multiple providers can share a URL, and the same (URL, provider)
	// pair can be registered more than once (e.g. a provider with duplicate node-urls).
	if existing := m.urlToProviderNames[endpointID]; !slices.Contains(existing, providerName) {
		m.urlToProviderNames[endpointID] = append(existing, providerName)
	}
	if _, ok := m.urlFingerprints[endpointID]; !ok {
		if m.urlFingerprints == nil {
			m.urlFingerprints = make(map[string]string)
		}
		m.urlFingerprints[endpointID] = URLFingerprint(endpointID)
	}
	m.lock.Unlock()
}

// resolveProviderNames returns every provider name configured for a given endpoint URL.
// URL-keyed metric emissions must iterate this slice so that every provider on a shared
// URL gets the same metric update. Falls back to `[urlOrName]` when the input is already
// a provider name or is otherwise unknown, preserving backward-compatible single-name
// semantics for callers that pass a provider name directly.
func (m *SmartRouterMetricsManager) resolveProviderNames(urlOrName string) []string {
	m.lock.RLock()
	defer m.lock.RUnlock()
	if names, ok := m.urlToProviderNames[urlOrName]; ok && len(names) > 0 {
		return slices.Clone(names)
	}
	// Unregistered input is either a provider name (passed straight through by
	// callers that already resolved it) or a url that never reached
	// RegisterEndpoint. RedactIfURL leaves the name alone — a provider address is not
	// a url — and keeps a node-url's api key out of a scraped, retained label.
	return []string{utils.RedactIfURL(urlOrName)}
}

// resolveProviderName returns the first provider name configured for a given endpoint URL,
// or the input if no mapping exists. Use this only for callers that do not emit per-provider
// metrics (e.g. relay hot path which already passes the provider name directly). For URL-keyed
// metric emissions, use resolveProviderNames and iterate.
func (m *SmartRouterMetricsManager) resolveProviderName(urlOrName string) string {
	names := m.resolveProviderNames(urlOrName)
	return names[0]
}

// =============================================================================
// Convenience methods for recording relay results
// =============================================================================

// recordRelayOutcome counts one completed relay on both relay-counter families: the router's
// smartrouter_total_relays_serviced / smartrouter_total_errored and the endpoint's
// rpc_endpoint_total_* twins, the latter labelled with endpointID as given. A success also
// observes the endpoint's latency.
// Note: router end-to-end latency is NOT recorded here — it is recorded separately
// via RecordRouterEndToEndLatency from SendParsedRelay, which captures the full
// request duration including provider selection overhead, not just the network hop.
func (m *SmartRouterMetricsManager) recordRelayOutcome(spec, apiInterface, endpointID, function string, success bool, latencyMs float64) {
	function = m.normalizeMethodLabelFor(spec, apiInterface, function)
	if !success {
		incCounter(m.routerTotalErrored, spec, apiInterface, function)
		m.AddEndpointRelayErrored(spec, apiInterface, endpointID, function)
		return
	}
	incCounter(m.routerTotalRelaysServiced, spec, apiInterface, function)
	m.AddEndpointRelayServiced(spec, apiInterface, endpointID, function)
	m.SetEndpointEndToEndLatency(spec, apiInterface, endpointID, function, latencyMs)
}

// RecordRouterEndToEndLatency records the full end-to-end latency for the router,
// measured from when SendParsedRelay started to when the result was returned.
// This captures the true client-visible latency including provider selection overhead.
func (m *SmartRouterMetricsManager) RecordRouterEndToEndLatency(spec, apiInterface, function string, latencyMs float64) {
	if m == nil {
		return
	}
	observeHistogram(m.routerEndToEndLatency, latencyMs, spec, apiInterface, m.normalizeMethodLabelFor(spec, apiInterface, function))
}

// =============================================================================
// Methods for direct RPC relay tracking
// These are called from rpcsmartrouter_server.go during relay processing
// =============================================================================

// What served a client request's reply: the served_from label of smartrouter_own_latency_milliseconds.
const (
	ServedFromProvider = "provider"
	ServedFromCache    = "cache"
	// Another request's answer to the same cache key, which this request waited for (--inflight-merge).
	ServedFromMerged = "merged"
	ServedFromNone   = "none"
)

// RecordOwnLatency observes the router's own part of one client request's time.
func (m *SmartRouterMetricsManager) RecordOwnLatency(spec, apiInterface, servedFrom string, own time.Duration) {
	if m == nil {
		return
	}
	observeHistogram(m.routerOwnLatency, milliseconds(max(own, 0)), spec, apiInterface, servedFrom)
}

// RecordServedLag observes how many blocks behind the router's chain head the reply endpointID
// served to one client request for the chain's latest block was. A reply ahead of the head is 0.
func (m *SmartRouterMetricsManager) RecordServedLag(spec, apiInterface, endpointID string, blocks int64) {
	if m == nil {
		return
	}
	observeHistogram(m.servedLag, float64(max(blocks, 0)), spec, apiInterface, endpointID)
}

// RecordRequestSize records how large one client request's body is, and its reply's. A negative
// replyBytes is a request no reply was served for.
func (m *SmartRouterMetricsManager) RecordRequestSize(spec, apiInterface, method string, requestBytes, replyBytes int) {
	if m == nil {
		return
	}
	method = m.normalizeMethodLabelFor(spec, apiInterface, method)
	observeHistogram(m.requestSize, float64(requestBytes), spec, apiInterface)
	m.requestBytes.WithLabelValues(spec, apiInterface, method).Add(float64(requestBytes))
	if replyBytes < 0 {
		return
	}
	observeHistogram(m.replySize, float64(replyBytes), spec, apiInterface)
	m.replyBytes.WithLabelValues(spec, apiInterface, method).Add(float64(replyBytes))
}

// RecordDirectRelayStart records the start of an in-flight request
func (m *SmartRouterMetricsManager) RecordDirectRelayStart(spec, apiInterface, endpointID, function string) {
	if m == nil {
		return
	}
	m.AddEndpointInFlightRequest(spec, apiInterface, endpointID, function)
}

// RelayOutcome is how a direct relay ended. It is three-valued rather than a success
// bool because "cancelled" is neither (MAG-2648): the router aborted the relay itself —
// a relay-race loser on a stateful broadcast, or a client that hung up — so the endpoint
// neither served nor failed it, and must not be scored either way.
type RelayOutcome int

const (
	RelayOutcomeSuccess RelayOutcome = iota
	RelayOutcomeError
	// RelayOutcomeCancelled: we stopped it. Records the in-flight decrement and the
	// cancelled counter, and nothing else.
	RelayOutcomeCancelled
)

// RecordDirectRelayEnd records the end of an in-flight request and updates metrics.
// relay carries the request classification (IsWrite/IsArchive/IsDebugTrace/IsBatch)
// that the call site should populate on the shared RelayMetrics before calling here.
//
// Every outcome — including cancelled — MUST reach the in-flight decrement below, which
// pairs the increment from RecordDirectRelayStart. Returning early for cancelled relays
// would leak rpc_endpoint_requests_in_flight upward forever, one per race loser.
func (m *SmartRouterMetricsManager) RecordDirectRelayEnd(spec, apiInterface, endpointID, function string, latencyMs float64, outcome RelayOutcome, relay *RelayMetrics) {
	if m == nil {
		return
	}
	// Observe the batch's element count BEFORE collapsing the label, and do it only
	// here: this is the single once-per-completed-relay entry point, so the other
	// recorders normalize without observing and a batch is counted exactly once.
	// A cancelled relay never completed, so it is not observed.
	if outcome != RelayOutcomeCancelled {
		m.observeBatchSizeFor(spec, apiInterface, function)
	}
	function = m.normalizeMethodLabelFor(spec, apiInterface, function)

	m.SubEndpointInFlightRequest(spec, apiInterface, endpointID, function)

	// A cancelled relay stops here: the in-flight gauge is balanced and the cancellation
	// is counted, but no latency is observed (the relay never finished, so the number is
	// meaningless) and none of the router request-group counters move — that keeps
	// requests_total == requests_success + requests_failed a true invariant.
	if outcome == RelayOutcomeCancelled {
		m.AddEndpointRelayCancelled(spec, apiInterface, endpointID, function)
		return
	}

	success := outcome == RelayOutcomeSuccess
	m.recordRelayOutcome(spec, apiInterface, endpointID, function, success, latencyMs)
	m.incRequestGroup(success, relay, spec, apiInterface, m.resolveProviderName(endpointID), function)
}

// incRequestGroup counts one request on the smartrouter_requests_* group: the total, success or
// failed, then the request's class from relay — batch, or read or write plus debug/trace and archive.
func (m *SmartRouterMetricsManager) incRequestGroup(success bool, relay *RelayMetrics, labels ...string) {
	incOutcome(m.routerRequestsTotal, m.routerRequestsSuccess, m.routerRequestsFailed, success, labels...)
	if relay != nil && relay.IsBatch {
		incCounter(m.routerRequestsBatch, labels...)
		return
	}
	if relay != nil && relay.IsWrite {
		incCounter(m.routerRequestsWrite, labels...)
	} else {
		incCounter(m.routerRequestsRead, labels...)
	}
	if relay != nil && relay.IsDebugTrace {
		incCounter(m.routerRequestsDebugTrace, labels...)
	}
	if relay != nil && relay.IsArchive {
		incCounter(m.routerRequestsArchive, labels...)
	}
}

// RecordCacheHitRequest records a request served from the router's in-process cache
// in the router-level request-group counters. Cache hits are always successful so only
// the success counter is incremented (alongside total). The provider_address label is
// set to "Cached" so dashboards can distinguish cache traffic from endpoint traffic.
func (m *SmartRouterMetricsManager) RecordCacheHitRequest(spec, apiInterface, function string, relay *RelayMetrics) {
	if m == nil {
		return
	}
	// Cache hits bypass RecordDirectRelayEnd entirely, so this path observes the batch
	// size itself — otherwise cached batch traffic would be missing from the histogram.
	m.observeBatchSizeFor(spec, apiInterface, function)
	function = m.normalizeMethodLabelFor(spec, apiInterface, function)

	m.incRequestGroup(true, relay, spec, apiInterface, "Cached", function)
}

// RecordBlockFetch records block fetch operations (for chain tracker/state poller).
// Fans out across every provider sharing the URL so the fetch counters reflect the real
// upstream success/failure rate for all of them — not just the last-registered name.
func (m *SmartRouterMetricsManager) RecordBlockFetch(spec, apiInterface, endpointID string, isLatest bool, success bool) {
	if m == nil {
		return
	}

	for _, providerName := range m.resolveProviderNames(endpointID) {
		if isLatest {
			if success {
				m.AddEndpointFetchLatestSuccess(spec, apiInterface, providerName)
			} else {
				m.AddEndpointFetchLatestFail(spec, apiInterface, providerName)
			}
		} else {
			if success {
				m.AddEndpointFetchBlockSuccess(spec, apiInterface, providerName)
			} else {
				m.AddEndpointFetchBlockFail(spec, apiInterface, providerName)
			}
		}
	}
}

// TrackerRequestKind values for RecordTrackerRequest. Deliberately a closed set of two —
// this is a Prometheus label, so it must never carry a raw method name.
const (
	// TrackerRequestKindLatestBlock — the "what is your latest block?" poll
	// (eth_blockNumber, getLatestBlockhash, ...). Sent on every non-gated poll tick.
	TrackerRequestKindLatestBlock = "latest_block"

	// TrackerRequestKindBlockHash — a block-hash fetch (eth_getBlockByNumber, getBlock).
	// Only fork detection asks for these, so this series is zero when it is off.
	TrackerRequestKindBlockHash = "block_hash"
)

// AddEndpointTrackerRequest increments the tracker upstream-request counter.
//
// Guards the counter itself, not just the manager: prometheus.CounterVec.WithLabelValues
// dereferences its receiver, so a nil counter panics; incCounter carries that guard (the setter
// helpers above say when a collector is nil). A metric must never be the thing that takes the
// poll goroutine down.
func (m *SmartRouterMetricsManager) AddEndpointTrackerRequest(spec, apiInterface, endpointID, kind string) {
	if m == nil {
		return
	}
	incCounter(m.endpointTrackerRequests, spec, apiInterface, endpointID, kind)
}

// TrackerGateSkipSource values for RecordTrackerGateSkip. A closed set of four, mirroring the
// four reasons a dedicated poll can be skipped without contacting upstream.
const (
	// TrackerGateSkipSourceRelay — served relay traffic kept this endpoint's tip fresh.
	TrackerGateSkipSourceRelay = "relay"
	// TrackerGateSkipSourcePeer — another pod polled this endpoint and published the result
	// to the cache backend (MAG-2981).
	TrackerGateSkipSourcePeer = "peer"
	// TrackerGateSkipSourceIdle — the chain served no client relay for the idle window, so
	// nobody would read the poll's answer (idle mode, --chain-tracker-idle-after).
	TrackerGateSkipSourceIdle = "idle"
	// TrackerGateSkipSourceParked — the url belongs to a backup nobody has used for the park
	// window, so it is polled on the slow heartbeat (--chain-tracker-park-backups-after).
	TrackerGateSkipSourceParked = "parked"
)

// ParkedCheck values for RecordParkedCheck: what a request that picked a parked backup had to go on
// when it was routed.
const (
	// ParkedCheckAnswered — the poll was answered in time, and the lag check read that answer.
	ParkedCheckAnswered = "answered"
	// ParkedCheckFailed — the poll failed in time.
	ParkedCheckFailed = "failed"
	// ParkedCheckTimeout — the wait ended before the poll did.
	ParkedCheckTimeout = "timeout"
	// ParkedCheckRateLimited — the url is held off after a rate limit, so it was not polled.
	ParkedCheckRateLimited = "rate_limited"
	// ParkedCheckNotRun — the url's tracker could not take the poll.
	ParkedCheckNotRun = "not_run"
	// ParkedCheckNotAwaited — a write, which is sent without waiting for the poll.
	ParkedCheckNotAwaited = "not_awaited"
)

// TrackerGateOp values for RecordTrackerGateError: the two calls the gate makes to the fleet
// observation store.
const (
	// TrackerGateOpFetch — reading a peer's observation before polling failed, so the pod polled.
	TrackerGateOpFetch = "fetch"
	// TrackerGateOpPublish — publishing this pod's own observation to the fleet store failed.
	TrackerGateOpPublish = "publish"
)

// RecordTrackerGateError records ONE failed fleet-store call, fanned out like RecordTrackerGateSkip.
// It is what separates "the cache backend is unreachable or slow" from "no peer has anything to
// share": both otherwise present only as peer skips sitting at zero.
func (m *SmartRouterMetricsManager) RecordTrackerGateError(spec, apiInterface, endpointID, op string) {
	if m == nil {
		return
	}
	m.incForEveryProvider(m.endpointTrackerGateErrors, spec, apiInterface, endpointID, op)
}

// RecordTrackerGateSkip records ONE poll cycle the traffic gate suppressed for an endpoint,
// fanned out across every provider sharing the URL like RecordTrackerRequest.
func (m *SmartRouterMetricsManager) RecordTrackerGateSkip(spec, apiInterface, endpointID, source string) {
	if m == nil {
		return
	}
	m.incForEveryProvider(m.endpointTrackerGateSkips, spec, apiInterface, endpointID, source)
}

// PublishParkedBackups sets rpc_endpoint_parked for every backup provider of a chain/interface, and
// deletes the series of a provider that is no longer one. The probe loop is the only writer.
func (m *SmartRouterMetricsManager) PublishParkedBackups(spec, apiInterface string, parked map[string]bool) {
	if m == nil || m.endpointParked == nil {
		return
	}
	m.lock.Lock()
	defer m.lock.Unlock()
	scope := spec + "|" + apiInterface
	for provider, is := range parked {
		m.endpointParked.WithLabelValues(spec, apiInterface, provider).Set(boolGauge(is))
	}
	for provider := range m.parkedBackups[scope] {
		if _, still := parked[provider]; !still {
			m.endpointParked.DeleteLabelValues(spec, apiInterface, provider)
		}
	}
	if m.parkedBackups == nil {
		m.parkedBackups = make(map[string]map[string]bool)
	}
	m.parkedBackups[scope] = parked
}

// RouteURLs is how many distinct node urls of one route are in rotation, and how many are asked only
// while none is.
type RouteURLs struct{ InRotation, Fallback int }

// The state label values of smartrouter_route_urls.
const (
	routeStateInRotation = "in_rotation"
	routeStateFallback   = "fallback"
)

// PublishRouteURLs sets smartrouter_route_urls for every route of a chain/interface, by its route
// label, and deletes the series of a route that is no longer one. The probe loop is the only writer.
func (m *SmartRouterMetricsManager) PublishRouteURLs(spec, apiInterface string, routes map[string]RouteURLs) {
	if m == nil || m.routeURLs == nil {
		return
	}
	m.lock.Lock()
	defer m.lock.Unlock()
	scope := spec + "|" + apiInterface
	for route, urls := range routes {
		m.routeURLs.WithLabelValues(spec, apiInterface, route, routeStateInRotation).Set(float64(urls.InRotation))
		m.routeURLs.WithLabelValues(spec, apiInterface, route, routeStateFallback).Set(float64(urls.Fallback))
	}
	for _, route := range m.publishedRoutes[scope] {
		if _, still := routes[route]; !still {
			m.routeURLs.DeleteLabelValues(spec, apiInterface, route, routeStateInRotation)
			m.routeURLs.DeleteLabelValues(spec, apiInterface, route, routeStateFallback)
		}
	}
	if m.publishedRoutes == nil {
		m.publishedRoutes = make(map[string][]string)
	}
	m.publishedRoutes[scope] = slices.Collect(maps.Keys(routes))
}

// RecordParkedCheck counts one pick of a backup whose reading predates parking. result is a
// ParkedCheck* value.
func (m *SmartRouterMetricsManager) RecordParkedCheck(spec, apiInterface, provider, result string) {
	if m == nil {
		return
	}
	incCounter(m.endpointParkedChecks, spec, apiInterface, provider, result)
}

// RecordTrackerRequest records ONE upstream request sent by the per-endpoint chain tracker.
// Fans out across every provider sharing the URL, the same way RecordBlockFetch does, so the
// per-provider view reflects the real load each of them puts on that upstream.
//
// Counted at the transport chokepoint (EndpointPoller.sendRawRequest), so it reflects the
// requests the tracker tried on its connection, failed ones included — not poll ticks. A tick
// suppressed by the relay traffic gate sends nothing and is therefore not counted, which is the
// point: this is the series that makes a traffic reduction provable. Some requests counted failed
// never reached the network (see sendRawRequest): the router failed them itself.
func (m *SmartRouterMetricsManager) RecordTrackerRequest(spec, apiInterface, endpointID, kind string) {
	if m == nil {
		return
	}
	m.incForEveryProvider(m.endpointTrackerRequests, spec, apiInterface, endpointID, kind)
}

// InternalOperationReflection is the operation label of the router's gRPC method-definition
// work on rpc_endpoint_internal_operations_total. The tracker's operations are its request kinds,
// TrackerRequestKindLatestBlock and TrackerRequestKindBlockHash.
const InternalOperationReflection = "reflection"

// RecordInternalOperation records ONE chain-tracker request or gRPC reflection session the router
// sent or tried on an upstream on its own behalf, success when err is nil, fanned out across every
// provider sharing the URL like RecordTrackerRequest.
func (m *SmartRouterMetricsManager) RecordInternalOperation(spec, apiInterface, endpointID, operation string, err error) {
	if m == nil {
		return
	}
	outcome := "success"
	if err != nil {
		outcome = "failed"
	}
	m.incForEveryProvider(m.endpointInternalOperations, spec, apiInterface, endpointID, operation, outcome)
}

// RecordGRPCRequestBlockUnread records ONE client gRPC request whose block could not be read for
// want of a method definition, with the reason.
func (m *SmartRouterMetricsManager) RecordGRPCRequestBlockUnread(spec, apiInterface, reason string) {
	if m == nil {
		return
	}
	incCounter(m.routerGRPCRequestBlockUnread, spec, apiInterface, reason)
}

// =============================================================================
// MetricsManagerInf implementation
// =============================================================================

// RecordEndToEndLatency is a no-op for SmartRouter — end-to-end latency is
// recorded via RecordRouterEndToEndLatency in SendParsedRelay.
func (m *SmartRouterMetricsManager) RecordEndToEndLatency(string, string, string, float64) {}

// RecordProviderLatency is a no-op for SmartRouter — provider latency is
// already captured per-endpoint via RecordDirectRelayEnd.
func (m *SmartRouterMetricsManager) RecordProviderLatency(string, string, string, string, float64) {}

func (m *SmartRouterMetricsManager) SetRelayNodeErrorMetric(chainId string, apiInterface string, providerAddress string, method string) {
	if m == nil {
		return
	}
	incCounter(m.incidentNodeErrorsTotalMetric, chainId, apiInterface, providerAddress, m.normalizeMethodLabelFor(chainId, apiInterface, method))
}

// SetProviderRefusalMetric counts one reply in which a provider refused the router itself, HTTP 401,
// 402 or 403 (rulebook class C6, MAG-5248 item 1), on smartrouter_provider_refusals_total.
func (m *SmartRouterMetricsManager) SetProviderRefusalMetric(chainId string, apiInterface string, providerAddress string, status int) {
	if m == nil {
		return
	}
	incCounter(m.providerRefusalsTotalMetric, chainId, apiInterface, providerAddress, strconv.Itoa(status))
}

// RecordProviderAccessRefused counts one reply in which the node url endpointURL of provider refused
// the router itself, on smartrouter_provider_access_refused_total (rulebook Part I R-I, MAG-6269).
// source is client, poll, probe, boot, reverify or subscription; status the HTTP status, or the gRPC
// code, as text.
func (m *SmartRouterMetricsManager) RecordProviderAccessRefused(spec, apiInterface, provider, endpointURL, source, status string) {
	if m == nil {
		return
	}
	m.lock.RLock()
	fingerprint, ok := m.urlFingerprints[endpointURL]
	m.lock.RUnlock()
	if !ok {
		fingerprint = URLFingerprint(endpointURL)
	}
	incCounter(m.providerAccessRefusedTotal, spec, apiInterface, provider, fingerprint, source, status)
}

// The states of smartrouter_provider_refusal_episode.
const (
	RefusalEpisodeOpen      = "open"
	RefusalEpisodeEscalated = "escalated"
)

// SetProviderRefusalEpisode publishes a provider's refusal episode: state=open is 1 while open is
// true, state=escalated while escalated is; a state that is false has no series (MAG-6269).
func (m *SmartRouterMetricsManager) SetProviderRefusalEpisode(spec, apiInterface, provider, keyOwner string, open, escalated bool) {
	if m == nil || m.providerRefusalEpisode == nil {
		return
	}
	for state, on := range map[string]bool{RefusalEpisodeOpen: open, RefusalEpisodeEscalated: escalated && open} {
		if on {
			m.providerRefusalEpisode.WithLabelValues(spec, apiInterface, provider, keyOwner, state).Set(1)
		} else {
			m.providerRefusalEpisode.DeleteLabelValues(spec, apiInterface, provider, keyOwner, state)
		}
	}
}

// SetRelayNodeResultMetric counts one client read an endpoint answered with a result, on
// smartrouter_node_results_total. The relay processor decides what counts (handleResponse); this
// only increments.
func (m *SmartRouterMetricsManager) SetRelayNodeResultMetric(chainId string, apiInterface string, providerAddress string, method string) {
	if m == nil {
		return
	}
	incCounter(m.incidentNodeResultsTotalMetric, chainId, apiInterface, providerAddress, m.normalizeMethodLabelFor(chainId, apiInterface, method))
}

func (m *SmartRouterMetricsManager) RecordCacheResult(chainId, apiInterface, method, cacheTier, outcome string, latencyMs float64) {
	if m == nil {
		return
	}
	method = m.normalizeMethodLabelFor(chainId, apiInterface, method)
	incCounter(m.cacheRequestsTotalMetric, chainId, apiInterface, method, cacheTier)
	if outcome == CacheOutcomeHit {
		incCounter(m.cacheSuccessTotalMetric, chainId, apiInterface, method, cacheTier)
	} else {
		incCounter(m.cacheFailedTotalMetric, chainId, apiInterface, method, cacheTier, outcome)
	}
	// Every attempted lookup is observed — hit-only latency hid exactly the tail
	// that matters for a network-hop tier.
	observeHistogram(m.cacheLatencyHistogram, latencyMs, chainId, apiInterface, method, cacheTier)
}

// RecordExtensionUnavailable counts one request served without extension, a caller-requested
// extension no node on this router offers (MAG-3935). The extension label is bounded without a
// registry of its own: only names the spec defines as extensions (plus "websocket") survive
// SeparateAddonsExtensions before they can be recorded as unavailable, so a caller cannot mint
// series by sending arbitrary router-extension values.
func (m *SmartRouterMetricsManager) RecordExtensionUnavailable(chainId, apiInterface, extension string) {
	if m == nil {
		return
	}
	incCounter(m.extensionUnavailableTotal, chainId, apiInterface, extension)
}

// RecordCacheWriteSkipped counts a reply the router served but chose not to write to its
// cache; reason is the closed common.CacheWriteSkip* enum. Without --additional-cache-metrics it
// counts reason=size alone.
func (m *SmartRouterMetricsManager) RecordCacheWriteSkipped(chainId, apiInterface, method, reason string) {
	if m == nil || (!m.additionalCacheMetrics && reason != common.CacheWriteSkipSize) {
		return
	}
	incCounter(m.cacheWriteSkippedTotalMetric, chainId, apiInterface, m.normalizeMethodLabelFor(chainId, apiInterface, method), reason)
}

// RecordCacheWrite counts a reply handed to the cache backend; key is the closed common.CacheKey*
// enum and store the closed common.CacheStore* enum.
func (m *SmartRouterMetricsManager) RecordCacheWrite(chainId, apiInterface, method, key, store string) {
	if m == nil || !m.additionalCacheMetrics {
		return
	}
	incCounter(m.cacheWritesTotalMetric, chainId, apiInterface, m.normalizeMethodLabelFor(chainId, apiInterface, method), key, store)
}

// RecordCacheLookupBypassed counts a batch of a request for which a cache tier was active and none
// was asked; reason is the closed common.CacheBypass* enum.
func (m *SmartRouterMetricsManager) RecordCacheLookupBypassed(chainId, apiInterface, method, reason string) {
	if m == nil || !m.additionalCacheMetrics {
		return
	}
	incCounter(m.cacheLookupBypassedTotalMetric, chainId, apiInterface, m.normalizeMethodLabelFor(chainId, apiInterface, method), reason)
}

// RecordCacheLookupResult counts a primary lookup by the kind of key it used and what it found, the
// closed common.CacheKey* and common.CacheLookup* enums. It is called beside RecordCacheResult for
// the primary tier, once each, so the two families count the same lookups.
func (m *SmartRouterMetricsManager) RecordCacheLookupResult(chainId, apiInterface, method, key, result string) {
	if m == nil || !m.additionalCacheMetrics {
		return
	}
	incCounter(m.cacheLookupResultsTotalMetric, chainId, apiInterface, m.normalizeMethodLabelFor(chainId, apiInterface, method), key, result)
}

// RecordCacheMissInFlight counts a client request that no cache tier served while another such
// request for the same key had not ended.
func (m *SmartRouterMetricsManager) RecordCacheMissInFlight(chainId, apiInterface, method string) {
	if m == nil || !m.additionalCacheMetrics {
		return
	}
	incCounter(m.cacheMissesInFlightTotalMetric, chainId, apiInterface, m.normalizeMethodLabelFor(chainId, apiInterface, method))
}

// RecordCacheLookupSpelling counts a primary lookup whose request is written in a way that gives
// it a cache key of its own; spelling is the closed common.CacheSpelling* enum. It is called
// after RecordCacheLookupResult for the same lookup, once for each spelling the request holds.
func (m *SmartRouterMetricsManager) RecordCacheLookupSpelling(chainId, apiInterface, method, spelling string) {
	if m == nil || !m.additionalCacheMetrics {
		return
	}
	incCounter(m.cacheLookupSpellingsMetric, chainId, apiInterface, m.normalizeMethodLabelFor(chainId, apiInterface, method), spelling)
}

// RecordCacheHoldReplay counts what a hold of share would have done with a request a provider
// answered; share and result are the closed common.CacheHold* enums.
func (m *SmartRouterMetricsManager) RecordCacheHoldReplay(chainId, apiInterface, method, share, result string) {
	if m == nil || !m.additionalCacheMetrics {
		return
	}
	incCounter(m.cacheHoldReplayMetric, chainId, apiInterface, m.normalizeMethodLabelFor(chainId, apiInterface, method), share, result)
}

// RecordCacheLatestHitAge observes how old the cached answer about the newest block a lookup found is.
func (m *SmartRouterMetricsManager) RecordCacheLatestHitAge(chainId, apiInterface string, age time.Duration) {
	if m == nil || !m.additionalCacheMetrics {
		return
	}
	observeHistogram(m.cacheLatestHitAgeMetric, float64(age.Milliseconds()), chainId, apiInterface)
}

// RecordInflightMerge counts a client request that waited for another request's answer to its cache
// key, and observes the wait.
func (m *SmartRouterMetricsManager) RecordInflightMerge(chainId, apiInterface, method, layer, ending string, wait time.Duration) {
	if m == nil {
		return
	}
	incCounter(m.inflightMergeTotalMetric, chainId, apiInterface, m.normalizeMethodLabelFor(chainId, apiInterface, method), layer, ending)
	observeHistogram(m.inflightMergeWaitMetric, milliseconds(max(wait, 0)), chainId, apiInterface, layer, ending)
}

// RecordInflightMergeNotJoined counts a client request that came to the in-flight merge and neither
// led its cache key nor waited on it.
func (m *SmartRouterMetricsManager) RecordInflightMergeNotJoined(chainId, apiInterface, method, layer, reason string) {
	if m == nil {
		return
	}
	incCounter(m.inflightMergeNotJoinedMetric, chainId, apiInterface, m.normalizeMethodLabelFor(chainId, apiInterface, method), layer, reason)
}

// RecordInflightMergeClaim observes one call that takes a claim in the cache store, by what it found.
func (m *SmartRouterMetricsManager) RecordInflightMergeClaim(chainId, apiInterface, result string, took time.Duration) {
	if m == nil {
		return
	}
	observeHistogram(m.inflightMergeClaimMetric, milliseconds(max(took, 0)), chainId, apiInterface, result)
}

// RecordCacheEntryWritten observes the body size of a reply handed to the cache backend.
func (m *SmartRouterMetricsManager) RecordCacheEntryWritten(chainId, apiInterface, method string, bodyBytes int) {
	if m == nil {
		return
	}
	observeHistogram(m.cacheEntryBytesHistogram, float64(bodyBytes), chainId, apiInterface, m.normalizeMethodLabelFor(chainId, apiInterface, method))
}

func (m *SmartRouterMetricsManager) RecordIncidentRetry(chainId string, apiInterface string, method string, count uint64, success bool) {
	if m == nil {
		return
	}
	method = m.normalizeMethodLabelFor(chainId, apiInterface, method)
	observeHistogram(m.incidentRetryAttemptsHistogram, float64(count), chainId, apiInterface, method)
	incOutcome(m.incidentRetriesTotalMetric, m.incidentRetriesSuccessMetric, m.incidentRetriesFailedMetric, success, chainId, apiInterface, method)
}

func (m *SmartRouterMetricsManager) RecordIncidentConsistency(chainId string, apiInterface string, method string, success bool) {
	if m == nil {
		return
	}
	method = m.normalizeMethodLabelFor(chainId, apiInterface, method)
	incOutcome(m.incidentConsistencyTotalMetric, m.incidentConsistencySuccessMetric, m.incidentConsistencyFailedMetric, success, chainId, apiInterface, method)
}

func (m *SmartRouterMetricsManager) RecordIncidentHedgeResult(chainId string, apiInterface string, method string, count uint64, success bool) {
	if m == nil {
		return
	}
	method = m.normalizeMethodLabelFor(chainId, apiInterface, method)
	observeHistogram(m.incidentHedgeAttemptsHistogram, float64(count), chainId, apiInterface, method)
	incOutcome(m.incidentHedgeTotalMetric, m.incidentHedgeSuccessMetric, m.incidentHedgeFailedMetric, success, chainId, apiInterface, method)
}

func (m *SmartRouterMetricsManager) SetCrossValidationMetric(chainId, apiInterface, method string, success bool, agreeingProviders, disagreeingProviders []string) {
	if m == nil {
		return
	}
	method = m.normalizeMethodLabelFor(chainId, apiInterface, method)
	incOutcome(m.crossValidationRequestsTotalMetric, m.crossValidationSuccessTotalMetric, m.crossValidationFailedTotalMetric, success, chainId, apiInterface, method)
	for _, provider := range agreeingProviders {
		incCounter(m.crossValidationProviderAgreementsTotalMetric, chainId, apiInterface, method, provider)
	}
	for _, provider := range disagreeingProviders {
		incCounter(m.crossValidationProviderDisagreementsTotalMetric, chainId, apiInterface, method, provider)
	}
}

// SetCrossValidationMismatchMetric records one SUCCESSFUL cross-validation content outlier — a successful
// response whose content disagreed with a reached consensus — for that provider's group, labeled by
// finality (finalized/not_finalized/unknown). It is NOT incremented for quorum failures, no-agreement,
// diversity-unmet, or node/protocol errors (those belong to the structured failure signal). This is the
// bounded alerting surface: group is operator-defined and finality is tri-valued, so it stays
// low-cardinality. Callers must only invoke it for deterministic
// methods — non-deterministic methods legitimately return different responses and would be noise.
func (m *SmartRouterMetricsManager) SetCrossValidationMismatchMetric(chainId, apiInterface, method, group, finality string) {
	if m == nil {
		return
	}
	if group == "" {
		group = common.DefaultProviderGroup
	}
	incCounter(m.crossValidationMismatchTotalMetric, chainId, apiInterface, m.normalizeMethodLabelFor(chainId, apiInterface, method), group, finality)
}

// SetCrossValidationFailureMetric records one cross-validation failure broken down by reason. reason is one
// of the closed CrossValidationReason* enum (common.CrossValidationReason*), so the series stays bounded.
// This complements the unlabeled cross_validation_failed_total: it lets a dashboard separate a structural
// capacity failure (the client should fall back) from a quorum disagreement (a retry may help). A caller
// that has no reason (reason == "") is skipped rather than emitting an empty label value. The existing
// failed_total series is left untouched, so dashboards keyed off it keep working.
func (m *SmartRouterMetricsManager) SetCrossValidationFailureMetric(chainId, apiInterface, method, reason string) {
	if m == nil || reason == "" {
		return
	}
	incCounter(m.crossValidationFailuresTotalMetric, chainId, apiInterface, m.normalizeMethodLabelFor(chainId, apiInterface, method), reason)
}

// SetCrossValidationStragglerMetric records how a cross-validation straggler resolved (MAG-2187): a
// provider that was still in flight when the quorum early-exit reply was built, whose late response was
// compared against the reached consensus by the async watcher. outcome is one of the closed
// CrossValidationStragglerOutcome* enum (agreed, disagreed, node-error, protocol-error, not-received),
// so the series stays bounded. A caller with no outcome (outcome == "") is skipped rather than emitting
// an empty label value.
func (m *SmartRouterMetricsManager) SetCrossValidationStragglerMetric(chainId, apiInterface, method, outcome string) {
	if m == nil || outcome == "" {
		return
	}
	incCounter(m.crossValidationStragglerTotalMetric, chainId, apiInterface, m.normalizeMethodLabelFor(chainId, apiInterface, method), outcome)
}

// SetCrossValidationContainedAgreementMetric records one successful cross-validation whose consensus
// no response hash reached: the delivered reply is one that enough providers contain in full.
func (m *SmartRouterMetricsManager) SetCrossValidationContainedAgreementMetric(chainId, apiInterface, method string) {
	if m == nil {
		return
	}
	incCounter(m.crossValidationContainedTotalMetric, chainId, apiInterface, m.normalizeMethodLabelFor(chainId, apiInterface, method))
}

// SetCrossValidationRecordDroppedMetric records one structured compliance record (MAG-2787) lost
// because the async write queue was full at emission time. Unlabeled by method/outcome: a drop is a
// write-pipeline capacity fact, and the record's own Seq sequence already carries which request it was.
func (m *SmartRouterMetricsManager) SetCrossValidationRecordDroppedMetric(chainId, apiInterface string) {
	if m == nil {
		return
	}
	incCounter(m.crossValidationRecordDroppedTotalMetric, chainId, apiInterface)
}

func (m *SmartRouterMetricsManager) UpdateHealthCheckStatus(status bool) {
	m.UpdateOverallHealthStatus(status)
}

func (m *SmartRouterMetricsManager) UpdateHealthcheckStatusBreakdown(chainId, apiInterface string, status bool) {
	if m == nil {
		return
	}
	setGauge(m.routerOverallHealthBreakdown, boolGauge(status), chainId, apiInterface)
}

func (m *SmartRouterMetricsManager) SetProviderSelected(chainId string, apiInterface string, _ string, allProviderScores []ProviderSelectionScores, _ float64) {
	if m == nil {
		return
	}
	for _, scores := range allProviderScores {
		endpointID := scores.ProviderAddress
		m.endpointSelectionScore.WithLabelValues(chainId, apiInterface, endpointID, "availability").Set(scores.Availability)
		m.endpointSelectionScore.WithLabelValues(chainId, apiInterface, endpointID, "latency").Set(scores.Latency)
		m.endpointSelectionScore.WithLabelValues(chainId, apiInterface, endpointID, "sync").Set(scores.Sync)
		m.endpointSelectionScore.WithLabelValues(chainId, apiInterface, endpointID, "stake").Set(scores.Stake)
		m.endpointSelectionScore.WithLabelValues(chainId, apiInterface, endpointID, "composite").Set(scores.Composite)
	}
}

// SetBlockedProvider publishes whether one specific provider is blocked. The aggregate count in
// SetCSMBlockedProvidersCount says how many went out; this says which.
//
// Was an empty stub, so every blockProvider / restore call site published nothing and the smart
// router had no per-provider blocked signal at all.
//
// providerEndpoint is deliberately NOT a label, and the parameter is ignored. Two reasons:
//
//  1. It would be a credential leak. Callers pass Endpoints[0].NetworkAddress, which is the raw
//     configured node URL — and node URLs embed API keys in their path or query. The relay path
//     already labels by provider name for exactly this reason ("use provider name (configured
//     name) instead of raw URL to avoid leaking API keys"), and docs/METRICS.md states the rule
//     outright: a credential must never reach a Prometheus series.
//  2. It would go stale. Blocking is a per-provider decision, but Endpoints[0] is one arbitrary
//     endpoint of several. If that value changes between the block and the unblock, the 0 lands
//     on a new series and the old one is orphaned at 1 forever.
//
// The signature keeps the parameter because it is fixed by MetricsManagerInf.
func (m *SmartRouterMetricsManager) SetBlockedProvider(chainId, apiInterface, providerAddress, _ string, isBlocked bool) {
	if m == nil {
		return
	}
	setGauge(m.csmProviderBlocked, boolGauge(isBlocked), chainId, apiInterface, providerAddress)
}

func (m *SmartRouterMetricsManager) SetQOSMetrics(chainId string, apiInterface string, _ string, _ string, _ *pairingtypes.QualityOfServiceReport, _ *pairingtypes.QualityOfServiceReport, _ int64, _ uint64, _ time.Duration, _ bool) {
}

func (m *SmartRouterMetricsManager) ResetSessionRelatedMetrics() {}

// ResetBlockedProvidersMetrics rebases the per-provider blocked gauge onto a new pairing.
// UpdateAllProviders calls it on every epoch transition with the new epoch's provider set.
//
// Without this, a provider that was blocked and then dropped from the pairing leaves a series
// stuck at 1 that nothing can ever clear: the unblock path only publishes for addresses it finds
// in the standing block list, and that provider is no longer in it. Over many epochs those
// phantoms accumulate — a slow cardinality leak that also reads as a permanent outage.
//
// Drop every series for this chain first, then seed 0 for each provider in the new pairing and
// backup pool, so providers that left are gone rather than frozen. A provider that the re-block pass immediately
// re-blocks is corrected by the next publishStateSizes tick, which republishes the full truth.
func (m *SmartRouterMetricsManager) ResetBlockedProvidersMetrics(chainId, apiInterface string, providerAddressToEndpoint map[string]string) {
	if m == nil {
		return
	}
	m.csmProviderBlocked.DeletePartialMatch(prometheus.Labels{"spec": chainId, "apiInterface": apiInterface})
	for providerAddress := range providerAddressToEndpoint {
		m.csmProviderBlocked.WithLabelValues(chainId, apiInterface, providerAddress).Set(0)
	}
}

// SetCSMBlockedProvidersByReason publishes how many providers are blocked for each reason.
//
// The caller passes a complete map — every known reason, zeros included — and this writes all of
// them. That is what makes the series self-correcting: a reason that stops applying is actively set
// to 0 rather than left at its last value. Silently dropping the zeros would reintroduce exactly the
// stale-series bug MAG-3106 fixed for the per-provider gauge.
func (m *SmartRouterMetricsManager) SetCSMBlockedProvidersByReason(chainId, apiInterface string, countsByReason map[string]int) {
	if m == nil {
		return
	}
	for reason, count := range countsByReason {
		setGauge(m.csmBlockedProvidersByReason, float64(count), chainId, apiInterface, reason)
	}
}

// SetCSMBlockedProvidersCount publishes the number of providers currently blocked — the operator-
// facing "is this chain degraded" signal, and the post-condition integration tests assert against
// /metrics after /debug/reset-all (MAG-1762).
func (m *SmartRouterMetricsManager) SetCSMBlockedProvidersCount(chainId, apiInterface string, count int) {
	if m == nil {
		return
	}
	setGauge(m.csmBlockedProvidersCount, float64(count), chainId, apiInterface)
}

// SetCSMPreviousEpochBlockedProvidersCount publishes the size of csm.previousEpochBlockedProviders,
// the cross-epoch carry-over set. Split out from the gauge above, which now reports the thing its
// name promises.
func (m *SmartRouterMetricsManager) SetCSMPreviousEpochBlockedProvidersCount(chainId, apiInterface string, count int) {
	if m == nil {
		return
	}
	setGauge(m.csmPrevEpochBlockedProviders, float64(count), chainId, apiInterface)
}

// SetCSMBlockedBackupProvidersCount publishes the size of csm.blockedBackupProviders.
func (m *SmartRouterMetricsManager) SetCSMBlockedBackupProvidersCount(chainId, apiInterface string, count int) {
	if m == nil {
		return
	}
	setGauge(m.csmBlockedBackupProvidersCount, float64(count), chainId, apiInterface)
}

// Serving-tier gauge values. A chain that cannot serve no longer exits the
// process (MAG-2525), so this gauge carries the signal that pod restarts used to.
const (
	ServingTierDark     = 0 // no healthy provider in either tier — endpoint reports unhealthy
	ServingTierDegraded = 1 // no healthy primaries; serving from backups only
	ServingTierPrimary  = 2 // serving from primaries
)

// ServingTier maps healthy per-tier provider counts onto the serving posture.
// Backups count as serving: the router falls back to them on primary exhaustion,
// so "all primaries down" is degraded rather than dark.
func ServingTier(healthyStatic, healthyBackup int) int {
	switch {
	case healthyStatic > 0:
		return ServingTierPrimary
	case healthyBackup > 0:
		return ServingTierDegraded
	default:
		return ServingTierDark
	}
}

// SpecLockRuleStateful is the rule label of smartrouter_spec_lock_enforced for the write-method lock
// (utils/keeper enforceWriteMethods).
const SpecLockRuleStateful = "stateful"

// SetSpecLockEnforced publishes how many apis the lock named by rule forced on the endpoint's spec, 0
// included: the gauge is the value an alert reads, so every chain and interface has a series.
func (m *SmartRouterMetricsManager) SetSpecLockEnforced(chainId, apiInterface, rule string, forced int) {
	if m == nil {
		return
	}
	setGauge(m.specLockEnforced, float64(forced), chainId, apiInterface, rule)
}

// SetSpecPolicyFallback publishes the boot check of the endpoint's error policy (PRD §5.6):
// smartrouter_spec_policy_fallback is 1 for the reason the chain runs on the router's own rules and 0
// for every other reason in reasons, all of them 0 when fallback is "" (the policy stands, or the
// chain has none). smartrouter_spec_errors_section_dropped_total gets a series per reason for the
// chain, and counts the drop once per chain and reason, however many of its interfaces load it.
func (m *SmartRouterMetricsManager) SetSpecPolicyFallback(chainId, apiInterface string, reasons []string, fallback string) {
	if m == nil {
		return
	}
	for _, reason := range reasons {
		value := 0.0
		if reason == fallback {
			value = 1
		}
		setGauge(m.specPolicyFallback, value, chainId, apiInterface, reason)
		if m.specErrorsSectionDropped != nil {
			m.specErrorsSectionDropped.WithLabelValues(chainId, reason).Add(0)
		}
	}
	if fallback == "" {
		return
	}
	if _, counted := m.specSectionsDropped.LoadOrStore(chainId+"\x00"+fallback, true); !counted {
		incCounter(m.specErrorsSectionDropped, chainId, fallback)
	}
}

// SetSpecWriteRows publishes whether the chain's write rows act on the endpoint's interface
// (smartrouter_spec_write_rows), 0 included.
func (m *SmartRouterMetricsManager) SetSpecWriteRows(chainId, apiInterface string, act bool) {
	if m == nil {
		return
	}
	value := 0.0
	if act {
		value = 1
	}
	setGauge(m.specWriteRows, value, chainId, apiInterface)
}

// SetSpecSourceInfo publishes one spec source the router loaded (PRD §6, MAG-5601):
// smartrouter_spec_source_info{kind, source, commit} = 1.
func (m *SmartRouterMetricsManager) SetSpecSourceInfo(kind, source, commit string) {
	if m == nil {
		return
	}
	setGauge(m.specSourceInfo, 1, kind, source, commit)
}

// SetSpecRowsMayAct publishes whether the chains' spec rows may act at the switch's stage (PRD §5.4,
// MAG-5609): smartrouter_spec_rows_may_act = 1 when every spec source is pinned, 0 otherwise.
func (m *SmartRouterMetricsManager) SetSpecRowsMayAct(mayAct bool) {
	if m == nil || m.specRowsMayAct == nil {
		return
	}
	value := 0.0
	if mayAct {
		value = 1
	}
	m.specRowsMayAct.Set(value)
}

// SetSpecSourceFallback publishes whether the spec sources failed as a whole (PRD §5.6, MAG-5601):
// smartrouter_spec_source_fallback is 1 for the reason the router runs on its bundled specs and 0 for
// every other reason in reasons, all of them 0 when fallback is "".
// smartrouter_spec_source_fallback_total counts the fallback, with every reason written at 0.
func (m *SmartRouterMetricsManager) SetSpecSourceFallback(reasons []string, fallback string) {
	if m == nil {
		return
	}
	for _, reason := range reasons {
		value := 0.0
		if reason == fallback {
			value = 1
		}
		setGauge(m.specSourceFallback, value, reason)
		if m.specSourceFallbackTotal != nil {
			m.specSourceFallbackTotal.WithLabelValues(reason).Add(0)
		}
	}
	if fallback != "" {
		incCounter(m.specSourceFallbackTotal, fallback)
	}
}

// SetEndpointServingTier publishes which provider tier an endpoint is serving
// from. Alert on < 2 for degraded and == 0 for a chain that is dark.
func (m *SmartRouterMetricsManager) SetEndpointServingTier(chainId, apiInterface string, healthyStatic, healthyBackup int) {
	if m == nil {
		return
	}
	setGauge(m.endpointServingTier, float64(ServingTier(healthyStatic, healthyBackup)), chainId, apiInterface)
}

// Scopes of smartrouter_provider_verification_failed.
const (
	VerificationScopeProvider = "provider"
	VerificationScopeService  = "service"
	VerificationScopeURL      = "url"
	// VerificationScopeNone is a failing check whose severity is Warning: nothing
	// was switched off.
	VerificationScopeNone = "none"
)

// Severities of a failing verification, as MAG-3950 names them: Fail takes a url or the
// provider out, PartialFail switches off only the service the check covers, Warning
// switches nothing off.
const (
	VerificationSeverityFail        = "Fail"
	VerificationSeverityPartialFail = "PartialFail"
	VerificationSeverityWarning     = "Warning"
)

// verificationFailureLabels are the labels of both verification-failure metrics.
var verificationFailureLabels = []string{"spec", "apiInterface", "provider", "tier", "scope", "service", "check", "severity"}

// ProviderVerificationFailure is one failing check of one provider. Service is
// empty unless the failure costs one service.
type ProviderVerificationFailure struct {
	Scope   string
	Service string
	Check   string
	// Severity is the label as published. Empty reads it from what the failure costs:
	// PartialFail when it costs one service, Fail when it costs a url or the provider.
	Severity string
}

// withSeverity is f with its severity label filled in.
func (f ProviderVerificationFailure) withSeverity() ProviderVerificationFailure {
	if f.Severity != "" {
		return f
	}
	f.Severity = VerificationSeverityFail
	if f.Service != "" {
		f.Severity = VerificationSeverityPartialFail
	}
	return f
}

// CountVerificationCheckFailure counts one failed run of a verification check.
// tier is "static" or "backup".
func (m *SmartRouterMetricsManager) CountVerificationCheckFailure(spec, apiInterface, provider, tier string, failure ProviderVerificationFailure) {
	if m == nil {
		return
	}
	failure = failure.withSeverity()
	incCounter(m.verificationCheckFailures, spec, apiInterface, provider, tier, failure.Scope, failure.Service, failure.Check, failure.Severity)
}

// TimedVerificationFailure is a failing check with the time its failure started.
type TimedVerificationFailure struct {
	ProviderVerificationFailure
	Since time.Time
}

// VerificationFailuresSince is failures, each once and with its severity label, with the
// time each started failing (failureStart) given the failures in previous. The router
// tracks its providers' failing checks with it and publishes what it tracked, so its log
// lines, its debug endpoint and the gauge agree on when a failure started.
func VerificationFailuresSince(previous []TimedVerificationFailure, failures []ProviderVerificationFailure, now time.Time) []TimedVerificationFailure {
	next := make([]TimedVerificationFailure, 0, len(failures))
	for _, f := range failures {
		f = f.withSeverity()
		if slices.ContainsFunc(next, func(n TimedVerificationFailure) bool { return n.ProviderVerificationFailure == f }) {
			continue
		}
		next = append(next, TimedVerificationFailure{ProviderVerificationFailure: f, Since: failureStart(previous, f, now)})
	}
	return next
}

// SetProviderVerificationFailures publishes the checks a configured provider is
// failing right now, each valued with the unix time its failure started, and removes
// the series of checks it no longer fails. An empty list clears the provider. tier is
// "static" or "backup".
//
// Only series that cleared are deleted, never the whole provider first: a scrape
// landing between a delete and a re-set would read a gap, and a gap resets an
// alert's pending timer.
func (m *SmartRouterMetricsManager) SetProviderVerificationFailures(spec, apiInterface, provider, tier string, failures []ProviderVerificationFailure) {
	if m == nil {
		return
	}
	m.verificationFailuresMu.Lock()
	defer m.verificationFailuresMu.Unlock()
	now := time.Now()
	if m.verificationNow != nil {
		now = m.verificationNow()
	}
	key := spec + "|" + apiInterface + "|" + provider + "|" + tier
	m.publishVerificationFailuresLocked(spec, apiInterface, provider, tier, VerificationFailuresSince(m.verificationFailures[key], failures, now))
}

// SetProviderVerificationFailuresSince is SetProviderVerificationFailures with the start
// of each failure as the caller tracks it (VerificationFailuresSince).
func (m *SmartRouterMetricsManager) SetProviderVerificationFailuresSince(spec, apiInterface, provider, tier string, failures []TimedVerificationFailure) {
	if m == nil {
		return
	}
	m.verificationFailuresMu.Lock()
	defer m.verificationFailuresMu.Unlock()
	m.publishVerificationFailuresLocked(spec, apiInterface, provider, tier, failures)
}

func (m *SmartRouterMetricsManager) publishVerificationFailuresLocked(spec, apiInterface, provider, tier string, failures []TimedVerificationFailure) {
	key := spec + "|" + apiInterface + "|" + provider + "|" + tier
	next := make([]TimedVerificationFailure, 0, len(failures))
	for _, f := range failures {
		f.ProviderVerificationFailure = f.withSeverity()
		next = append(next, f)
	}
	published := func(set []TimedVerificationFailure, f ProviderVerificationFailure) bool {
		return slices.ContainsFunc(set, func(p TimedVerificationFailure) bool { return p.ProviderVerificationFailure == f })
	}
	for _, old := range m.verificationFailures[key] {
		if !published(next, old.ProviderVerificationFailure) {
			m.providerVerificationFailed.DeleteLabelValues(spec, apiInterface, provider, tier, old.Scope, old.Service, old.Check, old.Severity)
		}
	}
	for _, p := range next {
		m.providerVerificationFailed.WithLabelValues(spec, apiInterface, provider, tier, p.Scope, p.Service, p.Check, p.Severity).Set(float64(p.Since.Unix()))
	}
	if m.verificationFailures == nil {
		m.verificationFailures = map[string][]TimedVerificationFailure{}
	}
	if len(next) == 0 {
		delete(m.verificationFailures, key)
		return
	}
	m.verificationFailures[key] = next
}

// failureStart is when f started failing: its own series' start when it was already
// published, else the earliest start in the same scope and service, so a provider
// that moves to another check keeps the time it started failing, else now. Warning
// checks fail independently of each other, so a new one starts now.
func failureStart(previous []TimedVerificationFailure, f ProviderVerificationFailure, now time.Time) time.Time {
	var earliest time.Time
	for _, p := range previous {
		if p.ProviderVerificationFailure == f {
			return p.Since
		}
		if f.Scope != VerificationScopeNone && p.Scope == f.Scope && p.Service == f.Service && (earliest.IsZero() || p.Since.Before(earliest)) {
			earliest = p.Since
		}
	}
	if earliest.IsZero() {
		return now
	}
	return earliest
}

// SetCSMStickySessionsCount publishes the number of live sticky-session affinities.
func (m *SmartRouterMetricsManager) SetCSMStickySessionsCount(chainId, apiInterface string, count int) {
	if m == nil {
		return
	}
	setGauge(m.csmStickySessionsCount, float64(count), chainId, apiInterface)
}

// RecordStickyClaim counts one cross-pod sticky-session claim resolution by outcome.
func (m *SmartRouterMetricsManager) RecordStickyClaim(chainId, apiInterface, outcome string) {
	if m == nil {
		return
	}
	incCounter(m.csmStickyClaims, chainId, apiInterface, outcome)
}

// SetCSMReportedProvidersCount publishes the size of the ReportedProviders register.
func (m *SmartRouterMetricsManager) SetCSMReportedProvidersCount(chainId, apiInterface string, count int) {
	if m == nil {
		return
	}
	setGauge(m.csmReportedProvidersCount, float64(count), chainId, apiInterface)
}

// SetRelayMetrics records the per-customer request group (MAG-4081). The listeners call it once
// per client request, through RPCLogs.AddMetricFor*, after the reply and with the
// request's final outcome in Success. It does not touch the per-endpoint families: those are
// per attempt and owned by RecordDirectRelayEnd, and counting them here too would double count.
//
// It also counts the request on smartrouter_requests_outcome_total by the outcome the router set
// (countRequestOutcome, MAG-5250).
//
// Not counted on the customer families: a request the router could not parse (no method — it never
// reached a chain call), and each push on an open subscription (the subscribe request itself is
// counted).
func (m *SmartRouterMetricsManager) SetRelayMetrics(relayMetric *RelayMetrics, err error) {
	if m == nil || relayMetric == nil || relayMetric.ApiMethod == SubscriptionDeliveryMethod {
		return
	}
	spec, apiInterface := relayMetric.ChainID, relayMetric.APIType
	if relayMetric.ApiMethod == "" {
		m.countRequestOutcome(relayMetric, m.customerLabelWithoutAdmitting(spec, relayMetric.ProjectHash))
		return
	}
	// One normalisation per request: it admits the customer into the per-spec budget, or counts one
	// overflow, for every family that counts the request.
	customer := m.normalizeCustomerLabel(spec, relayMetric.ProjectHash)
	m.countRequestOutcome(relayMetric, customer)
	method := m.normalizeMethodLabelFor(spec, apiInterface, relayMetric.ApiMethod)
	incCounter(m.customerRequestsTotal, spec, apiInterface, customer, method)
	if !relayMetric.Success {
		incCounter(m.customerRequestsFailed, spec, apiInterface, customer, method)
		return
	}
	observeHistogram(m.customerEndToEndLatency, float64(relayMetric.Latency), spec, apiInterface, customer)
}

// countRequestOutcome counts the request once on smartrouter_requests_outcome_total (Part I R-D):
// under the outcome the router set, with the write's outcome, whether the reply is a forwarded
// not-found reply and whether the client hung up first. customer is the request's label, already
// normalised (SetRelayMetrics). method is normalised as on smartrouter_customer_requests_total,
// except an unlisted api named by URL, which is DefaultMethodRedacted, and a request refused before
// its method could be read, which is UnparsedRequestMethod, or its RefusedMethod when the router
// refused it after reading a method the chain spec lists. A request with no outcome, or one outside
// R-D's closed list, is not counted.
func (m *SmartRouterMetricsManager) countRequestOutcome(relayMetric *RelayMetrics, customer string) {
	outcome := relayMetric.Outcome
	if !requestOutcomes[outcome] {
		return
	}
	spec, apiInterface := relayMetric.ChainID, relayMetric.APIType
	var method string
	switch {
	case relayMetric.ApiMethod == "" && relayMetric.RefusedMethod != "":
		method = m.normalizeMethodLabelFor(spec, apiInterface, relayMetric.RefusedMethod)
	case relayMetric.ApiMethod == "":
		method = UnparsedRequestMethod
	case relayMetric.MethodWithheld:
		method = DefaultMethodRedacted
	default:
		method = m.normalizeMethodLabelFor(spec, apiInterface, relayMetric.ApiMethod)
	}
	writeOutcome := relayMetric.WriteOutcome
	switch writeOutcome {
	case WriteOutcomeAccepted, WriteOutcomeRejected, WriteOutcomeNotSent, WriteOutcomeUnknown:
	default:
		writeOutcome = WriteOutcomeNone
	}
	notFound := relayMetric.NotFound && outcome == RequestOutcomeAnswer
	incCounter(m.requestsOutcomeTotal, spec, apiInterface, customer, method, string(outcome), writeOutcome,
		strconv.FormatBool(relayMetric.Write), strconv.FormatBool(notFound), strconv.FormatBool(relayMetric.ClientGone))
}

// SetBuildInfo publishes smartrouter_build_info{version, commit, spec_version} = 1. A second call
// replaces the series rather than adding one, so the family always holds exactly one.
func (m *SmartRouterMetricsManager) SetBuildInfo(version, commit, specVersion string) {
	if m == nil || m.routerBuildInfo == nil {
		return
	}
	m.routerBuildInfo.Reset()
	setGauge(m.routerBuildInfo, 1, version, commit, specVersion)
}

// SetVersion records the protocol version of the smart router.
func (m *SmartRouterMetricsManager) SetVersion(version string) {
	if m == nil {
		return
	}
	SetVersionInner(m.routerProtocolVersion, version)
}

func (m *SmartRouterMetricsManager) SetWsSubscriptionRequestMetric(chainId, apiInterface string) {
	if m == nil {
		return
	}
	incCounter(m.routerWsSubscriptionsTotal, chainId, apiInterface)
}

func (m *SmartRouterMetricsManager) SetFailedWsSubscriptionRequestMetric(chainId, apiInterface string) {
	if m == nil {
		return
	}
	incCounter(m.routerWsSubscriptionErrors, chainId, apiInterface)
}

func (m *SmartRouterMetricsManager) SetSubscriptionClientDroppedMetric(chainId, apiInterface string) {
	if m == nil {
		return
	}
	incCounter(m.subscriptionClientsDropped, chainId, apiInterface)
}

// SetUpstreamSubscriptionActive counts one subscription the router opened on providerAddress
// (add) or ended (!add). Opening one also writes the provider's notification counter at 0, so its
// series exists before the first notification, and stays at 0 for a provider that sends none.
func (m *SmartRouterMetricsManager) SetUpstreamSubscriptionActive(chainId, apiInterface, providerAddress string, add bool) {
	if m == nil {
		return
	}
	if !add {
		addGauge(m.upstreamSubscriptionsActive, -1, chainId, apiInterface, providerAddress)
		return
	}
	addGauge(m.upstreamSubscriptionsActive, 1, chainId, apiInterface, providerAddress)
	if m.upstreamSubscriptionNotifications != nil {
		m.upstreamSubscriptionNotifications.WithLabelValues(chainId, apiInterface, providerAddress).Add(0)
	}
}

// CountUpstreamSubscriptionNotification counts one notification a subscription on providerAddress
// delivered, once, whatever the number of clients it goes to.
func (m *SmartRouterMetricsManager) CountUpstreamSubscriptionNotification(chainId, apiInterface, providerAddress string) {
	if m == nil {
		return
	}
	incCounter(m.upstreamSubscriptionNotifications, chainId, apiInterface, providerAddress)
}

func (m *SmartRouterMetricsManager) SetWebSocketConnectionActive(chainId, apiInterface string, add bool) {
	if m == nil {
		return
	}
	delta := -1.0
	if add {
		delta = 1
	}
	if m.routerWsConnectionsActive != nil {
		m.routerWsConnectionsActive.WithLabelValues(chainId, apiInterface).Add(delta)
	}
}

func (m *SmartRouterMetricsManager) StartSelectionStatsUpdater(ctx context.Context, updateInterval time.Duration) {
	if m == nil || m.optimizerQoSClient == nil {
		return
	}
	if updateInterval <= 0 {
		utils.FormatWarning("StartSelectionStatsUpdater: invalid updateInterval, selection stats will not be reported", nil,
			utils.LogAttr("updateInterval", updateInterval))
		return
	}
	go func() {
		ticker := time.NewTicker(updateInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				for _, report := range m.optimizerQoSClient.GetReportsToSend() {
					endpointID := report.ProviderAddress
					m.optimizerSelectionScore.WithLabelValues(report.ChainId, endpointID, "availability").Set(report.SelectionAvailability)
					m.optimizerSelectionScore.WithLabelValues(report.ChainId, endpointID, "latency").Set(report.SelectionLatency)
					m.optimizerSelectionScore.WithLabelValues(report.ChainId, endpointID, "sync").Set(report.SelectionSync)
					m.optimizerSelectionScore.WithLabelValues(report.ChainId, endpointID, "stake").Set(report.SelectionStake)
					m.optimizerSelectionScore.WithLabelValues(report.ChainId, endpointID, "composite").Set(report.SelectionComposite)
				}
			}
		}
	}()
}
