package metrics

import (
	"context"
	"time"

	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
)

// ProviderSelectionScores contains all scores for a provider at time of selection.
type ProviderSelectionScores struct {
	ProviderAddress string
	Availability    float64 // Availability score (0-1)
	Latency         float64 // Latency score (0-1)
	Sync            float64 // Sync score (0-1)
	Stake           float64 // Stake score (0-1)
	Composite       float64 // Combined QoS score (0-1)
}

// NoOpMetrics is returned by SafeMetrics when the caller passes nil.
// Every method is a harmless no-op so downstream code never needs nil guards.
var _ MetricsManagerInf = NoOpMetrics{}

type NoOpMetrics struct{}

func (NoOpMetrics) SetRelayMetrics(*RelayMetrics, error)                              {}
func (NoOpMetrics) RecordEndToEndLatency(string, string, string, float64)             {}
func (NoOpMetrics) RecordProviderLatency(string, string, string, string, float64)     {}
func (NoOpMetrics) RecordCacheResult(string, string, string, string, string, float64) {}
func (NoOpMetrics) SetRelayNodeErrorMetric(string, string, string, string)            {}
func (NoOpMetrics) SetRelayNodeResultMetric(string, string, string, string)           {}
func (NoOpMetrics) SetProviderRefusalMetric(string, string, string, int)              {}
func (NoOpMetrics) RecordIncidentRetry(string, string, string, uint64, bool)          {}
func (NoOpMetrics) RecordIncidentConsistency(string, string, string, bool)            {}
func (NoOpMetrics) RecordIncidentHedgeResult(string, string, string, uint64, bool)    {}
func (NoOpMetrics) SetCrossValidationMetric(string, string, string, bool, []string, []string) {
}
func (NoOpMetrics) SetCrossValidationFailureMetric(string, string, string, string) {}
func (NoOpMetrics) UpdateHealthCheckStatus(bool)                                   {}
func (NoOpMetrics) UpdateHealthcheckStatusBreakdown(string, string, bool)          {}
func (NoOpMetrics) SetProviderSelected(string, string, string, []ProviderSelectionScores, float64) {
}
func (NoOpMetrics) SetBlockedProvider(string, string, string, string, bool) {}
func (NoOpMetrics) SetQOSMetrics(string, string, string, string, *pairingtypes.QualityOfServiceReport, *pairingtypes.QualityOfServiceReport, int64, uint64, time.Duration, bool) {
}
func (NoOpMetrics) ResetSessionRelatedMetrics()                                    {}
func (NoOpMetrics) ResetBlockedProvidersMetrics(string, string, map[string]string) {}
func (NoOpMetrics) SetCSMBlockedProvidersCount(string, string, int)                {}
func (NoOpMetrics) SetCSMBlockedProvidersByReason(string, string, map[string]int)  {}
func (NoOpMetrics) SetCSMPreviousEpochBlockedProvidersCount(string, string, int)   {}
func (NoOpMetrics) SetCSMBlockedBackupProvidersCount(string, string, int)          {}
func (NoOpMetrics) SetCSMStickySessionsCount(string, string, int)                  {}
func (NoOpMetrics) RecordStickyClaim(string, string, string)                       {}
func (NoOpMetrics) SetCSMReportedProvidersCount(string, string, int)               {}
func (NoOpMetrics) SetWsSubscriptionRequestMetric(string, string)                  {}
func (NoOpMetrics) SetFailedWsSubscriptionRequestMetric(string, string)            {}
func (NoOpMetrics) SetSubscriptionClientDroppedMetric(string, string)              {}
func (NoOpMetrics) SetUpstreamSubscriptionActive(string, string, string, bool)     {}
func (NoOpMetrics) CountUpstreamSubscriptionNotification(string, string, string)   {}
func (NoOpMetrics) SetWebSocketConnectionActive(string, string, bool)              {}
func (NoOpMetrics) SetVersion(string)                                              {}
func (NoOpMetrics) StartSelectionStatsUpdater(context.Context, time.Duration)      {}

// SafeMetrics returns m if non-nil, otherwise a NoOpMetrics.
// Use this in constructors to avoid storing a nil interface.
func SafeMetrics(m MetricsManagerInf) MetricsManagerInf {
	if m == nil {
		return NoOpMetrics{}
	}
	return m
}

// MetricsManagerInf is the interface satisfied by SmartRouterMetricsManager.
// Downstream components (RPCLogs, SessionManager,
// DirectWSSubscriptionManager) accept this interface so metrics implementations
// can be swapped without leaking details.
type MetricsManagerInf interface {
	// --- Relay tracking (RPCLogs) ---
	SetRelayMetrics(relayMetric *RelayMetrics, err error)

	// --- Latency ---
	RecordEndToEndLatency(chainId string, apiInterface string, method string, latencyMs float64)
	RecordProviderLatency(chainId string, apiInterface string, providerAddress string, method string, latencyMs float64)

	// --- Cache ---
	RecordCacheResult(chainId, apiInterface, method, cacheTier, outcome string, latencyMs float64)

	// --- Errors (RPCLogs) ---
	SetRelayNodeErrorMetric(chainId string, apiInterface string, providerAddress string, method string)
	SetRelayNodeResultMetric(chainId string, apiInterface string, providerAddress string, method string)
	SetProviderRefusalMetric(chainId string, apiInterface string, providerAddress string, status int)

	// --- Incidents (appendHeadersToRelayResult / RPCLogs) ---
	RecordIncidentRetry(chainId string, apiInterface string, method string, count uint64, success bool)
	RecordIncidentConsistency(chainId string, apiInterface string, method string, success bool)
	RecordIncidentHedgeResult(chainId string, apiInterface string, method string, count uint64, success bool)

	// --- Cross-validation (RPCLogs) ---
	SetCrossValidationMetric(chainId, apiInterface, method string, success bool, agreeingProviders, disagreeingProviders []string)
	SetCrossValidationFailureMetric(chainId, apiInterface, method, reason string)

	// --- Health (RelaysMonitorAggregator) ---
	UpdateHealthCheckStatus(status bool)
	UpdateHealthcheckStatusBreakdown(chainId, apiInterface string, status bool)

	// --- Provider state (SessionManager) ---
	SetProviderSelected(chainId string, apiInterface string, providerAddress string, allProviderScores []ProviderSelectionScores, rngValue float64)
	SetBlockedProvider(chainId, apiInterface, providerAddress, providerEndpoint string, isBlocked bool)
	SetQOSMetrics(chainId string, apiInterface string, providerAddress string, providerEndpoint string, qos *pairingtypes.QualityOfServiceReport, reputation *pairingtypes.QualityOfServiceReport, latestBlock int64, relays uint64, relayLatency time.Duration, sessionSuccessful bool)

	// --- Session (SessionManager) ---
	ResetSessionRelatedMetrics()
	ResetBlockedProvidersMetrics(chainId, apiInterface string, providers map[string]string)

	// --- CSM state-store sizes (SessionManager) ---
	// Gauges that expose the current size of black-box state stores so
	// integration tests can verify /debug/reset-all actually emptied them
	// (MAG-1762). Note ResetTransientFailureState deliberately preserves
	// currentlyBlockedProviderAddresses, so SetCSMBlockedProvidersCount is
	// zeroed by ResetBlockedProviders — /debug/reset-all calls both.
	SetCSMBlockedProvidersCount(chainId, apiInterface string, count int)
	// SetCSMBlockedProvidersByReason publishes the blocked-provider count split by reason. The map
	// is complete — every known reason, zeros included — so consumers can write all of them and
	// keep the series self-correcting. Keys are routersession.BlockReason values as plain strings;
	// this package cannot import routersession (that would be a cycle).
	SetCSMBlockedProvidersByReason(chainId, apiInterface string, countsByReason map[string]int)
	SetCSMPreviousEpochBlockedProvidersCount(chainId, apiInterface string, count int)
	SetCSMBlockedBackupProvidersCount(chainId, apiInterface string, count int)
	SetCSMStickySessionsCount(chainId, apiInterface string, count int)
	// RecordStickyClaim counts one cross-pod sticky-session claim resolution by outcome.
	RecordStickyClaim(chainId, apiInterface, outcome string)
	SetCSMReportedProvidersCount(chainId, apiInterface string, count int)

	// --- WebSocket (DirectWSSubscriptionManager) ---
	SetWsSubscriptionRequestMetric(chainId string, apiInterface string)
	SetFailedWsSubscriptionRequestMetric(chainId string, apiInterface string)
	// SetSubscriptionClientDroppedMetric counts a client dropped from a shared subscription
	// (WebSocket or gRPC) because it did not keep up with the pushes.
	SetSubscriptionClientDroppedMetric(chainId string, apiInterface string)
	// SetUpstreamSubscriptionActive counts a subscription the router holds open on a provider
	// (WebSocket or gRPC), once however many clients share it: add when it opens, !add when it ends.
	SetUpstreamSubscriptionActive(chainId string, apiInterface string, providerAddress string, add bool)
	// CountUpstreamSubscriptionNotification counts a notification a provider delivered on one of
	// those subscriptions, once however many clients it goes to.
	CountUpstreamSubscriptionNotification(chainId string, apiInterface string, providerAddress string)
	SetWebSocketConnectionActive(chainId string, apiInterface string, add bool)

	// --- Misc (RPCLogs / rpcsmartrouter.go) ---
	SetVersion(version string)
	StartSelectionStatsUpdater(ctx context.Context, updateInterval time.Duration)
}
