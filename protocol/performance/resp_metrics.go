package performance

import (
	"context"
	"errors"
	"net"
	"sync"

	"github.com/magma-Devs/smart-router/ecosystem/cache/redisstore"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	respCacheOpGet       = "get"
	respCacheOpSet       = "set"
	respCacheOpStickyGet = "sticky_get"
	respCacheOpStickySet = "sticky_set"
	// The fleet tracker gate's endpoint observations (MAG-2981): fetch rides the read
	// breaker, publish the write breaker, like sticky_get / sticky_set.
	respCacheOpObservationGet = "observation_get"
	respCacheOpObservationSet = "observation_set"
	// The in-flight merge's claim (--inflight-merge store): the read rides the read breaker,
	// taking and ending a claim the write breaker.
	respCacheOpMergeClaimGet = "merge_claim_get"
	respCacheOpMergeClaimSet = "merge_claim_set"
	respCacheOpMergeClaimEnd = "merge_claim_end"

	respCacheFailureKindError   = "error"
	respCacheFailureKindTimeout = "timeout"
)

// respCacheMetricsSet holds the RESP-backend-specific series — UC-4's alerting
// hook. The shared smartrouter_cache_* hit/miss series keep firing unchanged at
// the call sites and cannot tell a backend error or timeout from a clean miss;
// these can. Registered on the default prometheus registry (the one the
// router's /metrics handler serves) lazily on first RespCache construction, so
// binaries that merely import this package don't expose empty series.
type respCacheMetricsSet struct {
	connectionErrors prometheus.Counter
	opsFailed        *prometheus.CounterVec
	connected        prometheus.Gauge
	// endpointConnected / endpointConnectionErrors are the per-endpoint form
	// of connected / connectionErrors, labelled by role (write | read). The
	// unlabelled pair stays as the whole-cache verdict so existing alerts keep
	// their meaning; these are what tells an operator WHICH half of a split
	// cache is down, which the unlabelled pair cannot (MAG-3674).
	endpointConnected        *prometheus.GaugeVec
	endpointConnectionErrors *prometheus.CounterVec
	// skipped counts operations answered by an open breaker without I/O, by
	// op, and breakerOpen is 1 per side while that side's breaker is open —
	// together they are what an outage costs the relay path, as distinct from
	// the failures that opened it.
	skipped        *prometheus.CounterVec
	breakerOpen    *prometheus.GaugeVec
	poolTotalConns prometheus.Gauge
	poolIdleConns  prometheus.Gauge
	poolStaleConns prometheus.Gauge
}

var (
	respCacheMetricsOnce sync.Once
	respCacheMetrics     *respCacheMetricsSet
)

func getRespCacheMetrics() *respCacheMetricsSet {
	respCacheMetricsOnce.Do(func() {
		m := newRespCacheMetricsSet()
		prometheus.MustRegister(m.collectors()...)
		respCacheMetrics = m
	})
	return respCacheMetrics
}

func (m *respCacheMetricsSet) collectors() []prometheus.Collector {
	return []prometheus.Collector{m.connectionErrors, m.opsFailed, m.connected, m.endpointConnected, m.endpointConnectionErrors, m.skipped, m.breakerOpen, m.poolTotalConns, m.poolIdleConns, m.poolStaleConns}
}

// RespCacheMetricCollectors returns a fresh, unregistered set of the collectors every RESP cache
// backend registers, for the telemetry catalog.
func RespCacheMetricCollectors() []prometheus.Collector {
	return newRespCacheMetricsSet().collectors()
}

// RespCacheEntryMetricCollectors returns a fresh, unregistered set of the collectors a RESP cache
// backend registers with --additional-cache-metrics, for the telemetry catalog.
func RespCacheEntryMetricCollectors() []prometheus.Collector {
	return newRespCacheEntryMetricsSet().collectors()
}

// RespCacheMetricUnits is the unit of each family RespCacheMetricCollectors and
// RespCacheEntryMetricCollectors build, for the telemetry catalog.
var RespCacheMetricUnits = map[string]metrics.FamilyUnit{
	"smartrouter_resp_cache_connection_errors_total":          metrics.Unitless(metrics.UnitlessCount),
	"smartrouter_resp_cache_failed_total":                     metrics.Unitless(metrics.UnitlessCount),
	"smartrouter_resp_cache_connected":                        metrics.Unitless(metrics.UnitlessFlag),
	"smartrouter_resp_cache_endpoint_connected":               metrics.Unitless(metrics.UnitlessFlag),
	"smartrouter_resp_cache_endpoint_connection_errors_total": metrics.Unitless(metrics.UnitlessCount),
	"smartrouter_resp_cache_skipped_total":                    metrics.Unitless(metrics.UnitlessCount),
	"smartrouter_resp_cache_breaker_open":                     metrics.Unitless(metrics.UnitlessFlag),
	"smartrouter_resp_cache_pool_total_conns":                 metrics.Unitless(metrics.UnitlessCount),
	"smartrouter_resp_cache_pool_idle_conns":                  metrics.Unitless(metrics.UnitlessCount),
	"smartrouter_resp_cache_pool_stale_conns":                 metrics.Unitless(metrics.UnitlessCount),
	"smartrouter_resp_cache_entry_body_bytes_total":           metrics.Measured(metrics.UnitBytes),
	"smartrouter_resp_cache_entry_stored_bytes_total":         metrics.Measured(metrics.UnitBytes),
	"smartrouter_resp_cache_entry_lifetime_seconds":           metrics.Measured(metrics.UnitSeconds),
}

// newRespCacheMetricsSet builds the series without registering them. The
// router's own RESP backend registers them once (getRespCacheMetrics); a RESP
// secondary tier (MAG-4778) keeps an unregistered set, so its probes and
// failures never move the series an operator reads as the primary's, and it is
// observed through smartrouter_cache_*{cache_tier="secondary"} and
// /debug/cache-state instead.
func newRespCacheMetricsSet() *respCacheMetricsSet {
	return &respCacheMetricsSet{
		connectionErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "smartrouter_resp_cache_connection_errors_total",
			Help: "Health-probe (PING) failures against the RESP cache backend.",
		}),
		opsFailed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "smartrouter_resp_cache_failed_total",
			Help: "RESP cache operations that failed at the backend (never clean misses), split by op (get|set|sticky_get|sticky_set|observation_get|observation_set|merge_claim_get|merge_claim_set|merge_claim_end) and kind (error|timeout).",
		}, []string{"op", "kind"}),
		connected: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "smartrouter_resp_cache_connected",
			Help: "1 while the last health probe (PING) against every RESP cache endpoint succeeded, 0 after any endpoint failed its probe.",
		}),
		endpointConnected: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "smartrouter_resp_cache_endpoint_connected",
			Help: "Per endpoint: 1 while the last health probe (PING) against it succeeded, 0 after a failed probe. role=write is the write endpoint; role=read is the separate read endpoint when reads are split.",
		}, []string{"role"}),
		endpointConnectionErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "smartrouter_resp_cache_endpoint_connection_errors_total",
			Help: "Per endpoint: health-probe (PING) failures, by role (write | read).",
		}, []string{"role"}),
		skipped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "smartrouter_resp_cache_skipped_total",
			Help: "RESP cache operations skipped without I/O while the breaker on their side was open (endpoint unreachable or slower than its budget), by op (get|set|sticky_get|sticky_set|observation_get|observation_set|merge_claim_get|merge_claim_set|merge_claim_end). Never counted as failed: the backend never saw them.",
		}, []string{"op"}),
		breakerOpen: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "smartrouter_resp_cache_breaker_open",
			Help: "Per side of the relay path: 1 while that side's breaker is open, 0 otherwise. role=write: writes are being skipped (the write endpoint failed writes or its probe); role=read: lookups are being skipped (the read endpoint failed lookups or its probe). Without a read split one breaker stands behind both roles and the two series move together.",
		}, []string{"role"}),
		poolTotalConns: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "smartrouter_resp_cache_pool_total_conns",
			Help: "Connections currently held by the RESP client pool(s) (write + read when split).",
		}),
		poolIdleConns: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "smartrouter_resp_cache_pool_idle_conns",
			Help: "Idle connections in the RESP client pool(s).",
		}),
		poolStaleConns: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "smartrouter_resp_cache_pool_stale_conns",
			Help: "Stale connections removed from the RESP client pool(s).",
		}),
	}
}

// respCacheEntryMetricsSet is what --additional-cache-metrics adds to the RESP backend's series.
// entryBodyBytes and entryStoredBytes add up, per store, the reply bodies written and the values
// the backend holds for them; entryLifetime is the policy those entries live by. Together they
// size the memory a lifetime needs.
type respCacheEntryMetricsSet struct {
	entryBodyBytes   *prometheus.CounterVec
	entryStoredBytes *prometheus.CounterVec
	entryLifetime    *prometheus.GaugeVec
}

var (
	respCacheEntryMetricsOnce sync.Once
	respCacheEntryMetrics     *respCacheEntryMetricsSet
)

// getRespCacheEntryMetrics registers the entry series the first time a backend asks for them
// (WithEntryMetrics), so a router without --additional-cache-metrics exports none of them.
func getRespCacheEntryMetrics() *respCacheEntryMetricsSet {
	respCacheEntryMetricsOnce.Do(func() {
		m := newRespCacheEntryMetricsSet()
		prometheus.MustRegister(m.collectors()...)
		respCacheEntryMetrics = m
	})
	return respCacheEntryMetrics
}

func (m *respCacheEntryMetricsSet) collectors() []prometheus.Collector {
	return []prometheus.Collector{m.entryBodyBytes, m.entryStoredBytes, m.entryLifetime}
}

func newRespCacheEntryMetricsSet() *respCacheEntryMetricsSet {
	return &respCacheEntryMetricsSet{
		entryBodyBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "smartrouter_resp_cache_entry_body_bytes_total",
			Help: "Reply body bytes of the entries the RESP backend stored, before compression, by store (finalized|non_finalized). Counted when the backend accepted the write.",
		}, []string{"store"}),
		entryStoredBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "smartrouter_resp_cache_entry_stored_bytes_total",
			Help: "Bytes of the values the RESP backend stored for those entries, by store (finalized|non_finalized). A value is the body, gzipped when it is 1 KiB or more and gzip makes it smaller, in base64 inside a JSON envelope. Over smartrouter_resp_cache_entry_body_bytes_total it is how much of a reply the backend holds.",
		}, []string{"store"}),
		entryLifetime: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "smartrouter_resp_cache_entry_lifetime_seconds",
			Help: "The lifetimes the RESP backend gives its entries, with their multipliers applied. entry=finalized: a settled answer. entry=non_finalized: the floor of a recent answer, whose lifetime is the larger of this and an eighth of the chain's block time. entry=node_errors: the cap on a cached node error.",
		}, []string{"entry"}),
	}
}

// The store label of the two entry byte counters, the same two values as
// smartrouter_cache_writes_total's.
func respCacheStoreLabel(finalized bool) string {
	if finalized {
		return common.CacheStoreFinalized
	}
	return common.CacheStoreNonFinalized
}

// recordEntryStored adds one stored entry's body and value sizes.
func (m *respCacheEntryMetricsSet) recordEntryStored(finalized bool, bodyBytes, storedBytes int) {
	store := respCacheStoreLabel(finalized)
	m.entryBodyBytes.WithLabelValues(store).Add(float64(bodyBytes))
	m.entryStoredBytes.WithLabelValues(store).Add(float64(storedBytes))
}

// publishLifetimes sets the lifetime gauges once, from the policy the backend applies. A backend
// without the entry series (a nil set) publishes nothing.
func (m *respCacheEntryMetricsSet) publishLifetimes(lifetimes *CacheLifetimes) {
	if m == nil || lifetimes == nil {
		return
	}
	m.entryLifetime.WithLabelValues("finalized").Set(lifetimes.FinalizedSeconds)
	m.entryLifetime.WithLabelValues("non_finalized").Set(lifetimes.NonFinalizedSeconds)
	m.entryLifetime.WithLabelValues("node_errors").Set(lifetimes.NodeErrorsSeconds)
}

// recordOpFailure counts a backend-level operation failure; timeouts are
// distinguished so saturation is separable from outage on dashboards. Deadline
// exhaustion (the caller's budget) and network timeouts (read/write limits)
// classify as timeouts — the backend was reachable and did not answer in time.
//
// A failure to CONNECT is an outage whatever the operation's own error looked
// like, and is asked first, because on reads it is the only thing the timeout
// test can get wrong: a caller budget that expired while the endpoint was
// refusing connections is an outage the budget merely hid, which a read's
// budget — a fraction of the dial budget — did on every read of a dead cache
// before ErrEndpointUnreachable carried the reason out (MAG-3653). The store
// records that only for a dial the path answered (refused, no route, no such
// name); a dial that merely timed out could as well be a healthy backend too far
// away, and stays a timeout here.
func (m *respCacheMetricsSet) recordOpFailure(op string, err error) {
	m.opsFailed.WithLabelValues(op, respCacheFailureKind(err)).Inc()
}

func respCacheFailureKind(err error) string {
	// Asked first: an endpoint the store could not reach is an outage however the
	// failure that reported it happened to look.
	if errors.Is(err, redisstore.ErrEndpointUnreachable) {
		return respCacheFailureKindError
	}
	var netErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) {
		return respCacheFailureKindTimeout
	}
	return respCacheFailureKindError
}
