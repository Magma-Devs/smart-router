package performance

import (
	"context"
	"errors"
	"net"
	"sync"

	"github.com/magma-Devs/smart-router/ecosystem/cache/redisstore"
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

// RespCacheMetricCollectors returns a fresh, unregistered set of the RESP cache backend's
// collectors, for the telemetry catalog.
func RespCacheMetricCollectors() []prometheus.Collector {
	return newRespCacheMetricsSet().collectors()
}

// RespCacheMetricUnits is the unit of each family RespCacheMetricCollectors builds, for the
// telemetry catalog.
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
			Help: "RESP cache operations that failed at the backend (never clean misses), split by op (get|set|sticky_get|sticky_set|observation_get|observation_set) and kind (error|timeout).",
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
			Help: "RESP cache operations skipped without I/O while the breaker on their side was open (endpoint unreachable or slower than its budget), by op (get|set|sticky_get|sticky_set|observation_get|observation_set). Never counted as failed: the backend never saw them.",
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
