package cache

import (
	"net/http"
	"sync"

	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const (
	totalHitsKey    = "total_hits"
	totalMissesKey  = "total_misses"
	totalExpiredKey = "total_expired"
)

type CacheMetrics struct {
	lock             sync.RWMutex
	totalHits        *prometheus.CounterVec
	totalMisses      *prometheus.CounterVec
	totalExpired     *prometheus.CounterVec
	currentCacheSize *prometheus.Gauge
	apiSpecifics     *prometheus.GaugeVec
}

func NewCacheMetricsServer(listenAddress string) *CacheMetrics {
	if listenAddress == metrics.DisabledFlagOption {
		utils.FormatWarning("prometheus endpoint inactive, option is disabled", nil)
		return nil
	}
	built := newCacheMetrics()
	prometheus.MustRegister(built.collectors()...)
	// Serve metrics on a dedicated mux rather than http.DefaultServeMux. A nil
	// handler would serve the default mux, which any blank `net/http/pprof`
	// import elsewhere in the binary silently populates with /debug/pprof/* —
	// exposing heap/goroutine dumps and CPU profiling (a DoS lever) on this
	// listener. An explicit mux serves only the routes we register here.
	mux := http.NewServeMux()
	mux.Handle("/metrics", newMetricsPageHandler(prometheus.DefaultRegisterer, prometheus.DefaultGatherer))
	go func() {
		utils.FormatInfo("prometheus endpoint listening", utils.Attribute{Key: "Listen Address", Value: listenAddress})
		http.ListenAndServe(listenAddress, mux) //nolint:errcheck
	}()

	built.totalExpired.WithLabelValues(totalExpiredKey).Add(0)
	(*built.currentCacheSize).Set(0)
	return built
}

// newCacheMetrics builds the cache server's collectors, unregistered.
func newCacheMetrics() *CacheMetrics {
	currentCacheSize := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "cache_current_size",
		Help: "The current number of items in the cache.",
	})
	return &CacheMetrics{
		totalHits: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cache_total_hits",
			Help: "The total number of hits the cache server managed to reply.",
		}, []string{totalHitsKey}),
		totalMisses: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cache_total_misses",
			Help: "The total number of misses the cache server could not reply.",
		}, []string{totalMissesKey}),
		totalExpired: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cache_total_expired",
			Help: "The total number of expired/evicted keys from the cache.",
		}, []string{totalExpiredKey}),
		currentCacheSize: &currentCacheSize,
		apiSpecifics: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "cache_api_specifics",
			Help: "api specific information",
		}, []string{"requested_block", "chain_id", "result"}),
	}
}

// collectors are what the cache server registers: cache_api_specifics carries spec beside chain_id.
func (c *CacheMetrics) collectors() []prometheus.Collector {
	apiSpecifics, err := metrics.WithLabelAliases(c.apiSpecifics, metrics.AliasSpec)
	if err != nil {
		panic(err)
	}
	return []prometheus.Collector{c.totalHits, c.totalMisses, c.totalExpired, *c.currentCacheSize, apiSpecifics}
}

// MetricCollectors returns a fresh, unregistered set of the cache server's collectors, for the
// telemetry catalog.
func MetricCollectors() []prometheus.Collector {
	return newCacheMetrics().collectors()
}

// MetricUnits is the unit of each family the cache server registers, for the telemetry catalog:
// those MetricCollectors builds and its metrics page's own, which the client library names.
var MetricUnits = map[string]metrics.FamilyUnit{
	"cache_total_hits":    metrics.Unitless(metrics.UnitlessCount),
	"cache_total_misses":  metrics.Unitless(metrics.UnitlessCount),
	"cache_total_expired": metrics.Unitless(metrics.UnitlessCount),
	"cache_current_size":  metrics.Unitless(metrics.UnitlessCount),
	"cache_api_specifics": metrics.Unitless(metrics.UnitlessCount),

	"promhttp_metric_handler_requests_in_flight": metrics.Unitless(metrics.UnitlessCount),
	"promhttp_metric_handler_requests_total":     metrics.Unitless(metrics.UnitlessCount),
}

// newMetricsPageHandler serves /metrics as promhttp.Handler() does, from the given registry. The
// client library registers the page's scrape counter and in-flight gauge on registerer; with no
// registry in the handler's options it registers no error counter.
func newMetricsPageHandler(registerer prometheus.Registerer, gatherer prometheus.Gatherer) http.Handler {
	return promhttp.InstrumentMetricHandler(registerer, promhttp.HandlerFor(gatherer, promhttp.HandlerOpts{}))
}

// RegisterMetricsPage registers on registerer what the cache server's metrics page registers for
// itself, for the telemetry catalog.
func RegisterMetricsPage(registerer prometheus.Registerer) {
	newMetricsPageHandler(registerer, prometheus.NewRegistry())
}

func (c *CacheMetrics) addHit() {
	if c == nil {
		return
	}
	c.totalHits.WithLabelValues(totalHitsKey).Add(1)
}

func (c *CacheMetrics) addMiss() {
	if c == nil {
		return
	}
	c.totalMisses.WithLabelValues(totalMissesKey).Add(1)
}

func (c *CacheMetrics) AddApiSpecific(block int64, chainId string, hit bool) {
	if c == nil {
		return
	}
	requestedBlock := "specific"
	if spectypes.LATEST_BLOCK == block {
		requestedBlock = "latest"
	} else if spectypes.NOT_APPLICABLE == block {
		requestedBlock = "not applicable"
	}

	c.lock.Lock()
	defer c.lock.Unlock()
	if hit {
		c.apiSpecificWithMethodIfNeeded(requestedBlock, chainId, "hit")
		c.addHit()
	} else {
		c.apiSpecificWithMethodIfNeeded(requestedBlock, chainId, "miss")
		c.addMiss()
	}
}

func (c *CacheMetrics) apiSpecificWithMethodIfNeeded(requestedBlock, chainId, hitOrMiss string) {
	c.apiSpecifics.WithLabelValues(requestedBlock, chainId, hitOrMiss).Add(1)
}

func (c *CacheMetrics) AddExpired() {
	if c == nil {
		return
	}
	c.totalExpired.WithLabelValues(totalExpiredKey).Add(1)
}

func (c *CacheMetrics) SetCacheSize(size int64) {
	if c == nil {
		return
	}
	(*c.currentCacheSize).Set(float64(size))
}
