package holdoff

import (
	"net/url"
	"strings"
	"time"

	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

// Registry events surface as metrics so a vendor cap tripping in production shows on a
// dashboard instead of only in debug logs. Instrumented here, at the registry, so every
// consumer path (re-verify, hot path, ws subscriptions) is covered
// uniformly and a new consumer cannot forget to wire it. Registration is best-effort: an
// existing collector is reused (tests, repeated init), and a failure never panics.
var (
	holdoffEvents    *prometheus.CounterVec
	holdoffDurations *prometheus.HistogramVec
)

const (
	eventRecorded   = "recorded"
	eventEscalated  = "escalated"
	eventCleared    = "cleared"
	eventSuppressed = "suppressed"
)

func init() {
	holdoffEvents = metrics.RegisterOrReuse(prometheus.DefaultRegisterer, newHoldoffEvents(), metrics.KeepUnregisteredOnFailure)
	holdoffDurations = metrics.RegisterOrReuse(prometheus.DefaultRegisterer, newHoldoffDurations(), metrics.KeepUnregisteredOnFailure)
}

func newHoldoffEvents() *prometheus.CounterVec {
	return prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_rate_limit_holdoffs_total",
		Help: "Rate-limit hold-off registry events: recorded (a rate-limit refusal held an endpoint off, or a Retry-After extended the pause), escalated (a vendor's hold-off widened to the whole provider entry: its name on one chain and api-interface), cleared (an answer dropped the penalty), suppressed (a rate-limit refusal arrived while its endpoint was already held off, by its own hold-off or its provider's escalation).",
	}, []string{"provider", "event"})
}

func newHoldoffDurations() *prometheus.HistogramVec {
	return prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "smartrouter_rate_limit_holdoff_seconds",
		Help:    "Applied hold-off durations, showing upstream Retry-After magnitudes against the exponential default.",
		Buckets: []float64{15, 30, 60, 120, 300, 600, 1800, 3600},
	}, []string{"provider"})
}

// MetricCollectors returns a fresh, unregistered copy of the collectors this package registers at
// init, for the telemetry catalog.
func MetricCollectors() []prometheus.Collector {
	return []prometheus.Collector{newHoldoffEvents(), newHoldoffDurations()}
}

// MetricUnits is the unit of each family MetricCollectors builds, for the telemetry catalog.
var MetricUnits = map[string]metrics.FamilyUnit{
	"smartrouter_rate_limit_holdoffs_total":  metrics.Unitless(metrics.UnitlessCount),
	"smartrouter_rate_limit_holdoff_seconds": metrics.Measured(metrics.UnitSeconds),
}

// providerLabel makes a registry key safe as a metric label. The ws path keys the
// registry by node URL, and node URLs can embed API keys in their path or query — those
// must never become a Prometheus series. URL-shaped keys are reduced to scheme://host;
// a ProviderKey is labelled with the provider name alone, as before it was scoped.
func providerLabel(provider string) string {
	if !strings.Contains(provider, "://") {
		if i := strings.LastIndex(provider, providerScopeSeparator); i >= 0 {
			return provider[i+len(providerScopeSeparator):]
		}
		return provider
	}
	u, err := url.Parse(provider)
	if err != nil || u.Host == "" {
		return "invalid-url"
	}
	return u.Scheme + "://" + u.Host
}

func (r *Registry) metricRecorded(provider string, applied time.Duration) {
	if r.unmetered {
		return
	}
	label := providerLabel(provider)
	holdoffEvents.WithLabelValues(label, eventRecorded).Inc()
	holdoffDurations.WithLabelValues(label).Observe(applied.Seconds())
}

func (r *Registry) metricEscalated(provider string) {
	if r.unmetered {
		return
	}
	holdoffEvents.WithLabelValues(providerLabel(provider), eventEscalated).Inc()
}

func (r *Registry) metricCleared(provider string) {
	if r.unmetered {
		return
	}
	holdoffEvents.WithLabelValues(providerLabel(provider), eventCleared).Inc()
}

// metricSuppressed counts a 429 that landed while its url was already held off, by its own
// hold-off or by its provider's escalation. Inside the url's own hold-off it adds no strike and,
// unless its Retry-After asks for longer, changes nothing, so recorded does not see it. This count
// is how hard the vendor kept refusing while the router was already backing off: the requests
// already in flight when the hold-off began, and any sent past it. The value is Part I R-H's:
// "They are counted (smartrouter_rate_limit_holdoffs_total{event="suppressed"}), not punished."
func (r *Registry) metricSuppressed(provider string) {
	if r.unmetered {
		return
	}
	holdoffEvents.WithLabelValues(providerLabel(provider), eventSuppressed).Inc()
}
