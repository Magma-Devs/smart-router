package telemetrycatalog

import (
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// Recorder is a prometheus.Registerer that keeps every collector it is given, on a registry of its
// own so a duplicate is refused as the router's registry would refuse it.
type Recorder struct {
	mu         sync.Mutex
	registry   *prometheus.Registry
	collectors []prometheus.Collector
}

// NewRecorder returns an empty Recorder.
func NewRecorder() *Recorder {
	return &Recorder{registry: prometheus.NewRegistry()}
}

// Register implements prometheus.Registerer.
func (r *Recorder) Register(c prometheus.Collector) error {
	if err := r.registry.Register(c); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.collectors = append(r.collectors, c)
	return nil
}

// MustRegister implements prometheus.Registerer.
func (r *Recorder) MustRegister(cs ...prometheus.Collector) {
	for _, c := range cs {
		if err := r.Register(c); err != nil {
			panic(err)
		}
	}
}

// Unregister implements prometheus.Registerer.
func (r *Recorder) Unregister(c prometheus.Collector) bool {
	return r.registry.Unregister(c)
}

// Collectors returns what was registered, in order.
func (r *Recorder) Collectors() []prometheus.Collector {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]prometheus.Collector(nil), r.collectors...)
}

// descPattern reads prometheus.Desc.String(), the only exported view of a descriptor's name, help
// and labels. TestDescribe_ReadsEveryPart pins it against the client library's format.
var descPattern = regexp.MustCompile(`^Desc\{fqName: ("(?:[^"\\]|\\.)*"), help: ("(?:[^"\\]|\\.)*"), unit: ("(?:[^"\\]|\\.)*"), constLabels: \{(.*)\}, variableLabels: \{(.*)\}\}$`)

// constLabelPattern reads one name="value" pair of a descriptor's const labels.
var constLabelPattern = regexp.MustCompile(`([a-zA-Z_][a-zA-Z0-9_]*)=("(?:[^"\\]|\\.)*")`)

// Describe returns the families collector registers, each with component set.
func Describe(collector prometheus.Collector, component string) ([]Metric, error) {
	descs := make(chan *prometheus.Desc, 16)
	go func() {
		collector.Describe(descs)
		close(descs)
	}()
	var out []Metric
	for desc := range descs {
		if err := desc.Err(); err != nil {
			return nil, err
		}
		metric, err := parseDesc(desc.String())
		if err != nil {
			return nil, err
		}
		metricType, err := typeOf(collector)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", metric.Name, err)
		}
		metric.Type = metricType
		metric.Component = component
		out = append(out, metric)
	}
	return out, nil
}

func parseDesc(text string) (Metric, error) {
	parts := descPattern.FindStringSubmatch(text)
	if parts == nil {
		return Metric{}, fmt.Errorf("unreadable descriptor %q", text)
	}
	name, err := strconv.Unquote(parts[1])
	if err != nil {
		return Metric{}, err
	}
	help, err := strconv.Unquote(parts[2])
	if err != nil {
		return Metric{}, err
	}
	metric := Metric{Name: name, Help: help, Labels: []string{}}
	for _, pair := range constLabelPattern.FindAllStringSubmatch(parts[4], -1) {
		value, err := strconv.Unquote(pair[2])
		if err != nil {
			return Metric{}, err
		}
		if metric.ConstLabels == nil {
			metric.ConstLabels = map[string]string{}
		}
		metric.ConstLabels[pair[1]] = value
	}
	if parts[5] != "" {
		for _, label := range strings.Split(parts[5], ",") {
			// A constrained label prints as c(name).
			label = strings.TrimSuffix(strings.TrimPrefix(label, "c("), ")")
			metric.Labels = append(metric.Labels, label)
		}
	}
	return metric, nil
}

// typeOf is the family type of collector: a vector by its Go type, a single metric by what it
// writes.
func typeOf(collector prometheus.Collector) (string, error) {
	switch collector.(type) {
	case *prometheus.CounterVec:
		return "counter", nil
	case *prometheus.GaugeVec:
		return "gauge", nil
	case *prometheus.HistogramVec:
		return "histogram", nil
	case *prometheus.SummaryVec:
		return "summary", nil
	}
	metrics := make(chan prometheus.Metric, 16)
	go func() {
		collector.Collect(metrics)
		close(metrics)
	}()
	found := ""
	for metric := range metrics {
		var written dto.Metric
		if err := metric.Write(&written); err != nil {
			return "", err
		}
		switch {
		case written.Counter != nil:
			found = "counter"
		case written.Gauge != nil:
			found = "gauge"
		case written.Histogram != nil:
			found = "histogram"
		case written.Summary != nil:
			found = "summary"
		default:
			found = "untyped"
		}
	}
	if found == "" {
		return "", fmt.Errorf("collector %T writes no metric and is no known vector", collector)
	}
	return found, nil
}

// unitSuffixes are the base units a family name may end in, before a counter's _total.
var unitSuffixes = []string{"seconds", "milliseconds", "bytes"}

// SuffixUnit is the base unit the name ends in, before a counter's _total; "" when it ends in
// none. A family's declared unit agrees with it.
func SuffixUnit(name string) string {
	base := strings.TrimSuffix(name, "_total")
	for _, unit := range unitSuffixes {
		if strings.HasSuffix(base, "_"+unit) {
			return unit
		}
	}
	return ""
}

// SortMetrics orders families by name, and the rows of a family both processes serve by component,
// so the file's order is stable whatever the registration order.
func SortMetrics(metrics []Metric) {
	sort.Slice(metrics, func(i, j int) bool {
		if metrics[i].Name != metrics[j].Name {
			return metrics[i].Name < metrics[j].Name
		}
		return metrics[i].Component < metrics[j].Component
	})
}
