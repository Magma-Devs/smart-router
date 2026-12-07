package metrics

import (
	"fmt"
	"slices"
	"sort"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// LabelAlias is a label's canonical name, written beside the name a family has always used. The
// canonical names are method, endpoint_id and spec (docs/METRICS.md, "Label names").
type LabelAlias struct {
	From, To string
}

var (
	// AliasMethod writes method beside function.
	AliasMethod = LabelAlias{From: "function", To: "method"}
	// AliasEndpointID writes endpoint_id beside provider_address.
	AliasEndpointID = LabelAlias{From: "provider_address", To: "endpoint_id"}
	// AliasProviderEndpointID writes endpoint_id beside provider.
	AliasProviderEndpointID = LabelAlias{From: "provider", To: "endpoint_id"}
	// AliasSpec writes spec beside chain_id.
	AliasSpec = LabelAlias{From: "chain_id", To: "spec"}
)

// aliasCollector exposes inner's series with each alias's canonical label added, carrying the value
// of the label it copies. The value is read off each series as it is scraped, so the canonical label
// is a function of the old one: it adds no series. The setters keep writing inner with its own
// labels.
type aliasCollector struct {
	inner   prometheus.Collector
	aliases []LabelAlias
	outer   map[*prometheus.Desc]*prometheus.Desc
	descs   []*prometheus.Desc
}

// WithLabelAliases wraps inner, a collector of one or more families, so its series carry each
// alias's canonical label as well. Every family must have each alias's From label and none of its
// To labels.
func WithLabelAliases(inner prometheus.Collector, aliases ...LabelAlias) (prometheus.Collector, error) {
	collector := &aliasCollector{inner: inner, aliases: aliases, outer: map[*prometheus.Desc]*prometheus.Desc{}}
	descs := make(chan *prometheus.Desc, 4)
	go func() {
		inner.Describe(descs)
		close(descs)
	}()
	var failure error
	for desc := range descs {
		if failure != nil {
			continue
		}
		parts, err := DescPartsOf(desc)
		if err != nil {
			failure = err
			continue
		}
		labels := slices.Clone(parts.Labels)
		for _, alias := range aliases {
			if !slices.Contains(parts.Labels, alias.From) || slices.Contains(parts.Labels, alias.To) {
				failure = fmt.Errorf("%s: cannot write %s beside %s, its labels are %v", parts.Name, alias.To, alias.From, parts.Labels)
				break
			}
			labels = append(labels, alias.To)
		}
		outer := prometheus.NewDesc(parts.Name, parts.Help, labels, parts.ConstLabels)
		collector.outer[desc] = outer
		collector.descs = append(collector.descs, outer)
	}
	if failure != nil {
		return nil, failure
	}
	return collector, nil
}

// Unwrap is the collector the setters write.
func (a *aliasCollector) Unwrap() prometheus.Collector { return a.inner }

// Describe implements prometheus.Collector.
func (a *aliasCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, desc := range a.descs {
		ch <- desc
	}
}

// Collect implements prometheus.Collector.
func (a *aliasCollector) Collect(ch chan<- prometheus.Metric) {
	inner := make(chan prometheus.Metric, 64)
	go func() {
		a.inner.Collect(inner)
		close(inner)
	}()
	for metric := range inner {
		outer, known := a.outer[metric.Desc()]
		if !known {
			ch <- metric
			continue
		}
		written := &dto.Metric{}
		if err := metric.Write(written); err != nil {
			ch <- prometheus.NewInvalidMetric(outer, err)
			continue
		}
		labels := slices.Clone(written.GetLabel())
		for _, alias := range a.aliases {
			for _, pair := range written.GetLabel() {
				if pair.GetName() == alias.From {
					labels = append(labels, &dto.LabelPair{Name: &alias.To, Value: pair.Value})
				}
			}
		}
		sort.Slice(labels, func(i, j int) bool { return labels[i].GetName() < labels[j].GetName() })
		ch <- &aliasedMetric{desc: outer, labels: labels, written: written}
	}
}

// aliasedMetric is one series of an aliasCollector: the inner series' value under the outer labels.
type aliasedMetric struct {
	desc    *prometheus.Desc
	labels  []*dto.LabelPair
	written *dto.Metric
}

func (m *aliasedMetric) Desc() *prometheus.Desc { return m.desc }

func (m *aliasedMetric) Write(out *dto.Metric) error {
	out.Label = m.labels
	out.Counter = m.written.Counter
	out.Gauge = m.written.Gauge
	out.Histogram = m.written.Histogram
	out.Summary = m.written.Summary
	out.Untyped = m.written.Untyped
	out.TimestampMs = m.written.TimestampMs
	return nil
}

// registerAliased registers inner behind its label aliases and returns the collector the setters
// write: inner, or the inner of the identical aliased collector registered before it.
func registerAliased[T prometheus.Collector](registerer prometheus.Registerer, inner T, onFailure RegisterFailurePolicy, aliases ...LabelAlias) T {
	wrapped, err := WithLabelAliases(inner, aliases...)
	if err != nil {
		panic(err)
	}
	registered := RegisterOrReuse(registerer, wrapped, onFailure)
	if existing, ok := registered.(*aliasCollector); ok {
		if reused, ok := existing.inner.(T); ok {
			return reused
		}
	}
	return inner
}
