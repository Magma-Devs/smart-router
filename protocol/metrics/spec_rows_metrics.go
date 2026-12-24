package metrics

import (
	"sync"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/prometheus/client_golang/prometheus"
)

var specRowsMetricsOnce sync.Once

// InitSpecRowsMetrics registers the side by side's counters (PRD PER-CHAIN-ERROR-CLASSIFICATION §7
// Step 1, §9; MAG-5606) and wires them as common's spec-rows callback. Call once at startup, beside
// InitErrorMetrics.
//
// Cardinality: row_id is bounded by the rows the bundled specs carry (about 90 at Step 1), code_error
// and spec_error by the registry and the chains' own verdicts, chain_id by the live chains and
// apiInterface by five values. A series exists only for a comparison that happened: a chain whose rows
// match nothing writes none.
func InitSpecRowsMetrics() {
	specRowsMetricsOnce.Do(func() {
		hits := registerAliased(prometheus.DefaultRegisterer, newSpecRowsHitsCounter(), func(err error) {
			utils.FormatWarning("failed to register smartrouter_spec_error_rows_hits_total; it will not appear in /metrics scrapes", err)
		}, AliasSpec)
		mismatches := registerAliased(prometheus.DefaultRegisterer, newSpecRowsMismatchCounter(), func(err error) {
			utils.FormatWarning("failed to register smartrouter_spec_error_rows_mismatch_total; it will not appear in /metrics scrapes", err)
		}, AliasSpec)
		common.SetSpecRowsCallback(func(comparison common.SpecRowsComparison) {
			rowID := ""
			if comparison.Row != nil {
				rowID = comparison.Row.ID
				hits.WithLabelValues(comparison.ChainID, comparison.APIInterface, rowID, comparison.Scope).Inc()
			}
			if comparison.Kind != "" {
				mismatches.WithLabelValues(comparison.ChainID, comparison.APIInterface, comparison.Kind, rowID,
					comparison.CodeError, comparison.SpecError, comparison.Scope).Inc()
			}
		})
	})
}

// newSpecRowsHitsCounter builds smartrouter_spec_error_rows_hits_total.
func newSpecRowsHitsCounter() *prometheus.CounterVec {
	return prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_spec_error_rows_hits_total",
		Help: "Node errors a chain's spec row read at the family stage, per row (PRD §7 Step 1, MAG-5606): which rows matter. Counted beside the router's own rows on every node error, whatever the switch stage; a hit acts only where the stage lets spec rows act (MAG-5609). scope: read or write (a stateful api).",
	}, []string{"chain_id", "apiInterface", "row_id", "scope"})
}

// newSpecRowsMismatchCounter builds smartrouter_spec_error_rows_mismatch_total.
func newSpecRowsMismatchCounter() *prometheus.CounterVec {
	return prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "smartrouter_spec_error_rows_mismatch_total",
		Help: "Node errors on which a chain's spec rows and the router's family rows disagree at the family stage (PRD §7 Step 1, MAG-5606), the switch's criterion (MAG-5609: reads after 7 days with none on reads, writes after 7 more days with none on writes, each window on one pinned commit). kind=differ: both read the reply, with different verdicts (code_error, spec_error). kind=code_only: a family row read it and no spec row did, counted even when the transport rows give the same final verdict, since the table deletion would lose that coverage. kind=spec_only: a spec row read it and no family row did. row_id is the spec row, \"\" for code_only. scope: read or write.",
	}, []string{"chain_id", "apiInterface", "kind", "row_id", "code_error", "spec_error", "scope"})
}

// SpecRowsMetricCollectors returns a fresh, unregistered copy of what InitSpecRowsMetrics registers,
// for the telemetry catalog.
func SpecRowsMetricCollectors() []prometheus.Collector {
	collectors := make([]prometheus.Collector, 0, 2)
	for _, counter := range []*prometheus.CounterVec{newSpecRowsHitsCounter(), newSpecRowsMismatchCounter()} {
		aliased, err := WithLabelAliases(counter, AliasSpec)
		if err != nil {
			panic(err)
		}
		collectors = append(collectors, aliased)
	}
	return collectors
}
