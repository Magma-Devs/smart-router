package telemetrycatalog

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	zerolog "github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// Describe reads a family's name, help (quotes and all), const and variable labels and type off the
// client library's descriptor, for vectors and single metrics alike.
func TestDescribe_ReadsEveryPart(t *testing.T) {
	cases := []struct {
		name      string
		collector prometheus.Collector
		want      Metric
	}{
		{
			"counter vector with const labels",
			prometheus.NewCounterVec(prometheus.CounterOpts{
				Name:        "t_requests_total",
				Help:        `Requests, "quoted", with a \ backslash.`,
				ConstLabels: prometheus.Labels{"pool": `a"b`},
			}, []string{"spec", "method"}),
			Metric{Name: "t_requests_total", Type: "counter", Help: `Requests, "quoted", with a \ backslash.`, Labels: []string{"spec", "method"}, ConstLabels: map[string]string{"pool": `a"b`}, Component: "router"},
		},
		{
			"gauge",
			prometheus.NewGauge(prometheus.GaugeOpts{Name: "t_size", Help: "size"}),
			Metric{Name: "t_size", Type: "gauge", Help: "size", Labels: []string{}, Component: "router"},
		},
		{
			"histogram vector in milliseconds",
			prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "t_latency_milliseconds", Help: "h"}, []string{"spec"}),
			Metric{Name: "t_latency_milliseconds", Type: "histogram", Help: "h", Labels: []string{"spec"}, Component: "router"},
		},
		{
			"histogram in seconds",
			prometheus.NewHistogram(prometheus.HistogramOpts{Name: "t_wait_seconds", Help: "h"}),
			Metric{Name: "t_wait_seconds", Type: "histogram", Help: "h", Labels: []string{}, Component: "router"},
		},
		{
			"counter in bytes",
			prometheus.NewCounter(prometheus.CounterOpts{Name: "t_sent_bytes_total", Help: "c"}),
			Metric{Name: "t_sent_bytes_total", Type: "counter", Help: "c", Labels: []string{}, Component: "router"},
		},
		{
			"summary vector with a constrained label",
			prometheus.V2.NewSummaryVec(prometheus.SummaryVecOpts{
				SummaryOpts:    prometheus.SummaryOpts{Name: "t_rtt", Help: "s"},
				VariableLabels: prometheus.ConstrainedLabels{{Name: "host", Constraint: func(v string) string { return v }}},
			}),
			Metric{Name: "t_rtt", Type: "summary", Help: "s", Labels: []string{"host"}, Component: "router"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			described, err := Describe(tc.collector, "router")
			require.NoError(t, err)
			require.Equal(t, []Metric{tc.want}, described)
		})
	}
}

// SuffixUnit reads the base unit a name ends in, before a counter's _total, and nothing else.
func TestSuffixUnit(t *testing.T) {
	for name, want := range map[string]string{
		"t_latency_milliseconds": "milliseconds",
		"t_wait_seconds":         "seconds",
		"t_sent_bytes_total":     "bytes",
		"t_seconds_spent_total":  "",
		"t_requests_total":       "",
		"t_size":                 "",
	} {
		require.Equal(t, want, SuffixUnit(name), name)
	}
}

// SortMetrics orders by name, and the rows of one name by component, whatever order they arrive in.
func TestSortMetrics_OrdersOneNameByComponent(t *testing.T) {
	rows := []Metric{
		{Name: "t_b", Component: "router"},
		{Name: "t_a", Component: "router"},
		{Name: "t_a", Component: "cache"},
	}
	SortMetrics(rows)
	require.Equal(t, []Metric{
		{Name: "t_a", Component: "cache"},
		{Name: "t_a", Component: "router"},
		{Name: "t_b", Component: "router"},
	}, rows)
}

// The recorder keeps what it is given and refuses a duplicate, as a registry does.
func TestRecorder_KeepsWhatItRegisters(t *testing.T) {
	recorder := NewRecorder()
	first := prometheus.NewCounter(prometheus.CounterOpts{Name: "t_one_total", Help: "c"})
	recorder.MustRegister(first)
	require.Error(t, recorder.Register(prometheus.NewCounter(prometheus.CounterOpts{Name: "t_one_total", Help: "c"})))
	require.Equal(t, []prometheus.Collector{first}, recorder.Collectors())
}

// ObjectFields keeps the marshaller's order and types, and marks always the fields the least object
// carries.
func TestObjectFields(t *testing.T) {
	fields, err := ObjectFields(
		[]byte(`{"event":"e","schema":2,"ok":true,"n":null,"list":[{"a":1}],"obj":{"b":"c"},"opt":"x"}`),
		[]byte(`{"event":"e","schema":2,"ok":false}`),
	)
	require.NoError(t, err)
	require.Equal(t, []Field{
		{Name: "event", Type: "string", Always: true},
		{Name: "schema", Type: "number", Always: true},
		{Name: "ok", Type: "boolean", Always: true},
		{Name: "n", Type: "null"},
		{Name: "list", Type: "array"},
		{Name: "obj", Type: "object"},
		{Name: "opt", Type: "string"},
	}, fields)

	_, err = ObjectFields([]byte(`{"a":1}`), []byte(`{"a":1,"b":2}`))
	require.Error(t, err, "a field only the least object writes")
	_, err = ObjectFields([]byte(`{"a":1,"a":2}`), []byte(`{}`))
	require.Error(t, err, "a field written twice")
	_, err = ObjectFields([]byte(`[1]`), []byte(`{}`))
	require.Error(t, err, "not an object")
}

// optionalNote writes n always and note only when it is set.
type optionalNote struct {
	n    int
	note string
}

func (o optionalNote) MarshalZerologObject(event *zerolog.Event) {
	event.Int("n", o.n)
	if o.note != "" {
		event.Str("note", o.note)
	}
}

// MarshalledFields reads the fields off a marshaller's own output, and SetItems puts the fields of
// the objects inside a field on it, refusing a field the full object did not write.
func TestMarshalledFieldsAndSetItems(t *testing.T) {
	require.JSONEq(t, `{"n":1,"note":"x"}`, string(MarshalledObject(optionalNote{n: 1, note: "x"})))

	fields, err := MarshalledFields(optionalNote{n: 1, note: "x"}, optionalNote{})
	require.NoError(t, err)
	require.Equal(t, []Field{{Name: "n", Type: "number", Always: true}, {Name: "note", Type: "string"}}, fields)

	items := []Field{{Name: "inner", Type: "string", Always: true}}
	require.NoError(t, SetItems(fields, "note", items))
	require.Equal(t, items, fields[1].Items)
	require.Nil(t, fields[0].Items)
	require.Error(t, SetItems(fields, "absent", items), "a field the full object did not write")
}
