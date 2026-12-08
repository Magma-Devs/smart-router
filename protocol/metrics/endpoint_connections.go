package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/magma-Devs/smart-router/protocol/common"
)

// The transport label of the rpc_endpoint_connection* families.
const (
	ConnTransportHTTP      = "http"
	ConnTransportWebSocket = "websocket"
	ConnTransportGRPC      = "grpc"
)

// endpointConnections reports the connections opened to one provider entry over one transport. It
// holds its collectors, so a request's report is one increment and no label lookup.
type endpointConnections struct {
	opened   prometheus.Counter
	failures map[common.UpstreamConnStage]prometheus.Counter
	setup    map[common.UpstreamConnStage]prometheus.Observer
	// newConn and reusedConn are HTTP's alone.
	newConn, reusedConn prometheus.Counter
}

// connStages are the steps a transport's connection can fail in, and those that are timed.
func connStages(transport string, secure bool) (failing, timed []common.UpstreamConnStage) {
	timed = []common.UpstreamConnStage{common.UpstreamConnStageDial}
	if secure {
		timed = append(timed, common.UpstreamConnStageTLS)
	}
	failing = timed
	if transport != ConnTransportHTTP {
		failing = append(failing[:len(failing):len(failing)], common.UpstreamConnStageHandshake)
	}
	return failing, timed
}

// EndpointConnections returns what reports the connections opened to endpointID, the provider entry's
// name, over transport. secure says its url uses TLS. The counters exist from here on, at zero. nil
// when the router serves no metrics.
func (m *SmartRouterMetricsManager) EndpointConnections(spec, apiInterface, endpointID, transport string, secure bool) common.UpstreamConnObserver {
	if m == nil {
		return nil
	}
	failing, timed := connStages(transport, secure)
	c := &endpointConnections{
		opened:   m.endpointConnectionsOpened.WithLabelValues(spec, apiInterface, endpointID, transport),
		failures: make(map[common.UpstreamConnStage]prometheus.Counter, len(failing)),
		setup:    make(map[common.UpstreamConnStage]prometheus.Observer, len(timed)),
	}
	for _, stage := range failing {
		c.failures[stage] = m.endpointConnectionFailures.WithLabelValues(spec, apiInterface, endpointID, transport, string(stage))
	}
	for _, stage := range timed {
		c.setup[stage] = m.endpointConnectionSetup.WithLabelValues(spec, apiInterface, endpointID, transport, string(stage))
	}
	if transport == ConnTransportHTTP {
		c.newConn = m.endpointHTTPRequests.WithLabelValues(spec, apiInterface, endpointID, "new")
		c.reusedConn = m.endpointHTTPRequests.WithLabelValues(spec, apiInterface, endpointID, "reused")
	}
	return c
}

func (c *endpointConnections) StageDone(stage common.UpstreamConnStage, took time.Duration) {
	if setup, timed := c.setup[stage]; timed {
		setup.Observe(milliseconds(took))
	}
}

func (c *endpointConnections) StageFailed(stage common.UpstreamConnStage) {
	if failures, counted := c.failures[stage]; counted {
		failures.Inc()
	}
}

func (c *endpointConnections) Opened() { c.opened.Inc() }

func (c *endpointConnections) RequestSent(reused bool) {
	switch {
	case c.newConn == nil:
	case reused:
		c.reusedConn.Inc()
	default:
		c.newConn.Inc()
	}
}

// milliseconds is d with its fraction, which time.Duration.Milliseconds cuts.
func milliseconds(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
