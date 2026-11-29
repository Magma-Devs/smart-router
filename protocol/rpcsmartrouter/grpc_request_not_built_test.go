package rpcsmartrouter

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/metrics"
)

// grpcTestCounter sums the counter name over the test chain's series, every provider and method.
// The default registry keeps counting across tests, so callers compare a before and an after.
func grpcTestCounter(t *testing.T, name string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	var total float64
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "spec" && label.GetValue() == "GRPCTEST" {
					total += metric.GetCounter().GetValue()
				}
			}
		}
	}
	return total
}

// A request the router could not build was never sent, so it counts against no provider, and on a
// write its outcome is not_sent (MAG-5134). A JSON request for a method no provider of the chain
// describes is one: the router holds no definition to convert it with. No provider's request or
// node-error counter moves, and relay_end reads it rejected before dispatch, every attempt not_sent,
// every copy of the write not_sent. A not_sent attempt names nothing against its upstream: no
// error_code (the router's verdict, NODE_UNIMPLEMENTED, reads "not implemented on this node"), and no
// batch or sent_ms, since nothing went out; its message says why. A binary request for the same
// method is sent as it is, and does count: the control that the counters are read.
func TestGRPCListener_ARequestTheRouterCouldNotBuildCountsAgainstNoProvider(t *testing.T) {
	const providers = 3
	mm := metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{})
	withMetrics := func(server *RPCSmartRouterServer) { server.smartRouterEndpointMetrics = mm }
	read := captureRelayEnds(t)
	var addrs []string
	for range providers {
		addr, _ := startReflectingNode(t)
		addrs = append(addrs, addr)
	}
	client, _, _ := startProtobufCheckRouterConfigured(t, withMetrics, undescribedReadMethod, undescribedWriteMethod, addrs...)

	counters := func() [3]float64 {
		return [3]float64{
			grpcTestCounter(t, "smartrouter_requests_total"),
			grpcTestCounter(t, "smartrouter_requests_failed_total"),
			grpcTestCounter(t, "smartrouter_node_errors_total"),
		}
	}
	for _, method := range []string{undescribedReadMethod, undescribedWriteMethod} {
		before := counters()
		seen := len(read())
		_, _, err := invokeRaw(t, client, method, []byte(`{"id":"7"}`))
		require.Error(t, err, "%s: no provider can convert the request", method)

		events := newRelayEndsSince(read, seen)
		require.Len(t, events, 1, "%s: one relay_end", method)
		require.Equal(t, relayOutcomeRejectedBeforeDispatch, relayEndField(t, events[0], "outcome"), "%s: no upstream was asked", method)
		require.Equal(t, "", relayEndField(t, events[0], "error_code"), "%s: no code names an upstream", method)
		attempts, isList := relayEndField(t, events[0], "attempts").([]any)
		require.True(t, isList, "%s: relay_end lists the attempts", method)
		require.NotEmpty(t, attempts, method)
		for _, raw := range attempts {
			attempt, isObject := raw.(map[string]any)
			require.True(t, isObject)
			require.Equal(t, attemptOutcomeNotSent, attempt["outcome"], "%s: an attempt the router never sent", method)
			require.Equal(t, "", attempt["error_code"], "%s: no error code against the upstream", method)
			require.NotContains(t, attempt, "retryable", "%s: no verdict without a code", method)
			require.NotContains(t, attempt, "batch", "%s: it went out in no batch", method)
			require.NotContains(t, attempt, "sent_ms", "%s: it was never sent", method)
			require.Contains(t, attempt["message"], "no definition of the gRPC method", "%s: the message says why", method)
			if method == undescribedWriteMethod {
				require.Equal(t, writeOutcomeNotSent, attempt["write_outcome"], "%s: the write ran nowhere through it", method)
			} else {
				require.Nil(t, attempt["write_outcome"], "%s: a read has no write outcome", method)
			}
		}
		time.Sleep(200 * time.Millisecond) // a relay's counters are recorded asynchronously
		require.Equal(t, before, counters(), "%s: [requests, failed, node errors] for the chain's providers", method)
	}

	// The control: a binary request for the method is sent as it is, and the nodes refuse it.
	before := counters()
	_, _, err := invokeRaw(t, client, undescribedReadMethod, []byte{0x08, 0x01})
	require.Error(t, err)
	require.Eventually(t, func() bool { return counters()[0] > before[0] }, 5*time.Second, 20*time.Millisecond,
		"a request sent to a provider counts for it")
}
