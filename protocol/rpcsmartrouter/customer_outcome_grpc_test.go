package rpcsmartrouter

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
)

// The ticket's Expected 4 on gRPC, through the real gRPC listener: the counter counts the reply the
// client got. A JSON request for a method no provider describes reaches no node, and the listener
// answers it UNIMPLEMENTED with Router-Error REQUEST_REFUSED (ticket 5134), so it is counted
// router:REQUEST_REFUSED, outside the rate, never cannot_serve. A binary request for the same method
// is sent, and the nodes' own UNIMPLEMENTED is counted by its class: the control that the listener's
// counting is read.
func TestCustomerOutcome_GRPCListenerCountsTheReplyTheClientGot(t *testing.T) {
	counters := newOutcomeCounters(t)
	var addrs []string
	for range 2 {
		addr, _ := startReflectingNode(t)
		addrs = append(addrs, addr)
	}
	client, _, _ := startProtobufCheckRouterConfigured(t, func(server *RPCSmartRouterServer) { counters.on(server) },
		undescribedReadMethod, undescribedWriteMethod, addrs...)

	_, trailer, err := invokeRaw(t, client, undescribedReadMethod, []byte(`{"id":"7"}`))
	require.Equal(t, codes.Unimplemented, status.Code(err), "%v", err)
	require.Equal(t, []string{"REQUEST_REFUSED"}, trailer.Get(common.ROUTER_ERROR_HEADER_NAME), "the router refused the request")
	counters.requireCountedOnce(t, counted{outcome: string(metrics.RequestOutcomeRequestRefused), notFound: "false"})
	require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total", map[string]string{"apiInterface": "grpc", "customer": metrics.CustomerNone}),
		"counted on grpc, under the request's customer")

	_, _, err = invokeRaw(t, client, undescribedReadMethod, []byte{0x08, 0x01})
	require.Error(t, err, "the nodes do not serve the method")
	require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total", map[string]string{"outcome": string(metrics.RequestOutcomeRequestRefused)}),
		"the binary request is not the router's refusal")
	require.Equal(t, 2.0, counters.sum(t, "smartrouter_requests_outcome_total", nil), "each request counted once")
}
