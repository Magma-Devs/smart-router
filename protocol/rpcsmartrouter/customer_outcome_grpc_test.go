package rpcsmartrouter

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	testgrpc "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

// The ticket's Expected 4 on gRPC, through the real gRPC listener. A JSON request for a method no
// provider describes reaches no node, and the listener answers it UNIMPLEMENTED with Router-Error
// REQUEST_REFUSED (ticket 5134). A binary request for the same method is sent, and the nodes answer
// UNIMPLEMENTED themselves. Both are the same outage, a method off on every provider, and both count
// cannot_serve, inside the rate: counted REQUEST_REFUSED, outside the rate, JSON traffic to a service
// an upgrade dropped would leave the denominator and the rate could not see it (docs/METRICS.md, the
// one stated exception to "the reply the client got").
func TestCustomerOutcome_GRPCMethodNoProviderDescribesCountsCannotServeOnJSONAndBinary(t *testing.T) {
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
	counters.requireCountedOnce(t, counted{outcome: string(metrics.RequestOutcomeCannotServe), notFound: "false"})
	require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total", map[string]string{"apiInterface": "grpc", "customer": metrics.CustomerNone}),
		"counted on grpc, under the request's customer")

	_, _, err = invokeRaw(t, client, undescribedReadMethod, []byte{0x08, 0x01})
	require.Error(t, err, "the nodes do not serve the method")
	require.Equal(t, 2.0, counters.sum(t, "smartrouter_requests_outcome_total", map[string]string{"outcome": string(metrics.RequestOutcomeCannotServe)}),
		"the JSON and the binary request count the same outage the same")
	require.Equal(t, 2.0, counters.sum(t, "smartrouter_requests_outcome_total", nil), "each request counted once")
}

// A request a listener refuses itself and never hands to the relay is counted once, as a request
// refused while it was parsed is: router:REQUEST_REFUSED under the unparsed method (R-C, the
// ticket's Expected 3). Through the real gRPC listener, a call its gate refuses: a method the spec
// switches off and a two-way stream, each answered UNIMPLEMENTED with REQUEST_REFUSED. Before, the
// gate wrote relay_end and counted nothing.
func TestCustomerOutcome_AGRPCCallTheGateRefusesIsCountedRefused(t *testing.T) {
	for name, call := range map[string]func(*callShapeRouter) (metadata.MD, error){
		"switched off": func(router *callShapeRouter) (metadata.MD, error) {
			var trailer metadata.MD
			_, err := testgrpc.NewTestServiceClient(router.client).EmptyCall(callCtx(t), &testgrpc.Empty{}, grpc.Trailer(&trailer))
			return trailer, err
		},
		"two-way stream": func(router *callShapeRouter) (metadata.MD, error) { return twoWayStreamWaiting(t, router.client) },
	} {
		t.Run(name, func(t *testing.T) {
			_, addr := startCountingTestNode(t, true)
			router := startCallShapeRouter(t, true, addr)
			counters := newOutcomeCounters(t)
			router.server.smartRouterEndpointMetrics = counters.manager
			trailer, err := call(router)
			requireRefused(t, trailer, err)
			counters.requireCountedOnce(t, counted{outcome: string(metrics.RequestOutcomeRequestRefused), notFound: "false"})
			require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total", map[string]string{"method": metrics.UnparsedRequestMethod, "apiInterface": "grpc"}))
			require.Zero(t, counters.sum(t, "smartrouter_customer_requests_total", nil), "the customer families count no request without a method")
		})
	}
}

// The WebSocket manager reports a frame that does not parse through ReportRejectedRelay, and
// answers it itself with the POST handler's answer: it is counted there once, as the same request
// over HTTP is (TestCustomerOutcome_AnUnparsedRefusalIsCountedAsUnparsed).
func TestCustomerOutcome_AFrameTheListenerRefusesIsCountedRefused(t *testing.T) {
	counters := newOutcomeCounters(t)
	server := counters.on(newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t),
		relayEndNode{"node-a", relayEndReply(http.StatusOK, relayEndBalance, 0)}))
	ctx := utils.WithUniqueIdentifier(context.Background(), utils.GenerateUniqueIdentifier())
	_, parseErr := server.ParseRelay(ctx, "", "not json", "", "acme", "", nil)
	require.Error(t, parseErr)
	server.ReportRejectedRelay(ctx, time.Now(), "acme", parseErr)
	counters.requireCountedOnce(t, counted{outcome: string(metrics.RequestOutcomeRequestRefused), notFound: "false"})
	require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total", map[string]string{"method": metrics.UnparsedRequestMethod}))
}
