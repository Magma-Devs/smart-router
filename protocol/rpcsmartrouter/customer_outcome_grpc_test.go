package rpcsmartrouter

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	testgrpc "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// The ticket's Expected 1 and 4 on gRPC, through the real gRPC listener. A JSON request for a method
// no provider describes reaches no node, and the listener answers it UNIMPLEMENTED with Router-Error
// REQUEST_REFUSED (ticket 5134). A binary request for the same method is sent, and the nodes answer
// UNIMPLEMENTED themselves. Both are every provider refusing the method: Part I's gRPC table reads 12
// UNIMPLEMENTED as C3, listed or not, and R-D counts that C3 cannot_serve, inside the rate. The
// JSON request is the one whose router code the counter does not follow (docs/METRICS.md).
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

// A gRPC JSON request for a method no provider describes carries the name the caller wrote. A name
// the spec does not list is bounded by one rule (docs/METRICS.md): it is the request's Default-*
// shape, as on smartrouter_customer_requests_total, and each spec admits 32 shapes; the 33rd distinct
// name, and every later one, is Default-other, counted on smartrouter_default_method_overflow_total.
// Through the real gRPC listener, 33 typos of a method name, each counted cannot_serve.
func TestCustomerOutcome_AGRPCMethodNoProviderDescribesSpendsTheSpecsBoundedNames(t *testing.T) {
	counters := newOutcomeCounters(t)
	var addrs []string
	for range 2 {
		addr, _ := startReflectingNode(t)
		addrs = append(addrs, addr)
	}
	client, _, _ := startProtobufCheckRouterConfigured(t, func(server *RPCSmartRouterServer) { counters.on(server) },
		undescribedReadMethod, undescribedWriteMethod, addrs...)

	const admitted = metrics.MaxDefaultMethodsPerSpec
	for i := range admitted + 1 {
		typo := fmt.Sprintf("%sTypo%d", undescribedReadMethod, i)
		_, trailer, err := invokeRaw(t, client, typo, []byte(`{"id":"7"}`))
		require.Equal(t, codes.Unimplemented, status.Code(err), "%s: %v", typo, err)
		require.Equal(t, []string{"REQUEST_REFUSED"}, trailer.Get(common.ROUTER_ERROR_HEADER_NAME))
		want := chainlib.DefaultApiName + typo
		if i == admitted {
			want = metrics.DefaultMethodOther
		}
		for _, family := range []string{"smartrouter_requests_outcome_total", "smartrouter_customer_requests_total"} {
			require.Equal(t, 1.0, counters.sum(t, family, map[string]string{"method": want}), "%s, name %d: labelled %s", family, i+1, want)
		}
	}
	require.Equal(t, float64(admitted+1), counters.sum(t, "smartrouter_requests_outcome_total",
		map[string]string{"outcome": string(metrics.RequestOutcomeCannotServe)}), "each typo counted once, cannot_serve")
	require.Positive(t, counters.sum(t, "smartrouter_default_method_overflow_total", nil), "the overflow is counted")
}

// A gRPC method the caller made up, 60 KiB long, through the real gRPC listener (whose server sets no
// header limit): the router answers it as any method no provider describes, and both request families
// label it by its first 64 bytes, the cut Part I gives an unlisted method off REST and Tendermint URI
// (line 904), the request counter's label included (line 930). The cut label is one shape of the
// spec's 32 (line 184); nothing overflows.
func TestCustomerOutcome_AMadeUpGRPCMethodIsCutTo64Bytes(t *testing.T) {
	counters := newOutcomeCounters(t)
	var addrs []string
	for range 2 {
		addr, _ := startReflectingNode(t)
		addrs = append(addrs, addr)
	}
	client, _, _ := startProtobufCheckRouterConfigured(t, func(server *RPCSmartRouterServer) { counters.on(server) },
		undescribedReadMethod, undescribedWriteMethod, addrs...)

	madeUp := undescribedReadMethod + strings.Repeat("x", 60*1024)
	_, trailer, err := invokeRaw(t, client, madeUp, []byte(`{"id":"7"}`))
	require.Equal(t, codes.Unimplemented, status.Code(err), "%v", err)
	require.Equal(t, []string{"REQUEST_REFUSED"}, trailer.Get(common.ROUTER_ERROR_HEADER_NAME))
	label := (chainlib.DefaultApiName + madeUp)[:64]
	for _, family := range []string{"smartrouter_requests_outcome_total", "smartrouter_customer_requests_total"} {
		require.Equal(t, 1.0, counters.sum(t, family, nil), "%s: one request", family)
		require.Equal(t, 1.0, counters.sum(t, family, map[string]string{"method": label}), "%s: labelled by the name's first 64 bytes", family)
	}
	require.Zero(t, counters.sum(t, "smartrouter_default_method_overflow_total", nil), "the cut label is a shape of the budget, not an overflow")
}

// Part I line 904 cuts an unlisted method's label to its first 64 bytes, so two unlisted names that
// share those bytes share one label. The gRPC listener drops the call's leading slash
// (grpcproxy.go), so the label is "Default-" and 56 bytes of the caller's name. Real pairs exist. On
// a chain whose spec does not import specs/ibc.json, the interchain-accounts controller's
// Query/InterchainAccount and Query/Params share
// "Default-ibc.applications.interchain_accounts.controller.v1.Query": the method part is past the
// cut. Through the real gRPC listener, the two calls share that label on
// smartrouter_requests_outcome_total and smartrouter_customer_requests_total. relay_end.method names
// each whole, up to relayEndMethodLimit (256 bytes), and that is where the weekly spec-gap review
// finds them.
func TestCustomerOutcome_TwoUnlistedGRPCMethodsSharingTheirFirst64BytesShareALabel(t *testing.T) {
	read := captureRelayEnds(t)
	counters := newOutcomeCounters(t)
	var addrs []string
	for range 2 {
		addr, _ := startReflectingNode(t)
		addrs = append(addrs, addr)
	}
	client, _, _ := startProtobufCheckRouterConfigured(t, func(server *RPCSmartRouterServer) { counters.on(server) },
		undescribedReadMethod, undescribedWriteMethod, addrs...)

	const service = "ibc.applications.interchain_accounts.controller.v1.Query"
	pair := []string{service + "/InterchainAccount", service + "/Params"}
	for _, method := range pair {
		_, _, err := invokeRaw(t, client, method, []byte(`{"id":"7"}`))
		require.Equal(t, codes.Unimplemented, status.Code(err), "%s: %v", method, err)
	}
	label := chainlib.DefaultApiName + service
	require.Len(t, label, 64)
	for _, family := range []string{"smartrouter_requests_outcome_total", "smartrouter_customer_requests_total"} {
		require.Equal(t, 2.0, counters.sum(t, family, nil), "%s: two requests", family)
		require.Equal(t, 2.0, counters.sum(t, family, map[string]string{"method": label}), "%s: one label for both", family)
	}

	lines := read()
	for _, method := range pair {
		named := 0
		for _, line := range lines {
			if strings.Contains(line, `"method":"`+chainlib.DefaultApiName+method+`"`) {
				named++
			}
		}
		require.Equal(t, 1, named, "relay_end.method names %s whole, once; relay_end lines: %d", method, len(lines))
	}
}

// A request a listener refuses itself and never hands to the relay is counted once, as a request
// refused while it was parsed is: router:REQUEST_REFUSED (R-C, the ticket's Expected 3), and on no
// customer family. Through the real gRPC listener, a call its gate refuses, each answered
// UNIMPLEMENTED with REQUEST_REFUSED. The gate reads the method before it refuses, so a method the
// spec lists keeps its name as the label: the switched-off EmptyCall. A two-way stream the spec does
// not list is "unparsed", as a name the caller made up must spend no label. A subscription the
// listener serves none of is not counted, as no subscribe is (docs/METRICS.md).
func TestCustomerOutcome_AGRPCCallTheGateRefusesIsCountedRefused(t *testing.T) {
	switchedOff := func(router *callShapeRouter) (metadata.MD, error) {
		var trailer metadata.MD
		_, err := testgrpc.NewTestServiceClient(router.client).EmptyCall(callCtx(t), &testgrpc.Empty{}, grpc.Trailer(&trailer))
		return trailer, err
	}
	for _, tc := range []struct {
		name   string
		call   func(*callShapeRouter) (metadata.MD, error)
		method string
	}{
		{"switched off, listed in the spec", switchedOff, callShapeSwitchedOff},
		{"two-way stream the spec does not list", func(router *callShapeRouter) (metadata.MD, error) {
			return twoWayStreamWaiting(t, router.client)
		}, metrics.UnparsedRequestMethod},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, addr := startCountingTestNode(t, true)
			router := startCallShapeRouter(t, true, addr)
			counters := newOutcomeCounters(t)
			router.server.smartRouterEndpointMetrics = counters.manager
			trailer, err := tc.call(router)
			requireRefused(t, trailer, err)
			counters.requireCountedOnce(t, counted{outcome: string(metrics.RequestOutcomeRequestRefused), notFound: "false"})
			require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total", map[string]string{"method": tc.method, "apiInterface": "grpc"}))
			require.Zero(t, counters.sum(t, "smartrouter_customer_requests_total", nil), "the customer families count no request the relay did not parse")
		})
	}

	t.Run("a subscription the listener serves none of", func(t *testing.T) {
		_, addr := startCountingTestNode(t, true)
		router := startCallShapeRouterNamingASubscription(t, true, addr)
		counters := newOutcomeCounters(t)
		router.server.smartRouterEndpointMetrics = counters.manager
		_, trailer, err := serverStreamOf(t, router.client)
		requireRefused(t, trailer, err)
		require.Zero(t, counters.sum(t, "smartrouter_requests_outcome_total", nil), "a subscribe is not counted")

		trailer, err = switchedOff(router)
		requireRefused(t, trailer, err)
		require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total", map[string]string{"method": callShapeSwitchedOff}),
			"the same router counts the gate's other refusals")
	})
}

// The WebSocket manager parses every frame before it picks a path. A frame that does not parse
// never reaches the relay: the manager reports it through ReportRejectedRelay and answers it itself
// with the POST handler's answer. Through the real JSON-RPC listener and its WebSocket manager, a
// frame that is not JSON is counted once, router:REQUEST_REFUSED under the unparsed method, as the
// same request over HTTP is (TestCustomerOutcome_AnUnparsedRefusalIsCountedAsUnparsed).
func TestCustomerOutcome_AFrameTheWebSocketManagerRefusesIsCountedRefused(t *testing.T) {
	counters := newOutcomeCounters(t)
	server := counters.on(newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t),
		relayEndNode{"node-a", relayEndReply(http.StatusOK, relayEndBalance, 0)}))
	server.listenEndpoint.NetworkAddress = "127.0.0.1:0"
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	listener, err := chainlib.NewChainListener(ctx, server.listenEndpoint, server, nil, counters.logs, server.chainParser, nil,
		NewNoOpWSSubscriptionManager("ETH1", spectypes.APIInterfaceJsonRPC))
	require.NoError(t, err)
	go listener.Serve(ctx, common.ConsumerCmdFlags{})
	t.Cleanup(func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer shutdownCancel()
		_ = listener.Shutdown(shutdownCtx)
	})
	require.Eventually(t, func() bool { return listener.GetListeningAddress() != "" }, 3*time.Second, time.Millisecond)

	client, _, err := websocket.DefaultDialer.Dial("ws://"+listener.GetListeningAddress()+"/ws", http.Header{"customer-id": {"acme"}})
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte("not json")))
	require.NoError(t, client.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, reply, err := client.ReadMessage()
	require.NoError(t, err)
	require.Contains(t, string(reply), `"error"`, "the manager answers the frame itself")

	counters.requireCountedOnce(t, counted{outcome: string(metrics.RequestOutcomeRequestRefused), notFound: "false"})
	require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total",
		map[string]string{"method": metrics.UnparsedRequestMethod, "apiInterface": spectypes.APIInterfaceJsonRPC}))
	require.Zero(t, counters.sum(t, "smartrouter_customer_requests_total", nil), "the customer families count no frame that does not parse")
}
