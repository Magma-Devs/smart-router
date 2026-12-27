package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// The listeners mint the GUID, so these tests find each request's events by counting: every
// request a listener hands to the router adds exactly one relay_end.

// newRelayEndsSince returns the relay_end lines written after the first seen of them.
func newRelayEndsSince(read func() []string, seen int) []string {
	return read()[seen:]
}

func relayEndField(t *testing.T, line, field string) any {
	t.Helper()
	var event map[string]any
	require.NoError(t, json.Unmarshal([]byte(line), &event))
	return event[field]
}

func TestRelayEnd_JSONRPCListener_HTTPAndWebSocket(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed() // ListenToMessages draws message seeds from it
	}
	read := captureRelayEnds(t)
	server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t), relayEndNode{"node-a", relayEndReply(200, relayEndBalance, 0)})

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	endpoint := &routersession.RPCEndpoint{NetworkAddress: "127.0.0.1:0", ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC, HealthCheckPath: common.DEFAULT_HEALTH_PATH}
	listener := chainlib.NewJrpcChainListener(ctx, endpoint, server, nil, logs, nil, NewNoOpWSSubscriptionManager("ETH1", spectypes.APIInterfaceJsonRPC))
	go listener.Serve(ctx, common.ConsumerCmdFlags{})
	t.Cleanup(func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer shutdownCancel()
		_ = listener.Shutdown(shutdownCtx)
	})
	require.Eventually(t, func() bool { return listener.GetListeningAddress() != "" }, 3*time.Second, time.Millisecond)
	address := listener.GetListeningAddress()

	t.Run("HTTP", func(t *testing.T) {
		for _, tc := range []struct{ body, outcome string }{
			{relayEndRead, relayOutcomeOK},
			{`{"jsonrpc":"2.0","method":`, relayOutcomeRejectedBeforeDispatch},
		} {
			seen := len(read())
			response, err := http.Post("http://"+address+"/", "application/json", bytes.NewBufferString(tc.body))
			require.NoError(t, err)
			_ = response.Body.Close()

			events := newRelayEndsSince(read, seen)
			require.Len(t, events, 1, "one relay_end per HTTP request")
			require.Equal(t, tc.outcome, relayEndField(t, events[0], "outcome"))
			t.Logf("relay_end: %s", events[0])
		}
	})

	t.Run("WebSocket", func(t *testing.T) {
		client, _, err := websocket.DefaultDialer.Dial("ws://"+address+"/ws", nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		seen := len(read())
		var replies []string
		for _, frame := range []string{relayEndRead, `{"jsonrpc":"2.0","method":`} {
			require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte(frame)))
			_ = client.SetReadDeadline(time.Now().Add(5 * time.Second))
			_, reply, err := client.ReadMessage()
			require.NoError(t, err, "every frame is answered")
			replies = append(replies, string(reply))
		}

		events := newRelayEndsSince(read, seen)
		require.Len(t, events, 2, "one relay_end per frame, the refused one included")
		connection := relayEndField(t, events[0], "connection")
		require.NotEmpty(t, connection)
		require.Equal(t, connection, relayEndField(t, events[1], "connection"), "both name the connection they came on")
		refused, isString := relayEndField(t, events[1], "GUID").(string)
		require.True(t, isString)
		require.NotEqual(t, relayEndField(t, events[0], "GUID"), refused, "each frame is a relay with its own GUID")
		require.NotEqual(t, connection, refused, "a frame's GUID is not its connection's")
		require.Contains(t, replies[1], refused, "the error ID the client reads finds the refused frame's event")
		for i, name := range []string{"websocket_ok", "websocket_rejected_frame"} {
			t.Logf("relay_end: %s", events[i])
			event := normalizeRelayEnd(t, events[i], false)
			event["GUID"] = "<frame>"
			event["connection"] = "<connection>"
			requireRelayEndGolden(t, name, event)
		}
	})
}

// relayEndGRPCMethod is the one method the gRPC test spec serves.
const relayEndGRPCMethod = "test.v1.Node/Call"

func TestRelayEnd_GRPCListener(t *testing.T) {
	read := captureRelayEnds(t)
	// The node answers every method with the same bytes; its reflection service never answers.
	client := startRelayEndGRPCRouter(t, `{"name": "`+relayEndGRPCMethod+`", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 0}}`, startStalledReflectionNode(t))

	for _, tc := range []struct {
		name    string
		headers []string // the call's own headers, name and value pairs
		outcome string
		message string // the refusal's sentence, which the client gets with INVALID_ARGUMENT
	}{
		{"grpc_ok", nil, relayOutcomeOK, ""},
		// A name no provider of the router carries is the caller's to fix (MAG-3800); the router
		// returns no result, so the status is 0.
		{"grpc_rejected_pinned_provider_unavailable", []string{common.SELECT_PROVIDER_HEADER_NAME, "node-z"}, relayOutcomeRejectedBeforeDispatch, routersession.SelectedProviderNotConfiguredError.Error() + "."},
		// Cross-validation the caller's headers make impossible on a router of one upstream: the
		// router's result carries 500, which relay_end keeps over gRPC (MAG-6118).
		{"grpc_cross_validation_headers_ask_too_much", []string{common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS, "3", common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD, "2"}, relayOutcomeRejectedBeforeDispatch, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seen := len(read())
			callCtx, callCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer callCancel()
			if len(tc.headers) > 0 {
				callCtx = metadata.AppendToOutgoingContext(callCtx, tc.headers...)
			}
			reply := &wrapperspb.Int64Value{}
			var trailer metadata.MD
			err := client.Invoke(callCtx, "/"+relayEndGRPCMethod, wrapperspb.Int64(5), reply, grpc.Trailer(&trailer))
			if tc.outcome == relayOutcomeOK {
				require.NoError(t, err)
				require.Equal(t, int64(1), reply.GetValue(), "the node's answer reached the client")
			} else {
				require.Error(t, err)
				require.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
				if tc.message != "" {
					require.Equal(t, tc.message, status.Convert(err).Message())
				}
				require.NotEmpty(t, trailer.Get(common.GUID_HEADER_NAME), "the refusal carries the request id")
			}

			events := newRelayEndsSince(read, seen)
			require.Len(t, events, 1, "one relay_end per gRPC call")
			t.Logf("relay_end: %s", events[0])
			event := normalizeRelayEnd(t, events[0], false)
			require.NotEmpty(t, event["GUID"])
			event["GUID"] = "<minted by the listener>"
			requireRelayEndGolden(t, tc.name, event)
		})
	}
}

// A cross-validated gRPC read whose one provider answered NOT_FOUND ends without an agreed reply: the
// router's result carries 500, which relay_end keeps over gRPC, while the attempt carries the node's
// grpc_status (MAG-6118).
func TestRelayEnd_GRPCCrossValidationWithoutAgreement(t *testing.T) {
	read := captureRelayEnds(t)
	client := startRelayEndGRPCRouter(t, `{"name": "`+relayEndGRPCMethod+`", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 0}}`, startAnsweringGRPCNode(t, status.New(codes.NotFound, "no such block"), nil, nil))
	callCtx, callCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer callCancel()
	callCtx = metadata.AppendToOutgoingContext(callCtx, common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS, "1", common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD, "1")
	require.Error(t, client.Invoke(callCtx, "/"+relayEndGRPCMethod, wrapperspb.Int64(5), &wrapperspb.Int64Value{}))

	events := newRelayEndsSince(read, 0)
	require.Len(t, events, 1, "one relay_end per gRPC call")
	t.Logf("relay_end: %s", events[0])
	event := normalizeRelayEnd(t, events[0], false)
	event["GUID"] = "<minted by the listener>"
	requireRelayEndGolden(t, "grpc_cross_validation_no_answer", event)
}

// MAG-5076 on gRPC: a call pinned to a name the router does not have, or to a configured provider it
// cannot use, is refused before any provider is asked, and its trailers carry the request's headers.
// The first is the caller's mistake, INVALID_ARGUMENT, REQUEST_REFUSED (decision D14); the second a
// pinned provider that cannot be asked, UNAVAILABLE, PROVIDER_UNAVAILABLE (decision D16, MAG-5131).
func TestGRPCListener_ARefusedPinCarriesTheRequestHeaders_MAG5076(t *testing.T) {
	client := startRelayEndGRPCRouter(t, `{"name": "`+relayEndGRPCMethod+`", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 0}}`, startStalledReflectionNode(t))
	for _, tc := range []struct {
		pin         string
		code        codes.Code
		routerError chainlib.RouterReplyCode
		message     string
	}{
		{"node-z", codes.InvalidArgument, chainlib.RouterReplyRequestRefused, routersession.SelectedProviderNotConfiguredError.Error() + "."}, // a name the router does not have (MAG-3800)
		{"node-y", codes.Unavailable, chainlib.RouterReplyProviderUnavailable, "Selected provider not available"},                             // configured, in no pool
	} {
		t.Run(tc.pin, func(t *testing.T) {
			callCtx, callCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer callCancel()
			callCtx = metadata.AppendToOutgoingContext(callCtx, common.SELECT_PROVIDER_HEADER_NAME, tc.pin)
			var trailer metadata.MD
			err := client.Invoke(callCtx, "/"+relayEndGRPCMethod, wrapperspb.Int64(5), &wrapperspb.Int64Value{}, grpc.Trailer(&trailer))
			requireGRPCRouterReply(t, err, trailer, tc.code, tc.routerError)
			require.Equal(t, tc.message, status.Convert(err).Message(), "the refusal's own sentence")
			require.Equal(t, []string{relayEndGRPCMethod}, trailer.Get(common.USER_REQUEST_TYPE))
			require.Empty(t, trailer.Get(common.PROVIDER_ADDRESS_HEADER_NAME), "no provider was asked")
		})
	}
}

// startRelayEndGRPCRouter starts a router whose gRPC listener serves chain GRPCTEST, with the given
// apis (the spec's JSON entries, comma-separated), over one upstream, grpc-node, at nodeAddr. It
// returns a client of the listener.
func startRelayEndGRPCRouter(t *testing.T, apis, nodeAddr string) *grpc.ClientConn {
	t.Helper()
	return startRelayEndGRPCRouterFor(t, "GRPCTEST", apis, nodeAddr)
}

// startRelayEndGRPCRouterFor is startRelayEndGRPCRouter for the chain chainID, whose error-registry
// family reads the replies: SUI gets Sui's rows.
func startRelayEndGRPCRouterFor(t *testing.T, chainID, apis, nodeAddr string) *grpc.ClientConn {
	t.Helper()
	return startGRPCRouterWithCollections(t, chainID, grpcTestCollection("", apis), nodeAddr)
}

// grpcTestCollection is a gRPC api collection of the test spec, with the given add-on ("" for none)
// and apis (the spec's JSON entries, comma-separated).
func grpcTestCollection(addOn, apis string) string {
	return `{
        "enabled": true,
        "collection_data": {"api_interface": "grpc", "internal_path": "", "type": "", "add_on": "` + addOn + `"},
        "apis": [` + apis + `]
      }`
}

// startGRPCRouterWithCollections is startRelayEndGRPCRouterFor with the spec's api collections given
// whole (grpcTestCollection, comma-separated). The one upstream declares no add-on.
func startGRPCRouterWithCollections(t *testing.T, chainID, collections, nodeAddr string) *grpc.ClientConn {
	t.Helper()
	return startGRPCRouterConfigured(t, chainID, collections, nodeAddr, nil)
}

// startGRPCRouterConfigured is startGRPCRouterWithCollections with configure, when not nil, applied to
// the router before its listener starts.
func startGRPCRouterConfigured(t *testing.T, chainID, collections, nodeAddr string, configure func(*RPCSmartRouterServer)) *grpc.ClientConn {
	t.Helper()
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	var spec spectypes.Spec
	require.NoError(t, json.Unmarshal([]byte(`{
      "index": "`+chainID+`", "name": "gRPC test", "enabled": true, "average_block_time": 1000,
      "api_collections": [`+collections+`]
    }`), &spec))
	parser, err := chainlib.NewGrpcChainParser()
	require.NoError(t, err)
	parser.SetSpec(spec)

	nodeUrl := common.NodeUrl{Url: "grpc://" + nodeAddr, GrpcConfig: common.GrpcConfig{AllowInsecure: true, ReflectionTimeout: time.Second}}
	connection, err := routersession.NewDirectRPCConnection(ctx, nodeUrl, 5, "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close() })
	rpcEndpoint := &routersession.RPCEndpoint{ChainID: chainID, ApiInterface: spectypes.APIInterfaceGrpc}
	optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, chainID)
	csm := routersession.NewConsumerSessionManager(rpcEndpoint, optimizer, nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage())
	provider := routersession.NewConsumerSessionWithProvider("grpc-node", []*routersession.Endpoint{{NetworkAddress: nodeUrl.Url, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{connection}}}, 100000, 1, 1)
	provider.StaticProvider = true
	require.NoError(t, csm.UpdateAllProviders(1, map[uint64]*routersession.ConsumerSessionsWithProvider{0: provider}, map[uint64]*routersession.ConsumerSessionsWithProvider{}))
	// node-y is configured but in no pool, so a pin on it is the provider-unavailable reply, not a
	// refused name (MAG-3800).
	csm.SetConfiguredProviderNames([]string{"grpc-node", "node-y"})
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	server := &RPCSmartRouterServer{
		listenEndpoint:     rpcEndpoint,
		chainParser:        parser,
		consistencyConfig:  relaycore.DefaultConsistencyValidationConfig(),
		sessionManager:     csm,
		rpcSmartRouterLogs: logs,
	}
	if configure != nil {
		configure(server)
	}

	listenEndpoint := &routersession.RPCEndpoint{NetworkAddress: "127.0.0.1:0", ChainID: chainID, ApiInterface: spectypes.APIInterfaceGrpc}
	listener := chainlib.NewGrpcChainListener(ctx, listenEndpoint, server, healthyReporter{}, logs, parser)
	listenerDone := make(chan struct{})
	go func() {
		defer close(listenerDone)
		listener.Serve(ctx, common.ConsumerCmdFlags{})
	}()
	t.Cleanup(func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer shutdownCancel()
		_ = listener.Shutdown(shutdownCtx)
		<-listenerDone
	})
	require.Eventually(t, func() bool { return listener.GetListeningAddress() != "" }, 3*time.Second, 20*time.Millisecond)
	client, err := grpc.NewClient(listener.GetListeningAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	return client
}
