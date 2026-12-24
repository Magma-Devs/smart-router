package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// errorsTotalCounts records every increment of smartrouter_errors_total as "source name".
type errorsTotalCounts struct {
	mu     sync.Mutex
	counts map[string]int
}

func captureErrorsTotal(t *testing.T) *errorsTotalCounts {
	t.Helper()
	c := &errorsTotalCounts{counts: map[string]int{}}
	common.SetErrorMetricsCallback(func(_ uint32, name, _ string, _ bool, _, _ string, source common.ErrorSource) {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.counts[string(source)+" "+name]++
	})
	t.Cleanup(func() { common.SetErrorMetricsCallback(nil) })
	return c
}

func (c *errorsTotalCounts) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.counts = map[string]int{}
}

func (c *errorsTotalCounts) read() map[string]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]int, len(c.counts))
	for k, v := range c.counts {
		out[k] = v
	}
	return out
}

// grpcNodeAnswering answers every call with code and message. Reflection is refused, so a background
// descriptor lookup learns nothing.
func grpcNodeAnswering(t *testing.T, code codes.Code, message string) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer(grpc.ForceServerCodec(stalledReflectionCodec{}), grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		if method, _ := grpc.MethodFromServerStream(stream); strings.Contains(method, "ServerReflection") {
			return status.Error(codes.Unimplemented, "no reflection")
		}
		var body []byte
		if err := stream.RecvMsg(&body); err != nil {
			return err
		}
		return status.Error(code, message)
	}))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

// A failed attempt is counted once in smartrouter_errors_total, by its sender, under the verdict
// relay_end gives the attempt (relaycore.ClassifyAttemptError), whatever the failure: a dropped,
// refused or silent upstream, an upstream's error status on either branch of the sender (JSON-RPC,
// Tendermint RPC, REST, GraphQL), with or without a JSON-RPC error in its body,
// a node's error reply, a gRPC status, a write's copies. A client request whose attempts all failed with an error is counted once more,
// apart from them, under source="request"; the router's own relays are not. A not-found inside an
// upstream's 5xx is the node's answer, counted once as a node error.
func TestErrorsTotal_EachFailedAttemptIsCountedOnce_MAG6003(t *testing.T) {
	rand.InitRandomSeed()
	counted := captureErrorsTotal(t)
	read := captureRelayEnds(t)

	const restBalance = "/cosmos/bank/v1beta1/balances/cosmos1demoacme"
	httpRouter := func(chainID, apiInterface string, handler http.HandlerFunc, nodes int) func(t *testing.T) (*RPCSmartRouterServer, chainlib.ChainParser) {
		return func(t *testing.T) (*RPCSmartRouterServer, chainlib.ChainParser) {
			var parser chainlib.ChainParser
			switch chainID {
			case "ETH1":
				parser = ethJsonRPCParser(t)
			case "SUI":
				parser = relayEndSuiGraphQLParser(t)
			default:
				parser = relayEndSpecParser(t, chainID, apiInterface)
			}
			list := []relayEndNode{{"node-a", handler}}
			if nodes == 2 {
				list = append(list, relayEndNode{"node-b", handler})
			}
			return newRelayEndServer(t, chainID, apiInterface, parser, list...), parser
		}
	}
	grpcRouter := func(code codes.Code, message string, refused bool) func(t *testing.T) (*RPCSmartRouterServer, chainlib.ChainParser) {
		return func(t *testing.T) (*RPCSmartRouterServer, chainlib.ChainParser) {
			var address string
			if refused {
				lis, err := net.Listen("tcp", "127.0.0.1:0")
				require.NoError(t, err)
				address = lis.Addr().String()
				require.NoError(t, lis.Close())
			} else {
				address = grpcNodeAnswering(t, code, message)
			}
			server, _, _ := newSingleGRPCNodeRouter(t, address)
			return server, nil
		}
	}
	post := func(body string) func(ctx context.Context, server *RPCSmartRouterServer) {
		return func(ctx context.Context, server *RPCSmartRouterServer) {
			_, _ = server.SendRelay(ctx, "", body, http.MethodPost, relayEndNoCustomerID, "", nil, nil)
		}
	}
	// tendermint sends as the Tendermint listener does, with no connection type.
	tendermint := func(body string) func(ctx context.Context, server *RPCSmartRouterServer) {
		return func(ctx context.Context, server *RPCSmartRouterServer) {
			_, _ = server.SendRelay(ctx, "", body, "", relayEndNoCustomerID, "", nil, nil)
		}
	}
	const tendermintStatus = `{"jsonrpc":"2.0","method":"status","params":{},"id":1}`
	get := func(ctx context.Context, server *RPCSmartRouterServer) {
		_, _ = server.SendRelay(ctx, restBalance, "", http.MethodGet, relayEndNoCustomerID, "", nil, nil)
	}
	grpcCall := func(ctx context.Context, server *RPCSmartRouterServer) {
		protocolMessage, err := server.ParseRelay(ctx, grpcRateLimitTestMethod, string([]byte{0x08, 0x01}), "", "dapp", "1.2.3.4", nil)
		require.NoError(t, err)
		_, _ = server.SendParsedRelay(ctx, nil, protocolMessage)
	}

	cases := []struct {
		name   string
		router func(t *testing.T) (*RPCSmartRouterServer, chainlib.ChainParser)
		send   func(ctx context.Context, server *RPCSmartRouterServer)
		source common.ErrorSource
		// verdict is every attempt's count; attempts is how many there are, as relay_end lists them.
		verdict  string
		attempts int
		// request is whether the request is counted under source="request".
		request bool
	}{
		{"JSON-RPC, dropped connection", httpRouter("ETH1", "jsonrpc", dropConnection, 2), post(relayEndRead), common.ErrorSourceClient, "PROTOCOL_CONNECTION_CLOSED", 2, true},
		{"JSON-RPC, refused connection", httpRouter("ETH1", "jsonrpc", nil, 2), post(relayEndRead), common.ErrorSourceClient, "PROTOCOL_CONNECTION_REFUSED", 2, true},
		{"JSON-RPC, silent past the deadline", httpRouter("ETH1", "jsonrpc", relayEndSilent, 1), post(relayEndRead), common.ErrorSourceClient, "PROTOCOL_CONTEXT_DEADLINE", 1, false},
		// An attempt is filed by the verdict its sender gave it, which decides its retry and the client
		// reply, not by its text (MAG-6556): the JSON-RPC sender reads a 507 as an unlisted server error,
		// as the REST sender does, where the text rows name no 507.
		{"JSON-RPC, 507", httpRouter("ETH1", "jsonrpc", relayEndReply(507, "", 0), 2), post(relayEndRead), common.ErrorSourceClient, "NODE_UNLISTED_SERVER_ERROR", 2, true},
		{"JSON-RPC, 502", httpRouter("ETH1", "jsonrpc", relayEndReply(http.StatusBadGateway, "", 0), 1), post(relayEndRead), common.ErrorSourceClient, "NODE_BAD_GATEWAY", 1, true},
		{"JSON-RPC, 429", httpRouter("ETH1", "jsonrpc", relayEndReply(http.StatusTooManyRequests, "", 0), 2), post(relayEndRead), common.ErrorSourceClient, "NODE_RATE_LIMITED", 2, true},
		{"JSON-RPC, node error reply", httpRouter("ETH1", "jsonrpc", relayEndReply(http.StatusOK, relayEndNodeDown, 0), 2), post(relayEndRead), common.ErrorSourceClient, "NODE_INTERNAL_ERROR", 2, false},
		// The JSON-RPC error in a 5xx's body decides its class, not the status (retryVerdict): the attempt
		// is filed by it (MAG-6556), where its text, "HTTP 503 Service Unavailable", read as the status.
		{"JSON-RPC, 503 carrying -32603", httpRouter("ETH1", "jsonrpc", relayEndReply(http.StatusServiceUnavailable, rpcErrorBody(-32603, "internal error"), 0), 2), post(relayEndRead), common.ErrorSourceClient, "NODE_INTERNAL_ERROR", 2, true},
		{"JSON-RPC, 500 carrying header not found", httpRouter("ETH1", "jsonrpc", relayEndReply(http.StatusInternalServerError, rpcErrorBody(-32000, "header not found"), 0), 2), post(relayEndRead), common.ErrorSourceClient, "NODE_INTERNAL_ERROR", 2, true},
		{"JSON-RPC, 503 carrying -32005", httpRouter("ETH1", "jsonrpc", relayEndReply(http.StatusServiceUnavailable, rpcErrorBody(-32005, "limit exceeded"), 0), 2), post(relayEndRead), common.ErrorSourceClient, "NODE_SERVICE_UNAVAILABLE", 2, true},
		{"JSON-RPC, 500 carrying -32700", httpRouter("ETH1", "jsonrpc", relayEndReply(http.StatusInternalServerError, rpcErrorBody(-32700, "parse error"), 0), 2), post(relayEndRead), common.ErrorSourceClient, "NODE_PARSE_ERROR", 2, true},
		// A caller's mistake in a 5xx's body decides whatever the status (retryVerdict): the sender ends
		// the relay on it, and the attempt is filed by it, not by its text, "HTTP 500 Internal Server
		// Error", whose row names the node's fault (MAG-6556). The body's own words name other faults.
		{"JSON-RPC, 500 carrying -32602", httpRouter("ETH1", "jsonrpc", relayEndReply(http.StatusInternalServerError, rpcErrorBody(-32602, "invalid argument 0: connection reset by peer"), 0), 2), post(relayEndRead), common.ErrorSourceClient, "USER_INVALID_PARAMS", 1, true},
		{"JSON-RPC, 500 carrying a revert under code 3", httpRouter("ETH1", "jsonrpc", relayEndReply(http.StatusInternalServerError, rpcErrorBody(3, "execution reverted: rate limit exceeded"), 0), 2), post(relayEndRead), common.ErrorSourceClient, "CHAIN_EXECUTION_REVERTED", 1, true},
		// The sender's reply check files these NODE_MALFORMED_REPLY (MAG-5248): a 2xx that holds no
		// reply to the request, and a batch reply short of the batch sent, which is not sent again. The
		// short batch reply is still the node's, served to the client as a node error (956-8), so the
		// request is not counted, as a node error reply's is not.
		{"JSON-RPC, 2xx holding no reply", httpRouter("ETH1", "jsonrpc", relayEndReply(http.StatusOK, `{}`, 0), 2), post(relayEndRead), common.ErrorSourceClient, "NODE_MALFORMED_REPLY", 2, true},
		{"JSON-RPC, batch reply short of the batch", httpRouter("ETH1", "jsonrpc", relayEndReply(http.StatusOK, `[{"jsonrpc":"2.0","id":1,"result":"0x10"}]`, 0), 1), post(`[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_chainId","params":[]}]`), common.ErrorSourceClient, "NODE_MALFORMED_REPLY", 1, false},
		{"GraphQL write, 507", httpRouter("SUI", "graphql", relayEndReply(507, "", 0), 2), post(suiExecuteTransaction), common.ErrorSourceClient, "UNKNOWN_ERROR", 2, true},
		{"JSON-RPC write, dropped connection", httpRouter("ETH1", "jsonrpc", dropConnection, 2), post(relayEndWrite), common.ErrorSourceClient, "PROTOCOL_CONNECTION_CLOSED", 2, true},
		{"JSON-RPC, dropped connection, the router's own relay", httpRouter("ETH1", "jsonrpc", dropConnection, 1), func(ctx context.Context, server *RPCSmartRouterServer) {
			post(relayEndRead)(common.WithErrorSource(ctx, common.ErrorSourceBoot), server)
		}, common.ErrorSourceBoot, "PROTOCOL_CONNECTION_CLOSED", 1, false},
		{"REST, 503", httpRouter("COSMOSHUB", "rest", relayEndReply(http.StatusServiceUnavailable, "", 0), 2), get, common.ErrorSourceClient, "NODE_SERVICE_UNAVAILABLE", 2, true},
		{"REST, 507", httpRouter("COSMOSHUB", "rest", relayEndReply(507, "", 0), 1), get, common.ErrorSourceClient, "NODE_UNLISTED_SERVER_ERROR", 1, true},
		{"REST, 429", httpRouter("COSMOSHUB", "rest", relayEndReply(http.StatusTooManyRequests, "", 0), 1), get, common.ErrorSourceClient, "NODE_RATE_LIMITED", 1, true},
		{"REST, refused connection", httpRouter("COSMOSHUB", "rest", nil, 1), get, common.ErrorSourceClient, "PROTOCOL_CONNECTION_REFUSED", 1, true},
		{"GraphQL, 429", httpRouter("SUI", "graphql", relayEndReply(http.StatusTooManyRequests, "", 0), 1), post(`{"query":"{ chainIdentifier }"}`), common.ErrorSourceClient, "NODE_RATE_LIMITED", 1, true},
		{"Tendermint RPC, 429", httpRouter("COSMOSHUB", "tendermintrpc", relayEndReply(http.StatusTooManyRequests, "", 0), 1), tendermint(tendermintStatus), common.ErrorSourceClient, "NODE_RATE_LIMITED", 1, true},
		{"Tendermint RPC, 507", httpRouter("COSMOSHUB", "tendermintrpc", relayEndReply(507, "", 0), 1), tendermint(tendermintStatus), common.ErrorSourceClient, "NODE_UNLISTED_SERVER_ERROR", 1, true},
		{"bitcoind, not-found inside a 500", httpRouter("BTC", "jsonrpc", relayEndReply(http.StatusInternalServerError, bitcoindTxNotFound, 0), 2), post(bitcoindGetRawTransaction), common.ErrorSourceClient, "CHAIN_TX_NOT_FOUND", 2, false},
		{"gRPC, node's UNAVAILABLE", grpcRouter(codes.Unavailable, "node down", false), grpcCall, common.ErrorSourceClient, "NODE_SERVICE_UNAVAILABLE", 1, false},
		{"gRPC, refused connection", grpcRouter(codes.OK, "", true), grpcCall, common.ErrorSourceClient, "PROTOCOL_CONTEXT_DEADLINE", 1, false},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server, _ := tc.router(t)
			guid := uint64(6_003_000 + i)
			counted.reset()
			ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), guid), 3*time.Second)
			defer cancel()
			tc.send(ctx, server)

			var event map[string]any
			require.Eventually(t, func() bool {
				for _, line := range read() {
					if strings.Contains(line, `"GUID":"`+jsonUint(guid)+`"`) && json.Unmarshal([]byte(line), &event) == nil {
						return true
					}
				}
				return false
			}, 5*time.Second, 10*time.Millisecond, "the request's relay_end, tc #%d", i)
			attempts, _ := event["attempts"].([]any)
			require.Len(t, attempts, tc.attempts, "premise: the attempts relay_end lists, tc #%d", i)
			for _, attempt := range attempts {
				if code, _ := attempt.(map[string]any)["error_code"].(string); code != "" {
					require.Equal(t, tc.verdict, code, "the counted name is relay_end's for the attempt, tc #%d", i)
				}
			}

			want := map[string]int{string(tc.source) + " " + tc.verdict: tc.attempts}
			if tc.request {
				require.Equal(t, tc.verdict, event["error_code"], "the request's verdict, tc #%d", i)
				want[string(common.ErrorSourceRequest)+" "+tc.verdict] = 1
			}
			// An attempt that fails after the request ended is counted when it ends.
			require.Eventually(t, func() bool { return len(counted.read()) > 0 && sumCounts(counted.read()) >= sumCounts(want) },
				5*time.Second, 10*time.Millisecond, "tc #%d: %v", i, counted.read())
			time.Sleep(300 * time.Millisecond)
			require.Equal(t, want, counted.read(), "tc #%d", i)
		})
	}
}

// rpcErrorBody is a JSON-RPC error reply, as an upstream's 5xx carries it.
func rpcErrorBody(code int, message string) string {
	return fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"error":{"code":%d,"message":%q}}`, code, message)
}

// suiExecuteTransaction is a Sui GraphQL write.
const suiExecuteTransaction = `{"query":"mutation { executeTransaction(transactionDataBcs: \"x\", signatures: [\"y\"]) { digest } }"}`

func sumCounts(counts map[string]int) (total int) {
	for _, n := range counts {
		total += n
	}
	return total
}

func jsonUint(v uint64) string {
	out, _ := json.Marshal(v)
	return string(out)
}

// onceDroppingUpstream answers as an archive ETH1 node until drop is set, then closes the
// connection on every eth_getBalance with no reply. The router's own polls and probes keep their
// answers, so only the client's attempts fail.
type onceDroppingUpstream struct {
	server *httptest.Server
	drop   atomic.Bool
}

func newOnceDroppingUpstream(t *testing.T) *onceDroppingUpstream {
	t.Helper()
	answers := newFakeUpstreams(t)
	d := &onceDroppingUpstream{}
	d.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var request struct {
			Method string `json:"method"`
		}
		_ = json.Unmarshal(raw, &request)
		if request.Method == "eth_getBalance" && d.drop.Load() {
			dropConnection(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(answers.answer("http", "/node/"+upArchive, raw))
	}))
	t.Cleanup(d.server.Close)
	return d
}

// Through a booted listener with one upstream: a client request whose one attempt the upstream
// never answers adds one to smartrouter_errors_total{source="client"} per failed attempt, the
// attempts smartrouter_requests_failed_total counts for the provider and method, and one under
// source="request" for the request, all under the attempt's transport verdict.
func TestErrorsTotal_UnansweredClientAttemptIsCountedOnce_MAG6003(t *testing.T) {
	cases := []struct {
		name    string
		fail    func(*onceDroppingUpstream)
		verdict string
	}{
		{"dropped connection", func(d *onceDroppingUpstream) { d.drop.Store(true) }, "PROTOCOL_CONNECTION_CLOSED"},
		{"refused connection", func(d *onceDroppingUpstream) { d.server.Close() }, "PROTOCOL_CONNECTION_REFUSED"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			upstream := newOnceDroppingUpstream(t)
			server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{
				{Name: "failing", ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC, NodeUrls: []common.NodeUrl{{Url: upstream.server.URL + "/"}}},
			}, nil, nil)

			counted := captureCountedErrors(t)
			failedBefore := gatherCounter(t, "smartrouter_requests_failed_total", map[string]string{"provider_address": "failing", "method": "eth_getBalance"})
			tc.fail(upstream)
			relayGetBalance(t, server)

			bySource := func() map[common.ErrorSource][]string {
				out := map[common.ErrorSource][]string{}
				for _, c := range counted() {
					if c.source == common.ErrorSourceClient || c.source == common.ErrorSourceRequest {
						out[c.source] = append(out[c.source], c.name)
					}
				}
				return out
			}
			require.Eventually(t, func() bool { return len(bySource()[common.ErrorSourceRequest]) > 0 }, 5*time.Second, 10*time.Millisecond)
			time.Sleep(300 * time.Millisecond)
			failed := gatherCounter(t, "smartrouter_requests_failed_total", map[string]string{"provider_address": "failing", "method": "eth_getBalance"}) - failedBefore
			require.Positive(t, failed, "premise: smartrouter_requests_failed_total counts the attempt")

			got := bySource()
			require.Len(t, got[common.ErrorSourceClient], int(failed), "one client count per failed attempt: %v", got)
			require.Equal(t, []string{tc.verdict}, got[common.ErrorSourceRequest], "one request count: %v", got)
			for _, name := range got[common.ErrorSourceClient] {
				require.Equal(t, tc.verdict, name, "%v", got)
			}
		})
	}
}

// A gRPC call type the router refuses before sending is no attempt: its sender does not mark it,
// so it is never counted under source="client" (MAG-5133, MAG-6003). The attempt carries the
// counter a relay goroutine gives it.
func TestErrorsTotal_ARefusedGRPCCallIsNoAttempt_MAG6003(t *testing.T) {
	counted := captureErrorsTotal(t)
	h := newGRPCRelayHarness(t, startGRPCTestNode(t))
	const method = "grpc.testing.TestService/StreamingOutputCall"
	msg := &mockChainMessage{
		apiInterface: "grpc",
		api:          &spectypes.Api{Name: method},
		rpcMessage:   &rpcInterfaceMessages.GrpcMessage{Path: method, Msg: []byte("{}")},
	}
	ctx, attempt := withAttemptErrorCount(common.WithErrorSource(context.Background(), common.ErrorSourceClient))
	_, err := h.rpcss.relayInnerDirect(ctx, h.session, &common.RelayResult{}, 5*time.Second, 30*time.Second,
		msg, msg.requestData, func() bool { return false }, nil, false)
	require.ErrorIs(t, err, common.UnservedGRPCCallError, "premise: the call is refused")
	attempt.emit(err, "GRPCTEST", nil)
	require.Empty(t, counted.read())
}

// A session with no direct connection fails its attempt before anything is sent, and the attempt
// is counted once, under the verdict relay_end gives it.
func TestErrorsTotal_ASessionWithNoDirectConnectionIsCounted_MAG6003(t *testing.T) {
	counted := captureErrorsTotal(t)
	h := newGRPCRelayHarness(t, startGRPCTestNode(t))
	ctx, attempt := withAttemptErrorCount(common.WithErrorSource(context.Background(), common.ErrorSourceClient))
	_, err := h.rpcss.relayInnerDirect(ctx, &routersession.SingleConsumerSession{Parent: h.session.Parent}, &common.RelayResult{}, 5*time.Second, 30*time.Second,
		nil, nil, func() bool { return false }, nil, false)
	require.ErrorContains(t, err, "does not have direct RPC connection", "premise")
	attempt.emit(err, "GRPCTEST", nil)
	verdict := relaycore.ClassifyAttemptError(err, "GRPCTEST", nil)
	require.Equal(t, map[string]int{"client " + verdict.Name: 1}, counted.read())
}

// TestErrorsTotal_AnAttemptTheRouterNeverSentIsCountedOnce_MAG6003: a JSON gRPC request for a method
// no provider of the chain describes is given up on before it reaches a node. Each such attempt is
// counted once, by its sender, under the verdict the results manager files it by (NODE_UNIMPLEMENTED),
// and neither of its debug lines ("direct RPC relay not sent", "relay not sent to provider") counts.
func TestErrorsTotal_AnAttemptTheRouterNeverSentIsCountedOnce_MAG6003(t *testing.T) {
	counted := captureErrorsTotal(t)
	read := captureRelayEnds(t)
	var addrs []string
	for range 3 {
		addr, _ := startReflectingNode(t)
		addrs = append(addrs, addr)
	}
	client, _, _ := startProtobufCheckRouterConfigured(t, nil, undescribedReadMethod, undescribedWriteMethod, addrs...)

	for tcIndex, method := range []string{undescribedReadMethod, undescribedWriteMethod} {
		counted.reset()
		seen := len(read())
		_, _, err := invokeRaw(t, client, method, []byte(`{"id":"7"}`))
		require.Equal(t, codes.Unimplemented, status.Code(err), "tc #%d %s: %v", tcIndex, method, err)

		events := newRelayEndsSince(read, seen)
		require.Len(t, events, 1, "tc #%d %s: one relay_end", tcIndex, method)
		attempts, isList := relayEndField(t, events[0], "attempts").([]any)
		require.True(t, isList, "tc #%d %s", tcIndex, method)
		require.NotEmpty(t, attempts, "tc #%d %s", tcIndex, method)
		for _, raw := range attempts {
			attempt, isObject := raw.(map[string]any)
			require.True(t, isObject)
			require.Equal(t, attemptOutcomeNotSent, attempt["outcome"], "tc #%d %s", tcIndex, method)
		}

		client := string(common.ErrorSourceClient) + " " + common.RouterErrorNodeUnimplemented.Name
		require.Eventually(t, func() bool { return counted.read()[client] >= len(attempts) }, 5*time.Second, 20*time.Millisecond,
			"tc #%d %s: counted %v for %d attempts", tcIndex, method, counted.read(), len(attempts))
		time.Sleep(200 * time.Millisecond) // a second count for an attempt would land by now
		got := counted.read()
		require.Equal(t, len(attempts), got[client], "tc #%d %s: one count per attempt the router never sent, counted %v", tcIndex, method, got)
		for key, n := range got {
			if strings.HasPrefix(key, string(common.ErrorSourceClient)+" ") {
				require.Equal(t, client, key, "tc #%d %s: no other name under source=client, counted %v (%d)", tcIndex, method, got, n)
			}
		}
	}
}
