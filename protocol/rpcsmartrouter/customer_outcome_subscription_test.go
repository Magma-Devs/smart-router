package rpcsmartrouter

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// Part I R-D (the change log's "Cross-validated requests and subscribe / unsubscribe requests are not
// counted in smartrouter_requests_outcome_total"): a subscribe or an unsubscribe is not counted on any
// interface, whichever way it came. Sent over HTTP, it is no subscription the WebSocket manager
// opens: the listener hands it to the relay like any request, and the spec's SUBSCRIBE, UNSUBSCRIBE
// or UNSUBSCRIBE_ALL directive is what marks it. Through the real HTTP listeners, ETH1's
// eth_subscribe and eth_unsubscribe POSTed as JSON-RPC, alone or as a batch of nothing else, and
// COSMOSHUB's Tendermint subscribe, unsubscribe and unsubscribe_all, POSTed and sent as a URI GET,
// are each answered and none is counted here. A batch has no directive of its own (a JSON-RPC
// batch's is nil), so its elements decide: a batch that mixes a subscribe with a read is counted, as
// any batch. smartrouter_customer_requests_total counts every one of them as a request, as it counts
// every request the router parsed, so a subscribe sent over HTTP is on no outcome family. The same
// router counts a read it relays, so the listener's counting is wired. A gRPC subscription the gate
// refuses is TestCustomerOutcome_AGRPCCallTheGateRefusesIsCountedRefused's.
func TestCustomerOutcome_ASubscribeOrUnsubscribeSentOverHTTPIsNotCounted(t *testing.T) {
	rand.InitRandomSeed()
	type request struct{ method, path, body string }
	for _, tc := range []struct {
		name, chainID, apiInterface string
		parser                      func(*testing.T) chainlib.ChainParser
		// refusal is a node's answer to a subscription method over HTTP; every other request is
		// answered with a result.
		refusal       string
		subscriptions []request
		control       request
		// mixed is a batch of a subscribe and a read, counted as any batch; nil for an interface
		// whose batches the test does not send.
		mixed *request
	}{
		{
			name: "JSON-RPC", chainID: "ETH1", apiInterface: spectypes.APIInterfaceJsonRPC, parser: ethJsonRPCParser,
			refusal: `{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"notifications not supported"}}`,
			subscriptions: []request{
				{http.MethodPost, "/", `{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}`},
				{http.MethodPost, "/", `{"jsonrpc":"2.0","id":1,"method":"eth_unsubscribe","params":["0x1"]}`},
				{http.MethodPost, "/", `[{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}]`},
				{http.MethodPost, "/", `[{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]},{"jsonrpc":"2.0","id":2,"method":"eth_unsubscribe","params":["0x1"]}]`},
			},
			control: request{http.MethodPost, "/", `{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`},
			mixed:   &request{http.MethodPost, "/", `[{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]},{"jsonrpc":"2.0","id":2,"method":"eth_blockNumber","params":[]}]`},
		},
		{
			name: "Tendermint RPC", chainID: "COSMOSHUB", apiInterface: spectypes.APIInterfaceTendermintRPC, parser: tendermintWriteParser,
			refusal: `{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"Method not found"}}`,
			subscriptions: []request{
				{http.MethodPost, "/", `{"jsonrpc":"2.0","id":1,"method":"subscribe","params":{"query":"tm.event='NewBlock'"}}`},
				{http.MethodPost, "/", `{"jsonrpc":"2.0","id":1,"method":"unsubscribe","params":{"query":"tm.event='NewBlock'"}}`},
				{http.MethodPost, "/", `{"jsonrpc":"2.0","id":1,"method":"unsubscribe_all","params":{}}`},
				{http.MethodGet, "/subscribe?query=%22tm.event%3D%27NewBlock%27%22", ""},
			},
			control: request{http.MethodPost, "/", `{"jsonrpc":"2.0","id":1,"method":"status","params":{}}`},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				reply := `{"jsonrpc":"2.0","id":1,"result":"0x10"}`
				if strings.Contains(strings.ToLower(string(body)+r.URL.Path), "subscribe") {
					reply = tc.refusal
				}
				relayEndReply(http.StatusOK, reply, 0)(w, r)
			}
			counters := newOutcomeCounters(t)
			server := counters.on(newRelayEndServer(t, tc.chainID, tc.apiInterface, tc.parser(t),
				relayEndNode{"node-a", node}, relayEndNode{"node-b", node}))
			address := startOutcomeHTTPListener(t, server, counters)

			for _, req := range tc.subscriptions {
				status := sendOverHTTP(t, address, req.method, req.path, req.body)
				require.NotZero(t, status, "%s %s %s is answered", req.method, req.path, req.body)
				require.Zero(t, counters.sum(t, "smartrouter_requests_outcome_total", nil),
					"%s %s %s: a subscribe or an unsubscribe is not counted (answered %d)", req.method, req.path, req.body, status)
			}

			require.Equal(t, float64(len(tc.subscriptions)), counters.sum(t, "smartrouter_customer_requests_total", nil),
				"each is a request on the customer family")

			require.Equal(t, http.StatusOK, sendOverHTTP(t, address, tc.control.method, tc.control.path, tc.control.body))
			require.Eventually(t, func() bool {
				return counters.sum(t, "smartrouter_requests_outcome_total", map[string]string{"outcome": string(metrics.RequestOutcomeAnswer)}) == 1
			}, 3*time.Second, 10*time.Millisecond, "the same listener counts a read it relays")
			require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total", nil), "only the read is counted")

			if tc.mixed != nil {
				status := sendOverHTTP(t, address, tc.mixed.method, tc.mixed.path, tc.mixed.body)
				require.NotZero(t, status)
				require.Equal(t, 2.0, counters.sum(t, "smartrouter_requests_outcome_total", nil),
					"a batch that mixes a subscribe with a read is counted (answered %d)", status)
			}
		})
	}
}

// startOutcomeHTTPListener serves server behind the real chain listener of its interface, counting
// on counters as a listener does, and returns the listener's address.
func startOutcomeHTTPListener(t *testing.T, server *RPCSmartRouterServer, counters *outcomeCounters) string {
	t.Helper()
	server.listenEndpoint.NetworkAddress = "127.0.0.1:0"
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	listener, err := chainlib.NewChainListener(ctx, server.listenEndpoint, server, nil, counters.logs, server.chainParser, nil,
		NewNoOpWSSubscriptionManager(server.listenEndpoint.ChainID, server.listenEndpoint.ApiInterface))
	require.NoError(t, err)
	go listener.Serve(ctx, common.ConsumerCmdFlags{})
	t.Cleanup(func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer shutdownCancel()
		_ = listener.Shutdown(shutdownCtx)
	})
	require.Eventually(t, func() bool { return listener.GetListeningAddress() != "" }, 3*time.Second, time.Millisecond)
	return listener.GetListeningAddress()
}

// sendOverHTTP sends one request to the listener at address as customer acme and returns the reply's
// status once its body is read: the listener counts a request before it answers it.
func sendOverHTTP(t *testing.T, address, method, path, body string) int {
	t.Helper()
	request, err := http.NewRequestWithContext(context.Background(), method, "http://"+address+path, strings.NewReader(body))
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("customer-id", "acme")
	client := &http.Client{Timeout: 10 * time.Second}
	response, err := client.Do(request)
	require.NoError(t, err)
	defer response.Body.Close()
	_, _ = io.ReadAll(response.Body)
	return response.StatusCode
}
