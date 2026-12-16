package rpcsmartrouter

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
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
// interface, whichever way it came. Sent over HTTP, it is refused before any provider is asked, 400
// REQUEST_REFUSED (subscriptionOverHTTPRefusal), and the spec's SUBSCRIBE, UNSUBSCRIBE or
// UNSUBSCRIBE_ALL directive is what marks it. Through the real HTTP listeners, ETH1's eth_subscribe and
// eth_unsubscribe POSTed as JSON-RPC, alone or as a batch of nothing else, and COSMOSHUB's Tendermint
// subscribe, unsubscribe and unsubscribe_all, POSTed and sent as a URI GET, are each refused and none
// is counted here. smartrouter_customer_requests_total counts none of them either, as on main: the
// router refuses them before it names the request's method. A batch has no directive of its own (a
// JSON-RPC batch's is nil), so its elements decide: a batch that mixes a subscribe with a read is
// refused whole, and counted as any batch, by the reply the client got: router:REQUEST_REFUSED, under
// the batch's method. The same router counts a read it relays, so the listener's counting is wired. A
// gRPC subscription the gate refuses is TestCustomerOutcome_AGRPCCallTheGateRefusesIsCountedRefused's.
func TestCustomerOutcome_ASubscribeOrUnsubscribeSentOverHTTPIsNotCounted(t *testing.T) {
	rand.InitRandomSeed()
	type request struct{ method, path, body string }
	for _, tc := range []struct {
		name, chainID, apiInterface string
		parser                      func(*testing.T) chainlib.ChainParser
		subscriptions               []request
		control                     request
		// mixed is a batch of a subscribe and a read, refused whole and counted as any batch, and
		// mixedLabel its method label.
		mixed      request
		mixedLabel string
	}{
		{
			name: "JSON-RPC", chainID: "ETH1", apiInterface: spectypes.APIInterfaceJsonRPC, parser: ethJsonRPCParser,
			subscriptions: []request{
				{http.MethodPost, "/", `{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}`},
				{http.MethodPost, "/", `{"jsonrpc":"2.0","id":1,"method":"eth_unsubscribe","params":["0x1"]}`},
				{http.MethodPost, "/", `[{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}]`},
				{http.MethodPost, "/", `[{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]},{"jsonrpc":"2.0","id":2,"method":"eth_unsubscribe","params":["0x1"]}]`},
			},
			control:    request{http.MethodPost, "/", `{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`},
			mixed:      request{http.MethodPost, "/", `[{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]},{"jsonrpc":"2.0","id":2,"method":"eth_blockNumber","params":[]}]`},
			mixedLabel: "batch:eth_blockNumber+eth_subscribe",
		},
		{
			name: "Tendermint RPC", chainID: "COSMOSHUB", apiInterface: spectypes.APIInterfaceTendermintRPC, parser: tendermintWriteParser,
			subscriptions: []request{
				{http.MethodPost, "/", `{"jsonrpc":"2.0","id":1,"method":"subscribe","params":{"query":"tm.event='NewBlock'"}}`},
				{http.MethodPost, "/", `{"jsonrpc":"2.0","id":1,"method":"unsubscribe","params":{"query":"tm.event='NewBlock'"}}`},
				{http.MethodPost, "/", `{"jsonrpc":"2.0","id":1,"method":"unsubscribe_all","params":{}}`},
				{http.MethodGet, "/subscribe?query=%22tm.event%3D%27NewBlock%27%22", ""},
			},
			control:    request{http.MethodPost, "/", `{"jsonrpc":"2.0","id":1,"method":"status","params":{}}`},
			mixed:      request{http.MethodPost, "/", `[{"jsonrpc":"2.0","id":1,"method":"subscribe","params":{"query":"tm.event='NewBlock'"}},{"jsonrpc":"2.0","id":2,"method":"status","params":{}}]`},
			mixedLabel: "batch:status+subscribe",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var subscriptionsAsked atomic.Int64
			node := func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				if strings.Contains(strings.ToLower(string(body)+r.URL.Path), "subscribe") {
					subscriptionsAsked.Add(1)
				}
				relayEndReply(http.StatusOK, `{"jsonrpc":"2.0","id":1,"result":"0x10"}`, 0)(w, r)
			}
			counters := newOutcomeCounters(t)
			server := counters.on(newRelayEndServer(t, tc.chainID, tc.apiInterface, tc.parser(t),
				relayEndNode{"node-a", node}, relayEndNode{"node-b", node}))
			address := startOutcomeHTTPListener(t, server, counters)

			for _, req := range tc.subscriptions {
				status := sendOverHTTP(t, address, req.method, req.path, req.body)
				require.Equal(t, chainlib.SubscriptionOverHTTPStatus, status, "%s %s %s is refused", req.method, req.path, req.body)
				require.Zero(t, counters.sum(t, "smartrouter_requests_outcome_total", nil),
					"%s %s %s: a subscribe or an unsubscribe is not counted", req.method, req.path, req.body)
			}
			require.Zero(t, counters.sum(t, "smartrouter_customer_requests_total", nil),
				"the router refuses each before it names its method, so the customer family counts none, as on main")

			require.Equal(t, http.StatusOK, sendOverHTTP(t, address, tc.control.method, tc.control.path, tc.control.body))
			require.Eventually(t, func() bool {
				return counters.sum(t, "smartrouter_requests_outcome_total", map[string]string{"outcome": string(metrics.RequestOutcomeAnswer)}) == 1
			}, 3*time.Second, 10*time.Millisecond, "the same listener counts a read it relays")
			require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total", nil), "only the read is counted")

			require.Equal(t, chainlib.SubscriptionOverHTTPStatus, sendOverHTTP(t, address, tc.mixed.method, tc.mixed.path, tc.mixed.body),
				"a batch that mixes a subscribe with a read is refused whole")
			require.Equal(t, 2.0, counters.sum(t, "smartrouter_requests_outcome_total", nil), "and counted, as any batch")
			require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total", map[string]string{
				"outcome": string(metrics.RequestOutcomeRequestRefused), "method": tc.mixedLabel,
			}), "by the router's refusal, under the batch's method")
			require.Equal(t, 1.0, counters.sum(t, "smartrouter_customer_requests_total", nil), "the customer family counts only the read")
			require.Zero(t, subscriptionsAsked.Load(), "no provider is asked a subscription")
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
