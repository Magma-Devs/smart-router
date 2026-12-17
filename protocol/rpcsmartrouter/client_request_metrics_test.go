package rpcsmartrouter

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

// metricsOf gives server metrics of its own and returns a reader of one family's series whose labels
// include want.
func metricsOf(server *RPCSmartRouterServer) func(t *testing.T, family string, want map[string]string) []*dto.Metric {
	registry := prometheus.NewRegistry()
	server.smartRouterEndpointMetrics = metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{Registry: registry})
	return readerOf(registry)
}

func readerOf(registry *prometheus.Registry) func(t *testing.T, family string, want map[string]string) []*dto.Metric {
	return func(t *testing.T, family string, want map[string]string) []*dto.Metric {
		t.Helper()
		families, err := registry.Gather()
		require.NoError(t, err)
		var found []*dto.Metric
		for _, f := range families {
			if f.GetName() != family {
				continue
			}
			for _, metric := range f.GetMetric() {
				labels := map[string]string{}
				for _, label := range metric.GetLabel() {
					labels[label.GetName()] = label.GetValue()
				}
				matches := true
				for name, value := range want {
					matches = matches && labels[name] == value
				}
				if matches {
					found = append(found, metric)
				}
			}
		}
		return found
	}
}

// Each client request is one observation of the router's own time, whatever its attempts did: the
// time a provider had the request is out of it, and attempts that overlap are taken out once.
func TestOwnLatency_PerClientRequest(t *testing.T) {
	rand.InitRandomSeed()
	eth := ethJsonRPCParser(t)
	const providerTakes = 600 * time.Millisecond
	// What the router may need itself on a slow machine, and still be told from one provider's time.
	const routerTakes = 400 * time.Millisecond

	for i, tc := range []struct {
		name               string
		primaries, backups []relayEndNode
		metadata           []pairingtypes.Metadata
		timeout            time.Duration
		atLeast            time.Duration // the request's whole time
		servedFrom         string
	}{
		{
			name:       "one attempt",
			primaries:  []relayEndNode{{"node-a", relayEndReply(200, relayEndBalance, providerTakes)}},
			atLeast:    providerTakes,
			servedFrom: metrics.ServedFromProvider,
		},
		{
			name:       "retried: both attempts' time is the providers'",
			primaries:  []relayEndNode{{"node-a", relayEndReply(503, "down", providerTakes)}},
			backups:    []relayEndNode{{"node-b", relayEndReply(200, relayEndBalance, providerTakes)}},
			atLeast:    2 * providerTakes,
			servedFrom: metrics.ServedFromProvider,
		},
		{
			name:       "hedged: the first attempt is still out when the hedge answers",
			primaries:  []relayEndNode{{"node-a", relayEndSilent}},
			backups:    []relayEndNode{{"node-b", relayEndReply(200, relayEndBalance, 0)}},
			timeout:    20 * time.Second,
			atLeast:    time.Second,
			servedFrom: metrics.ServedFromProvider,
		},
		{
			name: "cross-validated: the third provider answers after the reply",
			primaries: []relayEndNode{
				{"node-a", relayEndReply(200, relayEndBalance, providerTakes)},
				{"node-b", relayEndReply(200, relayEndBalance, providerTakes)},
				{"node-c", relayEndReply(200, relayEndBalance, 3*providerTakes)},
			},
			metadata:   relayEndCrossValidate(3, 2),
			atLeast:    providerTakes,
			servedFrom: metrics.ServedFromProvider,
		},
		{
			name:       "failed: the provider's silence is not the router's time",
			primaries:  []relayEndNode{{"node-a", relayEndSilent}},
			timeout:    1500 * time.Millisecond,
			atLeast:    1400 * time.Millisecond,
			servedFrom: metrics.ServedFromNone,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, _ := newRelayEndServerWithBackups(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth, tc.primaries, tc.backups)
			series := metricsOf(server)
			timeout := tc.timeout
			if timeout == 0 {
				timeout = relayEndShortWait
			}
			start := time.Now()
			_, err := sendRelayEnd(t, server, uint64(9100+i), timeout, "", relayEndRead, tc.metadata...)
			took := time.Since(start)
			require.Equal(t, tc.servedFrom == metrics.ServedFromNone, err != nil, "%v", err)
			require.GreaterOrEqual(t, took, tc.atLeast, "premise: the providers took their time")

			own := series(t, "smartrouter_own_latency_milliseconds", nil)
			require.Len(t, own, 1, "one request is one series")
			require.Len(t, series(t, "smartrouter_own_latency_milliseconds", map[string]string{
				"spec": "ETH1", "apiInterface": "jsonrpc", "served_from": tc.servedFrom,
			}), 1)
			require.EqualValues(t, 1, own[0].GetHistogram().GetSampleCount(), "one request is one observation")
			ms := own[0].GetHistogram().GetSampleSum()
			require.Less(t, ms, float64(routerTakes.Milliseconds()))
			require.Positive(t, ms, "overlapping attempts taken out twice would leave nothing")
		})
	}
}

// A request the cache serves waited on no provider: all its time is the router's.
func TestClientRequestMetrics_CacheHit(t *testing.T) {
	rand.InitRandomSeed()
	primary, rcs := startCacheServerForTest(t)
	eth := ethJsonRPCParser(t)
	const body = `{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["0x65",false],"id":7}`
	hashKey, _, err := ethProtocolMessage(t, eth, body, 0).HashCacheRequest("ETH1")
	require.NoError(t, err)
	_, err = rcs.SetRelay(context.Background(), &pairingtypes.RelayCacheSet{
		RequestHash: hashKey, ChainId: "ETH1", RequestedBlock: 101, SeenBlock: 101,
		Response:         &pairingtypes.RelayReply{Data: []byte(`{"jsonrpc":"2.0","id":1,"result":{"number":"0x65"}}`), LatestBlock: 101},
		AverageBlockTime: int64(15 * time.Second), StatusCode: http.StatusOK,
	})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return directGetOn(rcs, "ETH1", hashKey, 101, 101).GetReply() != nil }, 3*time.Second, 25*time.Millisecond)

	server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth, relayEndNode{"node-a", nil})
	server.cache = primary
	series := metricsOf(server)
	result, err := sendRelayEnd(t, server, 9200, relayEndShortWait, "", body)
	require.NoError(t, err)
	require.Equal(t, common.CacheTierPrimary, result.CacheLookup.ServedTier)

	own := series(t, "smartrouter_own_latency_milliseconds", nil)
	require.Len(t, own, 1)
	require.Len(t, series(t, "smartrouter_own_latency_milliseconds", map[string]string{"served_from": metrics.ServedFromCache}), 1)
	require.Positive(t, own[0].GetHistogram().GetSampleSum(), "a fraction of a millisecond is not cut to zero")

	reply := series(t, "smartrouter_reply_bytes_total", map[string]string{"method": "eth_getBlockByNumber"})
	require.Len(t, reply, 1)
	require.EqualValues(t, len(result.Reply.Data), reply[0].GetCounter().GetValue())
}

// A client request's size and its reply's are counted once, under the metric families' method name.
func TestRequestSize_PerClientRequest(t *testing.T) {
	rand.InitRandomSeed()
	eth := ethJsonRPCParser(t)
	const batch = `[{"jsonrpc":"2.0","method":"eth_chainId","params":[],"id":1},{"jsonrpc":"2.0","method":"eth_chainId","params":[],"id":2}]`
	const batchReply = `[{"jsonrpc":"2.0","id":1,"result":"0x1"},{"jsonrpc":"2.0","id":2,"result":"0x1"}]`

	for i, tc := range []struct {
		name               string
		primaries, backups []relayEndNode
		body, method       string
		replyBytes         int // -1: none was served
		timeout            time.Duration
	}{
		{"one attempt", []relayEndNode{{"node-a", relayEndReply(200, relayEndBalance, 0)}}, nil, relayEndRead, "eth_getBalance", len(relayEndBalance), 0},
		{
			"retried: the request and the reply served, once each",
			[]relayEndNode{{"node-a", relayEndReply(503, "a body no client sees", 0)}},
			[]relayEndNode{{"node-b", relayEndReply(200, relayEndBalance, 0)}},
			relayEndRead, "eth_getBalance", len(relayEndBalance), 0,
		},
		{"a node error is the reply", []relayEndNode{{"node-a", relayEndReply(200, relayEndReverted, 0)}}, nil, relayEndRead, "eth_getBalance", len(relayEndReverted), 0},
		{"a batch is one request", []relayEndNode{{"node-a", relayEndReply(200, batchReply, 0)}}, nil, batch, "batch:eth_chainId", len(batchReply), 0},
		{"no reply is no size of zero", []relayEndNode{{"node-a", nil}}, nil, relayEndRead, "eth_getBalance", -1, time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, _ := newRelayEndServerWithBackups(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth, tc.primaries, tc.backups)
			series := metricsOf(server)
			timeout := tc.timeout
			if timeout == 0 {
				timeout = relayEndShortWait
			}
			_, err := sendRelayEnd(t, server, uint64(9300+i), timeout, "", tc.body)
			require.Equal(t, tc.replyBytes < 0, err != nil, "%v", err)

			check := func(histogram, counter string, want int) {
				t.Helper()
				sizes := series(t, histogram, map[string]string{"spec": "ETH1", "apiInterface": "jsonrpc"})
				bytes := series(t, counter, map[string]string{"spec": "ETH1", "apiInterface": "jsonrpc", "method": tc.method})
				if want < 0 {
					require.Empty(t, sizes)
					require.Empty(t, bytes)
					return
				}
				require.Len(t, sizes, 1)
				require.EqualValues(t, 1, sizes[0].GetHistogram().GetSampleCount())
				require.EqualValues(t, want, sizes[0].GetHistogram().GetSampleSum())
				require.Len(t, bytes, 1, "counted under %s", tc.method)
				require.EqualValues(t, want, bytes[0].GetCounter().GetValue())
			}
			check("smartrouter_request_size_bytes", "smartrouter_request_bytes_total", len(tc.body))
			check("smartrouter_reply_size_bytes", "smartrouter_reply_bytes_total", tc.replyBytes)
		})
	}
}

// A request that did not parse has no method to count it under.
func TestClientRequestMetrics_UnparsedRequest(t *testing.T) {
	rand.InitRandomSeed()
	server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t), relayEndNode{"node-a", relayEndReply(200, relayEndBalance, 0)})
	series := metricsOf(server)
	_, err := sendRelayEnd(t, server, 9400, relayEndShortWait, "", `{"jsonrpc":`)
	require.Error(t, err)
	require.Empty(t, series(t, "smartrouter_request_size_bytes", nil))
	require.Empty(t, series(t, "smartrouter_own_latency_milliseconds", nil))
}

// A subscription method sent over HTTP is refused before it is relayed (MAG-5279): its request is
// counted, and no own latency is observed for it, as for a subscribe on a WebSocket.
func TestClientRequestMetrics_SubscriptionOverHTTP(t *testing.T) {
	rand.InitRandomSeed()
	server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t), relayEndNode{"node-a", relayEndReply(200, relayEndBalance, 0)})
	series := metricsOf(server)
	const subscribe = `{"jsonrpc":"2.0","method":"eth_subscribe","params":["newHeads"],"id":1}`
	_, err := sendRelayEnd(t, server, 9450, relayEndShortWait, "", subscribe)
	require.ErrorIs(t, err, chainlib.ErrSubscriptionOverHTTP)
	sizes := series(t, "smartrouter_request_size_bytes", map[string]string{"spec": "ETH1", "apiInterface": "jsonrpc"})
	require.Len(t, sizes, 1)
	require.EqualValues(t, 1, sizes[0].GetHistogram().GetSampleCount())
	require.EqualValues(t, len(subscribe), sizes[0].GetHistogram().GetSampleSum())
	require.Empty(t, series(t, "smartrouter_reply_size_bytes", nil))
	require.Empty(t, series(t, "smartrouter_own_latency_milliseconds", nil))
}

// The router's own health check is no client's request: it counts in none of these families.
func TestClientRequestMetrics_HealthCheck(t *testing.T) {
	fleet := newHealthRelayFleetAnswering(t, nil, `{"jsonrpc":"2.0","id":1,"result":"0x10"}`)
	series := metricsOf(fleet.server)
	_, err := fleet.server.sendCraftedRelays(1, true)
	require.NoError(t, err)
	require.Positive(t, fleet.served.Load(), "premise: the health check reached the node")
	require.Empty(t, series(t, "smartrouter_request_size_bytes", nil))
	require.Empty(t, series(t, "smartrouter_reply_size_bytes", nil))
	require.Empty(t, series(t, "smartrouter_own_latency_milliseconds", nil))
}

// A subscribe is a client request: its size counts. Its reply and the pushes after it do not, and its
// time is not split, since a subscription manager serves it.
func TestClientRequestMetrics_Subscription(t *testing.T) {
	node := newMockSubscriptionServer()
	node.messageInterval = 10 * time.Millisecond
	t.Cleanup(node.Close)
	manager := newRelayEndSubscriptionManager(t, "ETH1", node.URL())
	server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t))
	series := metricsOf(server)
	client := serveRelayEndSubscriptions(t, server, manager)()

	const subscribe = `{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}`
	relayEndExchange(t, client, subscribe)
	_, _, err := client.ReadMessage()
	require.NoError(t, err, "premise: the subscription pushes")

	requests := series(t, "smartrouter_request_bytes_total", map[string]string{"method": "eth_subscribe"})
	require.Len(t, requests, 1)
	require.EqualValues(t, len(subscribe), requests[0].GetCounter().GetValue())
	require.Empty(t, series(t, "smartrouter_reply_size_bytes", nil))
	require.Empty(t, series(t, "smartrouter_own_latency_milliseconds", nil))
}
