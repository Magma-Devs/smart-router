package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointstate"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// MAG-4563 item 4, through a booted router: the tracker's polls are the router's own requests and
// go through the poller's own transport, never the client relay path. Polls that fail are counted
// as failed latest_block operations in rpc_endpoint_internal_operations_total, and move none of the
// counters a client's failure moves: smartrouter_requests_failed_total, the per-customer failure
// counters, and smartrouter_errors_total under source client or request.
func TestFailedTrackerPolls_LeaveTheClientFailureCountersAlone_MAG4563(t *testing.T) {
	answers := newFakeUpstreams(t)
	var failPolls atomic.Bool
	providers := []string{"poll-fails-a", "poll-fails-b"}
	primaries := make([]*routersession.RPCStaticProviderEndpoint, 0, len(providers))
	urls := make([]string, 0, len(providers))
	for _, name := range providers {
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			var request struct {
				Method string `json:"method"`
			}
			_ = json.Unmarshal(raw, &request)
			if failPolls.Load() && request.Method == "eth_blockNumber" {
				dropConnection(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(answers.answer("http", "/node/"+upArchive, raw))
		}))
		t.Cleanup(upstream.Close)
		url := upstream.URL + "/"
		urls = append(urls, url)
		primaries = append(primaries, &routersession.RPCStaticProviderEndpoint{
			Name: name, ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC,
			NodeUrls: []common.NodeUrl{{Url: url}},
		})
	}
	server := bootETH1Endpoint(t, primaries, nil, nil)
	monitor := server.endpointChainTrackerManager
	require.NotNil(t, monitor)
	for _, url := range urls {
		require.Eventually(t, func() bool {
			state, _, _ := monitor.GetTrackerState(url)
			return state == endpointstate.EndpointChainTrackerPolling
		}, 10*time.Second, 20*time.Millisecond, "the tracker of %s polls", url)
	}

	sumByProvider := func(metric string, labels map[string]string, providerLabel string) float64 {
		var total float64
		for _, provider := range providers {
			want := map[string]string{providerLabel: provider}
			for k, v := range labels {
				want[k] = v
			}
			total += gatherCounter(t, metric, want)
		}
		return total
	}
	failedPolls := func() float64 {
		return sumByProvider("rpc_endpoint_internal_operations_total", map[string]string{"operation": "latest_block", "outcome": "failed"}, "endpoint_id")
	}
	failedRelays := func() float64 {
		return sumByProvider("smartrouter_requests_failed_total", nil, "provider_address")
	}
	byChain := map[string]string{"spec": "ETH1"}
	pollsBefore, relaysBefore := failedPolls(), failedRelays()
	customerBefore := gatherCounter(t, "smartrouter_customer_requests_total", byChain)
	customerFailedBefore := gatherCounter(t, "smartrouter_customer_requests_failed_total", byChain)
	counted := captureCountedErrors(t)

	failPolls.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for _, url := range urls {
		for range 3 {
			_, _, _ = monitor.PollNow(ctx, url)
		}
	}

	require.GreaterOrEqual(t, failedPolls()-pollsBefore, float64(len(urls)), "premise: the polls failed, and were counted as the router's own")
	require.Equal(t, relaysBefore, failedRelays(), "smartrouter_requests_failed_total")
	require.Equal(t, customerBefore, gatherCounter(t, "smartrouter_customer_requests_total", byChain))
	require.Equal(t, customerFailedBefore, gatherCounter(t, "smartrouter_customer_requests_failed_total", byChain))
	for _, c := range counted() {
		require.NotContains(t, []common.ErrorSource{common.ErrorSourceClient, common.ErrorSourceRequest}, c.source,
			"a poll is no client attempt or request: %+v", c)
	}
}
