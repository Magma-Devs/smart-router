package rpcsmartrouter

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/prometheus/client_golang/prometheus"
	zerolog "github.com/rs/zerolog"
)

// BenchmarkSendRelay is one read through the router, with its metrics on, to an upstream on this
// machine and back.
//
//	go test ./protocol/rpcsmartrouter/ -run '^$' -bench 'SendRelay$' -benchmem -count 10 -p 1
func BenchmarkSendRelay(b *testing.B) {
	rand.InitRandomSeed()
	b.Cleanup(utils.SetStdLogger(zerolog.New(io.Discard)))
	upstream := httptest.NewServer(relayEndReply(http.StatusOK, relayEndBalance, 0))
	b.Cleanup(upstream.Close)
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(context.Background(), "ETH1", spectypes.APIInterfaceJsonRPC, http.NotFoundHandler().ServeHTTP, nil, "../../", nil)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(closeServer)

	rpcEndpoint := &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC}
	manager := metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{Registry: prometheus.NewRegistry()})
	connection, err := routersession.NewDirectRPCConnection(context.Background(), common.NodeUrl{Url: upstream.URL}, 5, "")
	if err != nil {
		b.Fatal(err)
	}
	observeConnections(manager, rpcEndpoint, "node-a", connection)
	endpoint := &routersession.Endpoint{NetworkAddress: upstream.URL, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{connection}}
	provider := routersession.NewConsumerSessionWithProvider("node-a", []*routersession.Endpoint{endpoint}, 1<<40, 1, 1)
	provider.StaticProvider = true
	optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "ETH1")
	sessions := routersession.NewConsumerSessionManager(rpcEndpoint, optimizer, nil, "bench-router", routersession.NewActiveSubscriptionProvidersStorage())
	if err := sessions.UpdateAllProviders(1, map[uint64]*routersession.ConsumerSessionsWithProvider{0: provider}, nil); err != nil {
		b.Fatal(err)
	}
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	if err != nil {
		b.Fatal(err)
	}
	server := &RPCSmartRouterServer{
		listenEndpoint: rpcEndpoint, chainParser: chainParser, sessionManager: sessions, rpcSmartRouterLogs: logs,
		consistencyConfig: relaycore.DefaultConsistencyValidationConfig(), smartRouterEndpointMetrics: manager,
	}

	b.ReportAllocs()
	for b.Loop() {
		ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), 1), relayEndShortWait)
		result, err := server.SendRelay(ctx, "", relayEndRead, http.MethodPost, relayEndNoCustomerID, "", nil, nil)
		cancel()
		if err != nil || len(result.Reply.Data) == 0 {
			b.Fatal(err)
		}
	}
}
