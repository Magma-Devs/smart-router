package rpcsmartrouter

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// countedListenerRouter is a router on iface's real listener, its server and listener metered on
// counters, relaying to upstreamURLs. It returns a function that sends iface's request once.
func countedListenerRouter(t *testing.T, counters *outcomeCounters, iface failedReplyInterface, upstreamURLs ...string) func() failedReplyClientRead {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	parser := iface.parser(t)
	providers := map[uint64]*routersession.ProviderSessions{}
	var names []string
	for i, upstreamURL := range upstreamURLs {
		connection, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: upstreamURL, Timeout: iface.upstreamTimeout}, 5, iface.apiInterface)
		require.NoError(t, err)
		t.Cleanup(func() { _ = connection.Close() })
		endpoint := &routersession.Endpoint{NetworkAddress: upstreamURL, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{connection}}
		provider := routersession.NewProviderSessions(fmt.Sprintf("upstream-%d", i+1), []*routersession.Endpoint{endpoint}, 100000, 1, 1)
		provider.StaticProvider = true
		providers[uint64(i)] = provider
		names = append(names, provider.PublicAddress)
	}
	sessionManager, rpcEndpoint := createTestSessionManager(iface.chainID, iface.apiInterface)
	// As the router's boot records them: a pin to any other name is refused as the caller's mistake.
	sessionManager.SetConfiguredProviderNames(names)
	rpcEndpoint.NetworkAddress = "127.0.0.1:0"
	rpcEndpoint.HealthCheckPath = common.DEFAULT_HEALTH_PATH
	require.NoError(t, sessionManager.UpdateAllProviders(1, providers, map[uint64]*routersession.ProviderSessions{}))
	server := &RPCSmartRouterServer{
		chainParser: parser, sessionManager: sessionManager, listenEndpoint: rpcEndpoint,
		consistencyConfig: relaycore.DefaultConsistencyValidationConfig(),
	}
	counters.on(server)
	listener, err := chainlib.NewChainListener(ctx, rpcEndpoint, server, nil, counters.logs, parser, nil, NewNoOpWSSubscriptionManager(iface.chainID, iface.apiInterface))
	require.NoError(t, err)
	go listener.Serve(ctx, common.CmdFlags{})
	t.Cleanup(func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer shutdownCancel()
		_ = listener.Shutdown(shutdownCtx)
	})
	require.Eventually(t, func() bool { return listener.GetListeningAddress() != "" }, 3*time.Second, time.Millisecond)
	address := listener.GetListeningAddress()
	return func() failedReplyClientRead {
		var body io.Reader
		if iface.body != "" {
			body = bytes.NewBufferString(iface.body)
		}
		request, err := http.NewRequestWithContext(ctx, iface.method, "http://"+address+iface.path, body)
		require.NoError(t, err)
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set(common.RELAY_TIMEOUT_HEADER_NAME, failedReplyRelayTimeout.String())
		for name, value := range iface.headers {
			request.Header.Set(name, value)
		}
		response, err := http.DefaultClient.Do(request)
		require.NoError(t, err)
		defer response.Body.Close()
		read, err := io.ReadAll(response.Body)
		require.NoError(t, err)
		return failedReplyClientRead{status: response.StatusCode, body: string(read), header: response.Header}
	}
}

// A write no copy served is counted by the router's reply the client got, the same on every interface
// (docs/METRICS.md, "one rule on every interface"). REST and GraphQL carry the router's own write
// reply's status in ClientFacing, as an upstream's error status is carried; read as one, with no
// attempt that answered with it, it counted `unknown`, "an error no row recognises", where JSON-RPC
// and Tendermint RPC counted the router's reply.
func TestCustomerOutcome_AWriteNoCopyServedCountsTheRoutersReplyOnEveryInterface(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	graphQLWrite := failedReplyInterface{
		name: "graphql", chainID: "SUI", apiInterface: "graphql", parser: suiGraphQLWriteParser,
		method: http.MethodPost, path: "/", graphQLShape: true,
		body: `{"query":"mutation { executeTransaction(transactionDataBcs: \"x\", signatures: [\"y\"]) { digest } }"}`,
	}
	every503 := func(t *testing.T) []string {
		var a, b atomic.Int32
		return []string{
			countingRESTUpstream(t, http.StatusServiceUnavailable, `{"message":"down"}`, "application/json", 0, &a),
			countingRESTUpstream(t, http.StatusServiceUnavailable, `{"message":"down"}`, "application/json", 0, &b),
		}
	}
	everyPortRefused := func(t *testing.T) []string { return []string{refusingUpstream(t), refusingUpstream(t)} }
	for _, iface := range []failedReplyInterface{restWrite, graphQLWrite, evmWrite, tendermintPostWrite} {
		for _, c := range []struct {
			name         string
			upstreams    func(t *testing.T) []string
			outcome      metrics.RequestOutcome
			writeOutcome string
		}{
			{"no copy left the router", everyPortRefused, metrics.RequestOutcomeNoProviderAnswer, metrics.WriteOutcomeNotSent},
			{"every copy may have run", every503, metrics.RequestOutcomeOutcomeUnknown, metrics.WriteOutcomeUnknown},
		} {
			t.Run(iface.name+"/"+c.name, func(t *testing.T) {
				counters := newOutcomeCounters(t)
				read := countedListenerRouter(t, counters, iface, c.upstreams(t)...)()
				require.Eventually(t, func() bool { return counters.sum(t, "smartrouter_requests_outcome_total", nil) >= 1 }, 5*time.Second, 10*time.Millisecond)
				require.Equal(t, c.writeOutcome, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "the write outcome the client was told (%d %s)", read.status, read.body)
				require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total", nil), "exactly one request counted")
				require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total",
					map[string]string{"outcome": string(c.outcome), "write": "true", "write_outcome": c.writeOutcome}),
					"counted as the router's reply the client got (%d %s)", read.status, read.body)
			})
		}
	}
}
