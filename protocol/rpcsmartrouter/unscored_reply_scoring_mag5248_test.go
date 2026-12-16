package rpcsmartrouter

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// TestJSONRPCRead_AnUnscoredReplyLeavesTheScoreUntouched_MAG5248 sends reads to a provider that
// first fails one with a 500 (a fault: an availability sample of 0 and a consecutive error), then
// answers every read with a reply that is not scored: an unknown reply (an unread -32000 under a 200,
// a 301), a bare 400 (C3), a 401 (C6), or -32600 or -32700 for a request the router sent well-formed
// (C3).
// Each read is served by the peer. The provider's score must stay exactly as the fault left it:
// "'Not scored' means none: the score is untouched" (rulebook Part I, glossary; R-G; the class
// table's scoring column). Before MAG-5248 round 3 these verdicts, all excused by the availability
// gate, took the success arm: availability rose back toward 1, the fast reply's latency was sampled,
// and the consecutive error was cleared, so a URL redirecting or refusing every request ranked with
// a healthy one.
func TestJSONRPCRead_AnUnscoredReplyLeavesTheScoreUntouched_MAG5248(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	for _, tc := range []struct {
		name  string
		reply refusalReply
	}{
		{"unknown: an unread -32000 under a 200", refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"zzz unexplained failure"}}`}},
		{"unknown: a 301", refusalReply{http.StatusMovedPermanently, ``}},
		{"C3: a bare 400", refusalReply{http.StatusBadRequest, `bad`}},
		{"C6: a 401", refusalReply{http.StatusUnauthorized, `{"jsonrpc":"2.0","id":1,"error":{"code":-32001,"message":"invalid api key"}}`}},
		{"C3: -32600 for a well-formed request", refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":1,"error":{"code":-32600,"message":"Invalid Request"}}`}},
		{"C3: -32700 for a request the router read as JSON", refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":1,"error":{"code":-32700,"message":"Parse error"}}`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withFreshRelayHoldoff(t)
			server, refuser, optimizer := newFaultThenReplyTestServer(t, chainParser, logs, tc.reply, refusalReply{http.StatusOK, refusalPeerAnswer})

			// The fault: the provider's score falls and it takes one consecutive error.
			result, sendErr := sendRefusalTestRequest(t, ctx, chainParser, server)
			require.NoError(t, sendErr)
			require.JSONEq(t, refusalPeerAnswer, string(result.Reply.Data))
			afterFault := settledReport(t, optimizer, "refuser")
			require.Equal(t, 1, consecutiveErrors(refuser), "the 500 is a fault")

			for i := 0; i < 8; i++ {
				result, sendErr = sendRefusalTestRequest(t, ctx, chainParser, server)
				require.NoError(t, sendErr)
				require.JSONEq(t, refusalPeerAnswer, string(result.Reply.Data), "the read is served by the peer")
			}
			afterReplies := settledReport(t, optimizer, "refuser")

			require.Equal(t, afterFault.availability, afterReplies.availability, "an unscored reply moved the provider's availability")
			require.Equal(t, afterFault.latency, afterReplies.latency, "an unscored reply sampled the provider's latency")
			require.Equal(t, 1, consecutiveErrors(refuser), "an unscored reply added or cleared a consecutive error")
		})
	}
}

// reportScores is a provider's optimizer availability and latency scores.
type reportScores struct{ availability, latency float64 }

// settledReport reads the provider's optimizer report once the samples its last release appended
// (on their own goroutines) have landed: two reads 100 ms apart that agree.
func settledReport(t *testing.T, optimizer routersession.ProviderOptimizer, provider string) reportScores {
	t.Helper()
	read := func() reportScores {
		report, _ := optimizer.GetReputationReportForProvider(provider)
		require.NotNil(t, report)
		return reportScores{availability: report.GetAvailability(), latency: report.GetLatency()}
	}
	previous := read()
	for i := 0; i < 20; i++ {
		time.Sleep(100 * time.Millisecond)
		current := read()
		if current == previous {
			return current
		}
		previous = current
	}
	t.Fatalf("the optimizer report for %s did not settle", provider)
	return previous
}

// consecutiveErrors is the number of consecutive errors held across a provider's sessions.
func consecutiveErrors(provider *routersession.ConsumerSessionsWithProvider) int {
	provider.Lock.RLock()
	defer provider.Lock.RUnlock()
	count := 0
	for _, session := range provider.Sessions {
		count += len(session.ConsecutiveErrors)
	}
	return count
}

// newFaultThenReplyTestServer is newScoredRefusalTestServer whose refuser fails its first request
// with a 500 and answers every later one with reply. It returns the server, the refuser and the
// optimizer that scores both.
func newFaultThenReplyTestServer(t *testing.T, chainParser chainlib.ChainParser, logs *metrics.RPCConsumerLogs, reply, peer refusalReply) (*RPCSmartRouterServer, *routersession.ConsumerSessionsWithProvider, *provideroptimizer.ProviderOptimizer) {
	t.Helper()
	fault := refusalReply{http.StatusInternalServerError, `{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"internal error"}}`}
	return newFirstThenReplyTestServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, chainParser, logs, fault, reply, peer, nil)
}

// newFirstThenReplyTestServer is newFaultThenReplyTestServer on chainID's apiInterface, whose
// refuser answers its first request with first instead of a fault. beforeReply, when set, runs as
// the refuser is about to send reply, with the refuser's URL.
func newFirstThenReplyTestServer(t *testing.T, chainID, apiInterface string, chainParser chainlib.ChainParser, logs *metrics.RPCConsumerLogs, first, reply, peer refusalReply, beforeReply func(url string)) (*RPCSmartRouterServer, *routersession.ConsumerSessionsWithProvider, *provideroptimizer.ProviderOptimizer) {
	t.Helper()
	ctx := context.Background()
	rpcEndpoint := &routersession.RPCEndpoint{ChainID: chainID, ApiInterface: apiInterface}
	optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, chainID)
	csm := routersession.NewConsumerSessionManager(rpcEndpoint, optimizer, nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage())
	var refuserHits atomic.Int64
	var refuserURL string
	handlers := []http.HandlerFunc{
		func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if refuserHits.Add(1) == 1 {
				w.WriteHeader(first.status)
				_, _ = w.Write([]byte(first.body))
				return
			}
			if beforeReply != nil {
				beforeReply(refuserURL)
			}
			w.WriteHeader(reply.status)
			_, _ = w.Write([]byte(reply.body))
		},
		func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(peer.status)
			_, _ = w.Write([]byte(peer.body))
		},
	}
	tiers := []map[uint64]*routersession.ConsumerSessionsWithProvider{{}, {}}
	var providers [2]*routersession.ConsumerSessionsWithProvider
	for i, name := range []string{"refuser", "peer"} {
		upstream := httptest.NewServer(handlers[i])
		t.Cleanup(upstream.Close)
		if i == 0 {
			refuserURL = upstream.URL
		}
		connection, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: upstream.URL}, 5, "")
		require.NoError(t, err)
		endpoint := &routersession.Endpoint{NetworkAddress: upstream.URL, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{connection}}
		providers[i] = routersession.NewConsumerSessionWithProvider(name, []*routersession.Endpoint{endpoint}, 100000, 1, 1)
		providers[i].StaticProvider = true
		tiers[i][uint64(i)] = providers[i]
	}
	require.NoError(t, csm.UpdateAllProviders(1, tiers[0], tiers[1]))
	return &RPCSmartRouterServer{
		listenEndpoint:     rpcEndpoint,
		chainParser:        chainParser,
		consistencyConfig:  relaycore.DefaultConsistencyValidationConfig(),
		sessionManager:     csm,
		rpcSmartRouterLogs: logs,
	}, providers[0], optimizer
}
