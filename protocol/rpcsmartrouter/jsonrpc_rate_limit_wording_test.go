package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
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

// newScoredRefusalTestServer is newRefusalTestServer that also returns the two providers, refuser
// and peer, whose sessions a test reads for what they were scored.
func newScoredRefusalTestServer(t *testing.T, chainParser chainlib.ChainParser, logs *metrics.RPCConsumerLogs, refuser, peer refusalReply) (*[2]int64, *RPCSmartRouterServer, [2]*routersession.ConsumerSessionsWithProvider) {
	t.Helper()
	ctx := context.Background()
	hits := &[2]int64{}
	var providers [2]*routersession.ConsumerSessionsWithProvider
	rpcEndpoint := &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC}
	optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "ETH1")
	csm := routersession.NewConsumerSessionManager(rpcEndpoint, optimizer, nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage())
	tiers := []map[uint64]*routersession.ConsumerSessionsWithProvider{{}, {}}
	for i, upstreamCfg := range []struct {
		name  string
		reply refusalReply
	}{{"refuser", refuser}, {"peer", peer}} {
		counter, reply := &hits[i], upstreamCfg.reply
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			atomic.AddInt64(counter, 1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(reply.status)
			_, _ = w.Write([]byte(reply.body))
		}))
		t.Cleanup(upstream.Close)
		connection, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: upstream.URL}, 5, "")
		require.NoError(t, err)
		endpoint := &routersession.Endpoint{NetworkAddress: upstream.URL, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{connection}}
		providers[i] = routersession.NewConsumerSessionWithProvider(upstreamCfg.name, []*routersession.Endpoint{endpoint}, 100000, 1, 1)
		providers[i].StaticProvider = true
		tiers[i][uint64(i)] = providers[i]
	}
	require.NoError(t, csm.UpdateAllProviders(1, tiers[0], tiers[1]))
	return hits, &RPCSmartRouterServer{
		listenEndpoint:     rpcEndpoint,
		chainParser:        chainParser,
		consistencyConfig:  relaycore.DefaultConsistencyValidationConfig(),
		sessionManager:     csm,
		rpcSmartRouterLogs: logs,
	}, providers
}

// relayEndAttemptOutcome is the outcome relay_end gave the attempt asked of upstream, "" when none.
func relayEndAttemptOutcome(t *testing.T, lines []string, upstream string) string {
	t.Helper()
	for _, line := range lines {
		var event struct {
			Attempts []struct {
				Upstream string `json:"upstream"`
				Outcome  string `json:"outcome"`
			} `json:"attempts"`
		}
		require.NoError(t, json.Unmarshal([]byte(line), &event))
		for _, attempt := range event.Attempts {
			if attempt.Upstream == upstream {
				return attempt.Outcome
			}
		}
	}
	return ""
}

// TestJSONRPCRead_VendorRateLimitWordingIsUnknown_MAG5248 sends a read to a vendor that refuses it
// inside an HTTP 200 in words of its own, with no row of its own: Tatum's -16429 "Too many requests
// to upstream", and an EVM provider's -32000 "Rate limit exceeded". With MAG-5248 items 2 and 3 the
// wording rows are gone (Omer, 15 Nov, Part I R-0.2): each reply is unknown, so the read goes to the
// peer, the vendor is not held off (not paused), its attempt is a node error and its session takes no
// failure (not counted against it), and its endpoint stays on. Before MAG-5487 the first was
// UNKNOWN_ERROR and scored, and the second the -32000 row's NODE_SERVER_ERROR, which blamed it.
func TestJSONRPCRead_VendorRateLimitWordingIsUnknown_MAG5248(t *testing.T) {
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

	for _, body := range []string{
		`{"jsonrpc":"2.0","id":1,"error":{"code":-16429,"message":"Too many requests to upstream"}}`,
		`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"Rate limit exceeded"}}`,
	} {
		t.Run(body, func(t *testing.T) {
			registry := withFreshRelayHoldoff(t)
			read := captureRelayEnds(t)
			hits, server, providers := newScoredRefusalTestServer(t, chainParser, logs, refusalReply{http.StatusOK, body}, refusalReply{http.StatusOK, refusalPeerAnswer})
			unscored := settledReport(t, server.sessionManager.GetProviderOptimizer(), "refuser")

			result, sendErr := sendRefusalTestRequest(t, ctx, chainParser, server)
			require.NoError(t, sendErr)
			require.JSONEq(t, refusalPeerAnswer, string(result.Reply.Data), "the read is answered by the peer")
			require.Equal(t, [2]int64{1, 1}, loadRefusalHits(hits))
			require.Equal(t, attemptOutcomeNodeError, relayEndAttemptOutcome(t, read(), "refuser"))
			for _, endpoint := range server.sessionManager.GetAllDirectRPCEndpoints() {
				require.False(t, registry.HeldOff(endpoint.HoldoffKey, endpoint.Endpoint.NetworkAddress),
					"an unknown reply holds no provider off: %s", endpoint.ProviderAddress)
			}
			// No failure is not enough: the reply is not a success either, so the vendor's score is
			// untouched (rulebook Part I, R-G; TestJSONRPCRead_AnUnscoredReplyLeavesTheScoreUntouched_MAG5248).
			require.Equal(t, unscored, settledReport(t, server.sessionManager.GetProviderOptimizer(), "refuser"),
				"the vendor was scored for an unknown reply")
			refuser := providers[0]
			refuser.Lock.RLock()
			defer refuser.Lock.RUnlock()
			for _, session := range refuser.Sessions {
				require.Empty(t, session.ConsecutiveErrors, "the vendor took a failure for an unknown reply")
			}
			for _, endpoint := range refuser.Endpoints {
				require.True(t, endpoint.HealthSnapshot().Enabled, "the vendor's endpoint was switched off")
			}
		})
	}
}

// TestJSONRPCRead_ANodesEnhanceYourCalmHoldsNoProviderOff_MAG5487 sends a read to an upstream whose
// JSON-RPC error inside an HTTP 200 says "enhance_your_calm". The read still goes to the peer, but the
// provider is not held off: that HTTP/2 signal is the transport's, read from Go's own error, and a
// node's words that quote it are no rate limit (MAG-5487). It was one until this change.
func TestJSONRPCRead_ANodesEnhanceYourCalmHoldsNoProviderOff_MAG5487(t *testing.T) {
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

	registry := withFreshRelayHoldoff(t)
	refuser := refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"enhance_your_calm"}}`}
	hits, server := newRefusalTestServer(t, chainParser, logs, refuser, refusalReply{http.StatusOK, refusalPeerAnswer})

	result, sendErr := sendRefusalTestRequest(t, ctx, chainParser, server)
	require.NoError(t, sendErr)
	require.JSONEq(t, refusalPeerAnswer, string(result.Reply.Data), "the read is still retried on the peer")
	require.Equal(t, [2]int64{1, 1}, loadRefusalHits(hits))
	for _, endpoint := range server.sessionManager.GetAllDirectRPCEndpoints() {
		require.False(t, registry.HeldOff(endpoint.HoldoffKey, endpoint.Endpoint.NetworkAddress),
			"%s was held off for a node's words that quote an HTTP/2 signal", endpoint.ProviderAddress)
	}
}

// TestJSONRPCRead_ProviderRateLimitCodeHoldsTheProviderOff_MAG5487 sends a read to an upstream that
// refuses it inside an HTTP 200 under a provider's own rate-limit code and sentence: Ankr's -32090
// "Too many requests", QuickNode's -32007 "<n>/second request limit reached". The provider row reads
// it as the rate limit it is: the read goes to the peer, and the provider is held off.
func TestJSONRPCRead_ProviderRateLimitCodeHoldsTheProviderOff_MAG5487(t *testing.T) {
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

	for _, body := range []string{
		`{"jsonrpc":"2.0","id":1,"error":{"code":-32090,"message":"Too many requests"}}`,
		`{"jsonrpc":"2.0","id":1,"error":{"code":-32007,"message":"50/second request limit reached"}}`,
	} {
		t.Run(body, func(t *testing.T) {
			registry := withFreshRelayHoldoff(t)
			hits, server := newRefusalTestServer(t, chainParser, logs, refusalReply{http.StatusOK, body}, refusalReply{http.StatusOK, refusalPeerAnswer})

			result, sendErr := sendRefusalTestRequest(t, ctx, chainParser, server)
			require.NoError(t, sendErr)
			require.JSONEq(t, refusalPeerAnswer, string(result.Reply.Data), "the read is retried on the peer")
			require.Equal(t, [2]int64{1, 1}, loadRefusalHits(hits))
			endpoints := server.sessionManager.GetAllDirectRPCEndpoints()
			require.Len(t, endpoints, 2)
			for _, endpoint := range endpoints {
				require.Equal(t, endpoint.ProviderAddress == "refuser", registry.HeldOff(endpoint.HoldoffKey, endpoint.Endpoint.NetworkAddress),
					"only the provider that refused for rate is held off: %s", endpoint.ProviderAddress)
			}
		})
	}
}

// TestJSONRPCReadBatch_EveryElementARateLimitIsOne_MAG5487 sends a read batch to a provider that
// answers it inside an HTTP 200, with a peer behind it. A batch reply carries no one code, so it is a
// rate limit when every element is one by its own code and message (common.JSONRPCBatchRateLimit):
// the peer is asked, the client gets its data and the refusing provider is held off. Elements with
// no code are read by their joined text. A batch with another error in it is no proof the upstream
// refused the batch. Batch retries are off by default, so a batch that is not a rate limit is not
// asked again.
func TestJSONRPCReadBatch_EveryElementARateLimitIsOne_MAG5487(t *testing.T) {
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

	request := []byte(`[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_chainId","params":[]}]`)
	peerAnswer := `[{"jsonrpc":"2.0","id":1,"result":"0x10"},{"jsonrpc":"2.0","id":2,"result":"0x1"}]`
	errorElement := func(id int, inner string) string {
		return `{"jsonrpc":"2.0","id":` + strconv.Itoa(id) + `,"error":{` + inner + `}}`
	}
	for _, tc := range []struct {
		name        string
		first       string
		second      string
		rateLimited bool
	}{
		// Read by the batch rule: every element a rate limit by a provider's own code and sentence.
		{"every element QuickNode's refusal", `"code":-32007,"message":"50/second request limit reached"`, `"code":-32007,"message":"50/second request limit reached"`, true},
		{"every element Ankr's refusal", `"code":-32090,"message":"Too many requests"`, `"code":-32090,"message":"Too many requests"`, true},
		// No code: read by the batch's joined text, by proxyd's own sentence.
		{"no code, proxyd's sentence", `"message":"over rate limit"`, `"message":"over rate limit"`, true},
		// A 429 mirrored into an element's code and the reason phrase alone are gone with the vendor
		// rows (MAG-5248): no rate limit.
		{"every element a mirrored 429", `"code":429,"message":"Your app has exceeded its capacity"`, `"code":429,"message":"Your app has exceeded its capacity"`, false},
		{"no code, the reason phrase", `"message":"Too Many Requests"`, `"message":"Too Many Requests"`, false},
		// Not every element a rate limit, and no wording in the joined text: not one.
		{"a mirrored 429 beside another error", `"code":429,"message":"Your app has exceeded its capacity"`, `"code":-32601,"message":"the method eth_chainId does not exist/is not available"`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registry := withFreshRelayHoldoff(t)
			refusal := "[" + errorElement(1, tc.first) + "," + errorElement(2, tc.second) + "]"
			hits, server := newRefusalTestServer(t, chainParser, logs, refusalReply{http.StatusOK, refusal}, refusalReply{http.StatusOK, peerAnswer})

			result, sendErr := sendRefusalTestRequestBody(t, ctx, chainParser, server, request)
			require.NoError(t, sendErr)
			require.NotNil(t, result)
			if tc.rateLimited {
				require.JSONEq(t, peerAnswer, string(result.Reply.Data), "the batch is asked of the peer")
				require.Equal(t, [2]int64{1, 1}, loadRefusalHits(hits))
			} else {
				require.JSONEq(t, refusal, string(result.Reply.Data), "the client gets the provider's batch")
				require.Equal(t, [2]int64{1, 0}, loadRefusalHits(hits))
			}
			for _, endpoint := range server.sessionManager.GetAllDirectRPCEndpoints() {
				require.Equal(t, tc.rateLimited && endpoint.ProviderAddress == "refuser", registry.HeldOff(endpoint.HoldoffKey, endpoint.Endpoint.NetworkAddress),
					"only a provider that refused the whole batch for rate is held off: %s", endpoint.ProviderAddress)
			}
		})
	}
}
