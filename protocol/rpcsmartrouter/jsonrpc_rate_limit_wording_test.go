package rpcsmartrouter

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// rateLimitWordingBody is a node's JSON-RPC error that says it rate-limited us, with no HTTP 429
// and no chain row behind it.
func rateLimitWordingBody(message string) string {
	return `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"` + message + `"}}`
}

// rateLimitWordings are messages a node's -32000 error said it rate-limited us with: no rate limit on
// a client relay.
var rateLimitWordings = []string{"rate limit exceeded", "Too many requests", "enhance_your_calm"}

// TestJSONRPCWrite_RateLimitWordingIsNotSentAgain_MAG5487 broadcasts a write to two primaries that
// both answer it inside an HTTP 200 with a JSON-RPC error saying they rate-limited us, with a backup
// standing by. The wording is no rate limit (a rate limit is an HTTP 429 or a chain's own row), so
// the all-rate-limited exception does not apply and the write goes out once per primary, never to
// the backup. Read as a rate limit, every copy was one, and the write was sent again.
func TestJSONRPCWrite_RateLimitWordingIsNotSentAgain_MAG5487(t *testing.T) {
	rand.InitRandomSeed()
	tc := writeInterfaceCases[0]
	require.Equal(t, spectypes.APIInterfaceJsonRPC, tc.apiInterface, "setup: the JSON-RPC write case")
	for _, message := range rateLimitWordings {
		t.Run(message, func(t *testing.T) {
			chainParser := tc.parser(t)
			limited := writeUpstream{status: http.StatusOK, body: rateLimitWordingBody(message)}
			first, second := limited, limited
			first.name, second.name = "a-"+t.Name(), "b-"+t.Name()
			backup := writeUpstream{name: "backup-" + t.Name(), status: http.StatusOK, body: tc.success}
			hits := make([]int64, 3)
			server := newWriteServer(t, tc, chainParser, []writeUpstream{first, second}, []writeUpstream{backup}, hits)

			_, _ = sendWrite(t, tc, chainParser, server)
			// Both copies were answered before the reply; a second send would have been decided
			// before it too.
			time.Sleep(100 * time.Millisecond)
			require.Equal(t, int64(1), atomic.LoadInt64(&hits[0]), "the first primary received the write once")
			require.Equal(t, int64(1), atomic.LoadInt64(&hits[1]), "the second primary received the write once")
			require.Zero(t, atomic.LoadInt64(&hits[2]), "the write was sent again, to the backup")
		})
	}
}

// TestJSONRPCRead_RateLimitWordingHoldsNoProviderOff_MAG5487 sends a read to an upstream that
// answers it inside an HTTP 200 with a JSON-RPC error saying it rate-limited us. The read still
// goes to the peer, but the provider is not held off as if it had: the wording is no rate limit.
func TestJSONRPCRead_RateLimitWordingHoldsNoProviderOff_MAG5487(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)

	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlib.CreateChainLibMocks(ctx, "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	for _, message := range rateLimitWordings {
		t.Run(message, func(t *testing.T) {
			registry := withFreshRelayHoldoff(t)
			refuser := refusalReply{http.StatusOK, rateLimitWordingBody(message)}
			hits, server := newRefusalTestServer(t, chainParser, logs, refuser, refusalReply{http.StatusOK, refusalPeerAnswer})

			result, sendErr := sendRefusalTestRequest(t, ctx, chainParser, server)
			require.NoError(t, sendErr)
			require.JSONEq(t, refusalPeerAnswer, string(result.Reply.Data), "the read is still retried on the peer")
			require.Equal(t, [2]int64{1, 1}, loadRefusalHits(hits))
			for _, endpoint := range server.sessionManager.GetAllDirectRPCEndpoints() {
				require.False(t, registry.HeldOff(endpoint.HoldoffKey, endpoint.Endpoint.NetworkAddress),
					"%s was held off for wording that is no rate limit", endpoint.ProviderAddress)
			}
		})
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
	chainParser, _, _, closeServer, _, err := chainlib.CreateChainLibMocks(ctx, "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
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
