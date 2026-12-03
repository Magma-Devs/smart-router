package rpcsmartrouter

import (
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/endpointtip"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// End to end (MAG-4061): a Cosmos node answers a request it cannot serve, a pruned height, a
// malformed address or a simulate with a stale sequence, through its gRPC-gateway with HTTP 500 and
// its own error body. The rows read that body with a verdict that excuses the endpoint: the node is
// healthy and the answer is about the request. So the endpoint's score must not drop for it, and the
// client gets the node's reply. A 500 whose verdict blames the endpoint is still scored against it.

// cosmos500Nodes is a router on COSMOSHUB's REST interface over two nodes that both answer body
// under a 500, scored by a spy. It returns the spy and a count of the nodes' requests. Each node's
// tip is known, so a release that excuses the endpoint gives the spy a sample too: a success, or a
// sync sample for an answer about data the node does not hold.
func cosmos500Nodes(t *testing.T, body string) (*RPCSmartRouterServer, *scoringSpyOptimizer, *atomic.Int64) {
	t.Helper()
	spy := &scoringSpyOptimizer{
		ProviderOptimizer: provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "COSMOSHUB"),
	}
	hits := &atomic.Int64{}
	reply := relayEndReply(http.StatusInternalServerError, body, 0)
	counted := func(w http.ResponseWriter, r *http.Request) { hits.Add(1); reply(w, r) }
	server, urls := newRelayEndServerScoredBy(t, spy, "COSMOSHUB", spectypes.APIInterfaceRest,
		relayEndSpecParser(t, "COSMOSHUB", spectypes.APIInterfaceRest),
		[]relayEndNode{{name: "cosmos-a", handler: counted}, {name: "cosmos-b", handler: counted}}, nil)
	for _, url := range urls {
		key := endpointtip.Key("COSMOSHUB", spectypes.APIInterfaceRest, url)
		endpointtip.Default().Set(key, endpointtip.Tip{Block: 26_500_000, ObservedAt: time.Now(), Source: endpointtip.SourcePoll}, time.Minute)
		t.Cleanup(func() { endpointtip.Default().Remove(key) })
	}
	return server, spy, hits
}

func TestCosmos500ThatARowReadsIsNotScored(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct{ name, method, path, request, body string }{
		{"pruned height", http.MethodGet, "/cosmos/base/tendermint/v1beta1/blocks/1", "",
			`{"code":2,"message":"height 1 is not available, lowest height is 26000000","details":[]}`},
		{"malformed address", http.MethodGet, "/cosmos/bank/v1beta1/balances/cosmos1notanaddress", "",
			`{"code":2,"message":"decoding bech32 failed: invalid checksum (expected 0x7r8m got 0dress)","details":[]}`},
		{"simulate with a stale sequence", http.MethodPost, "/cosmos/tx/v1beta1/simulate", `{"tx_bytes":"CpIBCo8B"}`,
			`{"code":2,"message":"account sequence mismatch, expected 5, got 4: incorrect account sequence","details":[]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, spy, hits := cosmos500Nodes(t, tc.body)
			result := sendCosmosREST(t, server, 4_061_001, tc.method, tc.path, tc.request)

			require.Equal(t, http.StatusInternalServerError, result.StatusCode)
			require.JSONEq(t, tc.body, string(result.Reply.Data), "the client gets the node's reply")
			require.Positive(t, hits.Load(), "setup: the read reached a node")
			// A release that scores the endpoint as failed sends a failure sample in place of these,
			// so a regression never reaches the assertion below, however slow the runner.
			require.Eventually(t, func() bool { return spy.successes.Load()+spy.syncs.Load() > 0 }, 5*time.Second, 10*time.Millisecond,
				"a release that excuses the endpoint (%d node requests, %d failure samples)", hits.Load(), spy.failures.Load())
			require.Zero(t, spy.failures.Load(),
				"the node answered about the request: no failure sample (%d node requests)", hits.Load())
		})
	}
}

// The control: a 500 whose verdict blames the endpoint, a proxy's page or an unknown body, is still
// scored against it.
func TestCosmos500ThatBlamesTheEndpointIsStillScored(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct{ name, body string }{
		{"a proxy's page", `<html><body><h1>500 Internal Server Error</h1><hr><center>nginx</center></body></html>`},
		{"an unknown Cosmos error", `{"code":13,"message":"something the node never documented","details":[]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, spy, _ := cosmos500Nodes(t, tc.body)
			_, _ = server.SendRelay(t.Context(), "/cosmos/base/tendermint/v1beta1/blocks/1", "", http.MethodGet, relayEndNoCustomerID, "", nil, nil)
			require.Eventually(t, func() bool { return spy.failures.Load() > 0 }, 5*time.Second, 10*time.Millisecond,
				"a 500 no row reads is scored against the endpoint")
		})
	}
}
