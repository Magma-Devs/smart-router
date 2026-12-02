package rpcsmartrouter

import (
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// End to end (MAG-4061): a Cosmos node answers a request it cannot serve, a pruned height or a
// malformed address, through its gRPC-gateway with HTTP 500 and its own error body. The Cosmos rows
// read that body with a verdict that excuses the endpoint: the node is healthy and the answer is
// about the request. So the endpoint's score must not drop for it, and the client gets the node's
// reply. A 500 no row reads is still scored against the endpoint.

// cosmos500Nodes is a router on COSMOSHUB's REST interface over two nodes that both answer body
// under a 500, scored by a spy. It returns the spy and a count of the nodes' requests.
func cosmos500Nodes(t *testing.T, body string) (*RPCSmartRouterServer, *scoringSpyOptimizer, *atomic.Int64) {
	t.Helper()
	spy := &scoringSpyOptimizer{
		ProviderOptimizer: provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "COSMOSHUB"),
	}
	hits := &atomic.Int64{}
	reply := relayEndReply(http.StatusInternalServerError, body, 0)
	counted := func(w http.ResponseWriter, r *http.Request) { hits.Add(1); reply(w, r) }
	server, _ := newRelayEndServerScoredBy(t, spy, "COSMOSHUB", spectypes.APIInterfaceRest,
		relayEndSpecParser(t, "COSMOSHUB", spectypes.APIInterfaceRest),
		[]relayEndNode{{name: "cosmos-a", handler: counted}, {name: "cosmos-b", handler: counted}}, nil)
	return server, spy, hits
}

func TestCosmos500ThatARowReadsIsNotScored(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct{ name, path, body string }{
		{"pruned height", "/cosmos/base/tendermint/v1beta1/blocks/1",
			`{"code":2,"message":"height 1 is not available, lowest height is 26000000","details":[]}`},
		{"malformed address", "/cosmos/bank/v1beta1/balances/cosmos1notanaddress",
			`{"code":2,"message":"decoding bech32 failed: invalid checksum (expected 0x7r8m got 0dress)","details":[]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, spy, hits := cosmos500Nodes(t, tc.body)
			result := sendCosmosREST(t, server, 4_061_001, http.MethodGet, tc.path, "")

			require.Equal(t, http.StatusInternalServerError, result.StatusCode)
			require.JSONEq(t, tc.body, string(result.Reply.Data), "the client gets the node's reply")
			require.Positive(t, hits.Load(), "setup: the read reached a node")
			time.Sleep(100 * time.Millisecond) // failure samples reach the optimizer asynchronously
			require.Zero(t, spy.failures.Load(),
				"the node answered about the request: no failure sample (%d node requests)", hits.Load())
		})
	}
}

// The control: a 500 no row reads, a proxy's page or an unknown body, is still the endpoint's fault
// and is scored against it.
func TestCosmos500NoRowReadsIsStillScored(t *testing.T) {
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
