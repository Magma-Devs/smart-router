package rpcsmartrouter

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	specutils "github.com/magma-Devs/smart-router/utils/keeper"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-4253 end to end: a NEAR node answering a read of a height NEAR skipped, through the real
// JSON-RPC parser (lava-specs' NEAR and NEART, testdata/specs/near.json), the real sender and the
// real session manager. nearcore names the error only in error.cause.name. Read by its message
// ("Server error"), the reply never got the NEAR row's verdict: it was a strike on the endpoint, which
// left a router whose one provider answered such reads with no provider at all, until an unmatched
// -32000 outside EVM became an unknown error, which is still not the node lacking the block.

const (
	// A NEAR testnet node's answer for height 272739140, which NEAR skipped.
	nearUnknownBlock = `{"jsonrpc":"2.0","error":{"name":"HANDLER_ERROR","cause":{"info":{},"name":"UNKNOWN_BLOCK"},"code":-32000,"message":"Server error","data":"DB Not Found Error: BLOCK HEIGHT: 272739140 \n Cause: Unknown"},"id":"1"}`
	nearNotSyncedYet = `{"jsonrpc":"2.0","error":{"name":"HANDLER_ERROR","cause":{"name":"NOT_SYNCED_YET"},"code":-32000,"message":"Server error","data":"There are no fully synchronized blocks yet"},"id":"1"}`

	nearBlockAt        = `{"jsonrpc":"2.0","id":"1","method":"block","params":{"block_id":272739140}}`
	nearChangesInBlock = `{"jsonrpc":"2.0","id":"1","method":"EXPERIMENTAL_changes_in_block","params":{"block_id":272739140}}`
)

// registerNEARFamilies registers NEAR's and NEART's families from near.json, as a router does with
// the catalog it loads: NEART is of the NEAR family through its import of NEAR. Only those two, so
// the other testdata specs keep whatever family the process gave them.
func registerNEARFamilies(t *testing.T) {
	t.Helper()
	catalog, err := specutils.GetAllSpecsFromLocalDir("testdata/specs")
	require.NoError(t, err)
	common.RegisterChainFamilies(map[string]spectypes.Spec{"NEAR": catalog["NEAR"], "NEART": catalog["NEART"]})
	for _, chainID := range []string{"NEAR", "NEART"} {
		require.Equal(t, common.ChainFamilyNEAR, common.GetChainFamilyOrDefault(chainID), "setup: %s's family", chainID)
	}
}

// nearRouter serves chainID over JSON-RPC from one provider whose node answers every request with
// reply. It returns the router, the requests the node got and the provider's endpoint.
func nearRouter(t *testing.T, chainID string, optimizer routersession.ProviderOptimizer, reply upstreamReply) (*RPCSmartRouterServer, *atomic.Int64, *routersession.Endpoint) {
	t.Helper()
	ctx := context.Background()
	spec, err := specutils.GetSpecFromLocalDirs([]string{"testdata/specs"}, chainID)
	require.NoError(t, err)
	chainParser, err := chainlib.NewChainParser(spectypes.APIInterfaceJsonRPC)
	require.NoError(t, err)
	chainParser.SetSpec(spec)

	hits := &atomic.Int64{}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(reply.status)
		_, _ = w.Write([]byte(reply.body))
	}))
	t.Cleanup(upstream.Close)

	rpcEndpoint := &routersession.RPCEndpoint{ChainID: chainID, ApiInterface: spectypes.APIInterfaceJsonRPC}
	csm := routersession.NewConsumerSessionManager(rpcEndpoint, optimizer, nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage())
	connection, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: upstream.URL}, 5, "")
	require.NoError(t, err)
	endpoint := &routersession.Endpoint{NetworkAddress: upstream.URL, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{connection}}
	provider := routersession.NewConsumerSessionWithProvider("near-node", []*routersession.Endpoint{endpoint}, 100000, 1, 1)
	provider.StaticProvider = true
	require.NoError(t, csm.UpdateAllProviders(1, map[uint64]*routersession.ConsumerSessionsWithProvider{0: provider}, nil))

	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	return &RPCSmartRouterServer{
		listenEndpoint:             rpcEndpoint,
		chainParser:                chainParser,
		consistencyConfig:          relaycore.DefaultConsistencyValidationConfig(),
		sessionManager:             csm,
		rpcSmartRouterLogs:         logs,
		smartRouterEndpointMetrics: metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{}),
	}, hits, endpoint
}

// A skipped height's UNKNOWN_BLOCK is the node answering the question it was asked, so it is never
// held against the endpoint: no strike, no availability failure, and the client gets the node's
// reply as it came. nearcore 2.14 sends it under HTTP 422 when the height is below its head, older
// nodes under 200; both are read the same.
func TestNEARUnknownBlockIsNotTheEndpointsFault(t *testing.T) {
	rand.InitRandomSeed()
	registerNEARFamilies(t)
	for _, chainID := range []string{"NEAR", "NEART"} {
		for _, status := range []int{http.StatusOK, http.StatusUnprocessableEntity} {
			for _, request := range []struct{ method, body, reply string }{
				{"block", nearBlockAt, nearUnknownBlock},
				{"EXPERIMENTAL_changes_in_block", nearChangesInBlock, nearUnknownBlock},
				{"batched block", "[" + nearBlockAt + "]", "[" + nearUnknownBlock + "]"},
			} {
				t.Run(fmt.Sprintf("%s/%d/%s", chainID, status, request.method), func(t *testing.T) {
					benchAfter(t, 1) // one strike would disable the endpoint
					spy := newScoringSpy(chainID)
					server, hits, endpoint := nearRouter(t, chainID, spy, upstreamReply{status, request.reply})

					result, _, _ := sendThroughRouter(t, server, chainID, request.body)

					require.Positive(t, hits.Load())
					require.NotNil(t, result)
					require.Equal(t, request.reply, string(result.GetReply().GetData()), "the client gets the node's body unchanged")
					require.True(t, result.IsDataScope, "read as CHAIN_NEAR_UNKNOWN_BLOCK: the node does not hold the block")
					require.False(t, result.IsNodeAtFault)
					requireNoProviderBlamed(t, spy, []*routersession.Endpoint{endpoint})
				})
			}
		}
	}
}

// The control: a node not synced yet is at fault, so the harness above does see a strike when there
// is one. It is the NEAR row's verdict too, now that the row reads the name.
func TestNEARNotSyncedYetIsTheEndpointsFault(t *testing.T) {
	rand.InitRandomSeed()
	registerNEARFamilies(t)
	for _, tc := range []struct{ name, request, reply string }{
		{"single", nearBlockAt, nearNotSyncedYet},
		{"batch", "[" + nearBlockAt + "]", "[" + nearNotSyncedYet + "]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			benchAfter(t, 1)
			spy := newScoringSpy("NEART")
			server, hits, endpoint := nearRouter(t, "NEART", spy, upstreamReply{http.StatusOK, tc.reply})

			result, _, _ := sendThroughRouter(t, server, "NEART", tc.request)

			require.Positive(t, hits.Load())
			require.NotNil(t, result)
			require.True(t, result.IsNodeAtFault)
			require.Equal(t, uint64(1), endpoint.ConnectionRefusals)
			require.False(t, endpoint.IsEnabled())
		})
	}
}
