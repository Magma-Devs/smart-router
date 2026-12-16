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
	nearInvalidShard = `{"jsonrpc":"2.0","error":{"name":"HANDLER_ERROR","cause":{"info":{"shard_id":99},"name":"INVALID_SHARD_ID"},"code":-32000,"message":"Server error","data":"Shard id 99 does not exist"},"id":"1"}`

	nearBlockAt        = `{"jsonrpc":"2.0","id":"1","method":"block","params":{"block_id":272739140}}`
	nearChangesInBlock = `{"jsonrpc":"2.0","id":"1","method":"EXPERIMENTAL_changes_in_block","params":{"block_id":272739140}}`
	nearChunkOfShard   = `{"jsonrpc":"2.0","id":"1","method":"chunk","params":{"block_id":272739141,"shard_id":99}}`
	// nearcore answers NOT_SYNCED_YET to a block read at the earliest available checkpoint while it
	// has none.
	nearEarliestAvailable = `{"jsonrpc":"2.0","id":"1","method":"block","params":{"sync_checkpoint":"earliest_available"}}`
	// A synced node's answer to a block read.
	nearBlockAnswer = `{"jsonrpc":"2.0","result":{"header":{"height":272739140}},"id":"1"}`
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
	server, hits, endpoints := nearRouterOf(t, chainID, optimizer, reply)
	return server, hits, endpoints[0]
}

// nearRouterOf is nearRouter over one provider per reply, each node answering every request with its
// own. hits counts the requests the nodes got between them; the endpoints are in the replies' order.
func nearRouterOf(t *testing.T, chainID string, optimizer routersession.ProviderOptimizer, replies ...upstreamReply) (*RPCSmartRouterServer, *atomic.Int64, []*routersession.Endpoint) {
	t.Helper()
	return nearRouterTiers(t, chainID, optimizer, replies, nil)
}

// nearRouterTiers is nearRouterOf with backup providers too: replies are the primary tier's nodes
// and backupReplies the backup tier's. The endpoints are the primaries' and then the backups'.
func nearRouterTiers(t *testing.T, chainID string, optimizer routersession.ProviderOptimizer, replies, backupReplies []upstreamReply) (*RPCSmartRouterServer, *atomic.Int64, []*routersession.Endpoint) {
	t.Helper()
	ctx := context.Background()
	spec, err := specutils.GetSpecFromLocalDirs([]string{"testdata/specs"}, chainID)
	require.NoError(t, err)
	chainParser, err := chainlib.NewChainParser(spectypes.APIInterfaceJsonRPC)
	require.NoError(t, err)
	chainParser.SetSpec(spec)

	rpcEndpoint := &routersession.RPCEndpoint{ChainID: chainID, ApiInterface: spectypes.APIInterfaceJsonRPC}
	csm := routersession.NewConsumerSessionManager(rpcEndpoint, optimizer, nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage())
	hits := &atomic.Int64{}
	providers := map[uint64]*routersession.ConsumerSessionsWithProvider{}
	backups := map[uint64]*routersession.ConsumerSessionsWithProvider{}
	allReplies := append(append([]upstreamReply(nil), replies...), backupReplies...)
	endpoints := make([]*routersession.Endpoint, 0, len(allReplies))
	for i, reply := range allReplies {
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(reply.status)
			_, _ = w.Write([]byte(reply.body))
		}))
		t.Cleanup(upstream.Close)
		connection, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: upstream.URL}, 5, "")
		require.NoError(t, err)
		endpoint := &routersession.Endpoint{NetworkAddress: upstream.URL, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{connection}}
		provider := routersession.NewConsumerSessionWithProvider(fmt.Sprintf("near-node-%d", i), []*routersession.Endpoint{endpoint}, 100000, 1, 1)
		provider.StaticProvider = true
		if i < len(replies) {
			providers[uint64(i)] = provider
		} else {
			backups[uint64(i)] = provider
		}
		endpoints = append(endpoints, endpoint)
	}
	require.NoError(t, csm.UpdateAllProviders(1, providers, backups))

	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	return &RPCSmartRouterServer{
		listenEndpoint:             rpcEndpoint,
		chainParser:                chainParser,
		consistencyConfig:          relaycore.DefaultConsistencyValidationConfig(),
		sessionManager:             csm,
		rpcSmartRouterLogs:         logs,
		smartRouterEndpointMetrics: metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{}),
	}, hits, endpoints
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

// The ticket's own count, at the router's own threshold: fifty skipped-height reads in a row, under
// HTTP 422 as nearcore 2.14 sends them, leave the endpoint enabled. The test above shows one read
// takes no strike at a threshold of one; this shows none add up to the default either, and that no
// read is ever taken from the provider as an availability failure.
func TestNEARFiftyUnknownBlocksInARowLeaveTheEndpointEnabled(t *testing.T) {
	rand.InitRandomSeed()
	registerNEARFamilies(t)
	benchAfter(t, routersession.DefaultBenchAfter)
	spy := newScoringSpy("NEART")
	server, hits, endpoint := nearRouter(t, "NEART", spy, upstreamReply{http.StatusUnprocessableEntity, nearUnknownBlock})

	for read := 1; read <= int(routersession.DefaultBenchAfter); read++ {
		result, _, _ := sendThroughRouter(t, server, "NEART", nearBlockAt)
		require.NotNil(t, result, "read %d", read)
		require.True(t, result.IsDataScope, "read %d is CHAIN_NEAR_UNKNOWN_BLOCK", read)
		require.True(t, endpoint.IsEnabled(), "after read %d", read)
	}

	require.GreaterOrEqual(t, hits.Load(), int64(routersession.DefaultBenchAfter))
	requireNoProviderBlamed(t, spy, []*routersession.Endpoint{endpoint})
}

// With two providers, each row decides whether the other is asked. A skipped height is asked of the
// other provider too, which may hold it. An invalid shard id is the caller's own request, which
// every provider refuses, so the relay ends on the first. Neither is held against a provider.
func TestNEARRowsDecideWhetherTheOtherProviderIsAsked(t *testing.T) {
	rand.InitRandomSeed()
	registerNEARFamilies(t)
	for _, tc := range []struct {
		name     string
		request  string
		reply    string
		wantHits int64
	}{
		{"UNKNOWN_BLOCK: the other provider is asked", nearBlockAt, nearUnknownBlock, 2},
		{"INVALID_SHARD_ID: the relay ends on the first", nearChunkOfShard, nearInvalidShard, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			benchAfter(t, 1)
			spy := newScoringSpy("NEART")
			reply := upstreamReply{http.StatusOK, tc.reply}
			server, hits, endpoints := nearRouterOf(t, "NEART", spy, reply, reply)

			result, _, _ := sendThroughRouter(t, server, "NEART", tc.request)

			require.NotNil(t, result)
			require.Equal(t, tc.reply, string(result.GetReply().GetData()), "the client gets the node's body unchanged")
			require.Equal(t, tc.wantHits, hits.Load(), "requests the two nodes got")
			requireNoProviderBlamed(t, spy, endpoints)
		})
	}
}

// The control: a node not synced yet is at fault, so the harness above does see a strike when there
// is one, once another provider answers the same read. It is the NEAR row's verdict too, now that
// the row reads the name.
func TestNEARNotSyncedYetIsTheEndpointsFault(t *testing.T) {
	rand.InitRandomSeed()
	registerNEARFamilies(t)
	for _, tc := range []struct{ name, request, reply, answer string }{
		{"single", nearEarliestAvailable, nearNotSyncedYet, nearBlockAnswer},
		{"batch", "[" + nearEarliestAvailable + "]", "[" + nearNotSyncedYet + "]", "[" + nearBlockAnswer + "]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			benchAfter(t, 1)
			spy := newScoringSpy("NEART")
			server, hits, _ := nearRouter(t, "NEART", spy, upstreamReply{http.StatusOK, tc.reply})

			result, _, _ := sendThroughRouter(t, server, "NEART", tc.request)

			require.Positive(t, hits.Load())
			require.NotNil(t, result)
			require.True(t, result.IsNodeAtFault)

			// The strike counts once another provider answers the same read. A batch is asked of
			// another provider only with batch retries on.
			if tc.name == "batch" {
				original := relaycore.DisableBatchRequestRetry
				relaycore.DisableBatchRequestRetry = false
				t.Cleanup(func() { relaycore.DisableBatchRequestRetry = original })
			}
			server, _, endpoints := nearRouterTiers(t, "NEART", newScoringSpy("NEART"),
				[]upstreamReply{{http.StatusOK, tc.reply}}, []upstreamReply{{http.StatusOK, tc.answer}})
			_, _, _ = sendThroughRouter(t, server, "NEART", tc.request)
			require.Equal(t, uint64(1), endpoints[0].ConnectionRefusals)
			require.False(t, endpoints[0].IsEnabled())
			require.Zero(t, endpoints[1].ConnectionRefusals)
		})
	}
}
