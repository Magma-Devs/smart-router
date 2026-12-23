package rpcsmartrouter

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	specutils "github.com/magma-Devs/smart-router/utils/keeper"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-5279 end to end, through the real Solana and Bitcoin JSON-RPC parsers, sender, relay state
// machine, policy and session manager, with three providers.

const (
	solanaGetBlock       = `{"jsonrpc":"2.0","id":7,"method":"getBlock","params":[397535724,{"encoding":"json","maxSupportedTransactionVersion":0}]}`
	solanaSlotLongTerm   = `{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 397535724 was skipped, or missing in long-term storage"},"id":7}`
	solanaSlotLedgerJump = `{"jsonrpc":"2.0","error":{"code":-32007,"message":"Slot 397535724 was skipped, or missing due to ledger jump to recent snapshot"},"id":7}`
	solanaBlock          = `{"jsonrpc":"2.0","result":{"blockHeight":1,"blockTime":1,"blockhash":"x","parentSlot":397535723,"previousBlockhash":"y","transactions":[]},"id":7}`

	// bitcoind's other -5, an RPC_INVALID_ADDRESS_OR_KEY no narrower Bitcoin row reads: gettxoutproof's
	// for a transaction no block holds (bitcoind v28.1 src/rpc/txoutproof.cpp:89), which a node with
	// no transaction index raises and one with it answers (txoutproof.cpp:26-29), under the 500
	// bitcoind answers a JSON-RPC 1.0 request with, and inside the 200 it answers a JSON-RPC 2.0
	// request with. A proof is that node's answer.
	bitcoindGetTxOutProof10   = `{"jsonrpc":"1.0","id":"rf","method":"gettxoutproof","params":[["4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b"]]}`
	bitcoindGetTxOutProof20   = `{"jsonrpc":"2.0","id":"rf","method":"gettxoutproof","params":[["4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b"]]}`
	bitcoindTxNotYetInBlock   = `{"result":null,"error":{"code":-5,"message":"Transaction not yet in block"},"id":"rf"}`
	bitcoindTxNotYetInBlockV2 = `{"jsonrpc":"2.0","error":{"code":-5,"message":"Transaction not yet in block"},"id":"rf"}`
	bitcoindTxOutProof        = `{"jsonrpc":"2.0","result":"0100000000000000","id":"rf"}`

	// getblock's -5 from a node that has not reached the block's height, and the block from one that
	// has: the shape production shows for this verdict, served by the next provider.
	bitcoindGetBlockByHash       = `{"jsonrpc":"2.0","id":"b","method":"getblock","params":["00000000000000000001f8a35d3f1c1e5bd1b3d5c8b0d6b4c9e2c5e9c2f1a0b0",1]}`
	bitcoindHeightNotInBestChain = `{"jsonrpc":"2.0","error":{"code":-5,"message":"block height not in best chain"},"id":"b"}`
	bitcoindBlockByHash          = `{"jsonrpc":"2.0","result":{"hash":"00000000000000000001f8a35d3f1c1e5bd1b3d5c8b0d6b4c9e2c5e9c2f1a0b0","height":3657358},"id":"b"}`
)

// Ticket test 1: every provider answers Solana's -32009, a not-found row. Exactly two providers are
// asked, then the client gets the node's reply as it came, and no provider is blamed. Before, -32009
// was the caller's mistake and the first one was the reply.
func TestNotFoundRow_SolanaMinus32009IsAskedOfOneMoreProviderThenAnswered(t *testing.T) {
	rand.InitRandomSeed()
	benchAfter(t, 1) // one strike would disable an endpoint
	spy := newScoringSpy("SOLANA")
	server, hits, endpoints := threeProviderRouter(t, "SOLANA", spy, func(int64) upstreamReply {
		return upstreamReply{http.StatusOK, solanaSlotLongTerm}
	})

	result, _, err := sendThroughRouter(t, server, "SOLANA", solanaGetBlock)

	require.Equal(t, int64(2), hits.Load(), "one more provider is asked, not a third")
	require.NoError(t, err, "the not-found is the answer, not a failed relay")
	require.NotNil(t, result)
	require.Equal(t, http.StatusOK, result.StatusCode, "the client gets the node's status")
	require.JSONEq(t, solanaSlotLongTerm, string(result.GetReply().GetData()), "and its body")
	requireNoProviderBlamed(t, spy, endpoints)
}

// The first provider says -32009 and the one more provider holds the slot: the client gets the block.
func TestNotFoundRow_SolanaTheOneMoreProviderHasTheSlot(t *testing.T) {
	rand.InitRandomSeed()
	benchAfter(t, 1)
	spy := newScoringSpy("SOLANA")
	server, hits, endpoints := threeProviderRouter(t, "SOLANA", spy, func(request int64) upstreamReply {
		if request == 1 {
			return upstreamReply{http.StatusOK, solanaSlotLongTerm}
		}
		return upstreamReply{http.StatusOK, solanaBlock}
	})

	result, _, err := sendThroughRouter(t, server, "SOLANA", solanaGetBlock)

	require.Equal(t, int64(2), hits.Load())
	require.NoError(t, err)
	require.NotNil(t, result)
	require.JSONEq(t, solanaBlock, string(result.GetReply().GetData()), "the one more provider's answer reaches the client")
	requireNoProviderBlamed(t, spy, endpoints)
}

// A C3 that is not a not-found row keeps failing over: Solana's -32007 says this node skipped the
// slot after a ledger jump (pruned), so every provider is asked.
func TestNotFoundRow_SolanaLedgerJumpStillAsksEveryProvider(t *testing.T) {
	rand.InitRandomSeed()
	server, hits, _ := threeProviderRouter(t, "SOLANA", newScoringSpy("SOLANA"), func(int64) upstreamReply {
		return upstreamReply{http.StatusOK, solanaSlotLedgerJump}
	})

	_, _, _ = sendThroughRouter(t, server, "SOLANA", solanaGetBlock)

	require.Equal(t, int64(3), hits.Load(), "every provider is asked")
}

// A not-found row is read by the body's code whatever the HTTP status (rulebook Part I section 1,
// "Which decides the class"): Solana's -32009 under a 500 is asked of one more provider, then the
// client, through the real listener, gets the node's reply with router-identified-node-error: true,
// which the client contract puts "also on a forwarded not-found row".
func TestNotFoundRow_SolanaMinus32009IsOneInsideA500Too(t *testing.T) {
	rand.InitRandomSeed()
	benchAfter(t, 1) // one strike would disable an endpoint
	hits := &atomic.Int64{}
	upstream := func() string {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write(replyUnderRequestID(r, solanaSlotLongTerm))
		}))
		t.Cleanup(server.Close)
		return server.URL
	}
	send, _ := startFailedReplyRouterWithEndpoints(t, failedReplyInterface{
		name: "Solana -32009 inside a 500", chainID: "SOLANA", apiInterface: spectypes.APIInterfaceJsonRPC, parser: bundledSpecWriteParser("SOLANA", spectypes.APIInterfaceJsonRPC),
		method: http.MethodPost, path: "/", body: solanaGetBlock, jsonRpcShape: true,
	}, upstream(), upstream(), upstream())

	read := send()

	require.Equal(t, int64(2), hits.Load(), "one more provider is asked, not a third")
	require.Equal(t, http.StatusInternalServerError, read.status, "the client gets the node's status")
	require.Equal(t, int64(-32009), gjson.Get(read.body, "error.code").Int(), "and its reply: %s", read.body)
	require.Equal(t, "true", read.nodeError, "a forwarded not-found row carries the node-error header")
}

// MAG-6412: -32009's words in a JSON-RPC request error are the request's, quoted back, and no
// not-found row. agave answers a slot it cannot parse with -32602 and quotes it (jsonrpc-core 18
// core/src/types/params.rs:28); the one provider asked gives the client that reply, as any
// invalid-params reply, and no provider is blamed. Before, the words read as -32009, and one more
// provider was asked.
func TestNotFoundRow_SolanaWordsQuotedInARequestErrorAreNoNotFound(t *testing.T) {
	const (
		getBlockOfTheWords = `{"jsonrpc":"2.0","id":7,"method":"getBlock","params":["was skipped, or missing in long-term storage"]}`
		quotesTheSlot      = `{"jsonrpc":"2.0","error":{"code":-32602,"message":"Invalid params: invalid type: string \"was skipped, or missing in long-term storage\", expected u64."},"id":7}`
	)
	rand.InitRandomSeed()
	benchAfter(t, 1) // one strike would disable an endpoint
	spy := newScoringSpy("SOLANA")
	server, hits, endpoints := threeProviderRouter(t, "SOLANA", spy, func(int64) upstreamReply {
		return upstreamReply{http.StatusOK, quotesTheSlot}
	})

	result, _, err := sendThroughRouter(t, server, "SOLANA", getBlockOfTheWords)

	require.Equal(t, int64(1), hits.Load(), "no one more provider is asked")
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Equal(t, http.StatusOK, result.StatusCode, "the client gets the node's status")
	require.JSONEq(t, quotesTheSlot, string(result.GetReply().GetData()), "and its reply")
	requireNoProviderBlamed(t, spy, endpoints)
}

// Rulebook R-F for a batch, through the real JSON-RPC listener: with batch retries switched on, a
// Solana batch every element of which answers -32009 is asked of one more provider, then the client
// gets the node's array, and no provider is blamed. A batch one element of which failed otherwise
// still fails over to every provider, and with batch retries off (the default) a batch is asked of one
// provider.
func TestNotFoundRow_ASolanaBatchOfMinus32009IsAskedOfOneMoreProvider(t *testing.T) {
	const (
		getBlock8      = `{"jsonrpc":"2.0","id":8,"method":"getBlock","params":[397535725,{"encoding":"json","maxSupportedTransactionVersion":0}]}`
		slotLongTerm8  = `{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 397535725 was skipped, or missing in long-term storage"},"id":8}`
		internalError8 = `{"jsonrpc":"2.0","error":{"code":-32603,"message":"Internal error"},"id":8}`
	)
	for _, tc := range []struct {
		name         string
		batchRetries bool
		request      string
		reply        string
		wantHits     int64
	}{
		{"one element, -32009", true, "[" + solanaGetBlock + "]", "[" + solanaSlotLongTerm + "]", 2},
		{"two elements, both -32009", true, "[" + solanaGetBlock + "," + getBlock8 + "]", "[" + solanaSlotLongTerm + "," + slotLongTerm8 + "]", 2},
		{"-32009 beside an internal error: every provider", true, "[" + solanaGetBlock + "," + getBlock8 + "]", "[" + solanaSlotLongTerm + "," + internalError8 + "]", 3},
		{"batch retries off: one provider", false, "[" + solanaGetBlock + "," + getBlock8 + "]", "[" + solanaSlotLongTerm + "," + slotLongTerm8 + "]", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original := relaycore.DisableBatchRequestRetry
			relaycore.DisableBatchRequestRetry = !tc.batchRetries
			t.Cleanup(func() { relaycore.DisableBatchRequestRetry = original })
			rand.InitRandomSeed()
			benchAfter(t, 1) // one strike would disable an endpoint
			hits := &atomic.Int64{}
			upstream := func() string {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					hits.Add(1)
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(tc.reply))
				}))
				t.Cleanup(server.Close)
				return server.URL
			}
			send, endpoints := startFailedReplyRouterWithEndpoints(t, failedReplyInterface{
				name: "a Solana batch", chainID: "SOLANA", apiInterface: spectypes.APIInterfaceJsonRPC, parser: bundledSpecWriteParser("SOLANA", spectypes.APIInterfaceJsonRPC),
				method: http.MethodPost, path: "/", body: tc.request, jsonRpcShape: true,
			}, upstream(), upstream(), upstream())

			read := send()

			require.Equal(t, tc.wantHits, hits.Load(), "providers asked")
			require.Equal(t, http.StatusOK, read.status, "the client gets the node's status")
			require.JSONEq(t, tc.reply, read.body, "and its array")
			for _, endpoint := range endpoints {
				require.Zero(t, endpoint.ConnectionRefusals, "no endpoint takes a strike")
				require.True(t, endpoint.IsEnabled())
			}
		})
	}
}

// bitcoind's other -5 (CHAIN_BITCOIN_INVALID_ADDRESS_OR_KEY) is not a not-found row: it keeps failing
// over up to the error limit, as on main, until the product question on it is answered (MAG-5279).
// bitcoind answers a JSON-RPC 1.0 request's error with HTTP 500 and a JSON-RPC 2.0 request's inside a
// 200; either way every provider is asked, and when none has it the client gets the node's -5.
func TestBitcoindOtherMinus5_KeepsFailingOverInsideA500Too(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct {
		name    string
		request string
		reply   upstreamReply
	}{
		{"JSON-RPC 1.0, inside a 500", bitcoindGetTxOutProof10, upstreamReply{http.StatusInternalServerError, bitcoindTxNotYetInBlock}},
		{"JSON-RPC 2.0, inside a 200", bitcoindGetTxOutProof20, upstreamReply{http.StatusOK, bitcoindTxNotYetInBlockV2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			benchAfter(t, 1) // one strike would disable an endpoint
			hits := &atomic.Int64{}
			upstream := func() string {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					hits.Add(1)
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(tc.reply.status)
					_, _ = w.Write(replyUnderRequestID(r, tc.reply.body))
				}))
				t.Cleanup(server.Close)
				return server.URL
			}
			send, _ := startFailedReplyRouterWithEndpoints(t, failedReplyInterface{
				name: tc.name, chainID: "BTC", apiInterface: spectypes.APIInterfaceJsonRPC, parser: bundledSpecWriteParser("BTC", spectypes.APIInterfaceJsonRPC),
				method: http.MethodPost, path: "/", body: tc.request, jsonRpcShape: true,
			}, upstream(), upstream(), upstream())

			read := send()

			require.Equal(t, int64(3), hits.Load(), "every provider is asked")
			require.Equal(t, int64(-5), gjson.Get(read.body, "error.code").Int(), "the client gets the node's reply: %s", read.body)
			require.Equal(t, "Transaction not yet in block", gjson.Get(read.body, "error.message").String())
		})
	}
	require.False(t, common.IsNotFoundRow(common.RouterErrorChainBitcoinInvalidAddressOrKey))
}

// The two shapes of bitcoind's other -5 that another provider answers. Two providers lack the data
// and the third has it: the third is asked and its answer reaches the client. As a not-found row the
// read stopped after two providers and the client got the -5.
func TestBitcoindOtherMinus5_AProviderThatHoldsTheDataIsReached(t *testing.T) {
	for _, tc := range []struct {
		name    string
		request string
		lacks   string
		answer  string
	}{
		// gettxoutproof on nodes without -txindex, then one with it (bitcoind v28.1
		// src/rpc/txoutproof.cpp:26-29, :89).
		{"a node with a transaction index", bitcoindGetTxOutProof20, bitcoindTxNotYetInBlockV2, bitcoindTxOutProof},
		// getblock on nodes that have not reached the height, then one that has.
		{"a node that has reached the height", bitcoindGetBlockByHash, bitcoindHeightNotInBestChain, bitcoindBlockByHash},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rand.InitRandomSeed()
			benchAfter(t, 1)
			spy := newScoringSpy("BTC")
			server, hits, endpoints := threeProviderRouter(t, "BTC", spy, func(request int64) upstreamReply {
				if request <= 2 {
					return upstreamReply{http.StatusOK, tc.lacks}
				}
				return upstreamReply{http.StatusOK, tc.answer}
			})

			result, _, err := sendThroughRouter(t, server, "BTC", tc.request)

			require.Equal(t, int64(3), hits.Load(), "the provider that holds the data is asked")
			require.NoError(t, err)
			require.NotNil(t, result)
			require.JSONEq(t, tc.answer, string(result.GetReply().GetData()), "its answer reaches the client")
			requireNoProviderBlamed(t, spy, endpoints)
		})
	}
}

// testdataSpecRouter serves chainID over JSON-RPC from providers providers, its spec read from
// testdata/specs (NEAR, STRK), and returns the router and the requests the providers got between
// them. answer picks each reply by the request's number among all the providers' requests, from 1, so
// the count is the router's whichever provider it picks first.
func testdataSpecRouter(t *testing.T, chainID string, providers int, answer func(request int64) upstreamReply) (*RPCSmartRouterServer, *atomic.Int64) {
	t.Helper()
	ctx := context.Background()
	spec, err := specutils.GetSpecFromLocalDirs([]string{"testdata/specs"}, chainID)
	require.NoError(t, err)
	chainParser, err := chainlib.NewChainParser(spectypes.APIInterfaceJsonRPC)
	require.NoError(t, err)
	chainParser.SetSpec(spec)

	rpcEndpoint := &routersession.RPCEndpoint{ChainID: chainID, ApiInterface: spectypes.APIInterfaceJsonRPC}
	csm := routersession.NewConsumerSessionManager(rpcEndpoint, newScoringSpy(chainID), nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage())
	hits := &atomic.Int64{}
	sessions := map[uint64]*routersession.ConsumerSessionsWithProvider{}
	for i := range providers {
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			reply := answer(hits.Add(1))
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(reply.status)
			_, _ = w.Write(replyUnderRequestID(r, reply.body))
		}))
		t.Cleanup(upstream.Close)
		connection, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: upstream.URL}, 5, "")
		require.NoError(t, err)
		endpoint := &routersession.Endpoint{NetworkAddress: upstream.URL, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{connection}}
		provider := routersession.NewConsumerSessionWithProvider(fmt.Sprintf("node-%d", i), []*routersession.Endpoint{endpoint}, 100000, 1, 1)
		provider.StaticProvider = true
		sessions[uint64(i)] = provider
	}
	require.NoError(t, csm.UpdateAllProviders(1, sessions, nil))
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	return &RPCSmartRouterServer{
		listenEndpoint:             rpcEndpoint,
		chainParser:                chainParser,
		consistencyConfig:          relaycore.DefaultConsistencyValidationConfig(),
		sessionManager:             csm,
		rpcSmartRouterLogs:         logs,
		smartRouterEndpointMetrics: metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{}),
	}, hits
}

// R&D ruling 12-09 (MAG-5279): NEAR's UNKNOWN_BLOCK (not produced yet, or garbage-collected on this
// node) and Starknet's code 24 (a block this node has not seen yet) keep failing over. They are pruned
// and behind rows, not not-found rows: the read goes on past two providers, up to the error limit,
// and an archive or caught-up node's answer reaches the client.
func TestNotFoundRow_NEARUnknownBlockAndStarknet24KeepFailingOver(t *testing.T) {
	rand.InitRandomSeed()
	registerNEARFamilies(t)
	const (
		starknetGetBlock     = `{"jsonrpc":"2.0","id":1,"method":"starknet_getBlockWithTxHashes","params":{"block_id":{"block_number":900000}}}`
		starknetBlockMissing = `{"jsonrpc":"2.0","error":{"code":24,"message":"Block not found"},"id":1}`
		starknetBlock        = `{"jsonrpc":"2.0","result":{"block_number":900000,"transactions":[]},"id":1}`
		nearBlock            = `{"jsonrpc":"2.0","result":{"header":{"height":272739140},"chunks":[]},"id":"1"}`
	)
	for _, chain := range []struct {
		name, chainID, request, row, answer string
		verdict                             *common.RouterError
	}{
		{"NEAR UNKNOWN_BLOCK", "NEART", nearBlockAt, nearUnknownBlock, nearBlock, common.RouterErrorChainNEARUnknownBlock},
		{"Starknet 24", "STRK", starknetGetBlock, starknetBlockMissing, starknetBlock, common.RouterErrorChainStarknetBlockNotFound},
	} {
		require.False(t, common.IsNotFoundRow(chain.verdict), "setup: %s is no not-found row", chain.verdict.Name)
		t.Run(chain.name+": up to the error limit", func(t *testing.T) {
			benchAfter(t, 1) // one strike would disable an endpoint
			server, hits := testdataSpecRouter(t, chain.chainID, 6, func(int64) upstreamReply { return upstreamReply{http.StatusOK, chain.row} })

			result, _, _ := sendThroughRouter(t, server, chain.chainID, chain.request)

			require.Equal(t, int64(relaycore.RelayRetryLimit+1), hits.Load(), "past two providers, to the error limit")
			require.NotNil(t, result)
			require.JSONEq(t, chain.row, string(result.GetReply().GetData()), "the client gets the node's reply")
		})
		t.Run(chain.name+": the third provider holds it", func(t *testing.T) {
			benchAfter(t, 1)
			server, hits := testdataSpecRouter(t, chain.chainID, 3, func(request int64) upstreamReply {
				if request <= 2 {
					return upstreamReply{http.StatusOK, chain.row}
				}
				return upstreamReply{http.StatusOK, chain.answer}
			})

			result, analytics, err := sendThroughRouter(t, server, chain.chainID, chain.request)

			require.Equal(t, int64(3), hits.Load(), "a third provider is asked")
			require.NoError(t, err)
			require.True(t, analytics.Success)
			require.JSONEq(t, chain.answer, string(result.GetReply().GetData()), "the archive or caught-up node's answer is served")
		})
	}
}

// replyUnderRequestID is a fake upstream's canned body with its "id" set to the id the request
// carried, as a real node echoes the id it is sent. The bodies here are written under the caller's
// id; a router that sends a request upstream under an id it assigns (open PR #957) reads any other id
// as the provider's fault, so a fixed id would test that instead of the not-found row. A body with no
// id, and a request with none (a batch), go as they are.
func replyUnderRequestID(r *http.Request, body string) []byte {
	request, err := io.ReadAll(r.Body)
	if err != nil {
		return []byte(body)
	}
	id := gjson.GetBytes(request, "id")
	if !id.Exists() || !gjson.Get(body, "id").Exists() {
		return []byte(body)
	}
	reply, err := sjson.SetRawBytes([]byte(body), "id", []byte(id.Raw))
	if err != nil {
		return []byte(body)
	}
	return reply
}
