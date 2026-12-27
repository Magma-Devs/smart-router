package rpcsmartrouter

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relayprotocol"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// End to end, through the real Tendermint parser (the COSMOSHUB spec), sender and session manager:
// a CometBFT node's answer about its own configuration, or about what it keeps, is not the node
// failing. The providers answer alike, and a single strike would show: no endpoint
// takes one, no provider is held off, and the optimizer records no failure.

// cometBFTAnswerRepeats is how many times each request is sent.
const cometBFTAnswerRepeats = 3

// sendAgain sends request once more through server, as sendToCometBFTNodes sends its first.
func sendAgain(t *testing.T, server *RPCSmartRouterServer, request string) *common.RelayResult {
	t.Helper()
	ctx := context.Background()
	chainMessage, err := server.chainParser.ParseMsg("", []byte(request), "", nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	relayData := relayprotocol.NewRelayData(ctx, http.MethodPost, "", []byte(request), 0, spectypes.LATEST_BLOCK, spectypes.APIInterfaceTendermintRPC,
		chainMessage.GetRPCMessage().GetHeaders(), chainlib.GetAddon(chainMessage), common.GetExtensionNames(chainMessage.GetExtensions()))
	protocolMessage := chainlib.NewProtocolMessage(chainMessage, nil, relayData, "dapp", "1.2.3.4")
	callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	result, _ := server.SendParsedRelay(callCtx, nil, protocolMessage)
	return result
}

// requireNothingCountedAgainstTheProviders checks that no endpoint took a strike, none is switched off, no provider is
// held off or blocked, and the optimizer recorded no failure.
func requireNothingCountedAgainstTheProviders(t *testing.T, server *RPCSmartRouterServer, endpoints []*routersession.Endpoint, spy *scoringSpyOptimizer) {
	t.Helper()
	for _, endpoint := range endpoints {
		require.Zero(t, endpoint.ConnectionRefusals, "the endpoint's refusal counter")
		require.True(t, endpoint.IsEnabled())
	}
	snapshot := server.sessionManager.ProviderRoutingSnapshot()
	require.Empty(t, snapshot.HeldOff, "no provider is held off")
	require.Empty(t, snapshot.Blocked, "no provider is blocked")
	time.Sleep(100 * time.Millisecond) // failure samples reach the optimizer asynchronously
	require.Zero(t, spy.failures.Load(), "OnSessionFailure must not be called")
}

func TestCometBFTConfigurationAnswersAreNotCountedAgainstTheProviders(t *testing.T) {
	rand.InitRandomSeed()
	const (
		txByHash       = `{"jsonrpc":"2.0","id":1,"method":"tx","params":{"hash":"q83v"}}`
		txSearch       = `{"jsonrpc":"2.0","id":1,"method":"tx_search","params":{"query":"tx.height=5"}}`
		blockSearch    = `{"jsonrpc":"2.0","id":1,"method":"block_search","params":{"query":"block.height=5"}}`
		blockResults   = `{"jsonrpc":"2.0","id":1,"method":"block_results","params":{"height":"5"}}`
		validatorsAt5  = `{"jsonrpc":"2.0","id":1,"method":"validators","params":{"height":"5"}}`
		consensusAt5   = `{"jsonrpc":"2.0","id":1,"method":"consensus_params","params":{"height":"5"}}`
		genesisRequest = `{"jsonrpc":"2.0","id":1,"method":"genesis","params":{}}`
	)
	for _, tc := range []struct {
		name, request, data string
		oneNodeAsked        bool
	}{
		{"tx, indexing off", txByHash, "transaction indexing is disabled", false},
		{"tx_search, indexing off", txSearch, "transaction indexing is disabled", false},
		{"block_search, indexing off", blockSearch, "block indexing is disabled", false},
		{"tx, psql indexer", txByHash, "the TxIndexer.Get method is not supported", false},
		{"tx_search, psql indexer", txSearch, "the TxIndexer.Search method is not supported", false},
		{"block_search, psql indexer", blockSearch, "the BlockIndexer.Search method is not supported", false},
		{"block_results, responses not kept (v0.34, v0.37)", blockResults, "node is not persisting abci responses", false},
		{"block_results, responses not kept (v0.38, v1.0)", blockResults, "node is not persisting finalize block responses", false},
		{"genesis, kept in chunks", genesisRequest, "genesis response is large, please use the genesis_chunked API instead", true},
		{"block_results, none for the height", blockResults, "could not find results for height #5", false},
		{"validators, no set for the height", validatorsAt5, "could not find validator set for height #5", false},
		{"consensus_params, none for the height", consensusAt5, "could not find consensus params for height #5: value retrieved from db is empty", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			benchAfter(t, 1) // a single strike shows
			spy := &scoringSpyOptimizer{
				ProviderOptimizer: provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "COSMOSHUB"),
			}
			reply := cometBFTInternalError(tc.data)
			nodes, hits := threeCometBFTNodes(t, reply)
			result, endpoints, server := sendToCometBFTNodes(t, "COSMOSHUB", tc.request, spy, nodes...)
			for range cometBFTAnswerRepeats - 1 {
				result = sendAgain(t, server, tc.request)
			}

			require.NotNil(t, result)
			require.NotNil(t, result.Reply)
			require.Equal(t, reply, string(result.Reply.Data), "the client gets the node's body unchanged")
			if tc.oneNodeAsked {
				require.Equal(t, int64(cometBFTAnswerRepeats), hits.Load(), "every node answers it alike: each request ends at the first node")
			} else {
				require.Greater(t, hits.Load(), int64(cometBFTAnswerRepeats), "another node is asked")
			}
			requireNothingCountedAgainstTheProviders(t, server, endpoints, spy)
		})
	}
}

// broadcast_tx_commit checks CometBFT's subscription limits before it hands the transaction to the
// mempool, so a refusal there means the transaction was not sent. Over a JSON-RPC POST, which
// CometBFT answers with a 200, the refusal switches no endpoint off and holds no provider off, and the
// client gets the node's refusal as it came: a forwarded answer carries no write outcome.
func TestCometBFTBroadcastTxCommitRefusedBeforeSendingIsNotCountedAgainstTheProviders(t *testing.T) {
	rand.InitRandomSeed()
	const broadcastCommit = `{"jsonrpc":"2.0","id":1,"method":"broadcast_tx_commit","params":{"tx":"CpIBCo8B"}}`
	for _, data := range []string{"max_subscription_clients 100 reached", "max_subscriptions_per_client 5 reached"} {
		t.Run(data, func(t *testing.T) {
			benchAfter(t, 1)
			spy := &scoringSpyOptimizer{
				ProviderOptimizer: provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "COSMOSHUB"),
			}
			reply := cometBFTInternalError(data)
			nodes, hits := threeCometBFTNodes(t, reply)
			result, endpoints, server := sendToCometBFTNodes(t, "COSMOSHUB", broadcastCommit, spy, nodes...)
			for range cometBFTAnswerRepeats - 1 {
				result = sendAgain(t, server, broadcastCommit)
			}
			require.Equal(t, int64(3*cometBFTAnswerRepeats), hits.Load(), "the write goes to every provider each time")
			require.NotNil(t, result)
			require.NotNil(t, result.Reply)
			require.Equal(t, reply, string(result.Reply.Data), "the client gets the node's refusal")
			_, hasOutcome := replyHeader(result.Reply.Metadata, common.WRITE_OUTCOME_HEADER_NAME)
			require.False(t, hasOutcome, "a forwarded answer carries no write outcome")
			nodeError, _ := replyHeader(result.Reply.Metadata, common.IDENTIFIED_NODE_ERROR_HEADER)
			require.Equal(t, "true", nodeError)
			requireNothingCountedAgainstTheProviders(t, server, endpoints, spy)
		})
	}
}

// The same refusal to a GET URI request, through a real listener: CometBFT's URI handler answers it
// with a 500 and the JSON-RPC error, which the router reads by its body. Every provider is asked each
// time, none takes a strike, and the client gets the node's status and refusal, with no write
// outcome, as a forwarded answer comes.
func TestCometBFTBroadcastTxCommitRefusedBeforeSendingOverGETIsNotCountedAgainstTheProviders(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	var tendermint failedReplyInterface
	for _, iface := range failedReplyInterfaces() {
		if iface.apiInterface == spectypes.APIInterfaceTendermintRPC {
			tendermint = iface
		}
	}
	require.NotEmpty(t, tendermint.name)
	for _, tc := range []struct {
		data string
		want *common.RouterError
	}{
		{"max_subscription_clients 100 reached", common.RouterErrorNodeSubscriptionCapacity},
		{"max_subscriptions_per_client 5 reached", common.RouterErrorNodeSubscriptionLimit},
	} {
		t.Run(tc.data, func(t *testing.T) {
			benchAfter(t, 1)
			relayEnds := captureRelayEnds(t)
			refusal := `{"jsonrpc":"2.0","id":-1,"error":{"code":-32603,"message":"Internal error","data":"` + tc.data + `"}}`
			hits := &atomic.Int64{}
			var nodes []string
			for range 3 {
				node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					hits.Add(1)
					if r.Method != http.MethodGet || r.URL.Path != "/broadcast_tx_commit" {
						http.NotFound(w, r)
						return
					}
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusInternalServerError)
					_, _ = w.Write([]byte(refusal))
				}))
				t.Cleanup(node.Close)
				nodes = append(nodes, node.URL)
			}
			get := tendermint
			get.method, get.path, get.body = http.MethodGet, "/broadcast_tx_commit?tx=0xCAFE", ""
			send, endpoints := startFailedReplyRouterWithEndpoints(t, get, nodes...)
			var read failedReplyClientRead
			for range cometBFTAnswerRepeats {
				read = send()
			}

			require.Equal(t, int64(3*cometBFTAnswerRepeats), hits.Load(), "the write goes to every provider each time")
			require.Equal(t, http.StatusInternalServerError, read.status, "the node's own status")
			require.JSONEq(t, refusal, read.body, "the node's refusal")
			require.Equal(t, "true", read.nodeError)
			require.Empty(t, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "a forwarded answer carries no write outcome")
			end := relayEndOfRead(t, relayEnds, read)
			require.Equal(t, tc.want.Name, end.ErrorCode)
			for _, attempt := range end.Attempts {
				require.Equal(t, tc.want.Name, attempt.ErrorCode)
			}
			// Read without the endpoints' lock: the relays are over.
			for _, endpoint := range endpoints {
				require.Zero(t, endpoint.ConnectionRefusals, "the endpoint's refusal counter")
				require.True(t, endpoint.IsEnabled())
			}
		})
	}
}

// A genesis CometBFT keeps in chunks, asked as a GET URI request through a real listener: each node
// answers CometBFT's 500 with the refusal. Every node answers it alike, so each request ends at the
// first node, which takes no strike, and the client gets that node's status and body.
func TestCometBFTChunkedGenesisOverGETEndsAtTheFirstNode(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	var tendermint failedReplyInterface
	for _, iface := range failedReplyInterfaces() {
		if iface.apiInterface == spectypes.APIInterfaceTendermintRPC {
			tendermint = iface
		}
	}
	require.NotEmpty(t, tendermint.name)
	benchAfter(t, 1)
	relayEnds := captureRelayEnds(t)
	refusal := `{"jsonrpc":"2.0","id":-1,"error":{"code":-32603,"message":"Internal error","data":"genesis response is large, please use the genesis_chunked API instead"}}`
	hits := &atomic.Int64{}
	var nodes []string
	for range 3 {
		node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			if r.Method != http.MethodGet || r.URL.Path != "/genesis" {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(refusal))
		}))
		t.Cleanup(node.Close)
		nodes = append(nodes, node.URL)
	}
	get := tendermint
	get.method, get.path, get.body = http.MethodGet, "/genesis", ""
	send, endpoints := startFailedReplyRouterWithEndpoints(t, get, nodes...)
	var read failedReplyClientRead
	for range cometBFTAnswerRepeats {
		read = send()
	}

	require.Equal(t, int64(cometBFTAnswerRepeats), hits.Load(), "each request ends at the first node")
	require.Equal(t, http.StatusInternalServerError, read.status, "the node's own status")
	require.JSONEq(t, refusal, read.body, "the node's refusal")
	require.Equal(t, "true", read.nodeError)
	end := relayEndOfRead(t, relayEnds, read)
	require.Equal(t, common.RouterErrorChainResponseTooLarge.Name, end.ErrorCode)
	require.Len(t, end.Attempts, 1)
	require.False(t, end.Attempts[0].Retryable)
	// Read without the endpoints' lock: the relays are over.
	for _, endpoint := range endpoints {
		require.Zero(t, endpoint.ConnectionRefusals, "the endpoint's refusal counter")
		require.True(t, endpoint.IsEnabled())
	}
}

// The same answers to a client's Tendermint GET, through a real listener. CometBFT's URI handler
// sends each under a 500 with the JSON-RPC error a POST gets inside a 200, and the router reads that
// 500 by its body (uriServerErrorIsNodeReply). The session is scored by the answer, as over POST: no
// availability failure for any node asked. The control, a node failing to decode what it keeps, is
// still a failure.
func TestCometBFTConfigurationAnswersOverGETAreNotScored(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	var tendermint failedReplyInterface
	for _, iface := range failedReplyInterfaces() {
		if iface.apiInterface == spectypes.APIInterfaceTendermintRPC {
			tendermint = iface
		}
	}
	require.NotEmpty(t, tendermint.name)
	for _, tc := range []struct {
		name, path, data string
		scored           bool
	}{
		{"tx, indexing off", "/tx?hash=0xABCDEF", "transaction indexing is disabled", false},
		{"block_results, none for the height", "/block_results?height=5", "could not find results for height #5", false},
		{"genesis, kept in chunks", "/genesis", "genesis response is large, please use the genesis_chunked API instead", false},
		{"broadcast_tx_commit, max_subscription_clients", "/broadcast_tx_commit?tx=0xCAFE", "max_subscription_clients 100 reached", false},
		{"broadcast_tx_commit, max_subscriptions_per_client", "/broadcast_tx_commit?tx=0xCAFE", "max_subscriptions_per_client 5 reached", false},
		{"control: the node fails to decode what it keeps", "/block_results?height=5", "could not decode results for height 5", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			benchAfter(t, 1)
			spy := &scoringSpyOptimizer{
				ProviderOptimizer: provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "COSMOSHUB"),
			}
			answer := `{"jsonrpc":"2.0","id":-1,"error":{"code":-32603,"message":"Internal error","data":"` + tc.data + `"}}`
			hits := &atomic.Int64{}
			nodes := make([]string, 0, 3)
			for range 3 {
				nodes = append(nodes, cometBFTNode(t, http.StatusInternalServerError, answer, hits))
			}
			get := tendermint
			get.method, get.path, get.body, get.optimizer = http.MethodGet, tc.path, "", spy
			send := startFailedReplyRouter(t, get, nodes...)
			for range cometBFTAnswerRepeats {
				read := send()
				if !tc.scored {
					require.Equal(t, http.StatusInternalServerError, read.status, "the node's own status")
					require.JSONEq(t, answer, read.body, "the node's answer")
				}
			}
			require.Positive(t, hits.Load())
			if tc.scored {
				require.Eventually(t, func() bool { return spy.failures.Load() > 0 }, 5*time.Second, 10*time.Millisecond)
				return
			}
			// Failure samples reach the optimizer asynchronously; give a stray one time to land.
			time.Sleep(100 * time.Millisecond)
			require.Zero(t, spy.failures.Load(), "no availability failure for a node that answered about itself")
		})
	}
}

// The control: the same harness with no data is NODE_INTERNAL_ERROR, so it does see a strike when
// there is one. That error object is the node's own document, so its strike is held until another
// provider answers the same read (MAG-5867): three nodes that all fail strike none, and beside a
// backup that answers each failing node is struck.
func TestCometBFTConfigurationAnswers_ControlSeesAStrike(t *testing.T) {
	rand.InitRandomSeed()
	const blockResults = `{"jsonrpc":"2.0","id":1,"method":"block_results","params":{"height":"5"}}`
	const blockResultsAnswer = `{"jsonrpc":"2.0","id":1,"result":{"height":"5","txs_results":null}}`
	struckOf := func(endpoints []*routersession.Endpoint) int {
		struck := 0
		for _, endpoint := range endpoints {
			if endpoint.ConnectionRefusals > 0 {
				struck++
			}
		}
		return struck
	}
	t.Run("held while no other provider answers", func(t *testing.T) {
		benchAfter(t, 1)
		optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "COSMOSHUB")
		nodes, hits := threeCometBFTNodes(t, cometBFTInternalError("could not decode results for height 5"))
		_, endpoints, _ := sendToCometBFTNodes(t, "COSMOSHUB", blockResults, optimizer, nodes...)
		require.Positive(t, hits.Load())
		require.Zero(t, struckOf(endpoints), "no provider answered the read, so no strike counts")
	})
	t.Run("struck once a backup answers", func(t *testing.T) {
		benchAfter(t, 1)
		optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "COSMOSHUB")
		nodes, _ := threeCometBFTNodes(t, cometBFTInternalError("could not decode results for height 5"))
		var answered atomic.Int64
		_, endpoints, _ := sendToCometBFTTiers(t, "COSMOSHUB", blockResults, optimizer, nodes,
			[]string{cometBFTNode(t, http.StatusOK, blockResultsAnswer, &answered)})
		require.Positive(t, answered.Load(), "the backup answered the read")
		require.Equal(t, 3, struckOf(endpoints[:3]), "the node failing to read what it keeps is still its fault")
		require.Zero(t, endpoints[3].ConnectionRefusals, "the backup that answered takes no strike")
	})
}

// A Cosmos SDK node passes the same answers on through its gRPC-gateway as a 500, with CometBFT's
// sentence as the message. End to end on COSMOSHUB's REST interface, over two nodes that answer
// alike: no strike, no hold-off, no failure sample.
func TestCosmos500ConfigurationAnswersAreNotCountedAgainstTheProviders(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct{ name, path, body string }{
		{
			"GetTx, indexing off", "/cosmos/tx/v1beta1/txs/ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789",
			`{"code":2,"message":"transaction indexing is disabled","details":[]}`,
		},
		{
			"GetTxsEvent, indexing off", "/cosmos/tx/v1beta1/txs?query=tx.height%3D5",
			`{"code":13,"message":"failed to search for txs: transaction indexing is disabled","details":[]}`,
		},
		{
			"GetTx, psql indexer", "/cosmos/tx/v1beta1/txs/ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789",
			`{"code":2,"message":"the TxIndexer.Get method is not supported","details":[]}`,
		},
		{
			"GetTxsEvent, psql indexer", "/cosmos/tx/v1beta1/txs?query=tx.height%3D5",
			`{"code":13,"message":"failed to search for txs: the TxIndexer.Search method is not supported","details":[]}`,
		},
		{
			"GetValidatorSetByHeight, no set", "/cosmos/base/tendermint/v1beta1/validatorsets/5",
			`{"code":2,"message":"could not find validator set for height #5","details":[]}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			benchAfter(t, 1)
			server, spy, hits := cosmos500Nodes(t, tc.body)
			var result *common.RelayResult
			for i := range cometBFTAnswerRepeats {
				result = sendCosmosREST(t, server, uint64(5_859_000+i), http.MethodGet, tc.path, "")
			}
			require.Equal(t, http.StatusInternalServerError, result.StatusCode)
			require.JSONEq(t, tc.body, string(result.Reply.Data), "the client gets the node's reply")
			require.Greater(t, hits.Load(), int64(cometBFTAnswerRepeats), "another node is asked")

			directEndpoints := server.sessionManager.GetAllDirectRPCEndpoints()
			require.Len(t, directEndpoints, 2)
			endpoints := make([]*routersession.Endpoint, 0, len(directEndpoints))
			for _, direct := range directEndpoints {
				endpoints = append(endpoints, direct.Endpoint)
			}
			requireNothingCountedAgainstTheProviders(t, server, endpoints, spy)
		})
	}
}

// Through the real gRPC sender: the status the SDK answers with (Unknown as it got the error,
// Internal where it wraps it) and CometBFT's sentence. Neither counts toward --bench-after, holds the
// endpoint off or fails its session, and the request is asked of another node.
func TestSendGRPCRelay_CometBFTConfigurationAnswers(t *testing.T) {
	for _, tc := range []struct {
		code    codes.Code
		message string
	}{
		{codes.Unknown, "transaction indexing is disabled"},
		{codes.Internal, "failed to search for txs: transaction indexing is disabled"},
		{codes.Unknown, "the TxIndexer.Get method is not supported"},
		{codes.Internal, "failed to search for txs: the TxIndexer.Search method is not supported"},
		{codes.Unknown, "could not find validator set for height #5"},
	} {
		t.Run(tc.code.String()+"/"+tc.message, func(t *testing.T) {
			result := grpcStatusRelay(t, tc.code, tc.message)
			require.True(t, result.IsNodeError)
			require.False(t, result.IsNodeAtFault, "--bench-after")
			require.False(t, result.IsRateLimited, "no hold-off")
			require.False(t, result.IsNonRetryable, "another node is asked")
			require.False(t, shouldFailSessionForResult(nil, result), "availability gate")
		})
	}
	// The control: the same status with another message is still the node's fault.
	control := grpcStatusRelay(t, codes.Internal, "failed to search for txs: leveldb: closed")
	require.True(t, control.IsNodeAtFault)
	require.True(t, shouldFailSessionForResult(nil, control))
}
