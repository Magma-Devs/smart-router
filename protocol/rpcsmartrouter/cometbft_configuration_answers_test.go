package rpcsmartrouter

import (
	"context"
	"net/http"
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
	for _, tc := range []struct {
		name, request, data string
		oneNodeAsked        bool
	}{
		{"tx, indexing off", `{"jsonrpc":"2.0","id":1,"method":"tx","params":{"hash":"q83v"}}`, "transaction indexing is disabled", false},
		{"tx_search, indexing off", `{"jsonrpc":"2.0","id":1,"method":"tx_search","params":{"query":"tx.height=5"}}`, "transaction indexing is disabled", false},
		{"block_search, indexing off", `{"jsonrpc":"2.0","id":1,"method":"block_search","params":{"query":"block.height=5"}}`, "block indexing is disabled", false},
		{"block_results, results not kept", `{"jsonrpc":"2.0","id":1,"method":"block_results","params":{"height":"5"}}`, "could not find results for height #5", false},
		{"validators, no set for the height", `{"jsonrpc":"2.0","id":1,"method":"validators","params":{"height":"5"}}`, "could not find validator set for height #5", false},
		{"consensus_params, none for the height", `{"jsonrpc":"2.0","id":1,"method":"consensus_params","params":{"height":"5"}}`, "could not find consensus params for height #5", false},
		{"genesis, kept in chunks", `{"jsonrpc":"2.0","id":1,"method":"genesis","params":{}}`, "genesis response is large, please use the genesis_chunked API instead", true},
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
// mempool, so a refusal there means the transaction was not sent. As a single reply, and as the GET
// URI request's 500, it switches no endpoint off and holds no provider off, and the write is not
// reported as one whose outcome is unclear: the node refused it.
func TestCometBFTBroadcastTxCommitRefusedBeforeSendingIsNotCountedAgainstTheProviders(t *testing.T) {
	rand.InitRandomSeed()
	const broadcastCommit = `{"jsonrpc":"2.0","id":1,"method":"broadcast_tx_commit","params":{"tx":"CpIBCo8B"}}`
	for _, status := range []int{http.StatusOK, http.StatusInternalServerError} {
		for _, data := range []string{"max_subscription_clients 100 reached", "max_subscriptions_per_client 5 reached"} {
			t.Run(http.StatusText(status)+"/"+data, func(t *testing.T) {
				benchAfter(t, 1)
				spy := &scoringSpyOptimizer{
					ProviderOptimizer: provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "COSMOSHUB"),
				}
				hits := &atomic.Int64{}
				reply := cometBFTInternalError(data)
				nodes := []string{cometBFTNode(t, status, reply, hits), cometBFTNode(t, status, reply, hits), cometBFTNode(t, status, reply, hits)}
				result, endpoints, server := sendToCometBFTNodes(t, "COSMOSHUB", broadcastCommit, spy, nodes...)
				for range cometBFTAnswerRepeats - 1 {
					result = sendAgain(t, server, broadcastCommit)
				}
				require.Positive(t, hits.Load())
				require.NotNil(t, result)
				require.NotNil(t, result.Reply)
				outcome, _ := replyHeader(result.Reply.Metadata, common.WRITE_OUTCOME_HEADER_NAME)
				require.NotEqual(t, "unknown", outcome, "the node refused the transaction before it was sent")
				requireNothingCountedAgainstTheProviders(t, server, endpoints, spy)
			})
		}
	}
}

// The control: the same harness with no data is NODE_INTERNAL_ERROR, so it does see a strike when
// there is one.
func TestCometBFTConfigurationAnswers_ControlSeesAStrike(t *testing.T) {
	rand.InitRandomSeed()
	benchAfter(t, 1)
	optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "COSMOSHUB")
	nodes, _ := threeCometBFTNodes(t, cometBFTInternalError("could not decode results for height 5"))
	_, endpoints, _ := sendToCometBFTNodes(t, "COSMOSHUB", `{"jsonrpc":"2.0","id":1,"method":"block_results","params":{"height":"5"}}`, optimizer, nodes...)
	struck := 0
	for _, endpoint := range endpoints {
		if endpoint.ConnectionRefusals > 0 {
			struck++
		}
	}
	require.Positive(t, struck, "the node failing to read what it keeps is still its fault")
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
