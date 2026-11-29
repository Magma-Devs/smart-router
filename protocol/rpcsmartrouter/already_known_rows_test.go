package rpcsmartrouter

import (
	"context"
	"net/http"
	"net/http/httptest"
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
	specutils "github.com/magma-Devs/smart-router/utils/keeper"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// TestNonEVMRead_AlreadyKnownWordingGoesToThePeer_MAG5489 sends a Solana read to an upstream that
// answers it inside an HTTP 200 with a -32000 that says "already known", and a peer that serves
// it. "already known" is the EVM node software's duplicate answer and -32000 its server error, and
// Solana serves no EVM JSON-RPC, so the reply is unknown: the read goes on to the peer, and the
// first upstream is not struck. Read as a duplicate it was non-retryable, so the read ended on the
// first upstream. Read as -32000's NODE_SERVER_ERROR it went to the peer, but the first upstream
// was struck for an answer no row reads.
func TestNonEVMRead_AlreadyKnownWordingGoesToThePeer_MAG5489(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)

	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "SOLANA", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	read := []byte(`{"jsonrpc":"2.0","method":"getBalance","params":["11111111111111111111111111111111"],"id":1}`)
	for _, message := range []string{"already known", "AlreadyKnown", "known transaction: 0xabc"} {
		t.Run(message, func(t *testing.T) {
			benchAfter(t, 1) // one strike would disable the endpoint
			refuser := refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"` + message + `"}}`}
			hits, server, endpoints := newRefusalTestServerForChain(t, "SOLANA", chainParser, logs, refuser, refusalReply{http.StatusOK, refusalPeerAnswer})

			result, sendErr := sendRefusalTestRequestBody(t, ctx, chainParser, server, read)
			require.NoError(t, sendErr)
			require.JSONEq(t, refusalPeerAnswer, string(result.Reply.Data), "the read must reach the peer, not end on the first upstream")
			require.Equal(t, [2]int64{1, 1}, loadRefusalHits(hits))
			require.Zero(t, endpoints[0].ConnectionRefusals, "the first upstream is not struck")
			require.True(t, endpoints[0].IsEnabled())
		})
	}
}

// TestResentWrite_AlreadyKnownWhereTheChainServesEVMJSONRPC_MAG5489 re-sends a write to a chain that
// serves EVM JSON-RPC, and its upstream answers geth's -32000 "already known" inside an HTTP 200. That
// is a duplicate whatever the chain's family: the client gets the node's reply, the endpoint is not
// struck, and read-your-writes pins the transaction to the upstream, as main did on every chain.
//
// COSMOSEVM imports COSMOSSDK50 and then ETH1, as Sei does: it is of the Cosmos SDK family and serves
// ETH1's methods, and Sei's node answers a duplicate this way. Keyed by family, the rows were not
// read there: the reply was NODE_SERVER_ERROR, the endpoint was struck and the write was not pinned.
// NEWEVMRPC serves ETH1's methods under no family. ETH1 is unchanged.
func TestResentWrite_AlreadyKnownWhereTheChainServesEVMJSONRPC_MAG5489(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	parsers := evmJSONRPCTestParsers(t)

	const alreadyKnown = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"already known"}}`
	write := rywGethVectors[4]
	for _, tc := range []struct {
		chainID string
		family  common.ChainFamily
	}{
		{"COSMOSEVM", common.ChainFamilyCosmosSDK},
		{"NEWEVMRPC", common.ChainFamilyUnknown},
		{"ETH1", common.ChainFamilyEVM},
	} {
		t.Run(tc.chainID, func(t *testing.T) {
			benchAfter(t, 1) // one strike would disable the endpoint
			require.Equal(t, tc.family, common.GetChainFamilyOrDefault(tc.chainID), "setup: the chain's family")
			chainParser := parsers[tc.chainID]
			server, endpoint := alreadyKnownTestServer(t, tc.chainID, chainParser, alreadyKnown)

			callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			result, err := server.SendParsedRelay(callCtx, nil, ethProtocolMessage(t, chainParser, rywSendRawTx(write.raw), 0))
			require.NoError(t, err, "a node's answer is relayed to the caller")
			require.JSONEq(t, alreadyKnown, string(result.Reply.Data), "the client gets the node's reply")
			require.True(t, result.IsNonRetryable, "read as a duplicate, CHAIN_TX_ALREADY_KNOWN: not retryable")
			require.False(t, result.IsNodeAtFault, "and not the node's fault")
			require.Zero(t, endpoint.ConnectionRefusals, "the endpoint is not struck")
			require.True(t, endpoint.IsEnabled())
			require.Equal(t, "upstream-a", server.readYourWrites.pinFor(ethProtocolMessage(t, chainParser, rywByHash("eth_getTransactionByHash", write.hash), 0)),
				"read-your-writes pins the transaction to the upstream that holds it")
		})
	}
}

// evmJSONRPCTestParsers loads the router's bundled specs with two more, as the router loads a
// catalog (statetracker.LoadStaticSpecs): COSMOSEVM, which imports COSMOSSDK50 and then ETH1 as Sei
// does, and NEWEVMRPC, ETH1's spec under a name no family covers. It registers the families and each
// chain's EVM JSON-RPC, and returns a JSON-RPC parser for each of those chains and ETH1.
func evmJSONRPCTestParsers(t *testing.T) map[string]chainlib.ChainParser {
	t.Helper()
	catalog, err := specutils.GetAllSpecsFromLocalDir("../../specs/")
	require.NoError(t, err)
	eth1, err := specutils.ExpandSpecWithDependencies(catalog, "ETH1")
	require.NoError(t, err)
	newEVMRPC := *eth1
	newEVMRPC.Index, newEVMRPC.Name, newEVMRPC.Imports = "NEWEVMRPC", "new evm rpc", nil
	catalog["NEWEVMRPC"] = newEVMRPC
	catalog["COSMOSEVM"] = spectypes.Spec{
		Index: "COSMOSEVM", Name: "cosmos evm", Enabled: true, Imports: []string{"COSMOSSDK50", "ETH1"},
		AverageBlockTime: eth1.AverageBlockTime, AllowedBlockLagForQosSync: eth1.AllowedBlockLagForQosSync,
		BlockDistanceForFinalizedData: eth1.BlockDistanceForFinalizedData, BlocksInFinalizationProof: eth1.BlocksInFinalizationProof,
	}
	common.RegisterChainFamilies(catalog)

	parsers := map[string]chainlib.ChainParser{}
	for _, chainID := range []string{"COSMOSEVM", "NEWEVMRPC", "ETH1"} {
		spec, err := specutils.ExpandSpecWithDependencies(catalog, chainID)
		require.NoError(t, err, chainID)
		common.RegisterEVMJSONRPCChain(*spec)
		chainParser, err := chainlib.NewChainParser(spectypes.APIInterfaceJsonRPC)
		require.NoError(t, err)
		chainParser.SetSpec(*spec)
		parsers[chainID] = chainParser
	}
	return parsers
}

// alreadyKnownTestServer is a router for chainID, parsed by chainParser, with read-your-writes on and
// one upstream, "upstream-a", that answers every request with reply inside an HTTP 200.
func alreadyKnownTestServer(t *testing.T, chainID string, chainParser chainlib.ChainParser, reply string) (*RPCSmartRouterServer, *routersession.Endpoint) {
	t.Helper()
	ctx := context.Background()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(reply))
	}))
	t.Cleanup(upstream.Close)

	rpcEndpoint := &routersession.RPCEndpoint{ChainID: chainID, ApiInterface: spectypes.APIInterfaceJsonRPC}
	optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, chainID)
	csm := routersession.NewConsumerSessionManager(rpcEndpoint, optimizer, nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage())
	connection, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: upstream.URL}, 5, "")
	require.NoError(t, err)
	endpoint := &routersession.Endpoint{NetworkAddress: upstream.URL, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{connection}}
	provider := routersession.NewConsumerSessionWithProvider("upstream-a", []*routersession.Endpoint{endpoint}, 100000, 1, 1)
	provider.StaticProvider = true
	require.NoError(t, csm.UpdateAllProviders(1, map[uint64]*routersession.ConsumerSessionsWithProvider{0: provider}, nil))

	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	return &RPCSmartRouterServer{
		listenEndpoint:     rpcEndpoint,
		chainParser:        chainParser,
		consistencyConfig:  relaycore.DefaultConsistencyValidationConfig(),
		sessionManager:     csm,
		rpcSmartRouterLogs: logs,
		readYourWrites:     newReadYourWrites(time.Minute),
	}, endpoint
}

// TestStatusErrorDuplicate_IsNotTheEndpointsFaultWhereTheChainServesEVMJSONRPC_MAG5489 sends a write to
// an upstream that answers 503 with geth's -32000 "already known". The endpoint's health reads that
// body in the chain's scope (healthVerdictIn), as the sender does: on a chain that serves EVM
// JSON-RPC it is the node's duplicate, whatever the chain's family, and the endpoint is not struck.
// Read by the family alone, COSMOSEVM's and NEWEVMRPC's 503 was the status's fault: one strike, and
// the endpoint was disabled.
func TestStatusErrorDuplicate_IsNotTheEndpointsFaultWhereTheChainServesEVMJSONRPC_MAG5489(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	parsers := evmJSONRPCTestParsers(t)
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)

	const alreadyKnown = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"already known"}}`
	write := []byte(rywSendRawTx(rywGethVectors[4].raw))
	for _, chainID := range []string{"COSMOSEVM", "NEWEVMRPC", "ETH1"} {
		t.Run(chainID, func(t *testing.T) {
			benchAfter(t, 1) // one strike would disable the endpoint
			chainParser := parsers[chainID]
			_, server, endpoints := newRefusalTestServerForChain(t, chainID, chainParser, logs,
				refusalReply{http.StatusServiceUnavailable, alreadyKnown}, refusalReply{http.StatusOK, refusalPeerAnswer})

			_, _ = sendRefusalTestRequestBody(t, ctx, chainParser, server, write)
			require.Zero(t, endpoints[0].ConnectionRefusals, "the node's duplicate under a 503 is not the endpoint's fault")
			require.True(t, endpoints[0].IsEnabled())
		})
	}
}

// TestResentWrite_TheErrorMetricNamesTheDuplicateWhereTheChainServesEVMJSONRPC_MAG5489: the results
// manager names a node error in the chain's scope, so the error metric and log line of a re-sent write
// answered with geth's -32000 "already known" say CHAIN_TX_ALREADY_KNOWN on a chain of another family
// that serves EVM JSON-RPC, as on ETH1: on those chains no error code moves. Named by the family alone,
// COSMOSEVM's and NEWEVMRPC's said UNKNOWN_ERROR.
func TestResentWrite_TheErrorMetricNamesTheDuplicateWhereTheChainServesEVMJSONRPC_MAG5489(t *testing.T) {
	rand.InitRandomSeed()
	parsers := evmJSONRPCTestParsers(t)

	const alreadyKnown = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"already known"}}`
	write := rywGethVectors[4]
	for _, chainID := range []string{"COSMOSEVM", "NEWEVMRPC", "ETH1"} {
		t.Run(chainID, func(t *testing.T) {
			verdicts := captureErrorVerdicts(t, chainID)
			chainParser := parsers[chainID]
			server, _ := alreadyKnownTestServer(t, chainID, chainParser, alreadyKnown)

			callCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_, err := server.SendParsedRelay(callCtx, nil, ethProtocolMessage(t, chainParser, rywSendRawTx(write.raw), 0))
			require.NoError(t, err)
			names := verdicts()
			require.NotEmpty(t, names, "the node error is counted")
			for _, name := range names {
				require.Equal(t, common.RouterErrorChainTxAlreadyKnown.Name, name)
			}
		})
	}
}
