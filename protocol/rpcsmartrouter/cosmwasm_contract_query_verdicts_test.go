package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/relayprotocol"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	specutils "github.com/magma-Devs/smart-router/utils/keeper"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// End to end, through the real gRPC and REST parsers (the COSMOSHUB spec, which imports
// COSMOSWASM), the real sender and the real session manager: a CosmWasm smart query whose run failed
// is the contract's answer, not the node's, and takes no verdict about the node. A node's own fault on
// the same query keeps its verdict.

const (
	cosmWasmSmartQueryMethod = "cosmwasm.wasm.v1.Query/SmartContractState"
	cosmWasmSmartQueryPath   = "/cosmwasm/wasm/v1/contract/cosmos14hj2tavq8fpesdwxxcu44rty3hh90vhujrvcmstl4zr3txmfvw9s4hmalr/smart/eyJjb25maWciOnt9fQ=="
	cosmWasmQueryFailed      = ": query wasm contract failed"
)

// registerCosmosHubFamily reads the chain families from the bundled catalog, as the router does at
// boot, so COSMOSHUB's replies are read by the Cosmos SDK rows.
func registerCosmosHubFamily(t *testing.T) {
	t.Helper()
	catalog, err := specutils.GetAllSpecsFromLocalDir("../../specs/")
	require.NoError(t, err)
	common.RegisterChainFamilies(catalog)
	require.Equal(t, common.ChainFamilyCosmosSDK, common.GetChainFamilyOrDefault("COSMOSHUB"), "setup: COSMOSHUB's family")
}

// cosmWasmRouter builds a router on COSMOSHUB over apiInterface, with one static provider per node
// URL, and returns it with the providers' endpoints and names.
func cosmWasmRouter(t *testing.T, apiInterface string, nodeURLs ...common.NodeUrl) (*RPCSmartRouterServer, []*routersession.Endpoint, []string) {
	t.Helper()
	return cosmWasmRouterWithBackups(t, apiInterface, nodeURLs, nil)
}

// cosmWasmRouterWithBackups is cosmWasmRouter with backup providers too: nodeURLs are the primary
// tier and backupURLs the backup tier. The endpoints and names are the primaries' and then the
// backups'.
func cosmWasmRouterWithBackups(t *testing.T, apiInterface string, nodeURLs, backupURLs []common.NodeUrl) (*RPCSmartRouterServer, []*routersession.Endpoint, []string) {
	t.Helper()
	ctx := context.Background()
	spec, err := specutils.GetSpecFromLocalDirs([]string{"../../specs/"}, "COSMOSHUB")
	require.NoError(t, err)
	chainParser, err := chainlib.NewChainParser(apiInterface)
	require.NoError(t, err)
	chainParser.SetSpec(spec)

	rpcEndpoint := &routersession.RPCEndpoint{ChainID: "COSMOSHUB", ApiInterface: apiInterface}
	optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "COSMOSHUB")
	csm := routersession.NewConsumerSessionManager(rpcEndpoint, optimizer, nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage())
	allURLs := append(append([]common.NodeUrl(nil), nodeURLs...), backupURLs...)
	endpoints := make([]*routersession.Endpoint, 0, len(allURLs))
	names := make([]string, 0, len(allURLs))
	providers := map[uint64]*routersession.ConsumerSessionsWithProvider{}
	backups := map[uint64]*routersession.ConsumerSessionsWithProvider{}
	for i, nodeURL := range allURLs {
		connection, err := routersession.NewDirectRPCConnection(ctx, nodeURL, 5, "")
		require.NoError(t, err)
		t.Cleanup(func() { _ = connection.Close() })
		endpoint := &routersession.Endpoint{NetworkAddress: nodeURL.Url, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{connection}}
		name := fmt.Sprintf("cosmwasm-%d-%s", i, t.Name())
		provider := routersession.NewConsumerSessionWithProvider(name, []*routersession.Endpoint{endpoint}, 100000, 1, 1)
		provider.StaticProvider = true
		if i < len(nodeURLs) {
			providers[uint64(i)] = provider
		} else {
			backups[uint64(i)] = provider
		}
		endpoints = append(endpoints, endpoint)
		names = append(names, name)
	}
	require.NoError(t, csm.UpdateAllProviders(1, providers, backups))

	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	return &RPCSmartRouterServer{
		listenEndpoint:     rpcEndpoint,
		chainParser:        chainParser,
		consistencyConfig:  relaycore.DefaultConsistencyValidationConfig(),
		sessionManager:     csm,
		rpcSmartRouterLogs: logs,
	}, endpoints, names
}

// heldOffProviders is the providers among names the registry holds off at their endpoint's url.
func heldOffProviders(server *RPCSmartRouterServer, registry *holdoff.Registry, names []string, endpoints []*routersession.Endpoint) []string {
	var held []string
	for i, name := range names {
		if registry.HeldOff(server.holdoffProviderKey(name), endpoints[i].NetworkAddress) {
			held = append(held, name)
		}
	}
	return held
}

// startUnaryStatusGRPCNode answers every call but reflection with st, and counts the calls.
// Reflection is refused, so a background descriptor lookup learns nothing; a binary body goes to
// the node as is, so it needs none.
func startUnaryStatusGRPCNode(t *testing.T, st *status.Status, calls *atomic.Int64) common.NodeUrl {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer(grpc.ForceServerCodec(stalledReflectionCodec{}), grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		if method, _ := grpc.MethodFromServerStream(stream); strings.Contains(method, "ServerReflection") {
			return status.Error(codes.Unimplemented, "no reflection")
		}
		var body []byte
		if err := stream.RecvMsg(&body); err != nil {
			return err
		}
		calls.Add(1)
		return st.Err()
	}))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return common.NodeUrl{Url: "grpc://" + lis.Addr().String(), GrpcConfig: common.GrpcConfig{AllowInsecure: true}}
}

// relayGRPCMethod sends one call of method with a binary body through the router's whole relay
// path, as its gRPC listener does, and returns its result.
func relayGRPCMethod(t *testing.T, server *RPCSmartRouterServer, method string) *common.RelayResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	protocolMessage, err := server.ParseRelay(ctx, method, string([]byte{0x0a, 0x01, 0x61}), "", "dapp", "1.2.3.4", nil)
	require.NoError(t, err)
	result, _ := server.SendParsedRelay(ctx, nil, protocolMessage)
	return result
}

// grpcContractTexts are wasmd's errors for a failed run whose contract text a row about the node
// would read on its own, in both of the forms a node sends (the error's own string, and the status
// the error builds), and one whose text starts the message.
func grpcContractTexts() map[string]string {
	rateLimitText := common.GRPCRateLimitTexts[0]
	return map[string]string{
		"the error's own string":                    rateLimitText + cosmWasmQueryFailed,
		"the status the error builds":               "codespace wasm code 9: query wasm contract failed: " + rateLimitText,
		"the error's own string, text at the start": fmt.Sprintf("HTTP %d: the contract's text", http.StatusServiceUnavailable) + cosmWasmQueryFailed,
	}
}

func TestCosmWasmContractQueryOnGRPCIsTheContractsAnswer(t *testing.T) {
	rand.InitRandomSeed()
	registerCosmosHubFamily(t)
	for name, message := range grpcContractTexts() {
		t.Run(name, func(t *testing.T) {
			require.True(t, common.ClassifyError(nil, common.ChainFamilyCosmosSDK, common.TransportGRPC, int(codes.Unknown), message).EndpointAtFault() ||
				common.ClassifyError(nil, common.ChainFamilyCosmosSDK, common.TransportGRPC, int(codes.Unknown), message).IsRateLimited(),
				"setup: as the node's own words, a row reads this text about the node, so the case measures the reading")
			benchAfter(t, 1)
			registry := holdoff.NewRegistry()
			swapRelayHoldoff(t, registry)
			var calls atomic.Int64
			answer := status.New(codes.Unknown, message)
			server, endpoints, names := cosmWasmRouter(t, spectypes.APIInterfaceGrpc,
				startUnaryStatusGRPCNode(t, answer, &calls), startUnaryStatusGRPCNode(t, answer, &calls))

			result := relayGRPCMethod(t, server, cosmWasmSmartQueryMethod)

			require.NotNil(t, result)
			require.NotNil(t, result.Reply)
			var reply routersession.GRPCNodeErrorResponse
			require.NoError(t, json.Unmarshal(result.Reply.Data, &reply))
			require.Equal(t, message, reply.ErrorMessage, "the client gets the node's status message unchanged")
			require.Equal(t, uint32(codes.Unknown), reply.ErrorCode)
			require.Positive(t, calls.Load())
			require.Empty(t, heldOffProviders(server, registry, names, endpoints), "no provider is held off for the contract's text")
			for _, endpoint := range endpoints {
				require.Zero(t, endpoint.ConnectionRefusals, "no endpoint takes a strike for the contract's text")
				require.True(t, endpoint.IsEnabled())
			}
		})
	}
}

// The controls on gRPC: the node's own fault on the smart query still counts, and the same text on
// another method keeps the verdict it had, so the reading is the smart query's alone.
func TestCosmWasmContractQueryOnGRPCControls(t *testing.T) {
	rand.InitRandomSeed()
	registerCosmosHubFamily(t)

	t.Run("the node is unavailable for the smart query", func(t *testing.T) {
		benchAfter(t, 1)
		var calls atomic.Int64
		server, endpoints, _ := cosmWasmRouter(t, spectypes.APIInterfaceGrpc,
			startUnaryStatusGRPCNode(t, status.New(codes.Unavailable, "the node is shutting down"), &calls))
		relayGRPCMethod(t, server, cosmWasmSmartQueryMethod)
		require.Equal(t, uint64(1), endpoints[0].ConnectionRefusals, "the node's own fault is the endpoint's")
	})

	t.Run("a rate-limit text on another method", func(t *testing.T) {
		registry := holdoff.NewRegistry()
		swapRelayHoldoff(t, registry)
		var calls atomic.Int64
		server, endpoints, names := cosmWasmRouter(t, spectypes.APIInterfaceGrpc,
			startUnaryStatusGRPCNode(t, status.New(codes.Unknown, common.GRPCRateLimitTexts[0]+cosmWasmQueryFailed), &calls))
		relayGRPCMethod(t, server, "cosmos.bank.v1beta1.Query/Balance")
		require.Equal(t, names, heldOffProviders(server, registry, names, endpoints), "outside the smart query the text is read as before")
	})

	// The reader writes nothing for a RESOURCE_EXHAUSTED, so its status message is the node's own words,
	// even when they start like the reader's message for a failed contract query. The transport's
	// rate limit still applies: on its rate-limit text, and on a wait it asks for whatever its message says.
	for name, tc := range map[string]struct {
		text    string
		trailer metadata.MD
	}{
		"the node's own rate limit, its text starting like a failed contract query's":    {"rate limit exceeded", nil},
		"the node's own rate limit that asks for a wait, its text starting the same way": {"the node is busy", metadata.Pairs("grpc-retry-pushback-ms", "5000")},
	} {
		t.Run(name, func(t *testing.T) {
			registry := holdoff.NewRegistry()
			swapRelayHoldoff(t, registry)
			address := startRateLimitingGRPCNode(t, common.ContractQueryFailureMessage(tc.text), nil, tc.trailer)
			server, endpoints, names := cosmWasmRouter(t, spectypes.APIInterfaceGrpc,
				common.NodeUrl{Url: "grpc://" + address, GrpcConfig: common.GrpcConfig{AllowInsecure: true}})
			relayGRPCMethod(t, server, cosmWasmSmartQueryMethod)
			require.Equal(t, names, heldOffProviders(server, registry, names, endpoints), "the node's own rate limit holds it off")
		})
	}
}

// restNode answers every request with status and body, and counts the requests.
func restNode(t *testing.T, status int, contentType, body string, hits *atomic.Int64) common.NodeUrl {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", contentType)
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(upstream.Close)
	return common.NodeUrl{Url: upstream.URL}
}

// relayRESTGet sends a GET of path through the router's whole relay path and returns its result.
func relayRESTGet(t *testing.T, server *RPCSmartRouterServer, path string) *common.RelayResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	chainMessage, err := server.chainParser.ParseMsg(path, nil, http.MethodGet, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	relayData := relayprotocol.NewRelayData(ctx, http.MethodGet, path, nil, 0, spectypes.LATEST_BLOCK, spectypes.APIInterfaceRest,
		chainMessage.GetRPCMessage().GetHeaders(), chainlib.GetAddon(chainMessage), common.GetExtensionNames(chainMessage.GetExtensions()))
	protocolMessage := chainlib.NewProtocolMessage(chainMessage, nil, relayData, "dapp", "1.2.3.4")
	result, _ := server.SendParsedRelay(ctx, nil, protocolMessage)
	return result
}

// gatewayError is the gRPC gateway's body for a status: its code and message.
func gatewayError(code codes.Code, message string) string {
	return fmt.Sprintf(`{"code":%d,"message":%q,"details":[]}`, code, message)
}

// TestCosmWasmContractQueryOnRESTIsTheContractsAnswer: the contract's text on the smart query, under
// the gateway's 500, is the contract's answer, not the node's fault: no endpoint takes a strike and no
// provider is held off. A fault the node wrote as its own JSON body is held until another provider
// answers the same read (MAG-5867), so with every provider answering alike no strike could count
// whatever the verdict: beside a provider that answers, the contract's text still strikes no endpoint.
func TestCosmWasmContractQueryOnRESTIsTheContractsAnswer(t *testing.T) {
	rand.InitRandomSeed()
	registerCosmosHubFamily(t)
	for name, message := range map[string]string{
		"the contract's own error":                                "Generic error: the query is not supported" + cosmWasmQueryFailed,
		"the contract virtual machine's":                          "Error calling the VM: Error executing Wasm: the run was aborted: wasmvm error",
		"a text the rate-limit rows read":                         common.GRPCRateLimitTexts[0] + cosmWasmQueryFailed,
		"the status the error builds":                             "codespace wasm code 9: query wasm contract failed: Generic error: the query is not supported",
		"an older gateway's rendering of one":                     "rpc error: code = Unknown desc = Generic error: the query is not supported" + cosmWasmQueryFailed,
		"no contract at the address":                              "address cosmos1qypqxpq9qcrsszg2pvxq6rs0zqg3yyc5lzv7xu: no such contract",
		"no contract at the address, the status the error builds": "codespace wasm code 22: no such contract: address cosmos1qypqxpq9qcrsszg2pvxq6rs0zqg3yyc5lzv7xu",
		"the query's gas used up":                                 "out of gas in location: wasm contract; gasWanted: 3000000, gasUsed: 3000001: out of gas",
		"the query's gas used up, the status the error builds":    "codespace sdk code 11: out of gas: out of gas in location: wasm contract; gasWanted: 3000000, gasUsed: 3000001",
	} {
		body := gatewayError(codes.Unknown, message)
		t.Run(name+"/alone", func(t *testing.T) {
			benchAfter(t, 1)
			registry := holdoff.NewRegistry()
			swapRelayHoldoff(t, registry)
			var hits atomic.Int64
			server, endpoints, names := cosmWasmRouter(t, spectypes.APIInterfaceRest,
				restNode(t, http.StatusInternalServerError, "application/json", body, &hits),
				restNode(t, http.StatusInternalServerError, "application/json", body, &hits))

			result := relayRESTGet(t, server, cosmWasmSmartQueryPath)

			require.NotNil(t, result)
			require.NotNil(t, result.Reply)
			require.Equal(t, http.StatusInternalServerError, result.StatusCode)
			require.Equal(t, body, string(result.Reply.Data), "the client gets the node's body unchanged")
			require.Positive(t, hits.Load())
			require.Empty(t, heldOffProviders(server, registry, names, endpoints), "no provider is held off for the contract's text")
			for _, endpoint := range endpoints {
				require.Zero(t, endpoint.ConnectionRefusals, "no endpoint takes a strike for the contract's text")
				require.True(t, endpoint.IsEnabled())
			}
		})
		t.Run(name+"/beside a provider that answers", func(t *testing.T) {
			benchAfter(t, 1)
			var hits, answered atomic.Int64
			server, endpoints, _ := cosmWasmRouterWithBackups(t, spectypes.APIInterfaceRest,
				[]common.NodeUrl{restNode(t, http.StatusInternalServerError, "application/json", body, &hits)},
				[]common.NodeUrl{restNode(t, http.StatusOK, "application/json", `{"data":{}}`, &answered)})
			relayRESTGet(t, server, cosmWasmSmartQueryPath)
			require.Positive(t, hits.Load())
			require.Positive(t, answered.Load(), "the backup answered the read")
			for _, endpoint := range endpoints {
				require.Zero(t, endpoint.ConnectionRefusals, "no endpoint takes a strike for the contract's text")
				require.True(t, endpoint.IsEnabled())
			}
		})
	}
}

// The controls on REST: a 500 the node writes about itself, the contract virtual machine's error about
// its own storage, a proxy's page, and the same body on another path are each still the endpoint's
// fault. A fault the node wrote as its own JSON body is held until another provider answers the same
// read (MAG-5867): alone it strikes no endpoint, and beside a provider that answers it strikes the
// failing one. A proxy's page is no document of the node's, and counts at once either way.
func TestCosmWasmContractQueryOnRESTControls(t *testing.T) {
	rand.InitRandomSeed()
	registerCosmosHubFamily(t)
	contractFailure := gatewayError(codes.Unknown, "Generic error: the query is not supported"+cosmWasmQueryFailed)
	for _, tc := range []struct {
		name, path, contentType, body string
		status                        int
		held                          bool
	}{
		{"an internal error on the smart query", cosmWasmSmartQueryPath, "application/json", gatewayError(codes.Internal, "the node failed to read its store"), http.StatusInternalServerError, true},
		{"an unknown status on the smart query that is not the contract's", cosmWasmSmartQueryPath, "application/json", gatewayError(codes.Unknown, "the node failed to read its store"), http.StatusInternalServerError, true},
		{"the VM's own storage error on the smart query", cosmWasmSmartQueryPath, "application/json", gatewayError(codes.Unknown, "Error calling the VM: Cache error: Error opening Wasm file for reading: wasmvm error"), http.StatusInternalServerError, true},
		{"the VM's own storage error on the smart query, the status the error builds", cosmWasmSmartQueryPath, "application/json", gatewayError(codes.Unknown, "codespace wasm code 29: wasmvm error: Error calling the VM: Cache error: Wasm file does not exist"), http.StatusInternalServerError, true},
		{"the VM's own storage error on the smart query, over the ABCI query path", cosmWasmSmartQueryPath, "application/json", gatewayError(codes.Unknown, "Error calling the VM: Cache error: Error opening Wasm file for reading: wasmvm error: unknown request"), http.StatusInternalServerError, true},
		{"the VM's own integrity error on the smart query, over the ABCI query path", cosmWasmSmartQueryPath, "application/json", gatewayError(codes.Unknown, "Error calling the VM: Hash doesn't match stored data: wasmvm error: unknown request"), http.StatusInternalServerError, true},
		{"a proxy's page on the smart query", cosmWasmSmartQueryPath, "text/html", `<html><body><h1>503 Service Temporarily Unavailable</h1></body></html>`, http.StatusServiceUnavailable, false},
		{"the contract's text on another path", "/cosmos/bank/v1beta1/balances/cosmos1qypqxpq9qcrsszg2pvxq6rs0zqg3yyc5lzv7xu", "application/json", contractFailure, http.StatusInternalServerError, true},
	} {
		t.Run(tc.name+"/alone", func(t *testing.T) {
			benchAfter(t, 1)
			var hits atomic.Int64
			server, endpoints, _ := cosmWasmRouter(t, spectypes.APIInterfaceRest, restNode(t, tc.status, tc.contentType, tc.body, &hits))
			relayRESTGet(t, server, tc.path)
			require.Positive(t, hits.Load())
			if tc.held {
				require.Zero(t, endpoints[0].ConnectionRefusals, "held: no other provider answered the read")
				return
			}
			require.Equal(t, uint64(1), endpoints[0].ConnectionRefusals, "the node's own fault is the endpoint's")
		})
		t.Run(tc.name+"/beside a provider that answers", func(t *testing.T) {
			benchAfter(t, 1)
			var hits, answered atomic.Int64
			server, endpoints, _ := cosmWasmRouterWithBackups(t, spectypes.APIInterfaceRest,
				[]common.NodeUrl{restNode(t, tc.status, tc.contentType, tc.body, &hits)},
				[]common.NodeUrl{restNode(t, http.StatusOK, "application/json", `{"data":{}}`, &answered)})
			relayRESTGet(t, server, tc.path)
			require.Positive(t, hits.Load())
			require.Positive(t, answered.Load(), "the backup answered the read")
			require.Equal(t, uint64(1), endpoints[0].ConnectionRefusals, "the node's own fault is the endpoint's")
			require.Zero(t, endpoints[1].ConnectionRefusals, "the provider that answered takes no strike")
		})
	}
}
