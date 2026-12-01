package chainlib

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/reflection"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/magma-Devs/smart-router/protocol/chaintracker"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	specutils "github.com/magma-Devs/smart-router/utils/keeper"
)

// ---------------------------------------------------------------------------
// gRPC test service — programmatic proto descriptors for unit testing
// ---------------------------------------------------------------------------
//
// The test gRPC spec (testdata/specs/grpctest.json) references
// routertest.v1.BlockService/GetLatestBlock. For gRPC reflection to resolve
// this service, we register a FileDescriptorProto in the global proto
// registry at init time. The mock handler uses dynamicpb messages so that
// proto marshal/unmarshal works end-to-end.

// testBlockServiceFD holds the registered file descriptor for routertest.v1.
var testBlockServiceFD protoreflect.FileDescriptor

func init() {
	syntax := "proto3"
	fileName := "routertest/v1/block_service.proto"
	pkgName := "routertest.v1"
	reqName := "GetLatestBlockRequest"
	respName := "GetLatestBlockResponse"
	svcName := "BlockService"
	methodName := "GetLatestBlock"
	heightField := "height"
	inputType := ".routertest.v1.GetLatestBlockRequest"
	outputType := ".routertest.v1.GetLatestBlockResponse"
	fieldNum := int32(1)
	fieldType := descriptorpb.FieldDescriptorProto_TYPE_INT64
	fieldLabel := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL

	fdp := &descriptorpb.FileDescriptorProto{
		Name:    &fileName,
		Package: &pkgName,
		Syntax:  &syntax,
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: &reqName},
			{
				Name: &respName,
				Field: []*descriptorpb.FieldDescriptorProto{
					{
						Name:     &heightField,
						Number:   &fieldNum,
						Type:     &fieldType,
						Label:    &fieldLabel,
						JsonName: &heightField,
					},
				},
			},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{
			{
				Name: &svcName,
				Method: []*descriptorpb.MethodDescriptorProto{
					{
						Name:       &methodName,
						InputType:  &inputType,
						OutputType: &outputType,
					},
				},
			},
		},
	}

	fd, err := protodesc.NewFile(fdp, nil)
	if err != nil {
		panic(fmt.Sprintf("failed to create test proto file descriptor: %v", err))
	}
	if err := protoregistry.GlobalFiles.RegisterFile(fd); err != nil {
		// Already registered (e.g. multiple test binaries) — that's fine.
		if !strings.Contains(err.Error(), "already registered") {
			panic(fmt.Sprintf("failed to register test proto file descriptor: %v", err))
		}
	}
	testBlockServiceFD = fd
}

type mockResponseWriter struct {
	blockToReturn *int
}

func (mockResponseWriter) Header() http.Header {
	return http.Header{}
}

func (mockResponseWriter) Write(in []byte) (int, error) {
	return 0, nil
}

func (mrw mockResponseWriter) WriteHeader(statusCode int) {
	*mrw.blockToReturn = statusCode
}

// mockGRPCServiceDesc is the gRPC service descriptor for the test block service.
var mockGRPCServiceDesc = grpc.ServiceDesc{
	ServiceName: "routertest.v1.BlockService",
	HandlerType: (*mockBlockServiceServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "GetLatestBlock",
			Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				reqDesc := testBlockServiceFD.Messages().ByName("GetLatestBlockRequest")
				in := dynamicpb.NewMessage(reqDesc)
				if err := dec(in); err != nil {
					return nil, err
				}
				server, ok := srv.(mockBlockServiceServer)
				if !ok {
					return nil, fmt.Errorf("unexpected server type %T", srv)
				}
				return server.GetLatestBlock(ctx, in)
			},
		},
	},
	Streams: []grpc.StreamDesc{},
}

type mockBlockServiceServer interface {
	GetLatestBlock(context.Context, *dynamicpb.Message) (*dynamicpb.Message, error)
}

type mockBlockServiceImpl struct {
	serverCallback http.HandlerFunc
}

func (s mockBlockServiceImpl) GetLatestBlock(ctx context.Context, _ *dynamicpb.Message) (*dynamicpb.Message, error) {
	md, exists := metadata.FromIncomingContext(ctx)
	req := &http.Request{}
	if exists {
		headers := map[string][]string{}
		for key, val := range md {
			headers[key] = val
		}
		req = &http.Request{Header: headers}
	}
	num := 5
	respWriter := mockResponseWriter{blockToReturn: &num}
	s.serverCallback(respWriter, req)

	respDesc := testBlockServiceFD.Messages().ByName("GetLatestBlockResponse")
	resp := dynamicpb.NewMessage(respDesc)
	resp.Set(respDesc.Fields().ByName("height"), protoreflect.ValueOfInt64(int64(num)))
	return resp, nil
}

func generateCombinations(arr []string) [][]string {
	if len(arr) == 0 {
		return [][]string{{}}
	}

	first, rest := arr[0], arr[1:]
	combinationsWithoutFirst := generateCombinations(rest)
	var combinationsWithFirst [][]string

	for _, c := range combinationsWithoutFirst {
		combinationsWithFirst = append(combinationsWithFirst, append(c, first))
	}

	return append(combinationsWithoutFirst, combinationsWithFirst...)
}

func genericWebSocketHandler() http.HandlerFunc {
	upGrader := websocket.Upgrader{}

	// Create a simple websocket server that mocks the node
	return func(w http.ResponseWriter, r *http.Request) {
		conn, err := upGrader.Upgrade(w, r, nil)
		if err != nil {
			fmt.Println(err)
			panic("got error in upgrader")
		}
		defer conn.Close()

		for {
			// Read the request
			messageType, message, err := conn.ReadMessage()
			if err != nil {
				// Don't panic here, just return to close the connection gracefully
				return
			}
			fmt.Println("got ws message", string(message), messageType)
			conn.WriteMessage(messageType, message)
			fmt.Println("writing ws message", string(message), messageType)
		}
	}
}

// newMockSpec is the scaffolding the mock specs share: an enabled spec named after its index, with
// one enabled collection of the given interface and type.
func newMockSpec(index string, collectionData spectypes.CollectionData, apis ...*spectypes.Api) spectypes.Spec {
	spec := spectypes.Spec{}
	spec.Name = index
	spec.Index = index
	spec.Enabled = true
	spec.ApiCollections = []*spectypes.ApiCollection{
		{
			Enabled:        true,
			CollectionData: collectionData,
			Apis:           apis,
		},
	}
	return spec
}

// CreateMockSpec returns a minimal spectypes.Spec suitable for unit tests.
func CreateMockSpec() spectypes.Spec {
	specName := "mockspec"
	return newMockSpec(specName,
		spectypes.CollectionData{ApiInterface: "stub", Type: "GET"},
		&spectypes.Api{Name: specName + "API", ComputeUnits: 100, Enabled: true},
	)
}

// CreateMockXRPLSpec returns the part of an XRP Ledger spec a transaction submission needs: one
// JSON-RPC collection holding submit and submit_multisigned, stateful and hanging as in the
// catalog's ripple.json, beside one read (account_info). The router's bundled specs carry no XRPL
// chain, so it registers ripple.json's families itself, as loading the catalog would: XRPT takes
// the XRP family from its import of XRP.
func CreateMockXRPLSpec(index string) spectypes.Spec {
	common.RegisterChainFamilies(map[string]spectypes.Spec{
		"XRP":  {Index: "XRP"},
		"XRPT": {Index: "XRPT", Imports: []string{"XRP"}},
	})
	submission := spectypes.SpecCategory{Stateful: common.CONSISTENCY_SELECT_ALL_PROVIDERS, HangingApi: true}
	spec := newMockSpec(index,
		spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceJsonRPC, Type: http.MethodPost},
		mockSpecApi("submit", submission), mockSpecApi("submit_multisigned", submission), mockSpecApi("account_info", spectypes.SpecCategory{}),
	)
	spec.AverageBlockTime = 4000
	return spec
}

// mockSpecApi is an enabled api of the mock specs, with no block parsing.
func mockSpecApi(name string, category spectypes.SpecCategory) *spectypes.Api {
	return &spectypes.Api{
		Name:         name,
		Enabled:      true,
		ComputeUnits: 10,
		BlockParsing: spectypes.BlockParser{ParserArg: []string{""}, ParserFunc: spectypes.PARSER_FUNC_EMPTY},
		Category:     category,
	}
}

// CreateMockCosmosBroadcastSpec returns the part of a Cosmos chain's spec a transaction broadcast
// needs, on one interface. On tendermintrpc: broadcast_tx_sync and broadcast_tx_commit (stateful and
// hanging), broadcast_tx_async (stateful) and abci_query. On grpc: cosmos.tx.v1beta1.Service/
// BroadcastTx (stateful and hanging) and Simulate. The categories are the catalog's (tendermint.json,
// cosmossdk.json). The chain imports TENDERMINT, so it is a CosmosSDK chain.
func CreateMockCosmosBroadcastSpec(index, apiInterface string) spectypes.Spec {
	common.RegisterChainFamilies(map[string]spectypes.Spec{
		"TENDERMINT": {Index: "TENDERMINT"},
		index:        {Index: index, Imports: []string{"TENDERMINT"}},
	})
	write := spectypes.SpecCategory{Stateful: common.CONSISTENCY_SELECT_ALL_PROVIDERS, HangingApi: true}
	var spec spectypes.Spec
	if apiInterface == spectypes.APIInterfaceGrpc {
		spec = newMockSpec(index,
			spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceGrpc},
			mockSpecApi("cosmos.tx.v1beta1.Service/BroadcastTx", write),
			mockSpecApi("cosmos.tx.v1beta1.Service/Simulate", spectypes.SpecCategory{}),
		)
	} else {
		spec = newMockSpec(index,
			spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceTendermintRPC},
			mockSpecApi("broadcast_tx_sync", write),
			mockSpecApi("broadcast_tx_commit", write),
			mockSpecApi("broadcast_tx_async", spectypes.SpecCategory{Stateful: common.CONSISTENCY_SELECT_ALL_PROVIDERS}),
			mockSpecApi("abci_query", spectypes.SpecCategory{}),
		)
	}
	spec.AverageBlockTime = 6000
	return spec
}

// CreateMockTronSpec returns the part of a Tron spec a transaction broadcast needs: the REST POST
// collection holding /wallet/broadcasttransaction and /wallet/broadcasthex, stateful as in the
// catalog's tron.json, beside two reads (/wallet/getnowblock, /wallet/getaccount); java-tron serves
// them all as POST. The chain imports TRX, so it is a Tron chain.
func CreateMockTronSpec(index string) spectypes.Spec {
	common.RegisterChainFamilies(map[string]spectypes.Spec{
		"TRX": {Index: "TRX"},
		index: {Index: index, Imports: []string{"TRX"}},
	})
	write := spectypes.SpecCategory{Stateful: common.CONSISTENCY_SELECT_ALL_PROVIDERS}
	spec := newMockSpec(index,
		spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceRest, Type: http.MethodPost},
		mockSpecApi("/wallet/broadcasttransaction", write),
		mockSpecApi("/wallet/broadcasthex", write),
		mockSpecApi("/wallet/getnowblock", spectypes.SpecCategory{}),
		mockSpecApi("/wallet/getaccount", spectypes.SpecCategory{}),
		mockSpecApi("/wallet/getblock", spectypes.SpecCategory{}),
	)
	spec.AverageBlockTime = 3000
	return spec
}

// CreateMockStellarSpec returns the part of a Stellar RPC spec a transaction submission needs: one
// JSON-RPC collection holding sendTransaction, stateful and hanging as in the catalog's
// stellar.json, beside one read (getTransaction). The router's bundled specs carry no Stellar
// chain, so it registers stellar.json's families itself, as loading the catalog would: XLMT takes
// the Stellar family from its import of XLM.
func CreateMockStellarSpec(index string) spectypes.Spec {
	common.RegisterChainFamilies(map[string]spectypes.Spec{
		"XLM":  {Index: "XLM"},
		"XLMT": {Index: "XLMT", Imports: []string{"XLM"}},
	})
	submission := spectypes.SpecCategory{Stateful: common.CONSISTENCY_SELECT_ALL_PROVIDERS, HangingApi: true}
	spec := newMockSpec(index,
		spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceJsonRPC, Type: http.MethodPost},
		mockSpecApi("sendTransaction", submission), mockSpecApi("getTransaction", spectypes.SpecCategory{}),
	)
	spec.AverageBlockTime = 5000
	return spec
}

// generates a chain parser, a chain fetcher messages based on it
// apiInterface can either be an ApiInterface string as in spectypes.ApiInterfaceXXX or a number for an index in the apiCollections
// setMockLogLevelOnce guards the one-time global log-level set in CreateChainLibMocks (see there).
var setMockLogLevelOnce sync.Once

// UseMockLogLevel makes the one global log-level write CreateChainLibMocks does. A
// test that starts logging goroutines without the mocks calls it first, so the write
// never lands under a goroutine it left running.
func UseMockLogLevel() {
	setMockLogLevelOnce.Do(func() { utils.SetGlobalLoggingLevel("debug") })
}

func CreateChainLibMocks(
	ctx context.Context,
	specIndex string,
	apiInterface string,
	httpServerCallback http.HandlerFunc,
	wsServerCallback http.HandlerFunc,
	getToTopMostPath string,
	services []string,
) (cpar ChainParser, crout ChainRouter, cfetc chaintracker.ChainFetcher, closeServer func(), endpointRet *routersession.RPCProviderEndpoint, errRet error) {
	// The mocks log at debug. The level is process-wide, so it is set once for the whole binary.
	UseMockLogLevel()
	// Create a cancellable context for the connector to prevent leaks
	connectorCtx, cancelConnector := context.WithCancel(ctx)

	closeServer = func() {
		cancelConnector()
	}

	// Load specs from all directories so cross-directory imports (e.g. COSMOSHUB -> COSMOSSDK50) resolve.
	// The test-only specs (GRPCTEST) sit in testdata/specs/, out of the example specs a local image
	// copies (MAG-5601).
	spec, err := specutils.GetSpecFromLocalDirs([]string{
		getToTopMostPath + "specs/",
		getToTopMostPath + "testdata/specs/",
	}, specIndex)
	if err != nil {
		cancelConnector()
		return nil, nil, nil, nil, nil, err
	}
	// As the router does when it loads a catalog: a chain such as ARBITRUM takes its family from
	// its imports, and the parser reads it in SetSpec.
	catalog, err := specutils.GetAllSpecsFromLocalDir(getToTopMostPath + "specs/")
	if err != nil {
		cancelConnector()
		return nil, nil, nil, nil, nil, err
	}
	testSpecs, err := specutils.GetAllSpecsFromLocalDir(getToTopMostPath + "testdata/specs/")
	if err != nil {
		cancelConnector()
		return nil, nil, nil, nil, nil, err
	}
	for index, testSpec := range testSpecs {
		catalog[index] = testSpec
	}
	common.RegisterChainFamilies(catalog)
	common.RegisterEVMJSONRPCChain(spec)
	index, err := strconv.Atoi(apiInterface)
	if err == nil && index < len(spec.ApiCollections) {
		apiInterface = spec.ApiCollections[index].CollectionData.ApiInterface
	}
	chainParser, err := NewChainParser(apiInterface)
	if err != nil {
		cancelConnector()
		return nil, nil, nil, nil, nil, err
	}
	var chainRouter ChainRouter
	chainParser.SetSpec(spec)
	endpoint := &routersession.RPCProviderEndpoint{
		NetworkAddress: routersession.NetworkAddressData{},
		ChainID:        specIndex,
		ApiInterface:   apiInterface,
		NodeUrls:       []common.NodeUrl{},
	}
	addons, extensions, err := chainParser.SeparateAddonsExtensions(context.Background(), services)
	if err != nil {
		cancelConnector()
		return nil, nil, nil, nil, nil, err
	}

	if httpServerCallback == nil {
		httpServerCallback = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	}

	if wsServerCallback == nil {
		wsServerCallback = genericWebSocketHandler()
	}

	if apiInterface == spectypes.APIInterfaceGrpc {
		// Start a new gRPC server using the buffered connection
		grpcServer := grpc.NewServer()
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			cancelConnector()
			return nil, nil, nil, closeServer, nil, err
		}
		endpoint.NodeUrls = append(endpoint.NodeUrls, common.NodeUrl{Url: lis.Addr().String(), Addons: addons})
		allCombinations := generateCombinations(extensions)
		for _, extensionsList := range allCombinations {
			endpoint.NodeUrls = append(endpoint.NodeUrls, common.NodeUrl{Url: lis.Addr().String(), Addons: append(addons, extensionsList...)})
		}
		go func() {
			service := mockBlockServiceImpl{serverCallback: httpServerCallback}
			grpcServer.RegisterService(&mockGRPCServiceDesc, service)
			reflection.Register(grpcServer)
			// Serve requests on the buffered connection
			if err := grpcServer.Serve(lis); err != nil {
				return
			}
		}()
		time.Sleep(10 * time.Millisecond)
		chainRouter, err = GetChainRouter(connectorCtx, 1, endpoint, chainParser)
		if err != nil {
			grpcServer.Stop()
			cancelConnector()
			return nil, nil, nil, closeServer, nil, err
		}
		closeServer = func() {
			grpcServer.Stop()
			cancelConnector()
		}
	} else {
		var mockWebSocketServer *httptest.Server
		var wsUrl string
		mockWebSocketServer = httptest.NewServer(wsServerCallback)
		wsUrl = "ws" + strings.TrimPrefix(mockWebSocketServer.URL, "http")
		mockHttpServer := httptest.NewServer(httpServerCallback)
		closeServer = func() {
			mockHttpServer.Close()
			mockWebSocketServer.Close()
			cancelConnector()
		}
		endpoint.NodeUrls = append(endpoint.NodeUrls, common.NodeUrl{Url: mockHttpServer.URL, Addons: addons})
		// Only add WebSocket URLs for API interfaces that support WebSocket (JsonRPC and TendermintRPC)
		// REST API only supports HTTP/HTTPS, not WebSocket
		supportsWebSocket := apiInterface == spectypes.APIInterfaceJsonRPC || apiInterface == spectypes.APIInterfaceTendermintRPC
		if len(extensions) > 0 {
			endpoint.NodeUrls = append(endpoint.NodeUrls, common.NodeUrl{Url: mockHttpServer.URL, Addons: extensions})
			if supportsWebSocket {
				endpoint.NodeUrls = append(endpoint.NodeUrls, common.NodeUrl{Url: wsUrl, Addons: extensions})
			}
		}
		if supportsWebSocket {
			endpoint.NodeUrls = append(endpoint.NodeUrls, common.NodeUrl{Url: wsUrl, Addons: nil})
		}
		chainRouter, err = GetChainRouter(connectorCtx, 1, endpoint, chainParser)
		if err != nil {
			mockHttpServer.Close()
			mockWebSocketServer.Close()
			cancelConnector()
			return nil, nil, nil, closeServer, nil, err
		}
	}
	chainFetcher := NewChainFetcher(ctx, &ChainFetcherOptions{ChainRouter: chainRouter, ChainParser: chainParser, Endpoint: endpoint})
	return chainParser, chainRouter, chainFetcher, closeServer, endpoint, err
}
