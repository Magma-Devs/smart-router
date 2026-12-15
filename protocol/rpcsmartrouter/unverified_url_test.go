package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/reflection"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/emptypb"
)

// relayBody sends one JSON-RPC body through the listener, as a client would.
func relayBody(t *testing.T, server *RPCSmartRouterServer, body string) *http.Response {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+server.GetListeningAddress()+"/", strings.NewReader(body))
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	_, err = io.Copy(io.Discard, response.Body)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, http.StatusOK, response.StatusCode)
	return response
}

// A url verification could not run a check on, for want of a method definition no provider of the
// chain has given, is held out of rotation (MAG-5134). It still serves, as a route's last url, and
// its reply is never cached: nothing proves it serves the chain, and a cached reply would answer
// other callers. The operator reset (/debug/reset-all, /debug/reset-endpoint-health) runs no check,
// so the url stays held, and its reply is still never cached. The control is the same url in
// rotation, whose reply is cached.
func TestUnverifiedURL_ServesAsTheLastURLAndIsNeverCached(t *testing.T) {
	for _, tc := range []struct {
		name       string
		hold       bool
		reset      bool
		wantCached bool
	}{
		{"held: served as the route's last url, never cached", true, false, false},
		{"held, then the operator reset: still held, never cached", true, true, false},
		{"control: in rotation, cached", false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u := newFakeUpstreams(t)
			cache := &recordingCacheBackend{}
			router, server := bootEndpointRouter(t, "ETH1", "jsonrpc", "../../specs/ethereum.json", []*routersession.RPCStaticProviderEndpoint{{
				Name: "primary-1", ChainID: "ETH1", ApiInterface: "jsonrpc",
				NodeUrls: []common.NodeUrl{{Url: u.httpURL("/primary/" + upArchive)}},
			}}, nil, cache)
			endpoints := server.sessionManager.GetAllDirectRPCEndpoints()
			require.Len(t, endpoints, 1)
			if tc.hold {
				endpoints[0].Endpoint.AddStateReason(routersession.EndpointDisableVerificationInconclusive, time.Now(), 0)
				require.False(t, endpoints[0].Endpoint.IsUsable(), "held out of rotation")
				require.Equal(t, 1, server.sessionManager.URLLendRank(endpoints[0].Endpoint.NetworkAddress), "lent only on the last chance")
			}
			if tc.reset {
				router.mu.Lock()
				resetEndpointHealthLocked(router)
				router.mu.Unlock()
				requireHeld(t, server, endpoints[0].Endpoint)
			}

			block := int64(upLatest - 10)
			body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0x%x",false]}`, block)
			// The boot's own relays write too, so only an entry for this request's block counts.
			written := func() bool {
				for _, set := range cache.recorded() {
					if set.RequestedBlock == block {
						return true
					}
				}
				return false
			}
			if tc.wantCached {
				// The tip the router reads at boot settles what a block below it is; until it is
				// known nothing is written, so ask again until it is.
				require.Eventually(t, func() bool {
					response := relayBody(t, server, body)
					require.Equal(t, "primary-1", response.Header.Get(common.PROVIDER_ADDRESS_HEADER_NAME))
					return written()
				}, 10*time.Second, 200*time.Millisecond, "an answer from a url in rotation is cached")
				return
			}
			for range 5 {
				response := relayBody(t, server, body)
				require.Equal(t, "primary-1", response.Header.Get(common.PROVIDER_ADDRESS_HEADER_NAME), "the route's last url serves")
				time.Sleep(200 * time.Millisecond)
			}
			require.Never(t, written, capTestNoWriteWindow, 20*time.Millisecond, "an answer from an unverified url is never cached")
		})
	}
}

// A cross-validated request never takes the last chance (MAG-2785), so it is never lent a url held
// out of rotation (MAG-5134), and its winner, which SendParsedRelay writes once after the quorum, never
// carries a held url's reply. With one of the two urls held, the request is refused for capacity and
// nothing is cached; the control, both urls in rotation, agrees and its winner is cached. The write
// skips a held url's winner all the same (writesCrossValidationWinner), should selection change.
func TestUnverifiedURL_ACrossValidatedRequestIsNeverLentAHeldURL(t *testing.T) {
	crossValidated := map[string]string{
		common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS:    "2",
		common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "2",
	}
	for _, tc := range []struct {
		name string
		hold bool
	}{
		{"one url held: refused for capacity, nothing cached", true},
		{"control: in rotation, the winner is cached", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			primaryCache, _ := startCacheServerForTest(t)
			cache := &writeRecordingCache{CacheBackend: primaryCache}
			u := newFakeUpstreams(t)
			primary := func(name string) *routersession.RPCStaticProviderEndpoint {
				return &routersession.RPCStaticProviderEndpoint{
					Name: name, ChainID: "ETH1", ApiInterface: "jsonrpc",
					NodeUrls: []common.NodeUrl{{Url: u.httpURL("/" + name + "/" + upArchive)}},
				}
			}
			server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{primary("primary-1"), primary("primary-2")}, nil, cache)
			held := "/primary-2/"
			if tc.hold {
				for _, endpoint := range server.sessionManager.GetAllDirectRPCEndpoints() {
					if endpoint.ProviderAddress == "primary-2" {
						endpoint.Endpoint.AddStateReason(routersession.EndpointDisableVerificationInconclusive, time.Now(), 0)
					}
				}
			}
			before := getCodeHits(u, held+upArchive)

			response := relayGetCodeAnyStatus(t, server, "latest", crossValidated)
			if tc.hold {
				// Cross-validation that cannot be staffed is the router's 503 NO_PROVIDERS (MAG-5247, as REST
				// since MAG-5255); the relay's own result carries 500.
				require.Equal(t, http.StatusServiceUnavailable, response.StatusCode)
				require.Equal(t, common.CrossValidationReasonInsufficientCapacity, response.Header.Get(common.CROSS_VALIDATION_FAILURE_REASON_HEADER))
				require.Equal(t, before, getCodeHits(u, held+upArchive), "the held url was not asked")
				assert.Never(t, func() bool { return cache.emptyCodeWrites() > 0 }, capTestNoWriteWindow, 20*time.Millisecond, "nothing is cached")
				return
			}
			require.Equal(t, http.StatusOK, response.StatusCode)
			require.Equal(t, "primary-1,primary-2", response.Header.Get(common.CROSS_VALIDATION_AGREEING_PROVIDERS_HEADER))
			require.Eventually(t, func() bool { return cache.emptyCodeWrites() == 1 }, 3*time.Second, 20*time.Millisecond,
				"the winner is written to the cache")
		})
	}
}

// relayGetCodeAnyStatus is relayGetCodeWithHeaders for a request that may fail: it returns the
// response whatever its status.
func relayGetCodeAnyStatus(t *testing.T, server *RPCSmartRouterServer, block string, headers map[string]string) *http.Response {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"eth_getCode","params":["0x1111111111111111111111111111111111111111",%q]}`, block)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+server.GetListeningAddress()+"/", strings.NewReader(body))
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/json")
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	_, err = io.Copy(io.Discard, response.Body)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	return response
}

// The cross-validation write skips a winner a held url gave (MAG-5134): it reads the result's own
// flag, which the relay set from the endpoint it went to.
func TestWritesCrossValidationWinner(t *testing.T) {
	reply := &pairingtypes.RelayReply{Data: []byte(`{"result":"0x"}`)}
	require.True(t, writesCrossValidationWinner(relaycore.CrossValidation, &common.RelayResult{Reply: reply}))
	require.False(t, writesCrossValidationWinner(relaycore.CrossValidation, &common.RelayResult{Reply: reply, FromUnverifiedURL: true}), "a held url's winner")
	require.False(t, writesCrossValidationWinner(relaycore.Stateless, &common.RelayResult{Reply: reply}), "not cross-validated: the relay wrote it")
	require.False(t, writesCrossValidationWinner(relaycore.CrossValidation, &common.RelayResult{}), "no reply")
	require.False(t, writesCrossValidationWinner(relaycore.CrossValidation, nil))
}

// heldSpecFile writes GRPCTEST's spec under the index GRPCHELD, with one check that calls a gRPC
// method, and returns its path. A node that serves no reflection gives no definition of the method.
func heldSpecFile(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile("../../testdata/specs/grpctest.json")
	require.NoError(t, err)
	var file struct {
		Proposal struct {
			Specs []map[string]any `json:"specs"`
		} `json:"proposal"`
	}
	require.NoError(t, json.Unmarshal(raw, &file))
	require.Len(t, file.Proposal.Specs, 1)
	spec := file.Proposal.Specs[0]
	spec["index"] = "GRPCHELD"
	collections, ok := spec["api_collections"].([]any)
	require.True(t, ok)
	collection, ok := collections[0].(map[string]any)
	require.True(t, ok)
	collection["verifications"] = []any{map[string]any{
		"name": "chain-id",
		"parse_directive": map[string]any{
			"function_template": "", "function_tag": "VERIFICATION", "api_name": "routertest.v1.BlockService/GetLatestBlock",
			"result_parsing": map[string]any{"parser_arg": []any{"0", "chain"}, "parser_func": "PARSE_CANONICAL"},
		},
		"values": []any{map[string]any{"expected_value": "held-1"}},
	}}
	out, err := json.Marshal(file)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "grpcheld.json")
	require.NoError(t, os.WriteFile(path, out, 0o600))
	return path
}

// heldCheckMethod is the method heldSpecFile's chain-id check calls.
const heldCheckMethod = "routertest.v1.BlockService/GetLatestBlock"

// heldCheckMarker is the body of a client's request in the tests below, so a node can tell it from
// the router's own requests (the chain tracker's).
var heldCheckMarker = []byte{0x08, 0x2a}

// startChainNode starts a node of heldSpecFile's chain, dialed as a grpc:// url. Every method of the
// chain answers with an empty reply, and clientCalls counts the requests whose body is
// heldCheckMarker. With describesOtherServices false the node serves no reflection, so it gives no
// definition of anything. With it true its reflection describes reflectedFile's services, and fails
// a lookup of the chain's block service (UNAVAILABLE), so the check that calls it cannot run while
// the node's other services are described.
func startChainNode(t *testing.T, describesOtherServices bool) (nodeURL common.NodeUrl, clientCalls *atomic.Int32) {
	t.Helper()
	clientCalls = &atomic.Int32{}
	answer := func(_ any, stream grpc.ServerStream) error {
		if method, _ := grpc.MethodFromServerStream(stream); strings.HasPrefix(method, "/grpc.reflection.") {
			return status.Error(codes.Unimplemented, "this node serves no reflection")
		}
		request := &emptypb.Empty{}
		if err := stream.RecvMsg(request); err != nil {
			return err
		}
		if bytes.Equal(request.ProtoReflect().GetUnknown(), heldCheckMarker) {
			clientCalls.Add(1)
		}
		return stream.SendMsg(&emptypb.Empty{})
	}
	options := []grpc.ServerOption{grpc.UnknownServiceHandler(answer)}
	if describesOtherServices {
		options = append(options, grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
			if info.FullMethod != reflectionv1.ServerReflection_ServerReflectionInfo_FullMethodName {
				return next(srv, ss)
			}
			return next(srv, blockServiceLookupUnavailable{ServerStream: ss})
		}))
	}
	server := grpc.NewServer(options...)
	if describesOtherServices {
		file := reflectedFile()
		server.RegisterService(&grpc.ServiceDesc{
			ServiceName: "routertest.reflected.v1.Query",
			HandlerType: (*any)(nil),
			Methods: []grpc.MethodDesc{{MethodName: "Get", Handler: func(_ any, _ context.Context, decode func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				request := dynamicpb.NewMessage(file.Messages().ByName("Request"))
				if err := decode(request); err != nil {
					return nil, err
				}
				return dynamicpb.NewMessage(file.Messages().ByName("Reply")), nil
			}}},
			Metadata: file.Path(),
		}, struct{}{})
		reflectionv1.RegisterServerReflectionServer(server, reflection.NewServerV1(reflection.ServerOptions{Services: server}))
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return common.NodeUrl{Url: "grpc://" + listener.Addr().String(), GrpcConfig: common.GrpcConfig{AllowInsecure: true}}, clientCalls
}

// blockServiceLookupUnavailable is a reflection stream that ends with UNAVAILABLE when it is asked
// for the chain's block service. (A lookup refused for rate is a rate limit, which holds nothing.)
type blockServiceLookupUnavailable struct{ grpc.ServerStream }

func (s blockServiceLookupUnavailable) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	if request, isRequest := m.(*reflectionv1.ServerReflectionRequest); isRequest && request.GetFileContainingSymbol() == "routertest.v1.BlockService" {
		return status.Error(codes.Unavailable, "reflection is down")
	}
	return nil
}

// callHeldCheckMethod sends a client's request for the chain's block through the router's gRPC
// listener, as its wire bytes.
func callHeldCheckMethod(t *testing.T, server *RPCSmartRouterServer) error {
	t.Helper()
	client, err := grpc.NewClient(server.GetListeningAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDefaultCallOptions(grpc.ForceCodec(rawBytesCodec{})))
	require.NoError(t, err)
	defer func() { _ = client.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	body, reply := heldCheckMarker, []byte(nil)
	return client.Invoke(ctx, "/"+heldCheckMethod, &body, &reply)
}

// startOtherChainNode starts a node of another chain, dialed as a grpc:// url: it serves
// reflectedFile's services, and its reflection describes only those, so it answers NotFound for the
// chain's block service. (grpc-go's default reflection would describe every file this test binary
// registers, the chain's own among them.) calls counts the requests its methods received.
func startOtherChainNode(t *testing.T) (nodeURL common.NodeUrl, calls *atomic.Int32) {
	t.Helper()
	file := reflectedFile()
	files := new(protoregistry.Files)
	require.NoError(t, files.RegisterFile(file))
	calls = &atomic.Int32{}
	server := grpc.NewServer()
	server.RegisterService(&grpc.ServiceDesc{
		ServiceName: "routertest.reflected.v1.Query",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{MethodName: "Get", Handler: func(_ any, _ context.Context, decode func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
			calls.Add(1)
			request := dynamicpb.NewMessage(file.Messages().ByName("Request"))
			if err := decode(request); err != nil {
				return nil, err
			}
			return dynamicpb.NewMessage(file.Messages().ByName("Reply")), nil
		}}},
		Metadata: file.Path(),
	}, struct{}{})
	reflectionv1.RegisterServerReflectionServer(server, reflection.NewServerV1(reflection.ServerOptions{
		Services: server, DescriptorResolver: files, ExtensionResolver: new(protoregistry.Types),
	}))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return common.NodeUrl{Url: "grpc://" + listener.Addr().String(), GrpcConfig: common.GrpcConfig{AllowInsecure: true}}, calls
}

// requireHeld asserts that endpoint is admitted but held out of rotation (MAG-5134): built with the
// verification-inconclusive state reason, not switched off, and lent only on a route's last chance.
func requireHeld(t *testing.T, server *RPCSmartRouterServer, endpoint *routersession.Endpoint) {
	t.Helper()
	_, held := endpoint.StateReason(routersession.EndpointDisableVerificationInconclusive)
	require.True(t, held, "%s is held out of rotation", endpoint.NetworkAddress)
	require.True(t, endpoint.IsEnabled(), "%s is not switched off", endpoint.NetworkAddress)
	require.False(t, endpoint.IsUsable(), "%s is out of rotation", endpoint.NetworkAddress)
	require.Equal(t, 1, server.sessionManager.URLLendRank(endpoint.NetworkAddress), "%s is lent only on the last chance", endpoint.NetworkAddress)
}

// When no provider of a chain gives a definition of the method a check calls, the check cannot run
// and the url is held out of rotation (MAG-5134): admitted, not refused, its endpoint built with the
// verification-inconclusive state reason, so it is lent only on a route's last chance. With nothing
// else in rotation, a held url serves the route.
func TestBoot_AURLWhoseCheckCannotRunIsHeldOutOfRotation(t *testing.T) {
	first, firstCalls := startChainNode(t, false)
	second, secondCalls := startChainNode(t, false)
	server := bootEndpoint(t, "GRPCHELD", "grpc", heldSpecFile(t), []*routersession.RPCStaticProviderEndpoint{
		{Name: "primary-1", ChainID: "GRPCHELD", ApiInterface: "grpc", NodeUrls: []common.NodeUrl{first}},
		{Name: "primary-2", ChainID: "GRPCHELD", ApiInterface: "grpc", NodeUrls: []common.NodeUrl{second}},
	}, nil, nil)

	endpoints := server.sessionManager.GetAllDirectRPCEndpoints()
	require.Len(t, endpoints, 2, "both urls are admitted: the check decided nothing")
	for _, ep := range endpoints {
		requireHeld(t, server, ep.Endpoint)
	}
	require.NoError(t, callHeldCheckMethod(t, server), "a held url serves the route when nothing else is in rotation")
	require.Equal(t, int32(1), firstCalls.Load()+secondCalls.Load(), "one held url answered the request")
}

// lockedLog collects log lines written from many goroutines at once.
type lockedLog struct {
	mu    sync.Mutex
	lines []string
}

func (l *lockedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, string(p))
	return len(p), nil
}

func (l *lockedLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.lines...)
}

// A url held for a check that could not run is "unknown, not down" (MAG-5134, rule 13): its tracker's
// polls and the resolver's lookups fail for as long as it is held, and none of that is an error line.
// The hold is logged once, when the endpoint is built.
func TestBoot_AHeldURLLogsNoErrorWhileHeld(t *testing.T) {
	first, _ := startChainNode(t, false)
	second, _ := startChainNode(t, false)
	captured := &lockedLog{}
	// The lookups' failures are logged at debug, and the level is process-wide: another test of this
	// binary (a command's --log-level) can leave it at info. So it is set here for the capture.
	utils.SetGlobalLoggingLevel("trace")
	t.Cleanup(func() { utils.SetGlobalLoggingLevel("debug") }) // utils' package default
	t.Cleanup(utils.SetStdLogger(zerolog.New(captured).Level(zerolog.TraceLevel)))
	server := bootEndpoint(t, "GRPCHELD", "grpc", heldSpecFile(t), []*routersession.RPCStaticProviderEndpoint{
		{Name: "primary-1", ChainID: "GRPCHELD", ApiInterface: "grpc", NodeUrls: []common.NodeUrl{first}},
		{Name: "primary-2", ChainID: "GRPCHELD", ApiInterface: "grpc", NodeUrls: []common.NodeUrl{second}},
	}, nil, nil)
	for _, ep := range server.sessionManager.GetAllDirectRPCEndpoints() {
		requireHeld(t, server, ep.Endpoint)
	}

	// Each tracker polls every flat interval (3 s on this spec) while it tries to start, and each
	// poll fails for want of a definition.
	time.Sleep(8 * time.Second)

	looked, errorLines := false, []string{}
	for _, line := range captured.snapshot() {
		if strings.Contains(line, "failed to find service descriptor") {
			looked = true
		}
		if strings.Contains(line, `"level":"error"`) {
			errorLines = append(errorLines, line)
		}
	}
	require.True(t, looked, "the held urls' lookups failed while the log was read")
	require.Empty(t, errorLines, "no error line while the urls are held")
}

// A node whose reflection answers that it does not describe the method a check calls is refused, as
// a node of another chain is (MAG-5134): only a check that could not run holds a url. A held url's
// connection adds none of its node's definitions to the chain's store, so a node verification has
// not settled on cannot give the chain's other providers a definition.
func TestBoot_ANodeWhoseReflectionLacksTheChainsServiceIsRefused(t *testing.T) {
	otherChain, otherChainCalls := startOtherChainNode(t)
	held, heldCalls := startChainNode(t, true)
	server := bootEndpoint(t, "GRPCHELD", "grpc", heldSpecFile(t), []*routersession.RPCStaticProviderEndpoint{
		{Name: "other-chain", ChainID: "GRPCHELD", ApiInterface: "grpc", NodeUrls: []common.NodeUrl{otherChain}},
		{Name: "held", ChainID: "GRPCHELD", ApiInterface: "grpc", NodeUrls: []common.NodeUrl{held}},
	}, nil, nil)

	endpoints := server.sessionManager.GetAllDirectRPCEndpoints()
	require.Len(t, endpoints, 1, "the node of another chain is refused")
	require.Equal(t, held.Url, endpoints[0].Endpoint.NetworkAddress)
	requireHeld(t, server, endpoints[0].Endpoint)

	connection, isGRPC := endpoints[0].Endpoint.DirectConnections[0].(*routersession.GRPCDirectRPCConnection)
	require.True(t, isGRPC)
	require.Eventually(t, func() bool { return connection.GetCachedMethodDescriptor(reflectedReadMethod) != nil },
		5*time.Second, 20*time.Millisecond, "the held url's warm-up read its node's services")
	_, shared := chainlib.GrpcChainDescriptors(server.chainParser).For(held.GrpcConfig).Method("routertest.reflected.v1.Query", "Get")
	require.False(t, shared, "a held url adds nothing to the chain's store")

	require.NoError(t, callHeldCheckMethod(t, server))
	require.Equal(t, int32(1), heldCalls.Load(), "the held url served the request")
	require.Zero(t, otherChainCalls.Load(), "the refused node was sent nothing")
}
