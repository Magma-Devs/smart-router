package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jhump/protoreflect/desc"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// heightCheckSpecFile writes GRPCTEST's spec under the index GRPCHELD, with one check that calls the
// chain's block method and reads the height its node answers, blockNodeHeight. A node that gives
// no definition of the method cannot run it.
func heightCheckSpecFile(t *testing.T) string {
	t.Helper()
	return blockCheckSpecFile(t, "GRPCHELD", map[string]any{"expected_value": "7"}, nil)
}

// archiveCheckSpecFile is heightCheckSpecFile's chain under the index GRPCADDON, with an archive
// extension and the height check on archive only: a non-mandatory add-on check, the spec setting no
// severity, as every bundled spec does.
func archiveCheckSpecFile(t *testing.T) string {
	t.Helper()
	return blockCheckSpecFile(t, "GRPCADDON", map[string]any{"extension": "archive", "expected_value": "7"},
		[]any{map[string]any{"name": "archive", "cu_multiplier": 1, "rule": map[string]any{"block": 100}}})
}

// blockCheckSpecFile writes GRPCTEST's spec under index, with one check that calls the chain's block
// method and reads the height its node answers against value, and the collection's extensions.
func blockCheckSpecFile(t *testing.T, index string, value map[string]any, extensions []any) string {
	t.Helper()
	raw, err := os.ReadFile("../../testdata/specs/grpctest.json")
	require.NoError(t, err)
	var file struct {
		Proposal struct {
			Specs []map[string]any `json:"specs"`
		} `json:"proposal"`
	}
	require.NoError(t, json.Unmarshal(raw, &file))
	spec := file.Proposal.Specs[0]
	spec["index"] = index
	collection, ok := spec["api_collections"].([]any)[0].(map[string]any)
	require.True(t, ok)
	collection["verifications"] = []any{map[string]any{
		"name": "height",
		"parse_directive": map[string]any{
			"function_template": "", "function_tag": "VERIFICATION", "api_name": heldCheckMethod,
			"result_parsing": map[string]any{"parser_arg": []any{"0", "height"}, "parser_func": "PARSE_CANONICAL"},
		},
		"values": []any{value},
	}}
	if extensions != nil {
		collection["extensions"] = extensions
	}
	out, err := json.Marshal(file)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), strings.ToLower(index)+".json")
	require.NoError(t, os.WriteFile(path, out, 0o600))
	return path
}

// blockNodeHeight is the height every block node answers with.
const blockNodeHeight = 7

// blockFile is the chain's block service, as this test binary registers it.
func blockFile(t *testing.T) protoreflect.FileDescriptor {
	t.Helper()
	descriptor, err := protoregistry.GlobalFiles.FindDescriptorByName("routertest.v1.BlockService")
	require.NoError(t, err, "chainlib registers the test chain's block service")
	return descriptor.ParentFile()
}

// startBlockNode starts a node of heightCheckSpecFile's chain, dialed as a grpc:// url with config:
// its block method answers blockNodeHeight. With reflects, its reflection describes the method;
// without, it serves no reflection, and gives no definition of anything.
func startBlockNode(t *testing.T, reflects bool, config common.GrpcConfig) common.NodeUrl {
	t.Helper()
	url, _ := startBlockNodeServer(t, reflects, config, nil)
	return url
}

// startBlockNodeServer is startBlockNode that also returns the node's server, so a test can stop it
// and take the node down. With fail set, the block method answers every request with fail.
func startBlockNodeServer(t *testing.T, reflects bool, config common.GrpcConfig, fail error) (common.NodeUrl, *grpc.Server) {
	t.Helper()
	file := blockFile(t)
	reply := file.Messages().ByName("GetLatestBlockResponse")
	answer := func(decode func(any) error) (any, error) {
		if err := decode(dynamicpb.NewMessage(file.Messages().ByName("GetLatestBlockRequest"))); err != nil {
			return nil, err
		}
		if fail != nil {
			return nil, fail
		}
		message := dynamicpb.NewMessage(reply)
		message.Set(reply.Fields().ByName("height"), protoreflect.ValueOfInt64(blockNodeHeight))
		return message, nil
	}
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		if method, _ := grpc.MethodFromServerStream(stream); strings.HasPrefix(method, "/grpc.reflection.") {
			return status.Error(codes.Unimplemented, "this node serves no reflection")
		}
		message, err := answer(stream.RecvMsg)
		if err != nil {
			return err
		}
		return stream.SendMsg(message)
	}))
	server.RegisterService(&grpc.ServiceDesc{
		ServiceName: "routertest.v1.BlockService",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{MethodName: "GetLatestBlock", Handler: func(_ any, _ context.Context, decode func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
			return answer(decode)
		}}},
		Metadata: file.Path(),
	}, struct{}{})
	if reflects {
		reflection.Register(server)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	config.AllowInsecure = true
	return common.NodeUrl{Url: "grpc://" + listener.Addr().String(), GrpcConfig: config}, server
}

// protosetWithout writes a descriptor set that describes reflectedFile's services and not the
// chain's block service, and returns its path.
func protosetWithout(t *testing.T) string {
	t.Helper()
	set := &descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{protodesc.ToFileDescriptorProto(reflectedFile())}}
	raw, err := proto.Marshal(set)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "other.protoset")
	require.NoError(t, os.WriteFile(path, raw, 0o600))
	return path
}

// heldEndpoint is whether the endpoint server holds at url is held for verification, and whether it
// holds one at all.
func heldEndpoint(server *RPCSmartRouterServer, url string) (held, found bool) {
	for _, ep := range server.sessionManager.GetAllDirectRPCEndpoints() {
		if ep.Endpoint.NetworkAddress == url {
			return unverifiedURL(ep.Endpoint), true
		}
	}
	return false, false
}

// A url verification held at boot, for want of a definition of the method its check calls, is
// verified again as soon as a url that resolves definitions the same way gives the chain one
// (MAG-5134). Boot verifies before any connection exists, so the url is held even when a sibling's
// node reflects, and its held check's own retry is VerificationRetryDelay (30 s) away; the
// reflecting node's definition reaches the chain's store once its connection looks the method up.
// A url that reads a protoset lacking the method resolves definitions another way: what the
// reflecting node gave is never read for it, and it stays held.
func TestBoot_AHeldURLIsVerifiedAgainOnceASiblingGivesTheDefinition(t *testing.T) {
	settle, settleMax := heldVerifySettle, heldVerifySettleMax
	heldVerifySettle, heldVerifySettleMax = 50*time.Millisecond, 500*time.Millisecond
	t.Cleanup(func() { heldVerifySettle, heldVerifySettleMax = settle, settleMax })
	require.Equal(t, defaultVerificationRetryDelay, VerificationRetryDelay, "setup: a held check's own retry is half a minute away")

	reflecting := startBlockNode(t, true, common.GrpcConfig{})
	silent := startBlockNode(t, false, common.GrpcConfig{})
	protoset := startBlockNode(t, false, common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceFile, DescriptorSetPath: protosetWithout(t)})
	server := bootEndpoint(t, "GRPCHELD", "grpc", heightCheckSpecFile(t), []*routersession.RPCStaticProviderEndpoint{
		{Name: "reflecting", ChainID: "GRPCHELD", ApiInterface: "grpc", NodeUrls: []common.NodeUrl{reflecting}},
		{Name: "silent", ChainID: "GRPCHELD", ApiInterface: "grpc", NodeUrls: []common.NodeUrl{silent}},
		{Name: "protoset", ChainID: "GRPCHELD", ApiInterface: "grpc", NodeUrls: []common.NodeUrl{protoset}},
	}, nil, nil)

	held, found := heldEndpoint(server, reflecting.Url)
	require.True(t, found)
	require.False(t, held, "the reflecting node's check ran and passed")

	require.Eventually(t, func() bool {
		held, found := heldEndpoint(server, silent.Url)
		return found && !held
	}, 10*time.Second, 50*time.Millisecond, "the silent node is verified again with the reflecting node's definition, not 30 s later")

	held, found = heldEndpoint(server, protoset.Url)
	require.True(t, found)
	require.True(t, held, "a url reading a protoset never reads what a reflecting node gave")
	require.NotNil(t, connectionAt(t, server, silent.Url).GetCachedMethodDescriptor(heldCheckMethod),
		"the silent node's connection reads the reflecting node's definition")
	require.Nil(t, connectionAt(t, server, protoset.Url).GetCachedMethodDescriptor(heldCheckMethod),
		"the protoset url's connection does not")
}

// A gRPC url held at boot, for want of a definition of the method its check calls (MAG-5134) or for a
// check its node answered with a status that decided nothing (MAG-6424), stays held when its node is
// down at a full re-verification pass. The pass cannot dial the url. That is a transport failure, which
// decided nothing about the node (Q156), so the url keeps its state, as a url in rotation keeps its own
// (TestReverification_AGRPCUrlThatCannotBeDialedKeepsItsState). Before MAG-6424, the url grace put it
// into rotation although it could not be dialed.
func TestReverifyChain_AHeldGRPCUrlWhoseNodeIsDownStaysHeld(t *testing.T) {
	for _, tc := range []struct {
		name     string
		reflects bool
		protoset bool
		fail     error
	}{
		{name: "held for want of a method definition", protoset: true},
		{name: "held for a check that decided nothing", reflects: true, fail: status.Error(codes.Internal, "the node failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Before the boot: the deadlines are restored only after the router's context is
			// cancelled, so a retry the router runs in the background never reads them mid-write.
			shortenVerifyDeadlines(t, 3*time.Second)
			config := common.GrpcConfig{}
			if tc.protoset {
				config = common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceFile, DescriptorSetPath: protosetWithout(t)}
			}
			serving := startBlockNode(t, true, common.GrpcConfig{})
			held, node := startBlockNodeServer(t, tc.reflects, config, tc.fail)
			rpsr, server := bootEndpointRouter(t, "GRPCHELD", "grpc", heightCheckSpecFile(t), []*routersession.RPCStaticProviderEndpoint{
				{Name: "P", ChainID: "GRPCHELD", ApiInterface: "grpc", NodeUrls: []common.NodeUrl{serving, held}},
			}, nil, nil)
			isHeld, found := heldEndpoint(server, held.Url)
			require.True(t, found && isHeld, "setup: held at boot")
			// The router leaves its connections open when its context ends. This one would go on
			// redialing the stopped node after the test, and a goleak check in a later test
			// (TestWaitForPairingLongWait) reports the redials. So it is closed when the test ends.
			t.Cleanup(func() { _ = connectionAt(t, server, held.Url).Close() })

			node.Stop()
			rpsr.reverifyChain(t.Context(), (&routersession.RPCEndpoint{ChainID: "GRPCHELD", ApiInterface: "grpc"}).Key())
			isHeld, found = heldEndpoint(server, held.Url)
			require.True(t, found, "a pass that could not dial the url decided nothing: it is not refused")
			require.True(t, isHeld, "still held: a route's last url, not in rotation")
			isHeld, found = heldEndpoint(server, serving.Url)
			require.True(t, found && !isHeld, "the url that passed stays in rotation")
		})
	}
}

// An add-on check that cannot run for want of a method definition costs that add-on alone (MAG-5134):
// the url keeps its base traffic in rotation, and its archive service is refused until a pass runs
// the check. That pass comes as soon as a url that resolves definitions the same way gives the chain
// one, not a retry delay later, and the url serves archive again. A url that reads a protoset lacking
// the method never reads what a reflecting node gave: its archive stays refused, its base traffic
// stays in rotation.
func TestBoot_AnAddOnRefusedForWantOfADefinitionComesBackOnceASiblingGivesIt(t *testing.T) {
	settle, settleMax := heldVerifySettle, heldVerifySettleMax
	heldVerifySettle, heldVerifySettleMax = 50*time.Millisecond, 500*time.Millisecond
	t.Cleanup(func() { heldVerifySettle, heldVerifySettleMax = settle, settleMax })
	require.Equal(t, defaultVerificationRetryDelay, VerificationRetryDelay, "setup: the check's own retry is half a minute away")

	archiveNode := func(reflects bool, config common.GrpcConfig) common.NodeUrl {
		url := startBlockNode(t, reflects, config)
		url.Addons = []string{"archive"}
		return url
	}
	reflecting := archiveNode(true, common.GrpcConfig{})
	silent := archiveNode(false, common.GrpcConfig{})
	protoset := archiveNode(false, common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceFile, DescriptorSetPath: protosetWithout(t)})
	router, server := bootEndpointRouter(t, "GRPCADDON", "grpc", archiveCheckSpecFile(t), []*routersession.RPCStaticProviderEndpoint{
		{Name: "reflecting", ChainID: "GRPCADDON", ApiInterface: "grpc", NodeUrls: []common.NodeUrl{reflecting}},
		{Name: "silent", ChainID: "GRPCADDON", ApiInterface: "grpc", NodeUrls: []common.NodeUrl{silent}},
		{Name: "protoset", ChainID: "GRPCADDON", ApiInterface: "grpc", NodeUrls: []common.NodeUrl{protoset}},
	}, nil, nil)

	router.mu.Lock()
	inputs := router.reverifyInputs[(&routersession.RPCEndpoint{ChainID: "GRPCADDON", ApiInterface: "grpc"}).Key()]
	router.mu.Unlock()
	require.NotNil(t, inputs)
	servesArchive := func(name string) bool {
		for _, provider := range inputs.configuredStatic {
			if provider.Name == name {
				services, keep := inputs.admissionFor(provider).AdmittedServices(provider.NodeUrls[0])
				return keep && slices.Contains(services, "archive")
			}
		}
		t.Fatalf("no provider %s", name)
		return false
	}
	inRotation := func(url string) {
		held, found := heldEndpoint(server, url)
		require.True(t, found, "%s keeps its endpoint", url)
		require.False(t, held, "%s keeps its base traffic in rotation", url)
	}

	require.True(t, servesArchive("reflecting"), "the reflecting node's archive check ran and passed")
	inRotation(reflecting.Url)
	inRotation(silent.Url)
	inRotation(protoset.Url)

	require.Eventually(t, func() bool { return servesArchive("silent") }, 10*time.Second, 50*time.Millisecond,
		"the silent node's archive check runs again with the reflecting node's definition, and passes, not 30 s later")
	inRotation(silent.Url)

	require.False(t, servesArchive("protoset"), "a url reading a protoset never reads what a reflecting node gave")
	inRotation(protoset.Url)
}

// connectionAt is the gRPC connection of the endpoint server holds at url.
func connectionAt(t *testing.T, server *RPCSmartRouterServer, url string) *routersession.GRPCDirectRPCConnection {
	t.Helper()
	for _, ep := range server.sessionManager.GetAllDirectRPCEndpoints() {
		if ep.Endpoint.NetworkAddress == url {
			connection, isGRPC := ep.Endpoint.DirectConnections[0].(*routersession.GRPCDirectRPCConnection)
			require.True(t, isGRPC)
			return connection
		}
	}
	t.Fatalf("no endpoint at %s", url)
	return nil
}

// A stream pool reads the chain's definitions from the store of its url's grpc-config (MAG-5134):
// one reading a protoset does not read a definition a reflecting node gave.
func TestDirectGRPCSubscriptionManager_APoolReadsItsURLsGroup(t *testing.T) {
	reflectionURL := &common.NodeUrl{Url: "grpc://127.0.0.1:1", GrpcConfig: common.GrpcConfig{AllowInsecure: true}}
	protosetURL := &common.NodeUrl{Url: "grpc://127.0.0.1:2", GrpcConfig: common.GrpcConfig{AllowInsecure: true, DescriptorSource: common.GrpcDescriptorSourceFile, DescriptorSetPath: "/etc/other.protoset"}}
	manager := NewDirectGRPCSubscriptionManager(nil, "GRPCHELD", "grpc", []*common.NodeUrl{reflectionURL, protosetURL}, nil, nil, nil)
	groups := routersession.NewChainDescriptorGroups()
	manager.SetChainDescriptors(groups, nil)

	service, err := desc.WrapService(blockFile(t).Services().ByName("BlockService"))
	require.NoError(t, err)
	groups.For(reflectionURL.GrpcConfig).AddService("a reflecting node", service)

	serviceName, methodName := "routertest.v1.BlockService", "GetLatestBlock"
	reflectionPool, err := manager.getOrCreatePool(reflectionURL)
	require.NoError(t, err)
	_, read := reflectionPool.descriptors.resolver.ChainMethod(serviceName, methodName)
	require.True(t, read, "a pool of a reflection url reads the reflecting node's definition")
	protosetPool, err := manager.getOrCreatePool(protosetURL)
	require.NoError(t, err)
	_, read = protosetPool.descriptors.resolver.ChainMethod(serviceName, methodName)
	require.False(t, read, "a pool of a protoset url does not")
}
