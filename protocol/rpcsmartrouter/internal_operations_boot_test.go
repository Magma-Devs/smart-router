package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/reflection"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy/dyncodec"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// internalOpsRuns numbers the runs of the boot test below. Each run boots its own chain,
// GRPCOPS<n>, so the series it reads from the process-wide registry carry nothing of another test
// or run, a torn-down router's last lookups included.
var internalOpsRuns atomic.Int32

const (
	// internalOpsUndescribedMethod is a method the test's node serves and its reflection does not
	// describe: it answers NotFound for the service.
	internalOpsUndescribedMethod = "routertest.reflected.v1.Query/Get"
	// internalOpsUndescribedService is internalOpsUndescribedMethod's service.
	internalOpsUndescribedService = "routertest.reflected.v1.Query"
	// internalOpsRefusedMethod is a method the test's node serves and whose lookup its reflection
	// fails with UNAVAILABLE.
	internalOpsRefusedMethod = "routertest.reflected.v1.Tx/Broadcast"
)

// internalOpsSpecFile writes GRPCTEST's spec under chain, with the two methods above as reads whose
// block is read from the request (PARSE_BY_ARG), so the parser needs each method's definition to
// read it.
func internalOpsSpecFile(t *testing.T, chain string) string {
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
	spec["index"] = chain
	collection, ok := spec["api_collections"].([]any)[0].(map[string]any)
	require.True(t, ok)
	apis, ok := collection["apis"].([]any)
	require.True(t, ok)
	for _, method := range []string{internalOpsUndescribedMethod, internalOpsRefusedMethod} {
		apis = append(apis, map[string]any{
			"name": method, "enabled": true, "compute_units": 10,
			"category":      map[string]any{"deterministic": false, "stateful": 0},
			"block_parsing": map[string]any{"parser_func": "PARSE_BY_ARG", "parser_arg": []any{"0"}, "default_value": "latest"},
		})
	}
	collection["apis"] = apis
	out, err := json.Marshal(file)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "grpcops.json")
	require.NoError(t, os.WriteFile(path, out, 0o600))
	return path
}

// txLookupUnavailable is a reflection stream that ends with UNAVAILABLE when it is asked for a
// symbol of routertest.reflected.v1.Tx, and counts the lookups of internalOpsUndescribedService's
// symbols it is asked for (which reflection answers NotFound). It answers the service list.
type txLookupUnavailable struct {
	grpc.ServerStream
	undescribedLookups *atomic.Int32
}

func (s txLookupUnavailable) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	request, isRequest := m.(*reflectionv1.ServerReflectionRequest)
	if !isRequest {
		return nil
	}
	symbol := request.GetFileContainingSymbol()
	if strings.HasPrefix(symbol, "routertest.reflected.v1.Tx") {
		return status.Error(codes.Unavailable, "reflection is down")
	}
	if strings.HasPrefix(symbol, internalOpsUndescribedService) {
		s.undescribedLookups.Add(1)
	}
	return nil
}

// startInternalOpsNode starts a node of internalOpsSpecFile's chain, dialed as a grpc:// url. Its
// block method answers blockNodeHeight; every other method answers an empty reply, and
// clientCalls counts the requests whose body is heldCheckMarker. Its reflection answers its
// service list and describes the block service alone: it answers NotFound for
// routertest.reflected.v1.Query, counting those lookups in undescribedLookups, and fails every
// lookup of routertest.reflected.v1.Tx with UNAVAILABLE.
func startInternalOpsNode(t *testing.T) (nodeURL common.NodeUrl, clientCalls, undescribedLookups *atomic.Int32) {
	t.Helper()
	clientCalls, undescribedLookups = &atomic.Int32{}, &atomic.Int32{}
	file := blockFile(t)
	reply := file.Messages().ByName("GetLatestBlockResponse")
	server := grpc.NewServer(
		grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
			request := &emptypb.Empty{}
			if err := stream.RecvMsg(request); err != nil {
				return err
			}
			if bytes.Equal(request.ProtoReflect().GetUnknown(), heldCheckMarker) {
				clientCalls.Add(1)
			}
			return stream.SendMsg(&emptypb.Empty{})
		}),
		grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
			if info.FullMethod != reflectionv1.ServerReflection_ServerReflectionInfo_FullMethodName {
				return next(srv, ss)
			}
			return next(srv, txLookupUnavailable{ServerStream: ss, undescribedLookups: undescribedLookups})
		}),
	)
	server.RegisterService(&grpc.ServiceDesc{
		ServiceName: "routertest.v1.BlockService",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{MethodName: "GetLatestBlock", Handler: func(_ any, _ context.Context, decode func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
			if err := decode(dynamicpb.NewMessage(file.Messages().ByName("GetLatestBlockRequest"))); err != nil {
				return nil, err
			}
			message := dynamicpb.NewMessage(reply)
			message.Set(reply.Fields().ByName("height"), protoreflect.ValueOfInt64(blockNodeHeight))
			return message, nil
		}}},
		Metadata: file.Path(),
	}, struct{}{})
	// The node's reflection reads its own files, not this test binary's: grpc-go's default would
	// describe every file the binary registers, routertest.reflected.v1 among them.
	files := new(protoregistry.Files)
	require.NoError(t, files.RegisterFile(file))
	reflectionv1.RegisterServerReflectionServer(server, reflection.NewServerV1(reflection.ServerOptions{
		Services: server, DescriptorResolver: files, ExtensionResolver: new(protoregistry.Types),
	}))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	// The connection's resolver remembers what the node does not describe for one reflection-timeout,
	// which outlasts the boot test below.
	return common.NodeUrl{Url: "grpc://" + listener.Addr().String(), GrpcConfig: common.GrpcConfig{AllowInsecure: true, ReflectionTimeout: 20 * time.Second}}, clientCalls, undescribedLookups
}

// callBinary sends a client's request for method through the router's gRPC listener, as its wire
// bytes (heldCheckMarker).
func callBinary(t *testing.T, server *RPCSmartRouterServer, method string) error {
	t.Helper()
	client, err := grpc.NewClient(server.GetListeningAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDefaultCallOptions(grpc.ForceCodec(rawBytesCodec{})))
	require.NoError(t, err)
	defer func() { _ = client.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	body, reply := heldCheckMarker, []byte(nil)
	return client.Invoke(ctx, "/"+method, &body, &reply)
}

// MAG-4563, through a booted router: the hookups CreateSmartRouterEndpoint makes reach the
// counters, and a reflection session is failed when a request it sent the node returned an error,
// the node's NotFound for a name included. Against a real gRPC node with server reflection, which
// answers its service list every time:
//   - the warm-up sweep counts as a successful reflection operation;
//   - a lookup by the chain's subscription stream pool of a service the node does not describe
//     counts as one failed reflection operation;
//   - a client request whose method the node's reflection answers NotFound for is one unread block,
//     not_in_snapshot, and its snapshot's lookup of the method is one failed reflection operation;
//   - a client request whose method's lookup the node fails (UNAVAILABLE) is one unread block,
//     upstream_lookup_failed, and its snapshot's lookup is one failed reflection operation.
//
// Both requests are still served: a binary body goes to the node without a definition. Each is one
// client request, not a failed one, and the failed lookup inside it moves no client failure
// counter. not_in_snapshot is what tells a client asking for a method no node describes from a node
// whose reflection fails: both are failed reflection operations.
//
// A served binary request also starts a lookup of its method's service by the connection's
// resolver, in the background (grpcMethodIsServerStreaming). The test has the resolver learn first
// that the node describes neither service, so those lookups are answered from its memory and send
// the node nothing, and the counts across each request are its snapshot's lookup alone.
func TestBoot_InternalOperationsAndUnreadBlocksAreCounted_MAG4563(t *testing.T) {
	chain := fmt.Sprintf("GRPCOPS%d", internalOpsRuns.Add(1))
	node, clientCalls, undescribedLookups := startInternalOpsNode(t)
	server := bootEndpoint(t, chain, spectypes.APIInterfaceGrpc, internalOpsSpecFile(t, chain), []*routersession.RPCStaticProviderEndpoint{
		{Name: "internal-ops", ChainID: chain, ApiInterface: spectypes.APIInterfaceGrpc, NodeUrls: []common.NodeUrl{node}},
	}, nil, nil)

	byChain := map[string]string{"spec": chain}
	reflectionOps := func(outcome string) float64 {
		return gatherCounter(t, "rpc_endpoint_internal_operations_total", map[string]string{"spec": chain, "operation": "reflection", "outcome": outcome})
	}
	unread := func(reason string) float64 {
		return gatherCounter(t, "smartrouter_grpc_request_block_unread_total", map[string]string{"spec": chain, "reason": reason})
	}
	reasons := []string{dyncodec.UnreadBlockNoSnapshot, dyncodec.UnreadBlockNotInSnapshot, dyncodec.UnreadBlockUpstreamLookupFailed}
	unreadByReason := func() map[string]float64 {
		counts := map[string]float64{}
		for _, reason := range reasons {
			counts[reason] = unread(reason)
		}
		return counts
	}

	// (a) The warm-up sweep, which takes the snapshot the parser reads.
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := server.ReflectionSnapshot(ctx)
		return err == nil
	}, 10*time.Second, 20*time.Millisecond, "the warm-up took the node's snapshot")
	require.GreaterOrEqual(t, reflectionOps("success"), 1.0, "the warm-up sweep is a successful reflection operation")
	require.Zero(t, reflectionOps("failed"), "the node answered every request of the warm-up")

	// (b) A lookup by the chain's subscription stream pool, of a service the chain's store lacks.
	manager := server.grpcSubscriptionManager
	require.NotNil(t, manager)
	pool, err := manager.getOrCreatePool(&node)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	channel, err := pool.ReserveConnectionForStream(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = pool.Close() })
	succeeded, failed := reflectionOps("success"), reflectionOps("failed")
	asked := undescribedLookups.Load()
	_, err = channel.GetMethodDescriptor(ctx, internalOpsUndescribedService, "Get")
	require.Error(t, err, "premise: the node does not describe the service")
	require.Greater(t, undescribedLookups.Load(), asked, "premise: the pool asked the node for the service")
	require.Equal(t, failed+1, reflectionOps("failed"), "the pool's lookup is one operation, failed by the node's NotFound")
	require.Equal(t, succeeded, reflectionOps("success"))

	// The connection's resolver learns the node describes neither service: one lookup, which the
	// node answered NotFound. Its service list, read by the warm-up, leaves both out, and after one
	// lookup of a service it leaves out the resolver answers the rest from it (rememberedNotDescribed).
	succeeded, failed = reflectionOps("success"), reflectionOps("failed")
	asked = undescribedLookups.Load()
	_, err = connectionAt(t, server, node.Url).ResolveMethodDescriptor(ctx, internalOpsUndescribedMethod)
	require.Error(t, err, "premise: the node does not describe the service")
	require.Greater(t, undescribedLookups.Load(), asked, "premise: the resolver asked the node for the service")
	require.Equal(t, failed+1, reflectionOps("failed"), "the resolver's lookup is one operation, failed by the node's NotFound")
	require.Equal(t, succeeded, reflectionOps("success"))
	_, err = connectionAt(t, server, node.Url).ResolveMethodDescriptor(ctx, internalOpsRefusedMethod)
	require.Error(t, err, "premise: answered from the resolver's memory")
	require.Equal(t, failed+1, reflectionOps("failed"), "premise: the resolver answers from its memory, sending the node nothing")
	require.Equal(t, succeeded, reflectionOps("success"))

	captured := captureCountedErrors(t)
	requests, requestsFailed := gatherCounter(t, "smartrouter_customer_requests_total", byChain), gatherCounter(t, "smartrouter_customer_requests_failed_total", byChain)

	// (c) A client request for a method the node's reflection answers NotFound for.
	before := unreadByReason()
	succeeded, failed = reflectionOps("success"), reflectionOps("failed")
	asked = undescribedLookups.Load()
	require.NoError(t, callBinary(t, server, internalOpsUndescribedMethod), "served without a definition")
	require.Equal(t, int32(1), clientCalls.Load())
	after := unreadByReason()
	require.Equal(t, before[dyncodec.UnreadBlockNotInSnapshot]+1, after[dyncodec.UnreadBlockNotInSnapshot], "one unread block, not in the snapshot")
	require.Equal(t, before[dyncodec.UnreadBlockNoSnapshot], after[dyncodec.UnreadBlockNoSnapshot])
	require.Equal(t, before[dyncodec.UnreadBlockUpstreamLookupFailed], after[dyncodec.UnreadBlockUpstreamLookupFailed])
	require.Greater(t, undescribedLookups.Load(), asked, "premise: the snapshot asked the node for the method")
	require.Equal(t, failed+1, reflectionOps("failed"), "the snapshot's lookup of the method is one operation, failed by the node's NotFound")
	require.Equal(t, succeeded, reflectionOps("success"))

	// (d) A client request for a method whose lookup the node fails.
	before = unreadByReason()
	succeeded, failed = reflectionOps("success"), reflectionOps("failed")
	require.NoError(t, callBinary(t, server, internalOpsRefusedMethod), "served without a definition")
	require.Equal(t, int32(2), clientCalls.Load())
	after = unreadByReason()
	require.Equal(t, before[dyncodec.UnreadBlockUpstreamLookupFailed]+1, after[dyncodec.UnreadBlockUpstreamLookupFailed], "one unread block, its lookup failed")
	require.Equal(t, before[dyncodec.UnreadBlockNoSnapshot], after[dyncodec.UnreadBlockNoSnapshot])
	require.Equal(t, before[dyncodec.UnreadBlockNotInSnapshot], after[dyncodec.UnreadBlockNotInSnapshot])
	require.Equal(t, failed+1, reflectionOps("failed"), "the snapshot's lookup of the method is one operation, which the node failed")
	require.Equal(t, succeeded, reflectionOps("success"))

	// Two client requests, both served: neither is a failed one, and the failed lookup inside the
	// second is no client attempt or request error.
	require.Equal(t, requests+2, gatherCounter(t, "smartrouter_customer_requests_total", byChain))
	require.Equal(t, requestsFailed, gatherCounter(t, "smartrouter_customer_requests_failed_total", byChain))
	for _, c := range captured() {
		if c.chainID == chain {
			require.NotContains(t, []common.ErrorSource{common.ErrorSourceClient, common.ErrorSourceRequest}, c.source,
				"a reflection lookup is no client attempt or request: %+v", c)
		}
	}
}
