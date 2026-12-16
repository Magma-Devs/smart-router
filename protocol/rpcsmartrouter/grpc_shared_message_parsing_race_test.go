package rpcsmartrouter

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/jhump/protoreflect/desc"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// MAG-5680: one gRPC request answered by several providers at once, a write sent to every provider,
// is parsed for its block on each relay goroutine. Each one stored the method's descriptor on the
// request's one shared message to do it (SetParsingData), with nothing ordering the writes or the
// reads that follow, which the race detector reports once every connection's descriptor cache is
// warm. Each reply is now parsed on a copy of the message that carries its own connection's
// descriptor, and the shared message is never written. Under -race this test fails on the old code.
func TestGRPCListener_AWriteEveryProviderAnswersIsParsedWithoutARace(t *testing.T) {
	const nodes, writes = 3, 30
	addrs := make([]string, nodes)
	calls := make([]*atomic.Int32, nodes)
	for i := range addrs {
		addrs[i], calls[i] = startReflectingNode(t)
	}
	client, _, _ := startProtobufCheckRouterServing(t, reflectedReadMethod, reflectedWriteMethod, addrs...)

	// A JSON read first: it resolves the method's service on a connection, and the warm-up sweep
	// fills every connection's descriptor cache, so the writes' replies are parsed on all three.
	_, _, err := invokeRaw(t, client, reflectedReadMethod, []byte(`{"id":"7"}`))
	require.NoError(t, err)

	for i := range writes {
		_, _, err := invokeRaw(t, client, reflectedWriteMethod, []byte(`{"id":"7"}`))
		require.NoError(t, err, "write %d", i)
	}
	require.Eventually(t, func() bool {
		for _, c := range calls {
			if c.Load() < writes {
				return false
			}
		}
		return true
	}, 10*time.Second, 20*time.Millisecond, "every write reached every node")
}

// A reply's block is read on the copy WithParsingData returns, with the copy's descriptor, and the
// request's own message is left as it was: no descriptor on it, so no relay goroutine writes it.
func TestExtractBlockHeightFromGRPCResponse_ReadsTheBlockOnACopy(t *testing.T) {
	fdp := &descriptorpb.FileDescriptorProto{}
	require.NoError(t, prototext.Unmarshal([]byte(`
name: "routertest/height.proto" package: "routertest.height.v1" syntax: "proto3"
message_type { name: "Header" field { name: "height" number: 1 label: LABEL_OPTIONAL type: TYPE_INT64 } }
message_type { name: "Block" field { name: "header" number: 1 label: LABEL_OPTIONAL type: TYPE_MESSAGE type_name: ".routertest.height.v1.Header" } }
message_type { name: "Request" }
message_type { name: "Reply" field { name: "block" number: 1 label: LABEL_OPTIONAL type: TYPE_MESSAGE type_name: ".routertest.height.v1.Block" } }
service { name: "Service" method { name: "GetLatestBlock" input_type: ".routertest.height.v1.Request" output_type: ".routertest.height.v1.Reply" } }
`), fdp))
	fd, err := protodesc.NewFile(fdp, nil)
	require.NoError(t, err)
	file, err := desc.WrapFile(fd)
	require.NoError(t, err)
	methodDesc := file.FindService("routertest.height.v1.Service").FindMethodByName("GetLatestBlock")
	require.NotNil(t, methodDesc)

	reply := dynamicpb.NewMessage(fd.Messages().ByName("Reply"))
	block := reply.Mutable(fd.Messages().ByName("Reply").Fields().ByName("block")).Message()
	header := block.Mutable(fd.Messages().ByName("Block").Fields().ByName("header")).Message()
	header.Set(fd.Messages().ByName("Header").Fields().ByName("height"), protoreflect.ValueOfInt64(4242))
	replyBytes, err := proto.Marshal(reply)
	require.NoError(t, err)

	shared := &rpcInterfaceMessages.GrpcMessage{Path: "routertest.height.v1.Service/GetLatestBlock"}
	chainMessage := &mockChainMessage{
		api:          &spectypes.Api{Name: shared.Path},
		apiInterface: spectypes.APIInterfaceGrpc,
		rpcMessage:   shared,
		parseDirective: &spectypes.ParseDirective{
			FunctionTag:   spectypes.FUNCTION_TAG_GET_BLOCKNUM,
			ApiName:       shared.Path,
			ResultParsing: spectypes.BlockParser{ParserArg: []string{"0", "block", "header", "height"}, ParserFunc: spectypes.PARSER_FUNC_PARSE_CANONICAL},
		},
	}

	parsing := shared.WithParsingData(methodDesc, createGRPCFormatter(methodDesc))
	require.Equal(t, int64(4242), extractBlockHeightFromGRPCResponse(replyBytes, chainMessage, parsing))

	_, err = shared.NewParsableRPCInput(replyBytes)
	require.Error(t, err, "the shared message holds no descriptor: the parse used the copy's")
}
