package routersession

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jhump/protoreflect/desc"
	"github.com/jhump/protoreflect/dynamic"
	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy/dyncodec"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/emptypb"
)

// What the resolver holds answers only what it describes, and what the node said it does not describe
// is remembered for one reflection-timeout, for symbols as for services. So what a node adds later is
// found within about one reflection-timeout.

// unusedNodeResolver is a resolver whose node is never asked.
func unusedNodeResolver() *GRPCDescriptorResolver {
	return NewGRPCDescriptorResolver(context.Background(), &common.GrpcConfig{ReflectionTimeout: time.Minute}, "grpc://node.example.com:9090",
		&common.SafeSyncMap[string, *desc.MethodDescriptor]{},
		func(context.Context) (*grpc.ClientConn, func(), error) { return nil, nil, errors.New("not used") })
}

// growingFile is routertest/growing.proto: service Query with Get, and, from the second version on,
// the method Added and the message Extra.
func growingFile(t *testing.T, grown bool) protoreflect.FileDescriptor {
	t.Helper()
	empty := ".google.protobuf.Empty"
	methods := []*descriptorpb.MethodDescriptorProto{{Name: proto.String("Get"), InputType: proto.String(empty), OutputType: proto.String(empty)}}
	var messages []*descriptorpb.DescriptorProto
	if grown {
		methods = append(methods, &descriptorpb.MethodDescriptorProto{Name: proto.String("Added"), InputType: proto.String(empty), OutputType: proto.String(empty)})
		messages = append(messages, &descriptorpb.DescriptorProto{Name: proto.String("Extra")})
	}
	fd, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name:        proto.String("routertest/growing.proto"),
		Package:     proto.String("routertest.growing.v1"),
		Syntax:      proto.String("proto3"),
		Dependency:  []string{emptypb.File_google_protobuf_empty_proto.Path()},
		MessageType: messages,
		Service:     []*descriptorpb.ServiceDescriptorProto{{Name: proto.String("Query"), Method: methods}},
	}, protoregistry.GlobalFiles)
	require.NoError(t, err)
	return fd
}

// growingNode serves reflection for routertest.growing.v1.Query, first in its first version, and in
// its second once grow is called.
type growingNode struct {
	conn  *grpc.ClientConn
	files atomic.Pointer[protoregistry.Files]
	grown *protoregistry.Files
}

func (n *growingNode) FindFileByPath(path string) (protoreflect.FileDescriptor, error) {
	return n.files.Load().FindFileByPath(path)
}

func (n *growingNode) FindDescriptorByName(name protoreflect.FullName) (protoreflect.Descriptor, error) {
	return n.files.Load().FindDescriptorByName(name)
}

func (n *growingNode) GetServiceInfo() map[string]grpc.ServiceInfo {
	return map[string]grpc.ServiceInfo{"routertest.growing.v1.Query": {}}
}

func (n *growingNode) grow() { n.files.Store(n.grown) }

func startGrowingNode(t *testing.T) *growingNode {
	t.Helper()
	files := func(fd protoreflect.FileDescriptor) *protoregistry.Files {
		registry := new(protoregistry.Files)
		require.NoError(t, registry.RegisterFile(emptypb.File_google_protobuf_empty_proto))
		require.NoError(t, registry.RegisterFile(fd))
		return registry
	}
	node := &growingNode{grown: files(growingFile(t, true))}
	node.files.Store(files(growingFile(t, false)))
	server := grpc.NewServer()
	reflectionv1.RegisterServerReflectionServer(server, reflection.NewServerV1(reflection.ServerOptions{
		Services:           node,
		DescriptorResolver: node,
		ExtensionResolver:  new(protoregistry.Types),
	}))
	node.conn = serveOverBufconn(t, server)
	return node
}

// A method the node adds to a service after the router read it is found once the memory of the
// service's last read lapses: the held file answers only what it describes, and the node's newer
// answer replaces it.
func TestDescriptorResolver_AMethodTheNodeAddsLaterIsFoundAfterOneReflectionTimeout(t *testing.T) {
	const memory = 300 * time.Millisecond
	node := startGrowingNode(t)
	g := newGRPCConnOverServer(t, &slowReflectionServer{conn: node.conn})
	g.nodeUrl.GrpcConfig.ReflectionTimeout = memory

	_, err := g.resolver.MethodDescriptor(context.Background(), "routertest.growing.v1.Query", "Get")
	require.NoError(t, err)
	_, err = g.resolver.MethodDescriptor(context.Background(), "routertest.growing.v1.Query", "Added")
	require.True(t, definitelyNotDescribed(err), "not there yet: %v", err)

	node.grow()
	_, err = g.resolver.MethodDescriptor(context.Background(), "routertest.growing.v1.Query", "Added")
	require.True(t, definitelyNotDescribed(err), "within the memory of the service's last read: %v", err)

	time.Sleep(memory + 100*time.Millisecond)
	md, err := g.resolver.MethodDescriptor(context.Background(), "routertest.growing.v1.Query", "Added")
	require.NoError(t, err, "found once the memory lapsed")
	require.NotNil(t, md)

	g.resolver.heldMu.RLock()
	held := g.resolver.held["routertest/growing.proto"]
	g.resolver.heldMu.RUnlock()
	require.NotNil(t, held.FindSymbol("routertest.growing.v1.Extra"), "the node's newer file replaced the held one")
}

// A symbol the node said it does not describe is asked of it once per reflection-timeout, through the
// resolver and through a request's conversion; the conversion's answer stays the caller's mistake, as
// the node's own answer was. A symbol the node adds later is found once the memory lapses.
func TestDescriptorResolver_ASymbolTheNodeDoesNotDescribeIsAskedOncePerReflectionTimeout(t *testing.T) {
	const memory = 300 * time.Millisecond
	conn, streams := startStreamCountingNode(t, true, 0)
	g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
	g.nodeUrl.GrpcConfig.ReflectionTimeout = memory

	const unknown = "routertest.unknown.v1.Message"
	started := time.Now()
	for range 20 {
		_, err := g.resolver.lookupSymbol(context.Background(), unknown)
		require.True(t, NodeSaysNotDescribed(err), "%v", err)
	}
	body := []byte(fmt.Sprintf(`{"detail":{"@type":"type.googleapis.com/%s","a":1}}`, unknown))
	for range 20 {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := g.parseInputMessage(ctx, body, dynamic.NewMessage(anyHolder()))
		cancel()
		require.ErrorIs(t, err, ErrGRPCRequestNotValidJSON, "the caller's mistake, as the node's answer was")
	}
	require.Less(t, time.Since(started), memory, "all within the memory")
	require.Equal(t, int32(1), streams.total.Load(), "one lookup for 40 requests")

	time.Sleep(memory + 100*time.Millisecond)
	_, err := g.resolver.lookupSymbol(context.Background(), unknown)
	require.True(t, NodeSaysNotDescribed(err), "%v", err)
	require.Equal(t, int32(2), streams.total.Load(), "asked again once the memory lapsed")

	node := startGrowingNode(t)
	g = newGRPCConnOverServer(t, &slowReflectionServer{conn: node.conn})
	g.nodeUrl.GrpcConfig.ReflectionTimeout = memory
	_, err = g.resolver.lookupSymbol(context.Background(), "routertest.growing.v1.Extra")
	require.True(t, NodeSaysNotDescribed(err), "not there yet: %v", err)
	node.grow()
	time.Sleep(memory + 100*time.Millisecond)
	_, err = g.resolver.lookupSymbol(context.Background(), "routertest.growing.v1.Extra")
	require.NoError(t, err, "found once the memory lapsed")
}

// The record of symbols the node does not describe is bounded as the record of services is: at most
// undescribedLimit keys, each within the key limit.
func TestDescriptorResolver_TheRecordOfUndescribedSymbolsIsBounded(t *testing.T) {
	resolver := unusedNodeResolver()
	for i := range 3 * undescribedLimit {
		resolver.rememberSymbolNotDescribed(fmt.Sprintf("routertest.bounded%d.v1.Message", i))
	}
	resolver.rememberSymbolNotDescribed("routertest.v1." + strings.Repeat("a", undescribedNameLimit))
	resolver.memoryMu.Lock()
	defer resolver.memoryMu.Unlock()
	require.LessOrEqual(t, len(resolver.undescribedSymbols), undescribedLimit)
	for key := range resolver.undescribedSymbols {
		require.LessOrEqual(t, len(key), undescribedNameLimit)
	}
}

// A method of a service declared in a file the resolver holds for another lookup is answered from that
// file, without waiting. A method the file does not describe is not answered from it: it is asked of
// the node.
func TestDescriptorResolver_AMethodInAHeldFileIsAnsweredWithoutWaiting(t *testing.T) {
	node := startAnyPayloadNode(t)
	g := newGRPCConnOverServer(t, node)
	g.nodeUrl.GrpcConfig.ReflectionTimeout = 300 * time.Millisecond
	_, err := g.resolver.lookupSymbol(context.Background(), "review419.Echo")
	require.NoError(t, err, "the service's file is held from here on")

	g.resolver.place <- struct{}{}
	defer func() { <-g.resolver.place }()
	asked := node.reflectionStream.Load()

	started := time.Now()
	md, err := g.resolver.MethodDescriptor(context.Background(), "review419.Echo", "Call")
	require.NoError(t, err)
	require.Equal(t, "Call", md.GetName())
	require.Less(t, time.Since(started), 100*time.Millisecond)
	require.Equal(t, asked, node.reflectionStream.Load(), "no node asked")

	_, err = g.resolver.MethodDescriptor(context.Background(), "review419.Echo", "Missing")
	require.ErrorIs(t, err, errLookupNotMade, "not answered from the held file: it waited for the node")
}

// The held files' extensions are indexed by the message they extend, and a newer file at a path
// replaces the extensions the older one declared.
func TestDescriptorResolver_HeldExtensionsAreIndexedByTheMessageTheyExtend(t *testing.T) {
	extensionFile := func(t *testing.T, field string) *desc.FileDescriptor {
		t.Helper()
		fd, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
			Name:       proto.String("routertest/extending.proto"),
			Package:    proto.String("routertest.extending.v1"),
			Syntax:     proto.String("proto2"),
			Dependency: []string{"google/protobuf/descriptor.proto"},
			Extension: []*descriptorpb.FieldDescriptorProto{{
				Name: proto.String(field), Number: proto.Int32(50001), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
				Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(), Extendee: proto.String(".google.protobuf.MessageOptions"),
			}},
		}, protoregistry.GlobalFiles)
		require.NoError(t, err)
		file, err := desc.WrapFile(fd)
		require.NoError(t, err)
		return file
	}
	resolver := unusedNodeResolver()

	resolver.hold(extensionFile(t, "first"))
	extensions := resolver.heldExtensionsOf("google.protobuf.MessageOptions")
	require.Len(t, extensions, 1)
	require.Equal(t, "first", extensions[0].GetName())
	require.Empty(t, resolver.heldExtensionsOf("google.protobuf.FieldOptions"))

	resolver.hold(extensionFile(t, "second"))
	extensions = resolver.heldExtensionsOf("google.protobuf.MessageOptions")
	require.Len(t, extensions, 1, "the newer file replaced the older one's extensions")
	require.Equal(t, "second", extensions[0].GetName())
}

// A remembered symbol lapses after one reflection-timeout, whenever the record was last pruned: the
// record drops lapsed names at most once per span, so an answer older than one span can still be in
// it, and is not used.
func TestDescriptorResolver_ARememberedSymbolLapsesAfterOneReflectionTimeout(t *testing.T) {
	const memory = time.Second
	resolver := unusedNodeResolver()
	resolver.grpcConfig.ReflectionTimeout = memory

	resolver.rememberSymbolNotDescribed("routertest.first.v1.Message") // the record is pruned here
	time.Sleep(3 * memory / 5)
	resolver.rememberSymbolNotDescribed("routertest.target.v1.Message")
	time.Sleep(memory / 2)
	require.False(t, resolver.symbolRememberedNotDescribed("routertest.other.v1.Message")) // and here
	require.True(t, resolver.symbolRememberedNotDescribed("routertest.target.v1.Message"), "within its span")
	time.Sleep(3 * memory / 5)

	resolver.memoryMu.Lock()
	_, stillInTheRecord := resolver.undescribedSymbols[undescribedKey("routertest.target.v1.Message")]
	resolver.memoryMu.Unlock()
	require.True(t, stillInTheRecord, "not pruned since: the case this pins")
	require.False(t, resolver.symbolRememberedNotDescribed("routertest.target.v1.Message"), "older than one span, so not used")
}

// A node whose reflection describes a type but cannot give a file the type's file imports has not
// answered that it does not describe the type: that is its reflection being incomplete. Nothing is
// remembered, so every conversion of the same request is the node's gap (tried on another provider),
// as the first is, and none is the caller's mistake.
func TestGRPCParseInputMessage_ATypeWhoseImportTheNodeCannotGiveIsNotRememberedAsUndescribed(t *testing.T) {
	g := over(t, &GRPCDirectRPCConnection{}, startPayloadReflectionServer(t, true))
	body := []byte(`{"detail":{"@type":"type.googleapis.com/routertest.anyholder.v1.Payload","note":{"text":"x"}}}`)
	for i := range 5 {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := g.parseInputMessage(ctx, body, dynamic.NewMessage(anyHolder()))
		cancel()
		require.ErrorIs(t, err, ErrTypeLookupFailed, "conversion %d: the node's gap", i+1)
		require.NotErrorIs(t, err, ErrGRPCRequestNotValidJSON, "conversion %d", i+1)
	}
	require.False(t, g.resolver.symbolRememberedNotDescribed("routertest.anyholder.v1.Payload"))
}

// ownBuildFile builds the file text describes over files, and adds it to them.
func ownBuildFile(t *testing.T, files *protoregistry.Files, text string) protoreflect.FileDescriptor {
	t.Helper()
	fdp := &descriptorpb.FileDescriptorProto{}
	require.NoError(t, prototext.Unmarshal([]byte(text), fdp))
	fd, err := protodesc.NewFile(fdp, files)
	require.NoError(t, err)
	require.NoError(t, files.RegisterFile(fd))
	return fd
}

// queryFileText is routertest/ownbuild.proto with routertest.ownbuild.v1.Query/Get reading request.
func queryFileText(request string) string {
	return `name: "routertest/ownbuild.proto" package: "routertest.ownbuild.v1" syntax: "proto3"
dependency: "google/protobuf/empty.proto"
message_type { name: "` + request + `" field { name: "a" number: 1 label: LABEL_OPTIONAL type: TYPE_STRING } }
service { name: "Query" method { name: "Get" input_type: ".routertest.ownbuild.v1.` + request + `" output_type: ".google.protobuf.Empty" } }`
}

// ownBuildNode lists routertest.ownbuild.v1.Query.
type ownBuildNode struct{}

func (ownBuildNode) GetServiceInfo() map[string]grpc.ServiceInfo {
	return map[string]grpc.ServiceInfo{"routertest.ownbuild.v1.Query": {}}
}

// In "hybrid" mode the descriptor set answers a method first, as it answers a symbol first. The node's
// own build of the service's file, held because another lookup's file imports it, does not stand in for
// the set's: here the two builds read different requests.
func TestDescriptorResolver_InHybridModeTheSetAnswersAMethodBeforeAHeldNodeFile(t *testing.T) {
	setFiles := new(protoregistry.Files)
	require.NoError(t, setFiles.RegisterFile(emptypb.File_google_protobuf_empty_proto))
	setFile := ownBuildFile(t, setFiles, queryFileText("SetRequest"))

	nodeFiles := new(protoregistry.Files)
	require.NoError(t, nodeFiles.RegisterFile(emptypb.File_google_protobuf_empty_proto))
	ownBuildFile(t, nodeFiles, queryFileText("NodeRequest"))
	ownBuildFile(t, nodeFiles, `name: "routertest/ownbuild_user.proto" package: "routertest.ownbuild.v1.user" syntax: "proto3"
dependency: "routertest/ownbuild.proto"
message_type { name: "User" field { name: "r" number: 1 label: LABEL_OPTIONAL type: TYPE_MESSAGE type_name: ".routertest.ownbuild.v1.NodeRequest" } }`)
	server := grpc.NewServer()
	reflectionv1.RegisterServerReflectionServer(server, reflection.NewServerV1(reflection.ServerOptions{
		Services:           ownBuildNode{},
		DescriptorResolver: nodeFiles,
		ExtensionResolver:  new(protoregistry.Types),
	}))
	g := newGRPCConnOverServer(t, &slowReflectionServer{conn: serveOverBufconn(t, server)})
	g.nodeUrl.GrpcConfig.DescriptorSource = common.GrpcDescriptorSourceHybrid
	g.nodeUrl.GrpcConfig.DescriptorSetPath = writeDescriptorSet(t, emptypb.File_google_protobuf_empty_proto, setFile)

	// A type the set lacks, asked of the node (the router's reflection answers, or a conversion): the
	// node's file and its imports, its own build of routertest/ownbuild.proto among them, are held.
	_, err := g.resolver.lookupSymbol(context.Background(), "routertest.ownbuild.v1.user.User")
	require.NoError(t, err)

	md, err := g.resolver.MethodDescriptor(context.Background(), "routertest.ownbuild.v1.Query", "Get")
	require.NoError(t, err)
	require.Equal(t, "routertest.ownbuild.v1.SetRequest", md.GetInputType().GetFullyQualifiedName(), "the set's definition")
}

// extendedFile is routertest/extended.proto: the proto2 message Base, and Base's extension note.
func extendedFile(t *testing.T) protoreflect.FileDescriptor {
	t.Helper()
	fdp := &descriptorpb.FileDescriptorProto{}
	require.NoError(t, prototext.Unmarshal([]byte(`name: "routertest/extended.proto" package: "routertest.extended.v1" syntax: "proto2"
message_type { name: "Base" field { name: "id" number: 1 label: LABEL_OPTIONAL type: TYPE_STRING } extension_range { start: 100 end: 200 } }
extension { name: "note" number: 100 label: LABEL_OPTIONAL type: TYPE_STRING extendee: ".routertest.extended.v1.Base" }`), fdp))
	fd, err := protodesc.NewFile(fdp, protoregistry.GlobalFiles)
	require.NoError(t, err)
	return fd
}

// In "hybrid" mode a JSON request's conversion reads a type's extensions from the descriptor set too, as
// it reads the type from the set first: an extension the set declares, of a message an Any names, is
// converted, not dropped.
func TestGRPCParseInputMessage_InHybridModeTheSetsExtensionsOfATypeAreRead(t *testing.T) {
	g := newGRPCConnOverServer(t, startSlowReflectionServer(t, 0))
	g.nodeUrl.GrpcConfig.DescriptorSource = common.GrpcDescriptorSourceHybrid
	g.nodeUrl.GrpcConfig.DescriptorSetPath = writeDescriptorSet(t, extendedFile(t))
	body := []byte(`{"detail":{"@type":"type.googleapis.com/routertest.extended.v1.Base","id":"IDVALUE","[routertest.extended.v1.note]":"NOTEVALUE"}}`)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	msg := dynamic.NewMessage(anyHolder())
	require.NoError(t, g.parseInputMessage(ctx, body, msg))
	raw, err := msg.Marshal()
	require.NoError(t, err)
	require.True(t, bytes.Contains(raw, []byte("IDVALUE")), "the type's own field")
	require.True(t, bytes.Contains(raw, []byte("NOTEVALUE")), "the extension the set declares")
}

// noServicesNode lists no service.
type noServicesNode struct{}

func (noServicesNode) GetServiceInfo() map[string]grpc.ServiceInfo { return nil }

// nodeFile builds the file text describes against files, and registers it there.
func nodeFile(t *testing.T, files *protoregistry.Files, text string) protoreflect.FileDescriptor {
	t.Helper()
	fdp := &descriptorpb.FileDescriptorProto{}
	require.NoError(t, prototext.Unmarshal([]byte(text), fdp))
	fd, err := protodesc.NewFile(fdp, files)
	require.NoError(t, err)
	require.NoError(t, files.RegisterFile(fd))
	return fd
}

// startExtensionNode serves reflection over files, with the extensions of extensionFile, lists no
// service, and counts the reflection streams it is asked on.
func startExtensionNode(t *testing.T, files *protoregistry.Files, extensionFile protoreflect.FileDescriptor) (*grpc.ClientConn, *atomic.Int32) {
	t.Helper()
	open := make(chan struct{})
	close(open)
	return startGatedExtensionNode(t, files, extensionFile, open)
}

// startGatedExtensionNode is startExtensionNode whose reflection streams, once counted, are served only
// after gate is closed.
func startGatedExtensionNode(t *testing.T, files *protoregistry.Files, extensionFile protoreflect.FileDescriptor, gate <-chan struct{}) (*grpc.ClientConn, *atomic.Int32) {
	t.Helper()
	types := new(protoregistry.Types)
	if extensionFile != nil {
		for i := range extensionFile.Extensions().Len() {
			require.NoError(t, types.RegisterExtension(dynamicpb.NewExtensionType(extensionFile.Extensions().Get(i))))
		}
	}
	var streams atomic.Int32
	server := grpc.NewServer(grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if strings.Contains(info.FullMethod, "ServerReflectionInfo") {
			streams.Add(1)
			select {
			case <-gate:
			case <-ss.Context().Done():
				return ss.Context().Err()
			}
		}
		return handler(srv, ss)
	}))
	reflectionv1.RegisterServerReflectionServer(server, reflection.NewServerV1(reflection.ServerOptions{
		Services:           noServicesNode{},
		DescriptorResolver: files,
		ExtensionResolver:  types,
	}))
	return serveOverBufconn(t, server), &streams
}

// A JSON request's conversion reads the extensions the node declares of a message an Any names, under
// the resolver's rules: an extension the type's own file declares, and one another of the node's files
// declares, are converted, not dropped. The node's answer is remembered: a second conversion of the type
// within the reflection-timeout asks the node nothing.
func TestGRPCParseInputMessage_TheNodesExtensionsOfATypeAreRead(t *testing.T) {
	for name, nodeFiles := range map[string]func(t *testing.T) (*protoregistry.Files, protoreflect.FileDescriptor, string){
		"declared in the type's own file": func(t *testing.T) (*protoregistry.Files, protoreflect.FileDescriptor, string) {
			files := new(protoregistry.Files)
			file := extendedFile(t)
			require.NoError(t, files.RegisterFile(file))
			return files, file, "routertest.extended.v1"
		},
		"declared in another file of the node's": func(t *testing.T) (*protoregistry.Files, protoreflect.FileDescriptor, string) {
			files := new(protoregistry.Files)
			nodeFile(t, files, `name: "routertest/xbase.proto" package: "routertest.xbase.v1" syntax: "proto2"
message_type { name: "Base" field { name: "id" number: 1 label: LABEL_OPTIONAL type: TYPE_STRING } extension_range { start: 100 end: 200 } }`)
			extensions := nodeFile(t, files, `name: "routertest/xext.proto" package: "routertest.xext.v1" syntax: "proto2"
dependency: "routertest/xbase.proto"
extension { name: "note" number: 100 label: LABEL_OPTIONAL type: TYPE_STRING extendee: ".routertest.xbase.v1.Base" }`)
			return files, extensions, "routertest.xbase.v1"
		},
	} {
		t.Run(name, func(t *testing.T) {
			files, extensionFile, basePackage := nodeFiles(t)
			conn, streams := startExtensionNode(t, files, extensionFile)
			g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
			extension := extensionFile.Extensions().Get(0).FullName()
			body := []byte(fmt.Sprintf(`{"detail":{"@type":"type.googleapis.com/%s.Base","id":"IDVALUE","[%s]":"NOTEVALUE"}}`, basePackage, extension))
			convert := func() []byte {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				msg := dynamic.NewMessage(anyHolder())
				require.NoError(t, g.parseInputMessage(ctx, body, msg))
				raw, err := msg.Marshal()
				require.NoError(t, err)
				return raw
			}

			raw := convert()
			require.True(t, bytes.Contains(raw, []byte("IDVALUE")), "the type's own field")
			require.True(t, bytes.Contains(raw, []byte("NOTEVALUE")), "the extension the node declares")
			asked := streams.Load()
			raw = convert()
			require.True(t, bytes.Contains(raw, []byte("NOTEVALUE")))
			require.Equal(t, asked, streams.Load(), "the type and its extensions are not asked again within the reflection-timeout")
		})
	}
}

// Only a message with an extension range can have extensions, so a conversion of a type without one, as
// every proto3 message is, asks the node for the type alone.
func TestGRPCParseInputMessage_ATypeWithoutAnExtensionRangeAsksTheNodeForNoExtensions(t *testing.T) {
	files := new(protoregistry.Files)
	nodeFile(t, files, `name: "routertest/plain.proto" package: "routertest.plain.v1" syntax: "proto3"
message_type { name: "Plain" field { name: "id" number: 1 label: LABEL_OPTIONAL type: TYPE_STRING json_name: "id" } }`)
	conn, streams := startExtensionNode(t, files, nil)
	g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	msg := dynamic.NewMessage(anyHolder())
	require.NoError(t, g.parseInputMessage(ctx, []byte(`{"detail":{"@type":"type.googleapis.com/routertest.plain.v1.Plain","id":"IDVALUE"}}`), msg))
	require.Equal(t, int32(1), streams.Load(), "the type's lookup only")
}

// A type's extension read keeps the resolver's rules, as the conversion's type lookups do. It asks
// nothing of a node remembered as serving no reflection. It waits for the node's reflection while
// another lookup of a name the node does not list has it, so it asks nothing when that lookup keeps it
// for the whole reflection-timeout. And one running read of a type is shared by the conversions that
// ask for it meanwhile.
func TestGRPCParseInputMessage_ATypesExtensionReadKeepsTheResolversBounds(t *testing.T) {
	const body = `{"detail":{"@type":"type.googleapis.com/routertest.xbase.v1.Base","id":"IDVALUE","[routertest.xext.v1.note]":"NOTEVALUE"}}`
	// start serves a node whose type routertest.xbase.v1.Base has an extension another of its files
	// declares. The connection already holds the type's file, as when a service file the router read
	// imports it, so a conversion asks the node for the type's extensions alone.
	start := func(t *testing.T, gate <-chan struct{}) (*GRPCDirectRPCConnection, *atomic.Int32) {
		t.Helper()
		files := new(protoregistry.Files)
		base := nodeFile(t, files, `name: "routertest/xbase.proto" package: "routertest.xbase.v1" syntax: "proto2"
message_type { name: "Base" field { name: "id" number: 1 label: LABEL_OPTIONAL type: TYPE_STRING } extension_range { start: 100 end: 200 } }`)
		extensions := nodeFile(t, files, `name: "routertest/xext.proto" package: "routertest.xext.v1" syntax: "proto2"
dependency: "routertest/xbase.proto"
extension { name: "note" number: 100 label: LABEL_OPTIONAL type: TYPE_STRING extendee: ".routertest.xbase.v1.Base" }`)
		conn, streams := startGatedExtensionNode(t, files, extensions, gate)
		g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
		held, err := desc.WrapFile(base)
		require.NoError(t, err)
		g.resolver.hold(held)
		return g, streams
	}
	// convert converts body, and returns the message it would send.
	convert := func(g *GRPCDirectRPCConnection) ([]byte, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		msg := dynamic.NewMessage(anyHolder())
		if err := g.parseInputMessage(ctx, []byte(body), msg); err != nil {
			return nil, err
		}
		return msg.Marshal()
	}
	open := make(chan struct{})
	close(open)

	t.Run("a node remembered as serving no reflection is not asked", func(t *testing.T) {
		g, streams := start(t, open)
		g.resolver.noteNodeServesNoReflection()
		_, _ = convert(g)
		require.Zero(t, streams.Load(), "the read is not sent")
	})
	t.Run("a node whose reflection another lookup has is not asked", func(t *testing.T) {
		g, streams := start(t, open)
		g.nodeUrl.GrpcConfig.ReflectionTimeout = 300 * time.Millisecond
		g.resolver.place <- struct{}{} // another lookup of a name the node does not list has it
		t.Cleanup(func() { <-g.resolver.place })
		_, _ = convert(g)
		require.Zero(t, streams.Load(), "the read waited for the node's reflection, and was not made")
	})
	t.Run("one running read is shared", func(t *testing.T) {
		gate := make(chan struct{})
		g, streams := start(t, gate)
		const conversions = 4
		type result struct {
			raw []byte
			err error
		}
		results := make(chan result, conversions)
		var wg sync.WaitGroup
		run := func() {
			defer wg.Done()
			raw, err := convert(g)
			results <- result{raw: raw, err: err}
		}
		wg.Add(1)
		go run()
		require.Eventually(t, func() bool { return streams.Load() == 1 }, 5*time.Second, 5*time.Millisecond,
			"the first conversion's read reaches the node")
		for range conversions - 1 {
			wg.Add(1)
			go run()
		}
		time.Sleep(200 * time.Millisecond) // the others ask for the type's extensions while the read runs
		close(gate)
		wg.Wait()
		close(results)
		require.Equal(t, int32(1), streams.Load(), "one read of the type's extensions")
		for converted := range results {
			require.NoError(t, converted.err)
			require.True(t, bytes.Contains(converted.raw, []byte("NOTEVALUE")), "every conversion has the extension the shared read found")
		}
	})
}

// The resolver's memory of a symbol the node said it does not describe reads, for the router's
// reflection snapshot, as the node's own answer did: the name was not found, not a lookup that failed.
// A lookup the resolver did not make reads as not sent, not as the node's failure.
func TestReflectionSnapshot_ARememberedNotDescribedAnswerIsNoFailedLookup(t *testing.T) {
	conn, _ := startStreamCountingNode(t, true, 0)
	g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
	snapshot := takeSnapshot(t, g)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const unknown = "routertest.unknown.v1.Message"
	body := []byte(fmt.Sprintf(`{"detail":{"@type":"type.googleapis.com/%s","a":1}}`, unknown))
	require.ErrorIs(t, g.parseInputMessage(ctx, body, dynamic.NewMessage(anyHolder())), ErrGRPCRequestNotValidJSON)

	_, err := snapshot.LookupDescriptor(ctx, unknown)
	require.Error(t, err)
	require.True(t, dyncodec.LookupFoundNothing(err), "the remembered answer is the node's: %v", err)
	require.False(t, snapshot.LookupFailedLately(unknown), "not recorded as a failed lookup")

	require.ErrorIs(t, errLookupNotMade, dyncodec.ErrLookupNotSent)
	require.False(t, dyncodec.LookupFoundNothing(errLookupNotMade), "the node said nothing")
	require.Equal(t, "gRPC descriptor lookup not made, the node's reflection was answering another lookup", errLookupNotMade.Error())
}
