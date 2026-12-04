package routersession

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jhump/protoreflect/desc"
	"github.com/jhump/protoreflect/dynamic"
	"github.com/jhump/protoreflect/grpcreflect"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/reflection"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/anypb"
)

// anyHolder is a request message with a google.protobuf.Any field. A JSON body's Any names its type
// in @type, and the conversion asks the node's reflection for that type.
// over returns a connection to the node behind conn with g's grpc-config: a conversion's lookups go
// through the connection's resolver.
func over(t *testing.T, g *GRPCDirectRPCConnection, conn *grpc.ClientConn) *GRPCDirectRPCConnection {
	t.Helper()
	c := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
	c.nodeUrl.GrpcConfig = g.nodeUrl.GrpcConfig
	return c
}

var anyHolder = sync.OnceValue(func() *desc.MessageDescriptor {
	fdp := &descriptorpb.FileDescriptorProto{}
	if err := prototext.Unmarshal([]byte(`
name: "routertest/any_holder.proto" package: "routertest.anyholder.v1" syntax: "proto3"
dependency: "google/protobuf/any.proto"
message_type { name: "Holder" field { name: "detail" number: 1 label: LABEL_OPTIONAL type: TYPE_MESSAGE type_name: ".google.protobuf.Any" } }
`), fdp); err != nil {
		panic(err)
	}
	fd, err := protodesc.NewFile(fdp, protoregistry.GlobalFiles)
	if err != nil {
		panic(err)
	}
	md, err := desc.WrapMessage(fd.Messages().ByName("Holder"))
	if err != nil {
		panic(err)
	}
	return md
})

// A conversion that fails because the attempt's own deadline cut off a lookup it needed ends as that
// deadline, not as the caller's mistake (MAG-5676). The body's Any names a type only the node's
// reflection could resolve, and the node's reflection does not answer. Read as the caller's mistake,
// the relay would end INVALID_ARGUMENT and not be retried, though a node that answers its reflection
// in time may serve the request. The same lookup answered "not found" in time is the caller's.
func TestGRPCParseInputMessage_ALookupTheDeadlineCutOffIsNotTheCallersMistake(t *testing.T) {
	body := []byte(`{"detail":{"@type":"type.googleapis.com/routertest.anyholder.v1.Unknown","a":1}}`)
	g := &GRPCDirectRPCConnection{}

	t.Run("the node's reflection does not answer before the deadline", func(t *testing.T) {
		node := startSlowReflectionServer(t, 10*time.Second)
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		err := over(t, g, node.conn).parseInputMessage(ctx, body, dynamic.NewMessage(anyHolder()))
		require.Positive(t, node.reflectionStream.Load(), "the conversion asked the node's reflection for the type")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NotErrorIs(t, err, ErrGRPCRequestNotValidJSON)
	})

	t.Run("control: the node's reflection does not know the type", func(t *testing.T) {
		node := startSlowReflectionServer(t, 0)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := over(t, g, node.conn).parseInputMessage(ctx, body, dynamic.NewMessage(anyHolder()))
		require.Positive(t, node.reflectionStream.Load(), "the conversion asked the node's reflection for the type")
		require.ErrorIs(t, err, ErrGRPCRequestNotValidJSON)
	})
}

// A conversion that fails because the node's reflection failed the lookup of the type a body's Any
// names is that node's gap, not the caller's mistake (MAG-5676). The library reports the failure only
// as an unknown type, so it read as the caller's and ended the relay, though a node whose reflection
// answers could serve the request. It is ErrTypeLookupFailed, which is tried on another provider.
// The error keeps the lookup's status and none of the node's text.
func TestGRPCParseInputMessage_ALookupTheNodeFailedIsNotTheCallersMistake(t *testing.T) {
	body := []byte(`{"detail":{"@type":"type.googleapis.com/routertest.anyholder.v1.Unknown","a":1}}`)
	g := &GRPCDirectRPCConnection{}
	for _, code := range []codes.Code{codes.ResourceExhausted, codes.Unavailable, codes.Internal, codes.Unimplemented} {
		t.Run(code.String(), func(t *testing.T) {
			conn, asked := startFailingReflectionServer(t, code)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err := over(t, g, conn).parseInputMessage(ctx, body, dynamic.NewMessage(anyHolder()))
			require.Positive(t, asked.Load(), "the node's reflection was asked for the type, and failed")
			require.ErrorIs(t, err, ErrTypeLookupFailed)
			require.NotErrorIs(t, err, ErrGRPCRequestNotValidJSON)
			require.NotContains(t, err.Error(), "node-text", "the node's own text is not kept")
		})
	}
}

// startFailingReflectionServer starts a node over bufconn whose reflection streams all fail with
// code, with a message the error must not carry. asked counts the reflection streams opened on it.
func startFailingReflectionServer(t *testing.T, code codes.Code) (conn *grpc.ClientConn, asked *atomic.Int32) {
	t.Helper()
	asked = &atomic.Int32{}
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if strings.Contains(info.FullMethod, "ServerReflectionInfo") {
			asked.Add(1)
			return status.Error(code, "node-text at 10.0.0.1:9090")
		}
		return handler(srv, ss)
	}))
	reflection.Register(srv)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn, asked
}

// incompleteReflectionFiles are a payload type in a file that imports another, as a node describes
// them: routertest.anyholder.v1.Payload has a field of a type from the imported file.
var incompleteReflectionFiles = sync.OnceValue(func() *protoregistry.Files {
	files := new(protoregistry.Files)
	for _, text := range []string{`
name: "routertest/anyholder_note.proto" package: "routertest.anyholder.v1" syntax: "proto3"
message_type { name: "Note" field { name: "text" number: 1 label: LABEL_OPTIONAL type: TYPE_STRING } }
`, `
name: "routertest/anyholder_payload.proto" package: "routertest.anyholder.v1" syntax: "proto3"
dependency: "routertest/anyholder_note.proto"
message_type { name: "Payload" field { name: "note" number: 1 label: LABEL_OPTIONAL type: TYPE_MESSAGE type_name: ".routertest.anyholder.v1.Note" } }
`} {
		fdp := &descriptorpb.FileDescriptorProto{}
		if err := prototext.Unmarshal([]byte(text), fdp); err != nil {
			panic(err)
		}
		fd, err := protodesc.NewFile(fdp, files)
		if err != nil {
			panic(err)
		}
		if err := files.RegisterFile(fd); err != nil {
			panic(err)
		}
	}
	return files
})

// startPayloadReflectionServer starts a node whose reflection describes incompleteReflectionFiles.
// With incomplete set, it gives the payload's file without the file that file imports, and answers
// NotFound when asked for that import, as a node whose reflection lacks a dependency does.
func startPayloadReflectionServer(t *testing.T, incomplete bool) *grpc.ClientConn {
	t.Helper()
	var options []grpc.ServerOption
	if incomplete {
		options = append(options, grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
			if info.FullMethod != reflectionv1.ServerReflection_ServerReflectionInfo_FullMethodName {
				return next(srv, ss)
			}
			return next(srv, &importWithheld{ServerStream: ss, withheld: "routertest/anyholder_note.proto"})
		}))
	}
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(options...)
	reflectionv1.RegisterServerReflectionServer(srv, reflection.NewServerV1(reflection.ServerOptions{
		Services:           srv,
		DescriptorResolver: incompleteReflectionFiles(),
		ExtensionResolver:  new(protoregistry.Types),
	}))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// importWithheld is a reflection stream that leaves the withheld file out of every answer, and answers
// a request for it with NotFound.
type importWithheld struct {
	grpc.ServerStream
	withheld     string
	askedForFile bool
}

func (s *importWithheld) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	request, isRequest := m.(*reflectionv1.ServerReflectionRequest)
	s.askedForFile = isRequest && request.GetFileByFilename() == s.withheld
	return nil
}

func (s *importWithheld) SendMsg(m any) error {
	response, isResponse := m.(*reflectionv1.ServerReflectionResponse)
	if !isResponse {
		return s.ServerStream.SendMsg(m)
	}
	if s.askedForFile {
		response.MessageResponse = &reflectionv1.ServerReflectionResponse_ErrorResponse{
			ErrorResponse: &reflectionv1.ErrorResponse{ErrorCode: int32(codes.NotFound), ErrorMessage: "file not found"},
		}
		return s.ServerStream.SendMsg(response)
	}
	if files := response.GetFileDescriptorResponse(); files != nil {
		kept := make([][]byte, 0, len(files.GetFileDescriptorProto()))
		for _, raw := range files.GetFileDescriptorProto() {
			fdp := &descriptorpb.FileDescriptorProto{}
			if err := proto.Unmarshal(raw, fdp); err == nil && fdp.GetName() == s.withheld {
				continue
			}
			kept = append(kept, raw)
		}
		files.FileDescriptorProto = kept
	}
	return s.ServerStream.SendMsg(response)
}

// The conversion's failure is the node's only when it came from a lookup the node failed (MAG-5676).
// A node whose reflection gives the payload type's file but not a file it imports has an incomplete
// reflection, which is that node's gap, not the caller's: grpcreflect reports it as the symbol not
// found, caused by the missing file. A lookup that failed while the parser found the type elsewhere
// (a well-known type) did not cause the failure, which is then the request's own. And the node's
// failed lookup is seen in hybrid mode too, where the descriptor source folds it into its own miss.
func TestGRPCParseInputMessage_TheFailureIsTheNodesOnlyWhenItsLookupCausedIt(t *testing.T) {
	g := &GRPCDirectRPCConnection{}
	payload := []byte(`{"detail":{"@type":"type.googleapis.com/routertest.anyholder.v1.Payload","note":{"text":"x"}}}`)
	convert := func(t *testing.T, g *GRPCDirectRPCConnection, conn *grpc.ClientConn, body []byte) error {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return over(t, g, conn).parseInputMessage(ctx, body, dynamic.NewMessage(anyHolder()))
	}

	t.Run("control: a node whose reflection is complete converts the body", func(t *testing.T) {
		require.NoError(t, convert(t, g, startPayloadReflectionServer(t, false), payload))
	})
	t.Run("a node whose reflection lacks an import the type's file needs", func(t *testing.T) {
		err := convert(t, g, startPayloadReflectionServer(t, true), payload)
		require.ErrorIs(t, err, ErrTypeLookupFailed)
		require.NotErrorIs(t, err, ErrGRPCRequestNotValidJSON)
	})
	t.Run("a well-known type with a wrong value, while the node's reflection fails", func(t *testing.T) {
		wrongValue := []byte(`{"detail":{"@type":"type.googleapis.com/google.protobuf.Duration","value":5}}`)
		conn, asked := startFailingReflectionServer(t, codes.ResourceExhausted)
		err := convert(t, g, conn, wrongValue)
		require.Zero(t, asked.Load(), "the router links the well-known types, so the node is not asked for one")
		require.ErrorIs(t, err, ErrGRPCRequestNotValidJSON, "the type was read locally, so the value is the caller's")
		require.NotErrorIs(t, err, ErrTypeLookupFailed)
	})
	t.Run("hybrid mode, whose source folds the node's failure into its own miss", func(t *testing.T) {
		protoset := filepath.Join(t.TempDir(), "anyholder.pb")
		set := &descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{
			protodesc.ToFileDescriptorProto(anypb.File_google_protobuf_any_proto),
			protodesc.ToFileDescriptorProto(anyHolder().UnwrapMessage().ParentFile()),
		}}
		raw, err := proto.Marshal(set)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(protoset, raw, 0o600))
		hybrid := &GRPCDirectRPCConnection{nodeUrl: common.NodeUrl{GrpcConfig: common.GrpcConfig{
			DescriptorSource:  common.GrpcDescriptorSourceHybrid,
			DescriptorSetPath: protoset,
		}}}
		unknown := []byte(`{"detail":{"@type":"type.googleapis.com/routertest.anyholder.v1.Unknown","a":1}}`)
		conn, asked := startFailingReflectionServer(t, codes.Unavailable)
		err = convert(t, hybrid, conn, unknown)
		require.Positive(t, asked.Load(), "the node's reflection was asked for the type, and failed")
		require.ErrorIs(t, err, ErrTypeLookupFailed)

		// The node answering that it does not describe the type is still the caller's in hybrid mode:
		// the source's own miss, which names both halves, is not taken for the node's failure.
		err = convert(t, hybrid, startSlowReflectionServer(t, 0).conn, unknown)
		require.ErrorIs(t, err, ErrGRPCRequestNotValidJSON)
		require.NotErrorIs(t, err, ErrTypeLookupFailed)
	})
}

// A failed lookup decides a conversion's failure only through the error the lookup itself returned,
// or through the parser's own report that it could not resolve the looked-up type, compared whole:
// alone, or after the prefix jsonpb gives the error of a message nested in a google.protobuf.Any
// (MAG-5676). The same report within other text, or for another type, does not.
func TestReflectionLookups_AFailedLookupIsBehindOnlyItsOwnErrorOrTheParsersWholeReport(t *testing.T) {
	lookupErr := status.Error(codes.ResourceExhausted, "reflection is rate limited")
	lookups := &reflectionLookups{failed: map[string]error{"routertest.anyholder.v1.Payload": lookupErr}}
	report := `unknown message type "routertest.anyholder.v1.Payload"`
	nested := func(text string) string {
		return "can't unmarshal Any nested proto type.googleapis.com/google.protobuf.Any: " + text
	}
	for _, tc := range []struct {
		name   string
		err    error
		behind bool
	}{
		{"the parser's report of the type", errors.New(report), true},
		{"the report for a type in an Any", errors.New(nested(report)), true},
		{"the report for a type in an Any in an Any", errors.New(nested(nested(report))), true},
		{"the lookup's own error, wrapped", fmt.Errorf("conversion: %w", lookupErr), true},
		{"the report after other text", errors.New("other text: " + report), false},
		{"the report before other text", errors.New(report + " other text"), false},
		{"the report after other text, in an Any", errors.New(nested("other text: " + report)), false},
		{"the report of another type", errors.New(`unknown message type "routertest.anyholder.v1.Other"`), false},
		{"the lookup's text, not its error", errors.New(lookupErr.Error()), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.behind {
				require.Equal(t, lookupErr, lookups.failedLookupBehind(tc.err))
			} else {
				require.Nil(t, lookups.failedLookupBehind(tc.err))
			}
		})
	}
}

// A type only the node could describe, in an Any inside an Any, whose lookup the node failed, is the
// node's gap (MAG-5676), whether the method's request holds the Any in a field or is an Any itself.
func TestGRPCParseInputMessage_ATypeInAnAnyInsideAnAnyTheNodeFailedToLookUpIsTheNodesGap(t *testing.T) {
	inAnAny := `{"@type":"type.googleapis.com/google.protobuf.Any","value":{"@type":"type.googleapis.com/routertest.anyholder.v1.Unknown","a":1}}`
	anyMessage, err := desc.LoadMessageDescriptorForMessage(&anypb.Any{})
	require.NoError(t, err)
	g := &GRPCDirectRPCConnection{}
	for _, tc := range []struct {
		name  string
		input *desc.MessageDescriptor
		body  string
	}{
		{"the request holds the Any in a field", anyHolder(), `{"detail":` + inAnAny + `}`},
		{"the request is an Any", anyMessage, inAnAny},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, asked := startFailingReflectionServer(t, codes.ResourceExhausted)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err := over(t, g, conn).parseInputMessage(ctx, []byte(tc.body), dynamic.NewMessage(tc.input))
			require.Positive(t, asked.Load(), "the node's reflection was asked for the type, and failed")
			require.ErrorIs(t, err, ErrTypeLookupFailed)
			require.NotErrorIs(t, err, ErrGRPCRequestNotValidJSON)
			require.NotContains(t, err.Error(), "node-text", "the node's own text is not kept")
		})
	}
}

// nestedPayloadFiles are a node's own definitions of two payload types: routertest.nested.v1.Inner,
// and routertest.nested.v1.Outer, which holds Anys in a field, a repeated field and a map.
var nestedPayloadFiles = sync.OnceValue(func() *protoregistry.Files {
	files := new(protoregistry.Files)
	if err := files.RegisterFile(anypb.File_google_protobuf_any_proto); err != nil {
		panic(err)
	}
	for _, text := range []string{`
name: "routertest/nested_inner.proto" package: "routertest.nested.v1" syntax: "proto3"
message_type { name: "Inner" field { name: "a" number: 1 label: LABEL_OPTIONAL type: TYPE_INT32 json_name: "a" } }
`, `
name: "routertest/nested_outer.proto" package: "routertest.nested.v1" syntax: "proto3"
dependency: "google/protobuf/any.proto"
message_type {
  name: "Outer"
  field { name: "inner" number: 1 label: LABEL_OPTIONAL type: TYPE_MESSAGE type_name: ".google.protobuf.Any" json_name: "inner" }
  field { name: "items" number: 2 label: LABEL_REPEATED type: TYPE_MESSAGE type_name: ".google.protobuf.Any" json_name: "items" }
  field { name: "by_key" number: 3 label: LABEL_REPEATED type: TYPE_MESSAGE type_name: ".routertest.nested.v1.Outer.ByKeyEntry" json_name: "byKey" }
  nested_type {
    name: "ByKeyEntry"
    field { name: "key" number: 1 label: LABEL_OPTIONAL type: TYPE_STRING json_name: "key" }
    field { name: "value" number: 2 label: LABEL_OPTIONAL type: TYPE_MESSAGE type_name: ".google.protobuf.Any" json_name: "value" }
    options { map_entry: true }
  }
}
`} {
		fdp := &descriptorpb.FileDescriptorProto{}
		if err := prototext.Unmarshal([]byte(text), fdp); err != nil {
			panic(err)
		}
		fd, err := protodesc.NewFile(fdp, files)
		if err != nil {
			panic(err)
		}
		if err := files.RegisterFile(fd); err != nil {
			panic(err)
		}
	}
	return files
})

// anyShapesHolder is a request message that holds Anys in a repeated field, a map and a message
// field. Its file imports neither of nestedPayloadFiles, so their types come from the node.
var anyShapesHolder = sync.OnceValue(func() *desc.MessageDescriptor {
	fdp := &descriptorpb.FileDescriptorProto{}
	if err := prototext.Unmarshal([]byte(`
name: "routertest/any_shapes_holder.proto" package: "routertest.anyshapes.v1" syntax: "proto3"
dependency: "google/protobuf/any.proto"
message_type {
  name: "Holder"
  field { name: "items" number: 1 label: LABEL_REPEATED type: TYPE_MESSAGE type_name: ".google.protobuf.Any" json_name: "items" }
  field { name: "by_key" number: 2 label: LABEL_REPEATED type: TYPE_MESSAGE type_name: ".routertest.anyshapes.v1.Holder.ByKeyEntry" json_name: "byKey" }
  field { name: "sub" number: 3 label: LABEL_OPTIONAL type: TYPE_MESSAGE type_name: ".routertest.anyshapes.v1.Sub" json_name: "sub" }
  nested_type {
    name: "ByKeyEntry"
    field { name: "key" number: 1 label: LABEL_OPTIONAL type: TYPE_STRING json_name: "key" }
    field { name: "value" number: 2 label: LABEL_OPTIONAL type: TYPE_MESSAGE type_name: ".google.protobuf.Any" json_name: "value" }
    options { map_entry: true }
  }
}
message_type { name: "Sub" field { name: "detail" number: 1 label: LABEL_OPTIONAL type: TYPE_MESSAGE type_name: ".google.protobuf.Any" json_name: "detail" } }
`), fdp); err != nil {
		panic(err)
	}
	fd, err := protodesc.NewFile(fdp, protoregistry.GlobalFiles)
	if err != nil {
		panic(err)
	}
	md, err := desc.WrapMessage(fd.Messages().ByName("Holder"))
	if err != nil {
		panic(err)
	}
	return md
})

// innerLookupFails is a reflection stream that ends with RESOURCE_EXHAUSTED when it is asked for
// routertest.nested.v1.Inner, and answers every other lookup. failed counts those lookups.
type innerLookupFails struct {
	grpc.ServerStream
	failed *atomic.Int32
}

func (s innerLookupFails) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	if request, isRequest := m.(*reflectionv1.ServerReflectionRequest); isRequest && request.GetFileContainingSymbol() == "routertest.nested.v1.Inner" {
		s.failed.Add(1)
		return status.Error(codes.ResourceExhausted, "reflection is rate limited")
	}
	return nil
}

// startNestedPayloadNode starts a node whose reflection describes nestedPayloadFiles. With failInner
// set, its reflection fails the lookup of routertest.nested.v1.Inner (innerLookupFails), and
// innerFailed counts those failures.
func startNestedPayloadNode(t *testing.T, failInner bool) (conn *grpc.ClientConn, innerFailed *atomic.Int32) {
	t.Helper()
	innerFailed = &atomic.Int32{}
	var options []grpc.ServerOption
	if failInner {
		options = append(options, grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
			if info.FullMethod != reflectionv1.ServerReflection_ServerReflectionInfo_FullMethodName {
				return next(srv, ss)
			}
			return next(srv, innerLookupFails{ServerStream: ss, failed: innerFailed})
		}))
	}
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(options...)
	reflectionv1.RegisterServerReflectionServer(srv, reflection.NewServerV1(reflection.ServerOptions{
		Services:           srv,
		DescriptorResolver: nestedPayloadFiles(),
		ExtensionResolver:  new(protoregistry.Types),
	}))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn, innerFailed
}

// A type the node failed to look up is the node's gap wherever its Any sits (MAG-5676): in a payload
// the node describes, in a repeated Any or a map of Any, in a message field, in an Any inside an Any,
// and in a request that is an Any itself. The same body converts on a node whose reflection answers.
func TestGRPCParseInputMessage_ATypeTheNodeFailedToLookUpIsTheNodesGapWhereverItsAnySits(t *testing.T) {
	const inner = `{"@type":"type.googleapis.com/routertest.nested.v1.Inner","a":1}`
	outer := func(field string) string {
		return `{"@type":"type.googleapis.com/routertest.nested.v1.Outer",` + field + `}`
	}
	anyMessage, err := desc.LoadMessageDescriptorForMessage(&anypb.Any{})
	require.NoError(t, err)
	g := &GRPCDirectRPCConnection{}
	for _, tc := range []struct {
		name  string
		input *desc.MessageDescriptor
		body  string
	}{
		{"in a field of a payload the node describes", anyHolder(), `{"detail":` + outer(`"inner":`+inner) + `}`},
		{"in a repeated Any of that payload", anyHolder(), `{"detail":` + outer(`"items":[`+inner+`]`) + `}`},
		{"in a map of Any of that payload", anyHolder(), `{"detail":` + outer(`"byKey":{"k":`+inner+`}`) + `}`},
		{"in the request's repeated Any", anyShapesHolder(), `{"items":[` + inner + `]}`},
		{"in the request's map of Any", anyShapesHolder(), `{"byKey":{"k":` + inner + `}}`},
		{"in a message field of the request", anyShapesHolder(), `{"sub":{"detail":` + inner + `}}`},
		{"in a payload the node describes, in an Any inside an Any", anyHolder(), `{"detail":{"@type":"type.googleapis.com/google.protobuf.Any","value":` + outer(`"inner":`+inner) + `}}`},
		{"in a payload the node describes, in a request that is an Any", anyMessage, outer(`"inner":` + inner)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			convert := func(conn *grpc.ClientConn) error {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				return over(t, g, conn).parseInputMessage(ctx, []byte(tc.body), dynamic.NewMessage(tc.input))
			}
			answering, _ := startNestedPayloadNode(t, false)
			require.NoError(t, convert(answering), "a node whose reflection answers")

			failing, innerFailed := startNestedPayloadNode(t, true)
			err := convert(failing)
			require.Positive(t, innerFailed.Load(), "the node's reflection was asked for the inner type, and failed")
			require.ErrorIs(t, err, ErrTypeLookupFailed)
			require.NotErrorIs(t, err, ErrGRPCRequestNotValidJSON)
		})
	}
}

// An Any that names a type the router links (here google.rpc.Status) and the node does not describe
// is converted with the router's own definition of that type (MAG-5676), whether the method's request
// holds the Any in a field or is an Any itself.
func TestGRPCParseInputMessage_AnAnyNamingATypeTheRouterLinksIsConvertedWithItsDefinition(t *testing.T) {
	const status = `{"@type":"type.googleapis.com/google.rpc.Status","code":3,"message":"m"}`
	anyMessage, err := desc.LoadMessageDescriptorForMessage(&anypb.Any{})
	require.NoError(t, err)
	// typeURL is the type url of the converted Any, which the input holds as a generated or a
	// dynamic message.
	typeURL := func(t *testing.T, converted any) string {
		switch message := converted.(type) {
		case *anypb.Any:
			return message.GetTypeUrl()
		case *dynamic.Message:
			url, isString := message.GetFieldByName("type_url").(string)
			require.True(t, isString)
			return url
		}
		require.Failf(t, "not an Any", "%T", converted)
		return ""
	}
	g := &GRPCDirectRPCConnection{}
	for _, tc := range []struct {
		name      string
		input     *desc.MessageDescriptor
		body      string
		converted func(*dynamic.Message) any
	}{
		{"the request holds the Any in a field", anyHolder(), `{"detail":` + status + `}`, func(m *dynamic.Message) any { return m.GetFieldByName("detail") }},
		{"the request is an Any", anyMessage, status, func(m *dynamic.Message) any { return m }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node, _ := startNestedPayloadNode(t, false) // its reflection does not describe google.rpc.Status
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			input := dynamic.NewMessage(tc.input)
			require.NoError(t, over(t, g, node).parseInputMessage(ctx, []byte(tc.body), input))
			require.Equal(t, "type.googleapis.com/google.rpc.Status", typeURL(t, tc.converted(input)))
		})
	}
}

// A type name no node can describe is the caller's mistake on every node, answered without asking
// the node (MAG-5676): a name that is not a protobuf full name, and a full name whose reflection
// request is larger than a gRPC server accepts by default.
func TestGRPCParseInputMessage_ANameNoNodeCanDescribeIsTheCallersWithoutAskingTheNode(t *testing.T) {
	answering := func(t *testing.T) (*grpc.ClientConn, *atomic.Int32) {
		node := startSlowReflectionServer(t, 0)
		return node.conn, &node.reflectionStream
	}
	failing := func(t *testing.T) (*grpc.ClientConn, *atomic.Int32) {
		return startFailingReflectionServer(t, codes.ResourceExhausted)
	}
	g := &GRPCDirectRPCConnection{}
	for _, name := range []struct{ label, name string }{
		{"not a full name", "not a type name!"},
		{"a full name too long to ask for", "routertest.anyholder.v1." + strings.Repeat("a", 5<<20)},
	} {
		for _, node := range []struct {
			label string
			start func(*testing.T) (*grpc.ClientConn, *atomic.Int32)
		}{{"a node that answers its reflection", answering}, {"a node whose reflection fails", failing}} {
			t.Run(name.label+", "+node.label, func(t *testing.T) {
				conn, asked := node.start(t)
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				body := []byte(`{"detail":{"@type":"type.googleapis.com/` + name.name + `","a":1}}`)
				err := over(t, g, conn).parseInputMessage(ctx, body, dynamic.NewMessage(anyHolder()))
				require.Zero(t, asked.Load(), "the node's reflection was not asked")
				require.ErrorIs(t, err, ErrGRPCRequestNotValidJSON)
				require.NotErrorIs(t, err, ErrTypeLookupFailed)
			})
		}
	}
}

// nodeMayDescribe's size bound is a default gRPC server's (MAG-5676): such a node answers a
// reflection request of exactly that size, and refuses one a byte larger with RESOURCE_EXHAUSTED.
func TestNodeMayDescribe_TheSizeBoundIsADefaultGRPCServers(t *testing.T) {
	requestSize := func(name string) int {
		return proto.Size(&reflectionv1.ServerReflectionRequest{
			MessageRequest: &reflectionv1.ServerReflectionRequest_FileContainingSymbol{FileContainingSymbol: name},
		})
	}
	const prefix = "routertest.anyholder.v1."
	nameLength := defaultGRPCServerMaxReceiveMessageSize - protowire.SizeTag(4) - protowire.SizeVarint(uint64(defaultGRPCServerMaxReceiveMessageSize))
	atBound := prefix + strings.Repeat("a", nameLength-len(prefix))
	overBound := atBound + "a"
	require.Equal(t, defaultGRPCServerMaxReceiveMessageSize, requestSize(atBound))
	require.True(t, nodeMayDescribe(atBound))
	require.False(t, nodeMayDescribe(overBound))

	// A node with grpc-go's defaults, dialed with the router's receive limit, as the router dials.
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	reflection.Register(srv)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(common.GRPCMaxCallRecvMsgSize)),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	lookup := func(name string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		client := grpcreflect.NewClientAuto(ctx, conn)
		defer client.Reset()
		_, err := client.FileContainingSymbol(name)
		return err
	}
	require.True(t, grpcreflect.IsElementNotFoundError(lookup(atBound)), "the node answers a request of the bound's size")
	require.Equal(t, codes.ResourceExhausted, status.Code(lookup(overBound)), "the node refuses a larger one")
}

// deadlinePassedTimerPending is a context whose deadline has passed while its own timer has not fired
// yet, so Err is still nil. A node that enforces the deadline a call carries can end a lookup with
// DEADLINE_EXCEEDED in that window.
type deadlinePassedTimerPending struct{ context.Context }

func (deadlinePassedTimerPending) Deadline() (time.Time, bool) {
	return time.Now().Add(-time.Millisecond), true
}

func (deadlinePassedTimerPending) Err() error { return nil }

// A lookup that ended because the attempt's deadline passed is that deadline, even when the
// context's own timer has not fired yet. Read from ctx.Err() alone, the node's DEADLINE_EXCEEDED for
// the lookup won that race now and then, and the attempt read as the node's gap (MAG-5676).
func TestGRPCParseInputMessage_ALookupEndedAtThePassedDeadlineIsThatDeadline(t *testing.T) {
	body := []byte(`{"detail":{"@type":"type.googleapis.com/routertest.anyholder.v1.Unknown","a":1}}`)
	node := startSlowReflectionServer(t, 0)
	g := &GRPCDirectRPCConnection{}
	err := over(t, g, node.conn).parseInputMessage(deadlinePassedTimerPending{context.Background()}, body, dynamic.NewMessage(anyHolder()))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NotErrorIs(t, err, ErrTypeLookupFailed, "the deadline, not the node's gap")
	require.NotErrorIs(t, err, ErrGRPCRequestNotValidJSON)
}
