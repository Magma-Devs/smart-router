package rpcInterfaceMessages

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy"
	dyncodec "github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy/dyncodec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

// missingFieldSnapshot holds one file, pkg/svc.proto: service pkg.Svc, whose method Get takes a
// pkg.Req with an int64 height = 1 and a field of type .pkg.Missing. The snapshot does not hold
// pkg.Missing, and answers a lookup of it as a GRPCReflectionSnapshot answers a name it lacks and
// cannot (or, lately, did not) look up: with protoregistry.NotFound itself.
type missingFieldSnapshot struct{ files *protoregistry.Files }

func newMissingFieldSnapshot(t *testing.T) missingFieldSnapshot {
	t.Helper()
	optional := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum()
	fdp := &descriptorpb.FileDescriptorProto{
		Name:    proto.String("pkg/svc.proto"),
		Package: proto.String("pkg"),
		Syntax:  proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: proto.String("Req"),
			Field: []*descriptorpb.FieldDescriptorProto{
				{Name: proto.String("height"), JsonName: proto.String("height"), Number: proto.Int32(1), Label: optional, Type: descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum()},
				{Name: proto.String("missing"), JsonName: proto.String("missing"), Number: proto.Int32(2), Label: optional, Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: proto.String(".pkg.Missing")},
			},
		}},
		Service: []*descriptorpb.ServiceDescriptorProto{{
			Name:   proto.String("Svc"),
			Method: []*descriptorpb.MethodDescriptorProto{{Name: proto.String("Get"), InputType: proto.String(".pkg.Req"), OutputType: proto.String(".pkg.Req")}},
		}},
	}
	file, err := protodesc.FileOptions{AllowUnresolvable: true}.New(fdp, new(protoregistry.Files))
	require.NoError(t, err)
	files := new(protoregistry.Files)
	require.NoError(t, files.RegisterFile(file))
	return missingFieldSnapshot{files: files}
}

func (missingFieldSnapshot) ServiceNames() []string { return []string{"pkg.Svc"} }

func (s missingFieldSnapshot) FindFileByPath(path string) (protoreflect.FileDescriptor, error) {
	return s.files.FindFileByPath(path)
}

func (s missingFieldSnapshot) FindDescriptorByName(name protoreflect.FullName) (protoreflect.Descriptor, error) {
	return s.files.FindDescriptorByName(name)
}

func (s missingFieldSnapshot) LookupDescriptor(_ context.Context, name protoreflect.FullName) (protoreflect.Descriptor, error) {
	return s.files.FindDescriptorByName(name)
}

type missingFieldSource struct{ snapshot missingFieldSnapshot }

func (s missingFieldSource) ReflectionSnapshot(context.Context) (grpcproxy.ReflectionSnapshot, error) {
	return s.snapshot, nil
}

// A type the request's message names and the snapshot does not hold leaves the request's block
// readable (MAG-4563 review): the snapshot answers it with protoregistry.NotFound itself, and
// protodesc, which compares that error by identity, puts a placeholder in for the type and builds
// the method's file. A wrapped NotFound failed the whole file, so the block went unread, logged as
// an ERROR and counted under no reason.
func TestGrpcMessageGetParams_ATypeTheSnapshotLacksLeavesTheBlockReadable(t *testing.T) {
	registry := dyncodec.NewRegistry(dyncodec.NewSnapshotRemote(missingFieldSource{snapshot: newMissingFieldSnapshot(t)}))
	var reasons []string
	message := GrpcMessage{
		Msg:           protowire.AppendVarint(protowire.AppendTag(nil, 1, protowire.VarintType), 42),
		Path:          "pkg.Svc/Get",
		Registry:      registry,
		Codec:         dyncodec.NewCodec(registry),
		OnUnreadBlock: func(reason string) { reasons = append(reasons, reason) },
	}
	require.Equal(t, map[string]interface{}{"height": "42"}, message.GetParams(), "height = 42 is read")
	require.Empty(t, reasons, "the block was read")
}

// buildOfSvc is a build of pkg/svc.proto: service pkg.Svc with methods, each taking and returning a
// pkg.Req with an int64 height = 1.
func buildOfSvc(t *testing.T, methods ...string) *protoregistry.Files {
	t.Helper()
	optional := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum()
	declared := make([]*descriptorpb.MethodDescriptorProto, 0, len(methods))
	for _, method := range methods {
		declared = append(declared, &descriptorpb.MethodDescriptorProto{Name: proto.String(method), InputType: proto.String(".pkg.Req"), OutputType: proto.String(".pkg.Req")})
	}
	fdp := &descriptorpb.FileDescriptorProto{
		Name:    proto.String("pkg/svc.proto"),
		Package: proto.String("pkg"),
		Syntax:  proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{{
			Name:  proto.String("Req"),
			Field: []*descriptorpb.FieldDescriptorProto{{Name: proto.String("height"), JsonName: proto.String("height"), Number: proto.Int32(1), Label: optional, Type: descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum()}},
		}},
		Service: []*descriptorpb.ServiceDescriptorProto{{Name: proto.String("Svc"), Method: declared}},
	}
	file, err := protodesc.NewFile(fdp, new(protoregistry.Files))
	require.NoError(t, err)
	files := new(protoregistry.Files)
	require.NoError(t, files.RegisterFile(file))
	return files
}

// rebuiltSnapshot answers from whichever build of pkg/svc.proto its node serves now.
type rebuiltSnapshot struct {
	files atomic.Pointer[protoregistry.Files]
}

func (*rebuiltSnapshot) ServiceNames() []string { return []string{"pkg.Svc"} }

func (s *rebuiltSnapshot) FindFileByPath(path string) (protoreflect.FileDescriptor, error) {
	return s.files.Load().FindFileByPath(path)
}

func (s *rebuiltSnapshot) FindDescriptorByName(name protoreflect.FullName) (protoreflect.Descriptor, error) {
	return s.files.Load().FindDescriptorByName(name)
}

func (s *rebuiltSnapshot) LookupDescriptor(_ context.Context, name protoreflect.FullName) (protoreflect.Descriptor, error) {
	return s.files.Load().FindDescriptorByName(name)
}

type rebuiltSource struct{ snapshot *rebuiltSnapshot }

func (s rebuiltSource) ReflectionSnapshot(context.Context) (grpcproxy.ReflectionSnapshot, error) {
	return s.snapshot, nil
}

// logLines returns the JSON lines the log layer wrote to buf.
func logLines(t *testing.T, buf *bytes.Buffer) []map[string]interface{} {
	t.Helper()
	var lines []map[string]interface{}
	for _, raw := range bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte("\n")) {
		if len(raw) == 0 {
			continue
		}
		var line map[string]interface{}
		require.NoError(t, json.Unmarshal(raw, &line), "%s", raw)
		lines = append(lines, line)
	}
	return lines
}

// A method the snapshot holds has no unread-block reason, whatever failed (MAG-4563 review): its
// definition is not missing. Here the node's build of pkg/svc.proto gains a method after the registry
// built the file. The registry keeps the first build of each file for the process's life, so it does
// not find the new method, and raises a bare NotFound of its own though the snapshot holds it. That
// stays the error line "failed to dynamicResolve" and counts nothing, as before the counter: reading
// it as not_in_snapshot, logged at debug, said the upstream does not describe a method it serves.
func TestGrpcMessageGetParams_AMethodTheSnapshotHoldsHasNoUnreadReason(t *testing.T) {
	snapshot := &rebuiltSnapshot{}
	snapshot.files.Store(buildOfSvc(t, "Get"))
	registry := dyncodec.NewRegistry(dyncodec.NewSnapshotRemote(rebuiltSource{snapshot: snapshot}))
	var reasons []string
	request := func(path string) GrpcMessage {
		return GrpcMessage{
			Msg:           protowire.AppendVarint(protowire.AppendTag(nil, 1, protowire.VarintType), 42),
			Path:          path,
			Registry:      registry,
			Codec:         dyncodec.NewCodec(registry),
			OnUnreadBlock: func(reason string) { reasons = append(reasons, reason) },
		}
	}
	require.Equal(t, map[string]interface{}{"height": "42"}, request("pkg.Svc/Get").GetParams(), "premise: the registry builds pkg/svc.proto")

	snapshot.files.Store(buildOfSvc(t, "Get", "New"))
	_, err := snapshot.FindDescriptorByName("pkg.Svc.New")
	require.NoError(t, err, "premise: the snapshot holds the new method")
	_, err = registry.FindDescriptorByName("pkg.Svc.New")
	require.Same(t, protoregistry.NotFound, err, "premise: the registry's build of the file lacks it")

	utils.SetGlobalLoggingLevel("debug")
	var buf bytes.Buffer
	t.Cleanup(utils.SetStdLogger(zerolog.New(&buf)))
	require.Nil(t, request("pkg.Svc/New").GetParams(), "the block is unread")
	require.Empty(t, reasons, "no reason, so nothing is counted")
	var failed bool
	for _, line := range logLines(t, &buf) {
		message, _ := line["message"].(string)
		require.NotContains(t, message, "gRPC request block unread", "no debug line of the counter")
		failed = failed || (line["level"] == "error" && strings.Contains(message, "failed to dynamicResolve"))
	}
	require.True(t, failed, "the error line stays: %s", buf.String())
}
