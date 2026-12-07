package rpcInterfaceMessages

import (
	"context"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy"
	dyncodec "github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy/dyncodec"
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
