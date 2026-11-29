package routersession

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/jhump/protoreflect/desc"
	"github.com/jhump/protoreflect/dynamic"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	_ "google.golang.org/protobuf/types/known/anypb" // registers google/protobuf/any.proto, which anyHolder imports
)

// anyHolder is a request message with a google.protobuf.Any field. A JSON body's Any names its type
// in @type, and the conversion asks the node's reflection for that type.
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
		err := g.parseInputMessage(ctx, body, dynamic.NewMessage(anyHolder()), node.conn)
		require.Positive(t, node.reflectionStream.Load(), "the conversion asked the node's reflection for the type")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NotErrorIs(t, err, ErrGRPCRequestNotValidJSON)
	})

	t.Run("control: the node's reflection does not know the type", func(t *testing.T) {
		node := startSlowReflectionServer(t, 0)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := g.parseInputMessage(ctx, body, dynamic.NewMessage(anyHolder()), node.conn)
		require.Positive(t, node.reflectionStream.Load(), "the conversion asked the node's reflection for the type")
		require.ErrorIs(t, err, ErrGRPCRequestNotValidJSON)
	})
}
