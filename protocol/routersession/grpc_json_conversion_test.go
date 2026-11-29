package routersession

import (
	"context"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jhump/protoreflect/desc"
	"github.com/jhump/protoreflect/dynamic"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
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

// A conversion that fails because the node's reflection failed the lookup of the type a body's Any
// names is that node's gap, not the caller's mistake (MAG-5676). The library reports the failure only
// as an unknown type, so it read as the caller's and ended the relay, though a node whose reflection
// answers could serve the request. It is ErrNoMethodDescriptor, which is tried on another provider.
// The error keeps the lookup's status and none of the node's text.
func TestGRPCParseInputMessage_ALookupTheNodeFailedIsNotTheCallersMistake(t *testing.T) {
	body := []byte(`{"detail":{"@type":"type.googleapis.com/routertest.anyholder.v1.Unknown","a":1}}`)
	g := &GRPCDirectRPCConnection{}
	for _, code := range []codes.Code{codes.ResourceExhausted, codes.Unavailable, codes.Internal, codes.Unimplemented} {
		t.Run(code.String(), func(t *testing.T) {
			conn := startFailingReflectionServer(t, code)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err := g.parseInputMessage(ctx, body, dynamic.NewMessage(anyHolder()), conn)
			require.ErrorIs(t, err, ErrNoMethodDescriptor)
			require.NotErrorIs(t, err, ErrGRPCRequestNotValidJSON)
			require.NotContains(t, err.Error(), "node-text", "the node's own text is not kept")
		})
	}
}

// startFailingReflectionServer starts a node over bufconn whose reflection streams all fail with
// code, with a message the error must not carry.
func startFailingReflectionServer(t *testing.T, code codes.Code) *grpc.ClientConn {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if strings.Contains(info.FullMethod, "ServerReflectionInfo") {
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
	return conn
}
