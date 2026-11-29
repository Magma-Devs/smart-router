package routersession

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/magma-Devs/smart-router/protocol/common"
)

// anyInputFiles are a node's own definitions, which its reflection serves: a method whose request
// is a google.protobuf.Any, and a payload type for it.
var anyInputFiles = sync.OnceValue(func() *protoregistry.Files {
	files := new(protoregistry.Files)
	if err := files.RegisterFile(anypb.File_google_protobuf_any_proto); err != nil {
		panic(err)
	}
	fdp := &descriptorpb.FileDescriptorProto{}
	if err := prototext.Unmarshal([]byte(`
name: "routertest/any_input.proto" package: "routertest.anyinput.v1" syntax: "proto3"
dependency: "google/protobuf/any.proto"
message_type { name: "Payload" field { name: "note" number: 1 label: LABEL_OPTIONAL type: TYPE_STRING } }
service { name: "Node" method { name: "Call" input_type: ".google.protobuf.Any" output_type: ".google.protobuf.Any" } }
`), fdp); err != nil {
		panic(err)
	}
	fd, err := protodesc.NewFile(fdp, files)
	if err != nil {
		panic(err)
	}
	if err := files.RegisterFile(fd); err != nil {
		panic(err)
	}
	return files
})

// A JSON request whose method takes a google.protobuf.Any is converted with the type the Any names,
// which the router asks the node for. When the node went down after the router read the method's
// definition, that lookup cannot reach it, and the parser of a well-known type passes its error on
// as it came: a refused dial, naming the node. The error, which relay_end records, carries the
// node's address as [address], as the checkout's and the method lookup's do.
func TestSendRequest_InputConversionThatCannotReachTheNodeCarriesNoAddress(t *testing.T) {
	for _, tc := range []struct {
		name string
		url  func(addr string) string
	}{
		{"a node configured by IP", func(addr string) string { return "grpc://" + addr }},
		{"a node configured by name", func(addr string) string {
			_, port, _ := net.SplitHostPort(addr)
			return "grpc://localhost:" + port
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			srv := grpc.NewServer()
			srv.RegisterService(&grpc.ServiceDesc{
				ServiceName: "routertest.anyinput.v1.Node",
				HandlerType: (*any)(nil),
				Methods: []grpc.MethodDesc{{MethodName: "Call", Handler: func(_ any, _ context.Context, decode func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
					request := &anypb.Any{}
					if err := decode(request); err != nil {
						return nil, err
					}
					return request, nil
				}}},
				Metadata: "routertest/any_input.proto",
			}, struct{}{})
			reflectionv1.RegisterServerReflectionServer(srv, reflection.NewServerV1(reflection.ServerOptions{
				Services:           srv,
				DescriptorResolver: anyInputFiles(),
				ExtensionResolver:  new(protoregistry.Types),
			}))
			go func() { _ = srv.Serve(lis) }()
			t.Cleanup(srv.Stop)

			nodeURL := tc.url(lis.Addr().String())
			conn, err := NewDirectRPCConnection(context.Background(), common.NodeUrl{Url: nodeURL, GrpcConfig: common.GrpcConfig{AllowInsecure: true, ReflectionTimeout: time.Second}}, 5, "")
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			headers := map[string]string{GRPCMethodHeader: "routertest.anyinput.v1.Node/Call"}
			body := []byte(`{"@type":"type.googleapis.com/routertest.anyinput.v1.Payload","note":"x"}`)

			// Served while the node is up, which also has the router read the method's definition,
			// which it keeps; the type the Any names is asked for on each conversion.
			_, err = conn.SendRequest(context.Background(), body, headers)
			require.NoError(t, err)
			srv.Stop()

			// The router's connection may not have seen the node go yet, and a lookup on it then fails
			// without naming the node: retry until a conversion fails on the node's own refusal, and
			// check every error on the way. That error names the node, written as [address] or not,
			// unless the conversion keeps only the failed lookup's status, which names nothing.
			namesTheNode := func(text string) bool {
				return strings.Contains(text, "[address]") || addressInText.MatchString(text) || strings.Contains(text, "localhost")
			}
			keptOnlyTheStatus := func(err error) bool {
				return errors.Is(err, ErrTypeLookupFailed) && strings.HasSuffix(err.Error(), "(Unavailable) {method:routertest.anyinput.v1.Node/[redacted]}")
			}
			var errs []error
			for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
				_, err := conn.SendRequest(context.Background(), body, headers)
				errs = append(errs, err)
				if err != nil && (namesTheNode(err.Error()) || keptOnlyTheStatus(err)) {
					break
				}
				require.True(t, time.Now().Before(deadline), "no conversion failed on the node's address: %v", err)
			}
			for _, err := range errs {
				require.Error(t, err)
				require.Contains(t, err.Error(), "failed to parse input message", "the conversion's failure, not the method lookup's: %v", err)
				require.NotRegexp(t, addressInText, err.Error(), "relay_end and the logs get the node's address as [address]")
				require.NotContains(t, err.Error(), "localhost")
			}
		})
	}
}
