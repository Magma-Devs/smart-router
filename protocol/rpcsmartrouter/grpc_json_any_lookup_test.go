package rpcsmartrouter

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/anypb"
)

// The methods the tests below serve, and the type their request's Any names. The anyBody methods
// take a google.protobuf.Any as the request itself.
const (
	anyRequestReadMethod  = "routertest.anyrequest.v1.Query/Get"
	anyRequestWriteMethod = "routertest.anyrequest.v1.Tx/Broadcast"
	anyBodyReadMethod     = "routertest.anybody.v1.Raw/Get"
	anyBodyWriteMethod    = "routertest.anybody.v1.Raw/Put"
	anyPayloadType        = "routertest.anypayload.v1.Payload"
)

// anyRequestFiles are the nodes' own definitions, which their reflection serves and this process does
// not register: methods whose request carries a google.protobuf.Any, and the payload type the Any
// names. The request's file does not import the payload's, so the router can learn the payload type
// only from a node's reflection.
var anyRequestFiles = sync.OnceValue(func() *protoregistry.Files {
	files := new(protoregistry.Files)
	anyFile, err := protoregistry.GlobalFiles.FindFileByPath("google/protobuf/any.proto")
	if err != nil {
		panic(err)
	}
	if err := files.RegisterFile(anyFile); err != nil {
		panic(err)
	}
	for _, text := range []string{`
name: "routertest/any_payload.proto" package: "routertest.anypayload.v1" syntax: "proto3"
message_type { name: "Payload" field { name: "note" number: 1 label: LABEL_OPTIONAL type: TYPE_STRING } }
`, `
name: "routertest/any_request.proto" package: "routertest.anyrequest.v1" syntax: "proto3"
dependency: "google/protobuf/any.proto"
message_type { name: "Request" field { name: "payload" number: 1 label: LABEL_OPTIONAL type: TYPE_MESSAGE type_name: ".google.protobuf.Any" } }
message_type { name: "Reply" }
service { name: "Query" method { name: "Get" input_type: ".routertest.anyrequest.v1.Request" output_type: ".routertest.anyrequest.v1.Reply" } }
service { name: "Tx" method { name: "Broadcast" input_type: ".routertest.anyrequest.v1.Request" output_type: ".routertest.anyrequest.v1.Reply" } }
`, `
name: "routertest/any_body.proto" package: "routertest.anybody.v1" syntax: "proto3"
dependency: "google/protobuf/any.proto"
service { name: "Raw" method { name: "Get" input_type: ".google.protobuf.Any" output_type: ".google.protobuf.Any" } method { name: "Put" input_type: ".google.protobuf.Any" output_type: ".google.protobuf.Any" } }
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

// startAnyRequestNode starts a node that serves anyRequestFiles' methods and answers reflection from
// those files. With throttled set, its reflection answers RESOURCE_EXHAUSTED to a lookup of the
// payload type, as a node whose reflection is rate limited does, and answers every other lookup.
// calls counts the requests its methods received.
func startAnyRequestNode(t *testing.T, throttled bool) (addr string, calls *atomic.Int32) {
	t.Helper()
	files := anyRequestFiles()
	message := func(name protoreflect.FullName) protoreflect.MessageDescriptor {
		descriptor, err := files.FindDescriptorByName(name)
		require.NoError(t, err)
		messageDescriptor, isMessage := descriptor.(protoreflect.MessageDescriptor)
		require.True(t, isMessage, "%s is a message", name)
		return messageDescriptor
	}
	request, reply := message("routertest.anyrequest.v1.Request"), message("routertest.anyrequest.v1.Reply")
	calls = &atomic.Int32{}
	handler := func(_ any, _ context.Context, decode func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
		calls.Add(1)
		if err := decode(dynamicpb.NewMessage(request)); err != nil {
			return nil, err
		}
		return dynamicpb.NewMessage(reply), nil
	}

	var options []grpc.ServerOption
	if throttled {
		options = append(options, grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
			if info.FullMethod != reflectionv1.ServerReflection_ServerReflectionInfo_FullMethodName {
				return next(srv, ss)
			}
			return next(srv, payloadLookupThrottled{ServerStream: ss})
		}))
	}
	srv := grpc.NewServer(options...)
	for service, method := range map[string]string{"routertest.anyrequest.v1.Query": "Get", "routertest.anyrequest.v1.Tx": "Broadcast"} {
		srv.RegisterService(&grpc.ServiceDesc{
			ServiceName: service,
			HandlerType: (*any)(nil),
			Methods:     []grpc.MethodDesc{{MethodName: method, Handler: handler}},
			Metadata:    "routertest/any_request.proto",
		}, struct{}{})
	}
	anyBodyHandler := func(_ any, _ context.Context, decode func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
		calls.Add(1)
		request := &anypb.Any{}
		if err := decode(request); err != nil {
			return nil, err
		}
		return request, nil
	}
	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: "routertest.anybody.v1.Raw",
		HandlerType: (*any)(nil),
		Methods:     []grpc.MethodDesc{{MethodName: "Get", Handler: anyBodyHandler}, {MethodName: "Put", Handler: anyBodyHandler}},
		Metadata:    "routertest/any_body.proto",
	}, struct{}{})
	reflectionv1.RegisterServerReflectionServer(srv, reflection.NewServerV1(reflection.ServerOptions{
		Services:           srv,
		DescriptorResolver: files,
		ExtensionResolver:  new(protoregistry.Types),
	}))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String(), calls
}

// payloadLookupThrottled is a reflection stream that ends with RESOURCE_EXHAUSTED when it is asked
// for the payload type.
type payloadLookupThrottled struct{ grpc.ServerStream }

func (s payloadLookupThrottled) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	if request, isRequest := m.(*reflectionv1.ServerReflectionRequest); isRequest && request.GetFileContainingSymbol() == anyPayloadType {
		return status.Error(codes.ResourceExhausted, "reflection is rate limited")
	}
	return nil
}

// A JSON request the router converts with a type only a node's reflection describes is served when
// one node's reflection fails that lookup and another's answers it (MAG-5676). The failed lookup is
// the node's, so the request is tried on the other node, and the node that failed it is neither
// marked unhealthy nor sent anything. Read as the caller's mistake, the request was refused with
// INVALID_ARGUMENT whenever the node that failed the lookup was picked first.
func TestGRPCListener_AJSONRequestWhoseTypeOneNodeFailsToLookUpIsServedByAnother(t *testing.T) {
	const reads = 20
	answering, answered := startAnyRequestNode(t, false)
	throttled, throttledCalls := startAnyRequestNode(t, true)
	client, endpoints, _ := startProtobufCheckRouterServing(t, anyRequestReadMethod, anyRequestWriteMethod, answering, throttled)

	body := []byte(`{"payload":{"@type":"type.googleapis.com/` + anyPayloadType + `","note":"x"}}`)
	for i := range reads {
		_, _, err := invokeRaw(t, client, anyRequestReadMethod, body)
		require.NoError(t, err, "read %d", i)
	}
	require.Equal(t, int32(reads), answered.Load(), "the node whose reflection answers served every read")
	require.Zero(t, throttledCalls.Load(), "the node that failed the lookup was sent nothing")
	time.Sleep(200 * time.Millisecond) // a strike would land asynchronously
	for i, endpoint := range endpoints {
		require.True(t, endpoint.IsEnabled(), "endpoint %d switched off", i)
		require.Zero(t, endpoint.ConnectionRefusals, "endpoint %d marked unhealthy", i)
	}
}

// A JSON request whose type lookup the node failed (ErrTypeLookupFailed, MAG-5676) was never sent
// either, so relay_end records its attempt not_sent, with no send and no code against the upstream,
// and the relay rejected before dispatch (MAG-5134). The node received nothing.
func TestGRPCListener_AJSONRequestWhoseTypeLookupFailedIsRecordedNotSent(t *testing.T) {
	read := captureRelayEnds(t)
	throttled, calls := startAnyRequestNode(t, true)
	client, _, _ := startProtobufCheckRouterServing(t, anyRequestReadMethod, anyRequestWriteMethod, throttled)

	body := []byte(`{"payload":{"@type":"type.googleapis.com/` + anyPayloadType + `","note":"x"}}`)
	seen := len(read())
	_, _, err := invokeRaw(t, client, anyRequestReadMethod, body)
	require.Error(t, err, "the only node failed the type lookup")

	events := newRelayEndsSince(read, seen)
	require.Len(t, events, 1, "one relay_end")
	require.Equal(t, relayOutcomeRejectedBeforeDispatch, relayEndField(t, events[0], "outcome"), "no upstream was asked")
	attempts, isList := relayEndField(t, events[0], "attempts").([]any)
	require.True(t, isList)
	require.NotEmpty(t, attempts)
	for _, raw := range attempts {
		attempt, isObject := raw.(map[string]any)
		require.True(t, isObject)
		require.Equal(t, attemptOutcomeNotSent, attempt["outcome"], "never sent")
		require.Equal(t, "", attempt["error_code"], "no error code against the upstream")
		require.NotContains(t, attempt, "batch")
		require.NotContains(t, attempt, "sent_ms")
		require.Contains(t, attempt["message"], routersession.ErrTypeLookupFailed.Error(), "the message says why")
	}
	require.Zero(t, calls.Load(), "the node received nothing")
}

// A JSON request whose method takes a google.protobuf.Any, with the payload in an Any inside it, is
// served when one node's reflection fails the payload's lookup and another's answers it (MAG-5676).
// The node that failed the lookup is sent nothing and is not marked unhealthy.
func TestGRPCListener_AnAnyRequestWhosePayloadOneNodeFailsToLookUpIsServedByAnother(t *testing.T) {
	const reads = 20
	payload := `{"@type":"type.googleapis.com/` + anyPayloadType + `","note":"x"}`
	for _, tc := range []struct{ name, body string }{
		{"the payload is the request's Any", payload},
		{"the payload is in an Any inside the request's Any", `{"@type":"type.googleapis.com/google.protobuf.Any","value":` + payload + `}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			answering, answered := startAnyRequestNode(t, false)
			throttled, throttledCalls := startAnyRequestNode(t, true)
			client, endpoints, _ := startProtobufCheckRouterServing(t, anyBodyReadMethod, anyBodyWriteMethod, answering, throttled)

			for i := range reads {
				_, _, err := invokeRaw(t, client, anyBodyReadMethod, []byte(tc.body))
				require.NoError(t, err, "read %d", i)
			}
			require.Equal(t, int32(reads), answered.Load(), "the node whose reflection answers served every read")
			require.Zero(t, throttledCalls.Load(), "the node that failed the lookup was sent nothing")
			time.Sleep(200 * time.Millisecond) // a strike would land asynchronously
			for i, endpoint := range endpoints {
				require.True(t, endpoint.IsEnabled(), "endpoint %d switched off", i)
				require.Zero(t, endpoint.ConnectionRefusals, "endpoint %d marked unhealthy", i)
			}
		})
	}
}

// A JSON request whose method takes a google.protobuf.Any, naming a type the router links (here
// google.rpc.Status) and the nodes do not describe, is converted with the router's own definition of
// that type and sent, a read and a write alike (MAG-5676). It is the node's to answer.
func TestGRPCListener_AnAnyNamingATypeTheRouterLinksIsConvertedAndSent(t *testing.T) {
	body := []byte(`{"@type":"type.googleapis.com/google.rpc.Status","code":3,"message":"m"}`)
	first, firstCalls := startAnyRequestNode(t, false)
	second, secondCalls := startAnyRequestNode(t, false)
	client, _, _ := startProtobufCheckRouterServing(t, anyBodyReadMethod, anyBodyWriteMethod, first, second)

	for _, method := range []string{anyBodyReadMethod, anyBodyWriteMethod} {
		t.Run(method, func(t *testing.T) {
			before := firstCalls.Load() + secondCalls.Load()
			reply, _, err := invokeRaw(t, client, method, body)
			require.NoError(t, err)
			require.Positive(t, firstCalls.Load()+secondCalls.Load()-before, "a node was sent the request")

			// The node echoes the request's Any: it holds the type the body named, as the router's
			// definition of it encodes the body's fields.
			echoed := &anypb.Any{}
			require.NoError(t, proto.Unmarshal(reply, echoed))
			require.Equal(t, "type.googleapis.com/google.rpc.Status", echoed.GetTypeUrl())
			payload, err := echoed.UnmarshalNew()
			require.NoError(t, err)
			fields := payload.ProtoReflect().Descriptor().Fields()
			require.Equal(t, int64(3), payload.ProtoReflect().Get(fields.ByName("code")).Int())
			require.Equal(t, "m", payload.ProtoReflect().Get(fields.ByName("message")).String())
		})
	}
}
