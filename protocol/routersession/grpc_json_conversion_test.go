package routersession

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jhump/protoreflect/desc"
	"github.com/jhump/protoreflect/dynamic"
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
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/anypb"
)

// anyHolder is a request message with a google.protobuf.Any field. A JSON body's Any names its type
// in @type, and the conversion asks the node's reflection for that type.
var anyHolder = sync.OnceValue(func() *desc.MessageDescriptor {
	return holderMessage(`
name: "routertest/any_holder.proto" package: "routertest.anyholder.v1" syntax: "proto3"
dependency: "google/protobuf/any.proto"
message_type { name: "Holder" field { name: "detail" number: 1 label: LABEL_OPTIONAL type: TYPE_MESSAGE type_name: ".google.protobuf.Any" } }
`)
})

// anyAndFlagHolder is a request message with a google.protobuf.Any field and a bool field.
var anyAndFlagHolder = sync.OnceValue(func() *desc.MessageDescriptor {
	return holderMessage(`
name: "routertest/any_flag_holder.proto" package: "routertest.anyflag.v1" syntax: "proto3"
dependency: "google/protobuf/any.proto"
message_type { name: "Holder" field { name: "detail" number: 1 label: LABEL_OPTIONAL type: TYPE_MESSAGE type_name: ".google.protobuf.Any" } field { name: "flag" number: 2 label: LABEL_OPTIONAL type: TYPE_BOOL } }
`)
})

// holderMessage is the message named Holder in the file fileText describes.
func holderMessage(fileText string) *desc.MessageDescriptor {
	fdp := &descriptorpb.FileDescriptorProto{}
	if err := prototext.Unmarshal([]byte(fileText), fdp); err != nil {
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
}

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
// answers could serve the request. It is ErrTypeLookupFailed, which is tried on another provider.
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
			require.ErrorIs(t, err, ErrTypeLookupFailed)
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
		return g.parseInputMessage(ctx, body, dynamic.NewMessage(anyHolder()), conn)
	}

	t.Run("control: a node whose reflection is complete converts the body", func(t *testing.T) {
		require.NoError(t, convert(t, g, startPayloadReflectionServer(t, false), payload))
	})
	t.Run("a node whose reflection lacks an import the type's file needs", func(t *testing.T) {
		err := convert(t, g, startPayloadReflectionServer(t, true), payload)
		require.ErrorIs(t, err, ErrTypeLookupFailed)
		require.NotErrorIs(t, err, ErrGRPCRequestNotValidJSON)
	})
	t.Run("a type name that carries the words of a missing import, answered NotFound", func(t *testing.T) {
		// The caller names the type, and the NotFound text repeats it: words in the name that look
		// like grpcreflect's cause line are still the node saying it does not describe the type.
		causeWordsName := []byte(`{"detail":{"@type":"type.googleapis.com/x caused by: File not found: y","a":1}}`)
		err := convert(t, g, startSlowReflectionServer(t, 0).conn, causeWordsName)
		require.ErrorIs(t, err, ErrGRPCRequestNotValidJSON)
		require.NotErrorIs(t, err, ErrTypeLookupFailed)
	})
	t.Run("a well-known type with a wrong value, while the node's reflection fails", func(t *testing.T) {
		wrongValue := []byte(`{"detail":{"@type":"type.googleapis.com/google.protobuf.Duration","value":5}}`)
		err := convert(t, g, startFailingReflectionServer(t, codes.ResourceExhausted), wrongValue)
		require.ErrorIs(t, err, ErrGRPCRequestNotValidJSON, "the parser read the type locally, so the value is the caller's")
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
		err = convert(t, hybrid, startFailingReflectionServer(t, codes.Unavailable), unknown)
		require.ErrorIs(t, err, ErrTypeLookupFailed)

		// The node answering that it does not describe the type is still the caller's in hybrid mode:
		// the source's own miss, which names both halves, is not taken for the node's failure.
		err = convert(t, hybrid, startSlowReflectionServer(t, 0).conn, unknown)
		require.ErrorIs(t, err, ErrGRPCRequestNotValidJSON)
		require.NotErrorIs(t, err, ErrTypeLookupFailed)
	})
}

// A value with the wrong type for its field is the caller's mistake, whatever its text says
// (MAG-5676). The parser's error repeats the value, so a value can read like the parser's own
// sentence for a type it could not resolve. A lookup the node failed decides only when the parser's
// error is that sentence, alone or after the prefix an Any adds for what is nested in it.
func TestGRPCParseInputMessage_AWrongValueIsTheCallersWhateverItsText(t *testing.T) {
	g := &GRPCDirectRPCConnection{}
	convert := func(t *testing.T, body string) error {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return g.parseInputMessage(ctx, []byte(body), dynamic.NewMessage(anyAndFlagHolder()), startFailingReflectionServer(t, codes.ResourceExhausted))
	}
	// unresolvedSentence is the parser's sentence for a type it could not resolve, as a JSON string.
	unresolvedSentence := func(name string) string {
		return strconv.Quote(fmt.Sprintf("unknown message type %q", name))
	}
	// The node's reflection fails every lookup, the well-known type's too; the parser reads that type
	// without the node.
	const duration = `"detail":{"@type":"type.googleapis.com/google.protobuf.Duration","value":"1s"}`

	t.Run("control: a wrong value beside a well-known type the node failed to look up", func(t *testing.T) {
		require.ErrorIs(t, convert(t, `{`+duration+`,"flag":"yes"}`), ErrGRPCRequestNotValidJSON)
	})
	t.Run("the same wrong value, worded as the parser's sentence for that type", func(t *testing.T) {
		err := convert(t, `{`+duration+`,"flag":`+unresolvedSentence("google.protobuf.Duration")+`}`)
		require.ErrorIs(t, err, ErrGRPCRequestNotValidJSON)
		require.NotErrorIs(t, err, ErrTypeLookupFailed)
	})
	t.Run("a wrong value in an Any, worded as the parser's sentence for the Any's type", func(t *testing.T) {
		// The Any names the request's own type, which the parser reads from the request's file once
		// the node fails the lookup. The value's error comes after the Any's prefix.
		err := convert(t, `{"detail":{"@type":"type.googleapis.com/routertest.anyflag.v1.Holder","flag":`+unresolvedSentence("routertest.anyflag.v1.Holder")+`}}`)
		require.ErrorIs(t, err, ErrGRPCRequestNotValidJSON)
		require.NotErrorIs(t, err, ErrTypeLookupFailed)
	})
	t.Run("a type only the node could describe, in an Any inside an Any", func(t *testing.T) {
		err := convert(t, `{"detail":{"@type":"type.googleapis.com/google.protobuf.Any","value":{"@type":"type.googleapis.com/routertest.anyflag.v1.Unknown","a":1}}}`)
		require.ErrorIs(t, err, ErrTypeLookupFailed)
		require.NotErrorIs(t, err, ErrGRPCRequestNotValidJSON)
	})
}

// A type name that is not a protobuf full name is the caller's mistake on every node (MAG-5676). No
// node can describe it, so whether this node's reflection answered changes nothing.
func TestGRPCParseInputMessage_ANameThatIsNoTypeNameIsTheCallersOnEveryNode(t *testing.T) {
	g := &GRPCDirectRPCConnection{}
	for _, name := range []string{"not a type name!", "x caused by: File not found: y"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			body := []byte(`{"detail":{"@type":"type.googleapis.com/` + name + `","a":1}}`)
			err := g.parseInputMessage(ctx, body, dynamic.NewMessage(anyHolder()), startFailingReflectionServer(t, codes.ResourceExhausted))
			require.ErrorIs(t, err, ErrGRPCRequestNotValidJSON)
			require.NotErrorIs(t, err, ErrTypeLookupFailed)
		})
	}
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
	err := g.parseInputMessage(deadlinePassedTimerPending{context.Background()}, body, dynamic.NewMessage(anyHolder()), node.conn)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NotErrorIs(t, err, ErrTypeLookupFailed, "the deadline, not the node's gap")
	require.NotErrorIs(t, err, ErrGRPCRequestNotValidJSON)
}
