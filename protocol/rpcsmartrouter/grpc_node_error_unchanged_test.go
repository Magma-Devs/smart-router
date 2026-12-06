package rpcsmartrouter

import (
	"context"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"
)

// A node's gRPC answer reaches the client as the node sent it (MAG-5129): the status code, the
// message and the details, and the headers and trailers the chain spec passes, each in its own
// block. Driven end to end: a gRPC client calls the router's real listener, which relays through
// the router's real relay path to a gRPC node.

const (
	// nodeListedHeader and nodeListedTrailer are the names the test spec passes on the reply.
	nodeListedHeader  = "x-node-height"
	nodeListedTrailer = "x-node-checkpoint"
	// nodeUnlistedName is a name the spec does not pass, sent in both blocks.
	nodeUnlistedName = "x-node-internal"
)

var nodeReplyDirectives = []*spectypes.Header{
	{Name: nodeListedHeader, Kind: spectypes.Header_pass_reply},
	{Name: nodeListedTrailer, Kind: spectypes.Header_pass_reply},
	// A spec that lists the router's own provider header: the reply filter must still drop the
	// node's copy of it (common.IsRouterOwnedHeader), whatever the spec passes.
	{Name: common.PROVIDER_ADDRESS_HEADER_NAME, Kind: spectypes.Header_pass_reply},
}

// startAnsweringGRPCNode answers every call with answer (an empty message when answer is OK),
// sending header as the reply's header metadata and trailer as its trailer metadata. Reflection
// is refused, so a background descriptor lookup learns nothing.
func startAnsweringGRPCNode(t *testing.T, answer *status.Status, header, trailer metadata.MD) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer(grpc.ForceServerCodec(stalledReflectionCodec{}), grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		if method, _ := grpc.MethodFromServerStream(stream); strings.Contains(method, "ServerReflection") {
			return status.Error(codes.Unimplemented, "no reflection")
		}
		var body []byte
		if err := stream.RecvMsg(&body); err != nil {
			return err
		}
		if err := stream.SetHeader(header); err != nil {
			return err
		}
		stream.SetTrailer(trailer)
		if answer.Code() != codes.OK {
			return answer.Err()
		}
		return stream.SendMsg([]byte{})
	}))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

// callRouterOverGRPC starts a one-node router in front of the node at address, with the spec
// passing nodeReplyDirectives, and makes one call through its gRPC listener. It returns what
// the client received: the call's header and trailer metadata, and its error.
func callRouterOverGRPC(t *testing.T, address string) (header, trailer metadata.MD, callErr error) {
	t.Helper()
	server, _, _ := newSingleGRPCNodeRouter(t, address, nodeReplyDirectives...)
	endpoint := &routersession.RPCEndpoint{NetworkAddress: "127.0.0.1:0", ChainID: server.listenEndpoint.ChainID, ApiInterface: spectypes.APIInterfaceGrpc}
	conn := dialGRPCListener(t, endpoint, server, server.chainParser)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	callErr = conn.Invoke(ctx, "/"+grpcRateLimitTestMethod, &emptypb.Empty{}, &emptypb.Empty{}, grpc.Header(&header), grpc.Trailer(&trailer))
	return header, trailer, callErr
}

// suiStyleDetails are details of the kind a node attaches with tonic::Status::with_details: which
// field of the request is wrong, and the reason, which a client may decide on.
func suiStyleDetails(t *testing.T, description string) []protoadapt.MessageV1 {
	t.Helper()
	return []protoadapt.MessageV1{
		&errdetails.BadRequest{FieldViolations: []*errdetails.BadRequest_FieldViolation{
			{Field: "transaction.signatures", Description: description},
		}},
		&errdetails.ErrorInfo{Reason: "INVALID_SIGNATURE", Domain: "node.example", Metadata: map[string]string{"field": "signatures"}},
	}
}

func nodeStatus(t *testing.T, code codes.Code, message string, details ...protoadapt.MessageV1) *status.Status {
	t.Helper()
	st := status.New(code, message)
	if len(details) == 0 {
		return st
	}
	withDetails, err := st.WithDetails(details...)
	require.NoError(t, err)
	return withDetails
}

func requireSameDetails(t *testing.T, want, got *status.Status) {
	t.Helper()
	wantDetails, gotDetails := want.Proto().GetDetails(), got.Proto().GetDetails()
	require.Len(t, gotDetails, len(wantDetails), "every detail the node sent reaches the client")
	for i := range wantDetails {
		require.True(t, proto.Equal(wantDetails[i], gotDetails[i]), "detail %d: want %v, got %v", i, wantDetails[i], gotDetails[i])
	}
}

func TestGRPCNodeErrorReachesTheClientUnchanged(t *testing.T) {
	answer := nodeStatus(t, codes.InvalidArgument, "invalid transaction: signature does not match", suiStyleDetails(t, "signature 0 does not verify")...)
	header := metadata.Pairs(nodeListedHeader, "123", nodeUnlistedName, "header-value")
	trailer := metadata.Pairs(nodeListedTrailer, "456", nodeUnlistedName, "trailer-value",
		// A node that names itself like the router does is never believed, even under a spec
		// that lists the name (nodeReplyDirectives).
		common.PROVIDER_ADDRESS_HEADER_NAME, "spoofed-by-the-node")

	_, gotTrailer, callErr := callRouterOverGRPC(t, startAnsweringGRPCNode(t, answer, header, trailer))

	got := status.Convert(callErr)
	require.Equal(t, answer.Code(), got.Code())
	require.Equal(t, answer.Message(), got.Message())
	requireSameDetails(t, answer, got)
	// The reply is trailers-only, as the node's was: everything travels in the trailer block.
	require.Equal(t, []string{"123"}, gotTrailer.Get(nodeListedHeader), "a header the spec passes reaches the client")
	require.Equal(t, []string{"456"}, gotTrailer.Get(nodeListedTrailer), "a trailer the spec passes reaches the client (MAG-5129)")
	require.Empty(t, gotTrailer.Get(nodeUnlistedName), "a name the spec does not pass is not forwarded")
	require.NotContains(t, gotTrailer.Get(common.PROVIDER_ADDRESS_HEADER_NAME), "spoofed-by-the-node")
}

// The message goes back as the node wrote it: the router adds no text of its own to an empty one,
// cuts no long one, and changes no character of one in another script.
func TestGRPCNodeErrorMessageReachesTheClientAsWritten(t *testing.T) {
	cases := map[string]string{
		"empty":       "",
		"8000 chars":  strings.Repeat("abcdefgh", 1000),
		"non-English": "معاملة غير صالحة: 签名无效 — подпись недействительна",
	}
	for name, message := range cases {
		t.Run(name, func(t *testing.T) {
			_, _, callErr := callRouterOverGRPC(t, startAnsweringGRPCNode(t, status.New(codes.InvalidArgument, message), nil, nil))
			got := status.Convert(callErr)
			require.Equal(t, codes.InvalidArgument, got.Code())
			require.Equal(t, message, got.Message())
			require.Empty(t, got.Proto().GetDetails(), "a node that sent no details gets none added")
		})
	}
}

// The operator's key is withheld wherever the node repeats it, in the message as in the details,
// and nothing else of the answer changes. A refusal of the request that echoes the key; a refusal of
// the router is masked the same way (TestGRPCNodeErrorThatRefusesTheRouterReachesTheClientUnchanged).
func TestGRPCNodeErrorMasksTheKeyInMessageAndDetails(t *testing.T) {
	const key = "mag5129-endtoend-key-58c1f0"
	utils.RegisterSecrets(key)
	answer := nodeStatus(t, codes.InvalidArgument, "api key "+key+" is not allowed",
		&errdetails.ErrorInfo{Reason: "API_KEY_INVALID", Domain: "node.example", Metadata: map[string]string{"api_key": key, "plan": "free"}},
		&errdetails.BadRequest{FieldViolations: []*errdetails.BadRequest_FieldViolation{{Field: "auth", Description: "unknown key " + key}}},
	)

	_, _, callErr := callRouterOverGRPC(t, startAnsweringGRPCNode(t, answer, nil, nil))

	got := status.Convert(callErr)
	require.Equal(t, codes.InvalidArgument, got.Code())
	require.Equal(t, "api key "+utils.RedactedMark+" is not allowed", got.Message())
	details := got.Details()
	require.Len(t, details, 2)
	info, ok := details[0].(*errdetails.ErrorInfo)
	require.True(t, ok, "detail 0 is %T", details[0])
	require.Equal(t, "API_KEY_INVALID", info.GetReason())
	require.Equal(t, "node.example", info.GetDomain())
	require.Equal(t, map[string]string{"api_key": utils.RedactedMark, "plan": "free"}, info.GetMetadata())
	badRequest, ok := details[1].(*errdetails.BadRequest)
	require.True(t, ok, "detail 1 is %T", details[1])
	require.Equal(t, "auth", badRequest.GetFieldViolations()[0].GetField())
	require.Equal(t, "unknown key "+utils.RedactedMark, badRequest.GetFieldViolations()[0].GetDescription())
}

// A url in the node's message is masked as one url, its whole query included, before the message is
// written into the router's reply: the client reads the message utils.RedactSecrets gives, the one
// a stream's ending status carries (routersession.ClientStatus), whatever characters the url holds.
func TestGRPCNodeErrorMasksAURLInTheMessageAsAWhole(t *testing.T) {
	const message = "plan usage is over its limit, see https://usage.node.example/v1/plan?project=7&view=daily"
	for _, code := range []codes.Code{codes.ResourceExhausted, codes.InvalidArgument} {
		t.Run(code.String(), func(t *testing.T) {
			_, _, callErr := callRouterOverGRPC(t, startAnsweringGRPCNode(t, status.New(code, message), nil, nil))

			got := status.Convert(callErr)
			require.Equal(t, code, got.Code(), "%v", callErr)
			require.Equal(t, utils.RedactSecrets(message), got.Message())
			require.NotContains(t, got.Message(), "view=daily")
			require.Contains(t, got.Message(), "plan usage is over its limit, see https://usage.node.example/", "the rest of the node's text stays")
		})
	}
}

// Details that hold no credential reach the client exactly as the node sent them (ticket test 10,
// "nothing else changes"): a gRPC method name in an ErrorInfo, a help link, and a vendor detail of a
// type the router does not know that wraps a standard one, whose bytes hold a type url. The
// masking cut the first two as urls and left the third off (MAG-5129).
func TestGRPCNodeErrorKeepsDetailsThatHoldNoCredential(t *testing.T) {
	wrapped, err := anypb.New(&errdetails.ErrorInfo{Reason: "UPSTREAM", Domain: "vendor.example"})
	require.NoError(t, err)
	wrappedBytes, err := proto.Marshal(wrapped)
	require.NoError(t, err)
	info, err := anypb.New(&errdetails.ErrorInfo{
		Reason: "ABOVE_LATEST_AVAILABLE", Domain: "sui.io",
		Metadata: map[string]string{"method": "sui.rpc.v2.LedgerService/GetCheckpoint", "latest_checkpoint": "123"},
	})
	require.NoError(t, err)
	help, err := anypb.New(&errdetails.Help{Links: []*errdetails.Help_Link{{Description: "errors", Url: "https://docs.sui.io/guides/errors#above-latest"}}})
	require.NoError(t, err)
	vendor := &anypb.Any{TypeUrl: "type.googleapis.com/vendor.v1.Wrapped", Value: protowire.AppendBytes(protowire.AppendTag(nil, 1, protowire.BytesType), wrappedBytes)}
	answer := status.FromProto(&spb.Status{Code: int32(codes.OutOfRange), Message: "checkpoint 200 is above the latest, 123", Details: []*anypb.Any{info, help, vendor}})

	_, _, callErr := callRouterOverGRPC(t, startAnsweringGRPCNode(t, answer, nil, nil))

	got := status.Convert(callErr)
	require.Equal(t, codes.OutOfRange, got.Code())
	require.Equal(t, answer.Message(), got.Message())
	requireSameDetails(t, answer, got)
}

// On a success the node's headers come back as headers and its trailers as trailers, each block
// reduced to what the spec passes.
func TestGRPCNodeReplyTrailersReachTheClientAsTrailers(t *testing.T) {
	header := metadata.Pairs(nodeListedHeader, "123", nodeUnlistedName, "header-value")
	trailer := metadata.Pairs(nodeListedTrailer, "456", nodeUnlistedName, "trailer-value")

	gotHeader, gotTrailer, callErr := callRouterOverGRPC(t, startAnsweringGRPCNode(t, status.New(codes.OK, ""), header, trailer))

	require.NoError(t, callErr)
	require.Equal(t, []string{"123"}, gotHeader.Get(nodeListedHeader))
	require.Equal(t, []string{"456"}, gotTrailer.Get(nodeListedTrailer), "a trailer the spec passes reaches the client as a trailer (MAG-5129)")
	require.Empty(t, gotHeader.Get(nodeListedTrailer), "a trailer is not moved into the header block")
	require.Empty(t, gotHeader.Get(nodeUnlistedName))
	require.Empty(t, gotTrailer.Get(nodeUnlistedName))
}

// Ticket test 12: every provider fails, each with details of its own. The client gets one node's
// reply whole: that node's code, message and details together, never details of two nodes mixed.
// Each node answers UNAVAILABLE, which the router tries on the next provider, so every node's
// answer is in the relay when it picks one.
func TestGRPCNodeErrorFromEveryProviderReachesTheClientAsOneNodesReply(t *testing.T) {
	answers := map[string]*status.Status{}
	var nodes []grpcReplyLostNode
	var calls []*atomic.Int32
	for _, name := range []string{"node-a", "node-b", "node-c"} {
		answer := nodeStatus(t, codes.Unavailable, name+" is behind the chain tip",
			&errdetails.ErrorInfo{Reason: "BEHIND_TIP", Domain: name + ".example", Metadata: map[string]string{"node": name}},
			&errdetails.ResourceInfo{ResourceType: "checkpoint", ResourceName: name + "/latest", Owner: name})
		answers[answer.Message()] = answer
		asked := &atomic.Int32{}
		calls = append(calls, asked)
		addr := startStalledReflectionNodeAnswering(t, func(string, []byte) ([]byte, error) {
			asked.Add(1)
			return nil, answer.Err()
		})
		nodes = append(nodes, grpcReplyLostNode{name, addr})
	}
	client := startGRPCRouterOverNodes(t, replyLostAPI(common.NO_STATE), nodes...)

	_, _, err := callRouter(t, client, "")

	got := status.Convert(err)
	want, oneNodes := answers[got.Message()]
	require.True(t, oneNodes, "the message is one node's: %q", got.Message())
	require.Equal(t, want.Code(), got.Code())
	requireSameDetails(t, want, got)
	providersAsked := 0
	for _, asked := range calls {
		if asked.Load() > 0 {
			providersAsked++
		}
	}
	require.Equal(t, len(nodes), providersAsked, "every provider answered, so there were details of three nodes to mix")
}

// A node's refusal of the router (PermissionDenied, Unauthenticated) reaches the client as the node
// sent it: the same code, message and details, with the operator's key withheld wherever the node
// repeats it, as any node error (MAG-5129). A node's reply is never rewritten, and a client asking
// every provider gets the node's own status and message. RESOURCE_EXHAUSTED passes through unchanged
// too: a throttle the client backs off on, or grpc-go's own "received message larger than max",
// which it fixes by asking for less. A stream the node ends with one of these still ends UNAVAILABLE,
// as on main (upstreamRefusal).
func TestGRPCNodeErrorThatRefusesTheRouterReachesTheClientUnchanged(t *testing.T) {
	const key = "mag5129-refused-router-key-7d2e"
	utils.RegisterSecrets(key)
	for _, code := range []codes.Code{codes.PermissionDenied, codes.Unauthenticated} {
		t.Run(code.String(), func(t *testing.T) {
			answer := nodeStatus(t, code, "this plan does not allow the method",
				&errdetails.ErrorInfo{Reason: "PLAN_LIMIT", Domain: "node.example", Metadata: map[string]string{"plan": "free"}})

			_, _, callErr := callRouterOverGRPC(t, startAnsweringGRPCNode(t, answer, nil, nil))

			got := status.Convert(callErr)
			require.Equal(t, code, got.Code(), "the node's code, %v", callErr)
			require.Equal(t, "this plan does not allow the method", got.Message(), "the node's text, as it wrote it")
			requireSameDetails(t, answer, got)
		})
		t.Run(code.String()+" with the operator's key", func(t *testing.T) {
			answer := nodeStatus(t, code, "api key "+key+" is revoked",
				&errdetails.ErrorInfo{Reason: "API_KEY_REVOKED", Domain: "node.example", Metadata: map[string]string{"api_key": key}})

			_, _, callErr := callRouterOverGRPC(t, startAnsweringGRPCNode(t, answer, nil, nil))

			got := status.Convert(callErr)
			require.Equal(t, code, got.Code())
			require.Equal(t, "api key "+utils.RedactedMark+" is revoked", got.Message())
			require.Len(t, got.Details(), 1)
			info, ok := got.Details()[0].(*errdetails.ErrorInfo)
			require.True(t, ok, "detail 0 is %T", got.Details()[0])
			require.Equal(t, "API_KEY_REVOKED", info.GetReason())
			require.Equal(t, map[string]string{"api_key": utils.RedactedMark}, info.GetMetadata())
		})
	}
	for name, message := range map[string]string{
		"a throttle":               "rate limit exceeded for this plan",
		"a message over the limit": "grpc: received message larger than max (4194305 vs. 4194304)",
	} {
		t.Run(name, func(t *testing.T) {
			answer := nodeStatus(t, codes.ResourceExhausted, message, &errdetails.QuotaFailure{Violations: []*errdetails.QuotaFailure_Violation{{Subject: "plan", Description: "per-second limit"}}})

			_, _, callErr := callRouterOverGRPC(t, startAnsweringGRPCNode(t, answer, nil, nil))

			got := status.Convert(callErr)
			require.Equal(t, codes.ResourceExhausted, got.Code(), "%v", callErr)
			require.Equal(t, message, got.Message(), "the node's text, as it wrote it")
			requireSameDetails(t, answer, got)
		})
	}
}

// A ResourceExhausted that is grpc-go's refusal of a message over a size limit reaches the client as
// grpc-go wrote it, with the sizes, as on main (MAG-5129): the same request fails the same way however
// long the client backs off, and the text says what to cut. A node's grpc-go server answers a request
// larger than it takes this way, and the router's own client a reply larger than it takes. A throttle
// beside it passes on as the node wrote it too, as main and the rulebook pass every ResourceExhausted,
// with the router's credentials and the account its details name masked (MAG-5134).
func TestGRPCNodeErrorOverASizeLimitReachesTheClientAsWritten(t *testing.T) {
	for _, message := range []string{
		"grpc: received message larger than max (5242880 vs. 4194304)",
		"grpc: received message after decompression larger than max 4194304",
		"trying to send message larger than max (5242880 vs. 4194304)",
	} {
		t.Run(message, func(t *testing.T) {
			_, _, callErr := callRouterOverGRPC(t, startAnsweringGRPCNode(t, status.New(codes.ResourceExhausted, message), nil, nil))

			got := status.Convert(callErr)
			require.Equal(t, codes.ResourceExhausted, got.Code())
			require.Equal(t, message, got.Message(), "grpc-go's text, which names the sizes")
		})
	}
	t.Run("a throttle", func(t *testing.T) {
		_, _, callErr := callRouterOverGRPC(t, startAnsweringGRPCNode(t, status.New(codes.ResourceExhausted, "Validators overloaded"), nil, nil))

		require.Equal(t, codes.ResourceExhausted, status.Code(callErr))
		require.Equal(t, "Validators overloaded", status.Convert(callErr).Message(), "a throttle passes on as the node wrote it")
	})
}
