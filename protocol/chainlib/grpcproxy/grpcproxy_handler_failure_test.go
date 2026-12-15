package grpcproxy

import (
	"context"
	"strconv"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy/testproto"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// A call whose handling stops with a panic, in the unary callback or in the stream callback, is
// answered INTERNAL with one fixed sentence and its request id in router-guid, the id the callback
// saw. The server keeps serving: the next call on the same connection is answered.
func TestGRPCProxy_AHandlerPanicAnswersInternalAndKeepsServing(t *testing.T) {
	// failing decodes the request and reports the request id when the request asks to fail.
	failing := func(t *testing.T, ctx context.Context, reqBody []byte, ids chan<- uint64) bool {
		req := new(testproto.TestRequest)
		require.NoError(t, req.Unmarshal(reqBody))
		if req.Request != "fail" {
			return false
		}
		guid, found := utils.GetUniqueIdentifier(ctx)
		require.True(t, found, "the callback gets the request id")
		ids <- guid
		return true
	}
	for name, newProxy := range map[string]func(t *testing.T, ids chan<- uint64) (*grpc.Server, error){
		"in the unary callback": func(t *testing.T, ids chan<- uint64) (*grpc.Server, error) {
			srv, _, err := newGRPCProxy(func(ctx context.Context, method string, reqBody []byte) ([]byte, metadata.MD, metadata.MD, error) {
				if failing(t, ctx, reqBody, ids) {
					panic("the handler failed")
				}
				return unaryEcho(t)(ctx, method, reqBody)
			}, "", testCmdFlags(), nil)
			return srv, err
		},
		"in the stream callback": func(t *testing.T, ids chan<- uint64) (*grpc.Server, error) {
			srv, _, err := NewGRPCProxyWithReflection(unaryEcho(t), "", testCmdFlags(), nil, nil,
				func(ctx context.Context, method string, reqBody []byte) (*StreamResponse, error) {
					if failing(t, ctx, reqBody, ids) {
						panic("the handler failed")
					}
					return nil, nil //nolint:nilnil // not a stream: the unary callback answers
				})
			return srv, err
		},
	} {
		t.Run(name, func(t *testing.T) {
			ids := make(chan uint64, 1)
			srv, err := newProxy(t, ids)
			require.NoError(t, err)
			client := testproto.NewTestClient(testproto.InMemoryClientConn(t, srv))

			var trailer metadata.MD
			_, err = client.Test(context.Background(), &testproto.TestRequest{Request: "fail"}, grpc.Trailer(&trailer))
			require.Equal(t, codes.Internal, status.Code(err), "%v", err)
			require.Equal(t, HandlerFailedMessage, status.Convert(err).Message())
			require.Equal(t, []string{strconv.FormatUint(<-ids, 10)}, trailer.Get(common.GUID_HEADER_NAME), "the request id the callback saw")

			resp, err := client.Test(context.Background(), &testproto.TestRequest{Request: "echo"})
			require.NoError(t, err, "the server keeps serving")
			require.Equal(t, "echo-unary", resp.Response)
		})
	}
}

// methodlessStream is a server stream whose context carries no method name, which a call through
// a gRPC server always has. It records the trailer the handler sets.
type methodlessStream struct {
	grpc.ServerStream
	trailer metadata.MD
}

func (s *methodlessStream) Context() context.Context  { return context.Background() }
func (s *methodlessStream) SetTrailer(md metadata.MD) { s.trailer = metadata.Join(s.trailer, md) }

// A call the router cannot read the method name of is the router's own failure: INTERNAL,
// ROUTER_FAULT in Router-Error and in the status's ErrorInfo detail, with the request id in
// router-guid and in the detail (MAG-5131). Nothing is relayed.
func TestGRPCProxy_ACallWithoutAMethodNameIsTheRoutersFault(t *testing.T) {
	relayed := false
	handler := makeProxyFunc(func(context.Context, string, []byte) ([]byte, metadata.MD, metadata.MD, error) {
		relayed = true
		return nil, nil, nil, nil
	}, nil, nil)
	stream := &methodlessStream{}

	err := handler(nil, stream)

	st := status.Convert(err)
	require.Equal(t, codes.Internal, st.Code(), "%v", err)
	require.Equal(t, NoMethodNameMessage, st.Message())
	require.Equal(t, []string{routerErrorRouterFault}, stream.trailer.Get(common.ROUTER_ERROR_HEADER_NAME))
	guid := stream.trailer.Get(common.GUID_HEADER_NAME)
	require.Len(t, guid, 1, "the reply carries the request id")
	require.Len(t, st.Details(), 1, "one detail, the router's ErrorInfo")
	info, ok := st.Details()[0].(*errdetails.ErrorInfo)
	require.True(t, ok, "an ErrorInfo detail, not %T", st.Details()[0])
	require.Equal(t, routerErrorRouterFault, info.GetReason())
	require.Equal(t, RouterErrorDomain, info.GetDomain())
	require.Equal(t, map[string]string{RouterReplyGUIDKey: guid[0]}, info.GetMetadata())
	require.False(t, relayed, "nothing is relayed")
}
