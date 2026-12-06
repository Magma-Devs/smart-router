package rpcsmartrouter

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils"
)

// A node's refusal of a gRPC write reaches the client with the node's details, masked as on any
// call (MAG-5129). A write goes to the node through its own HTTP/2 client, which reads the status
// from the reply's grpc-status and grpc-message: the details travel beside them, in
// grpc-status-details-bin, in the trailers or, on a reply that is only a status, in the header
// block. Every provider refuses, so the client gets one node's refusal.
func TestGRPCWriteRefusalReachesTheClientWithTheNodesDetails(t *testing.T) {
	const key = "mag5129-write-refusal-key-91c4"
	utils.RegisterSecrets(key)
	refused := nodeStatus(t, codes.InvalidArgument, "invalid transaction: signature does not match", suiStyleDetails(t, "signature 0 does not verify")...)
	keyed := nodeStatus(t, codes.PermissionDenied, "api key "+key+" may not broadcast",
		&errdetails.ErrorInfo{Reason: "API_KEY_SCOPE", Domain: "node.example", Metadata: map[string]string{"api_key": key, "plan": "free"}})
	for _, tc := range []struct {
		name        string
		answer      *status.Status
		headerFirst bool
		wantMessage string
		wantDetails *status.Status
		wantOutcome []string
	}{
		{name: "a refusal that is only a status", answer: refused, wantMessage: refused.Message(), wantDetails: refused},
		{name: "a refusal after the reply's header block", answer: refused, headerFirst: true, wantMessage: refused.Message(), wantDetails: refused},
		{
			name: "a refusal of the router that repeats the operator's key", answer: keyed,
			wantMessage: "api key " + utils.RedactedMark + " may not broadcast",
			wantDetails: nodeStatus(t, codes.PermissionDenied, "", &errdetails.ErrorInfo{Reason: "API_KEY_SCOPE", Domain: "node.example", Metadata: map[string]string{"api_key": utils.RedactedMark, "plan": "free"}}),
			wantOutcome: []string{writeOutcomeRejected},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withFreshRelayHoldoff(t)
			var mu sync.Mutex
			received := make([]int, 2)
			nodes := make([]grpcReplyLostNode, len(received))
			for i := range nodes {
				index := i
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
					mu.Lock()
					received[index]++
					mu.Unlock()
					if tc.headerFirst {
						if err := stream.SendHeader(metadata.Pairs("x-node-note", "header block first")); err != nil {
							return err
						}
					}
					return tc.answer.Err()
				}))
				go func() { _ = srv.Serve(lis) }()
				t.Cleanup(srv.Stop)
				nodes[i] = grpcReplyLostNode{name: fmt.Sprintf("node-%d", i), addr: lis.Addr().String()}
			}
			apis := fmt.Sprintf(`{"name":%q,"enabled":true,"compute_units":10,"category":{"stateful":1}}`, cosmosGRPCBroadcastMethod)
			client := startGRPCRouterWithReceiveLimit(t, "COSMOSHUB", apis, nodes, nil, 0)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			var reply []byte
			var header, trailer metadata.MD
			callErr := client.Invoke(ctx, "/"+cosmosGRPCBroadcastMethod, []byte{10, 3, 1, 2, 3, 16, 2}, &reply, grpc.ForceCodec(stalledReflectionCodec{}), grpc.Header(&header), grpc.Trailer(&trailer))

			got := status.Convert(callErr)
			require.Equal(t, tc.answer.Code(), got.Code(), "the node's code, %v", callErr)
			require.Equal(t, tc.wantMessage, got.Message())
			requireSameDetailMessages(t, tc.wantDetails, got)
			raw, err := proto.Marshal(got.Proto())
			require.NoError(t, err)
			require.NotContains(t, string(raw), key, "the operator's key is in no part of the status")
			if tc.wantOutcome != nil {
				require.Equal(t, tc.wantOutcome, metadata.Join(header, trailer).Get(common.WRITE_OUTCOME_HEADER_NAME))
			}
			time.Sleep(100 * time.Millisecond)
			mu.Lock()
			defer mu.Unlock()
			require.Equal(t, []int{1, 1}, received, "each provider received the write once")
		})
	}
}

// requireSameDetailMessages compares the details by what each says, not by its bytes: the router
// encodes a detail again when it masks a field, and a map's entries can come out in any order.
func requireSameDetailMessages(t *testing.T, want, got *status.Status) {
	t.Helper()
	wantDetails, gotDetails := want.Details(), got.Details()
	require.Len(t, gotDetails, len(wantDetails), "every detail the node sent reaches the client")
	for i := range wantDetails {
		wantMessage, ok := wantDetails[i].(proto.Message)
		require.True(t, ok, "want detail %d is %T", i, wantDetails[i])
		gotMessage, ok := gotDetails[i].(proto.Message)
		require.True(t, ok, "detail %d is %T", i, gotDetails[i])
		require.True(t, proto.Equal(wantMessage, gotMessage), "detail %d: want %v, got %v", i, wantMessage, gotMessage)
	}
}
