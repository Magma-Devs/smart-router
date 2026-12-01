package rpcsmartrouter

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/magma-Devs/smart-router/protocol/common"
)

func startGRPCHealthResultNode(t *testing.T, code codes.Code) (string, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	addr := startGRPCNode(t, func(stream grpc.ServerStream) error {
		method, _ := grpc.MethodFromServerStream(stream)
		if method != "/"+relayEndGRPCMethod {
			return status.Error(codes.Unimplemented, "unknown method")
		}
		var request []byte
		if err := stream.RecvMsg(&request); err != nil {
			return err
		}
		calls.Add(1)
		if code != codes.OK {
			return status.Error(code, "service error")
		}
		return stream.SendMsg(request)
	})
	return addr, &calls
}

func TestGRPCListener_RequestEndpointHealth(t *testing.T) {
	for _, tc := range []struct {
		name  string
		write bool
		peer  codes.Code
	}{
		{"read with a successful retry", false, codes.OK},
		{"read with two error replies", false, codes.Internal},
		// Another provider's error reply did not serve the request, even when the fault is not
		// that provider's, so the INTERNAL stays uncounted.
		{"read with the caller's error from the other provider", false, codes.InvalidArgument},
		{"read the other provider does not hold", false, codes.NotFound},
		{"write with two error replies", true, codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			benchAfter(t, 1)
			first, firstCalls := startGRPCHealthResultNode(t, codes.Internal)
			second, secondCalls := startGRPCHealthResultNode(t, tc.peer)
			router := startGRPCRouterOverSlowNodes(t, tc.write, []string{first, second})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if !tc.write {
				ctx = metadata.AppendToOutgoingContext(ctx,
					common.SELECT_PROVIDER_HEADER_NAME, router.names[0],
					common.SELECT_PROVIDER_ALLOW_RETRY_HEADER_NAME, "true")
			}
			reply := &wrapperspb.Int64Value{}
			err := router.client.Invoke(ctx, "/"+relayEndGRPCMethod, wrapperspb.Int64(7), reply)
			require.Eventually(t, func() bool { return firstCalls.Load() > 0 && secondCalls.Load() > 0 }, time.Second, time.Millisecond)
			if tc.peer == codes.OK {
				require.NoError(t, err)
				require.EqualValues(t, 7, reply.Value)
				require.False(t, router.endpoints[0].IsEnabled())
			} else {
				require.Error(t, err)
				require.True(t, router.endpoints[0].IsEnabled())
			}
			require.True(t, router.endpoints[1].IsEnabled())
			if tc.write {
				require.EqualValues(t, 1, firstCalls.Load())
				require.EqualValues(t, 1, secondCalls.Load())
			}
		})
	}
}
