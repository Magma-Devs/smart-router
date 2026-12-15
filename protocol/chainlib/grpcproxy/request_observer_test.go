package grpcproxy

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy/testproto"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

type admissionStream struct {
	grpc.ServerStream
	ctx  context.Context
	read func() error
}

func (s *admissionStream) Context() context.Context  { return s.ctx }
func (s *admissionStream) RecvMsg(interface{}) error { return s.read() }

type admissionKey struct{}

func TestRequestObserverStartsBeforeDecodeAndKeepsFailure(t *testing.T) {
	failure := errors.New("decode refused")
	started, finished := 0, 0
	observer := func(ctx context.Context, _ string) (context.Context, func(error)) {
		started++
		return context.WithValue(ctx, admissionKey{}, true), func(err error) { finished++; require.ErrorIs(t, err, failure) }
	}
	handler := func(_ interface{}, stream grpc.ServerStream) error {
		require.Equal(t, 1, started)
		require.Equal(t, true, stream.Context().Value(admissionKey{}))
		return stream.RecvMsg(nil)
	}
	stream := &admissionStream{ctx: context.Background(), read: func() error { require.Equal(t, 1, started); return failure }}
	require.ErrorIs(t, observeProxyRequests(handler, observer)(nil, stream), failure)
	require.Equal(t, 1, finished)
}

func TestRequestObserverCountsRefusedCallAndSkipsHealth(t *testing.T) {
	var started, finished, reflections, relayed atomic.Int32
	var finalCode atomic.Int32
	observe := func(ctx context.Context, method string) (context.Context, func(error)) {
		started.Add(1)
		return context.WithValue(ctx, admissionKey{}, method), func(err error) {
			finalCode.Store(int32(status.Code(err)))
			finished.Add(1)
		}
	}
	reflect := func(context.Context, string) func(error) {
		reflections.Add(1)
		return func(error) {}
	}
	gate := func(ctx context.Context, method string) error {
		if ctx.Value(admissionKey{}) != method {
			return status.Error(codes.Internal, "observer did not run before admission")
		}
		return status.Error(codes.Unimplemented, "not served")
	}
	_, server, err := NewGRPCProxyWithReflection(countingEcho(t, &relayed), "", testCmdFlags(), nil, nil, nil, WithCallGate(gate), WithRequestObservers(observe, reflect))
	require.NoError(t, err)
	_, conn := serveProxyOverHTTP(t, server)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	watch, err := grpc_health_v1.NewHealthClient(conn).Watch(ctx, &grpc_health_v1.HealthCheckRequest{})
	require.NoError(t, err)
	_, err = watch.Recv()
	require.NoError(t, err)
	require.Zero(t, started.Load())
	require.Zero(t, reflections.Load())
	_, err = testproto.NewTestClient(conn).Test(ctx, &testproto.TestRequest{Request: "refuse"})
	require.Equal(t, codes.Unimplemented, status.Code(err))
	require.Equal(t, int32(1), started.Load())
	require.Equal(t, int32(1), finished.Load())
	require.Equal(t, int32(codes.Unimplemented), finalCode.Load())
	require.Zero(t, relayed.Load())
}
