package routersession

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jhump/protoreflect/grpcreflect"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/descriptorpb"
)

// The reflection observer feeds rpc_endpoint_internal_operations_total{operation="reflection"}
// (MAG-4563): the reflection sessions the router tries on a node on its own behalf. A session that
// sent the node nothing (a protoset answered, or the node's remembered service list did) is not
// told. A session is told nil when no request it sent the node returned an error, and the first
// error otherwise, the node's NotFound for a name it asked for included.

// reflectionOutcomes records what a connection's reflection observer is told.
type reflectionOutcomes struct {
	mu   sync.Mutex
	errs []error
}

func (o *reflectionOutcomes) observe(err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.errs = append(o.errs, err)
}

// first returns the first failure the observer was told, or nil.
func (o *reflectionOutcomes) first() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, err := range o.errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func (o *reflectionOutcomes) counts() (succeeded, failed int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, err := range o.errs {
		if err == nil {
			succeeded++
		} else {
			failed++
		}
	}
	return succeeded, failed
}

// writeHealthProtoset writes a descriptor set holding the gRPC health service.
func writeHealthProtoset(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "health.pb")
	raw, err := proto.Marshal(&descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{
		protodesc.ToFileDescriptorProto(healthpb.File_grpc_health_v1_health_proto),
	}})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, raw, 0o600))
	return path
}

// The warm-up sweep is one session on the node, told once with how it ended.
func TestReflectionObserver_TheWarmUpIsOneOperation(t *testing.T) {
	g := directConnOver(t, startHealthNode(t, true))
	outcomes := &reflectionOutcomes{}
	g.SetReflectionObserver(outcomes.observe)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, g.Prewarm(ctx))

	succeeded, failed := outcomes.counts()
	require.Equal(t, 1, succeeded, "the sweep")
	require.Zero(t, failed)
}

// Each resolver lookup that tried the node is told once, with how it ended; the requests the
// resolver answered from what it remembers sent the node nothing and are not told. Twenty services
// the node does not list cost it one reflection stream (TestDescriptorResolver_ServicesTheNodeDoes
// NotListCostOneLookupBetweenThem), so they are one operation, not twenty. That lookup asked the
// node for the first of them, and the node's NotFound is an error, so it failed. A lookup that
// found its service succeeded.
func TestReflectionObserver_CountsTheLookupsThatTriedTheNode(t *testing.T) {
	s := startSlowReflectionServer(t, 0)
	g := newGRPCConnOverServer(t, s)
	outcomes := &reflectionOutcomes{}
	g.SetReflectionObserver(outcomes.observe)

	for i := range 20 {
		requireNotDescribed(t, g, fmt.Sprintf("routertest.unlisted%d.v1.Query", i), "Get")
	}
	succeeded, failed := outcomes.counts()
	require.Equal(t, int32(1), s.reflectionStream.Load(), "reflection streams the node saw")
	require.Zero(t, succeeded)
	require.Equal(t, 1, failed, "one lookup tried the node, which answered that it does not describe the service")
	require.True(t, grpcreflect.IsElementNotFoundError(outcomes.first()), "the node's not-found for the service: %T %v", outcomes.first(), outcomes.first())

	md, err := g.resolver.MethodDescriptor(context.Background(), "grpc.health.v1.Health", "Check")
	require.NoError(t, err)
	require.NotNil(t, md)
	succeeded, failed = outcomes.counts()
	require.Equal(t, 1, succeeded, "and a lookup that found the service")
	require.Equal(t, 1, failed)
}

// A lookup whose request returned an error is told as failed, with the error.
func TestReflectionObserver_ALookupTheNodeDidNotAnswerFailed(t *testing.T) {
	lis, streams := startFailingReflectionNode(t, 0)
	g := directConnOver(t, lis)
	outcomes := &reflectionOutcomes{}
	g.SetReflectionObserver(outcomes.observe)

	_, err := resolve(t, g)
	require.Error(t, err)
	require.Positive(t, streams.Load(), "premise: the lookup reached the node")
	succeeded, failed := outcomes.counts()
	require.Zero(t, succeeded)
	require.Equal(t, 1, failed)
	require.Equal(t, codes.Unavailable, status.Code(outcomes.first()), "%v", outcomes.first())
}

// symbolLookupRefusal is a reflection stream whose node lists its services and refuses every symbol
// lookup with RESOURCE_EXHAUSTED, counting the lookups it refused.
type symbolLookupRefusal struct {
	grpc.ServerStream
	refused *atomic.Int32
}

func (s symbolLookupRefusal) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	if request, ok := m.(*reflectionv1.ServerReflectionRequest); ok && request.GetFileContainingSymbol() != "" {
		s.refused.Add(1)
		return status.Error(codes.ResourceExhausted, "reflection quota exceeded")
	}
	return nil
}

// The warm-up sweep is one operation, counted when it ends. A node that answers its service list
// and refuses every service's lookup (RESOURCE_EXHAUSTED) returned errors to the sweep, which is
// failed though its first request was answered, and left it with nothing cached and no snapshot
// (MAG-4563).
func TestReflectionObserver_AWarmUpWhoseLookupsTheNodeRefusedFailed(t *testing.T) {
	refused := &atomic.Int32{}
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if strings.Contains(info.FullMethod, "ServerReflectionInfo") {
			return handler(srv, symbolLookupRefusal{ServerStream: ss, refused: refused})
		}
		return handler(srv, ss)
	}))
	healthpb.RegisterHealthServer(srv, health.NewServer())
	reflection.Register(srv)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	g := directConnOver(t, lis)
	outcomes := &reflectionOutcomes{}
	g.SetReflectionObserver(outcomes.observe)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, g.Prewarm(ctx))

	require.Positive(t, refused.Load(), "premise: the node refused the sweep's lookups")
	require.Nil(t, g.GetCachedMethodDescriptor(healthCheckPath), "premise: nothing cached")
	require.Nil(t, g.PeekReflectionSnapshot(), "premise: no snapshot")
	succeeded, failed := outcomes.counts()
	require.Zero(t, succeeded, "the sweep did not get its work done")
	require.Equal(t, 1, failed, "the sweep is one operation")
	require.Equal(t, codes.ResourceExhausted, status.Code(outcomes.first()), "%v", outcomes.first())
}

// A url whose definitions come from a descriptor set ("file") never tries its node: its resolver's
// lookups and its snapshot reads send the node nothing, and are not told.
func TestReflectionObserver_ADescriptorSetsAnswerIsNoOperation(t *testing.T) {
	g := directConnOver(t, startHealthNode(t, true))
	g.nodeUrl.GrpcConfig.DescriptorSource = common.GrpcDescriptorSourceFile
	g.nodeUrl.GrpcConfig.DescriptorSetPath = writeHealthProtoset(t)
	outcomes := &reflectionOutcomes{}
	g.SetReflectionObserver(outcomes.observe)

	_, err := resolve(t, g)
	require.NoError(t, err, "the health service, from the descriptor set")
	snapshot, err := g.readReflectionSnapshot()
	require.NoError(t, err)
	require.NotEmpty(t, snapshot.Services)

	succeeded, failed := outcomes.counts()
	require.Zero(t, succeeded+failed, "nothing was sent to the node")
}

// A snapshot read on a node's reflection is one operation.
func TestReflectionObserver_ASnapshotReadIsOneOperation(t *testing.T) {
	g := directConnOver(t, startHealthNode(t, true))
	outcomes := &reflectionOutcomes{}
	g.SetReflectionObserver(outcomes.observe)

	snapshot, err := g.readReflectionSnapshot()
	require.NoError(t, err)
	require.NotEmpty(t, snapshot.Services)

	succeeded, failed := outcomes.counts()
	require.Equal(t, 1, succeeded)
	require.Zero(t, failed)
}
