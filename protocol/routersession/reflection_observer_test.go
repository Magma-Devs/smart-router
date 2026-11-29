package routersession

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/require"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/descriptorpb"
)

// The reflection observer feeds rpc_endpoint_internal_operations_total{operation="reflection"}
// (MAG-4563): the reflection sessions the router opens on a node on its own behalf. A session that
// asked the node nothing (a protoset answered, or the node's remembered service list did) is no
// request the node received, and is not told, as a tracker poll that never left the router is not
// counted either.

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

// Each resolver lookup that asked the node is told once, with how it ended; the requests the
// resolver answered from what it remembers asked the node nothing and are not told. Twenty services
// the node does not list cost it one reflection stream (TestDescriptorResolver_ServicesTheNodeDoes
// NotListCostOneLookupBetweenThem), so they are one failed operation, not twenty.
func TestReflectionObserver_CountsTheLookupsThatAskedTheNode(t *testing.T) {
	s := startSlowReflectionServer(t, 0)
	g := newGRPCConnOverServer(t, s)
	outcomes := &reflectionOutcomes{}
	g.SetReflectionObserver(outcomes.observe)

	for i := range 20 {
		requireNotDescribed(t, g, fmt.Sprintf("routertest.unlisted%d.v1.Query", i), "Get")
	}
	succeeded, failed := outcomes.counts()
	require.Equal(t, int32(1), s.reflectionStream.Load(), "reflection streams the node saw")
	require.Equal(t, 1, failed, "one lookup asked the node, and found nothing")
	require.Zero(t, succeeded)

	md, err := g.resolver.MethodDescriptor(context.Background(), "grpc.health.v1.Health", "Check")
	require.NoError(t, err)
	require.NotNil(t, md)
	succeeded, failed = outcomes.counts()
	require.Equal(t, 1, succeeded, "a lookup that found the service")
	require.Equal(t, 1, failed)
}

// A url whose definitions come from a descriptor set ("file") never asks its node: its resolver's
// lookups and its snapshot reads are no request the node received, and are not told.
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
	require.Zero(t, succeeded+failed, "nothing asked the node")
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
