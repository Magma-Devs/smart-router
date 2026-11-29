package routersession

import (
	"context"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy"
	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy/dyncodec"
	"github.com/stretchr/testify/require"
)

// connectionSnapshots is one connection as the listener's reflection source.
type connectionSnapshots struct{ g *GRPCDirectRPCConnection }

func (s connectionSnapshots) ReflectionSnapshot(ctx context.Context) (grpcproxy.ReflectionSnapshot, error) {
	snapshot, err := s.g.AwaitReflectionSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	return snapshot, nil
}

// The reason a client request's block goes unread (dyncodec.UnreadBlockReason, the reason label of
// smartrouter_grpc_request_block_unread_total, MAG-4563) is read from the answers a real
// connection's snapshot gives: none held yet, then a name its node does not describe.
func TestUnreadBlockReason_ReadsAConnectionsSnapshotAnswers(t *testing.T) {
	g := directConnOver(t, startHealthNode(t, true))
	remote := dyncodec.NewSnapshotRemote(connectionSnapshots{g: g})

	_, err := remote.ProtoFileContainingSymbol("grpc.health.v1.Health")
	require.Error(t, err, "the first read starts the snapshot and returns at once")
	require.Equal(t, dyncodec.UnreadBlockNoSnapshot, dyncodec.UnreadBlockReason(err), "%v", err)

	require.Eventually(t, func() bool {
		_, err := remote.ProtoFileContainingSymbol("grpc.health.v1.Health")
		return err == nil
	}, 5*time.Second, 20*time.Millisecond, "the snapshot is taken")

	_, err = remote.ProtoFileContainingSymbol("routertest.absent.v1.Query")
	require.Error(t, err)
	require.Equal(t, dyncodec.UnreadBlockNotInSnapshot, dyncodec.UnreadBlockReason(err), "the node does not describe it: %v", err)

	_, err = remote.ProtoFileContainingSymbol("routertest.absent.v1.Query")
	require.Equal(t, dyncodec.UnreadBlockNotInSnapshot, dyncodec.UnreadBlockReason(err), "asked lately, answered from the snapshot's memory: %v", err)
}
