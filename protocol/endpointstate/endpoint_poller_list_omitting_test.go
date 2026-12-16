package endpointstate

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// listLeavingOutHealth is a node's service list that leaves out grpc.health.v1.Health, which the
// node serves and its reflection describes.
type listLeavingOutHealth struct{ srv *grpc.Server }

func (l listLeavingOutHealth) GetServiceInfo() map[string]grpc.ServiceInfo {
	services := l.srv.GetServiceInfo()
	delete(services, "grpc.health.v1.Health")
	return services
}

// The endpoint's gRPC head poll sends a JSON body, so it goes through the method definition lookup
// a JSON relay does (MAG-5831). Against a node that serves and describes the polled service but
// leaves it out of its service list, every poll is served: the lookup each read of the list allows
// asks the node for the service, and from then on it is cached. A poll refused there would leave the
// endpoint without a tip, and a disabled endpoint is re-enabled only by a poll that succeeds.
func TestEndpointPoller_AGRPCHeadPollIsServedWhenTheNodesListLeavesThePolledServiceOut(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer()
	healthpb.RegisterHealthServer(srv, health.NewServer())
	reflectionv1.RegisterServerReflectionServer(srv, reflection.NewServerV1(reflection.ServerOptions{Services: listLeavingOutHealth{srv: srv}}))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	nodeUrl := common.NodeUrl{Url: "grpc://" + lis.Addr().String(), GrpcConfig: common.GrpcConfig{AllowInsecure: true, ReflectionTimeout: 200 * time.Millisecond}}
	conn, err := routersession.NewDirectRPCConnection(context.Background(), nodeUrl, 2, "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	poller := NewEndpointPoller(&routersession.Endpoint{NetworkAddress: nodeUrl.Url, Enabled: true}, conn, nil, "GRPCTEST", spectypes.APIInterfaceGrpc)

	polls := 0
	deadline := time.Now().Add(7 * nodeUrl.GrpcConfig.ReflectionTimeout) // the list is read again several times
	for time.Now().Before(deadline) {
		_, err := poller.sendRawRequest(context.Background(), []byte("{}"), "POST", "grpc.health.v1.Health/Check", metrics.TrackerRequestKindLatestBlock)
		require.NoError(t, err, "poll %d", polls)
		polls++
		time.Sleep(50 * time.Millisecond)
	}
	require.Greater(t, polls, 20)
}
