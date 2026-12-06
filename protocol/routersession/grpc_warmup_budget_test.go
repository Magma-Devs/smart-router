package routersession

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/test/bufconn"
)

// symbolLookupStall is a reflection stream whose node lists its services at once and holds every
// symbol lookup until the caller gives up.
type symbolLookupStall struct {
	grpc.ServerStream
}

func (s symbolLookupStall) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	// The reflection client asks v1, which grpc-go's reflection serves.
	if request, ok := m.(*reflectionv1.ServerReflectionRequest); ok && request.GetFileContainingSymbol() != "" {
		<-s.Context().Done()
		return s.Context().Err()
	}
	return nil
}

// The warm-up sweep runs on a budget of its own. A lookup that budget cut off is not the node's
// failure, so it holds nothing off: the service is looked up again on demand, not refused for the
// hold-off that a failed lookup earns (MAG-5134).
func TestWarmDescriptorCache_ALookupItsBudgetCutOffHoldsNothingOff(t *testing.T) {
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if strings.Contains(info.FullMethod, "ServerReflectionInfo") {
			return handler(srv, symbolLookupStall{ServerStream: ss})
		}
		return handler(srv, ss)
	}))
	healthpb.RegisterHealthServer(srv, health.NewServer())
	reflection.Register(srv)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
	g.nodeUrl.GrpcConfig.ReflectionTimeout = 100 * time.Millisecond

	start := time.Now()
	g.warmDescriptorCache()
	require.Less(t, time.Since(start), 10*time.Second, "the sweep ended at its budget")
	require.NoError(t, g.resolver.recentFailure("grpc.health.v1.Health"), "a lookup the sweep's budget cut off holds the service off")
}
