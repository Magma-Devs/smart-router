package routersession

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/jhump/protoreflect/grpcreflect"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/utils"
)

// nodeLookupError is the error the node behind lis gives a lookup of symbol, read through the
// descriptor source every reflection session reads the node with.
func nodeLookupError(t *testing.T, lis *bufconn.Listener, symbol string) error {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cl := grpcreflect.NewClientAuto(ctx, conn)
	defer cl.Reset()
	_, err = rpcInterfaceMessages.DescriptorSourceFromServer(cl).FindSymbol(symbol)
	require.Error(t, err)
	return err
}

// reflectionFailure is the one rule every reflection observer is told by (MAG-4563): whether the
// node answered the request. A named request it answered NotFound was answered; the service list,
// which names nothing, was not; a throttle, a timeout, a transport failure, a closed connection and a
// node that serves no reflection were not. The node's own not-found and a node that serves no
// reflection are read from real nodes, in the shapes that reach a session: as the descriptor source
// gives them, and as a resolver lookup returns them (rateLimitedLookup, then FormatErrorSilent). A
// throttle the node sends as NotFound is read from a real node by
// TestReflectionSession_AThrottleIsFailedWhateverItsCode.
func TestReflectionFailure_WhetherTheNodeAnswered(t *testing.T) {
	notFound := nodeLookupError(t, startHealthNode(t, true), "routertest.absent.v1.Query")
	require.True(t, grpcreflect.IsElementNotFoundError(notFound), "premise: grpcreflect's own not-found, got %T: %v", notFound, notFound)
	noReflection := nodeLookupError(t, startHealthNode(t, false), "grpc.health.v1.Health")
	asALookupReturnsIt := func(err error) error {
		return utils.FormatErrorSilent("failed to find service descriptor", rateLimitedLookup(err, nil))
	}
	pushback := metadata.Pairs("grpc-retry-pushback-ms", "1000")
	throttled := status.Error(codes.ResourceExhausted, "reflection quota exceeded")

	for _, c := range []struct {
		name     string
		request  reflectionRequest
		trailer  metadata.MD
		err      error
		answered bool
	}{
		{"no error", reflectionNamedRequest, nil, nil, true},
		{"the node's not-found", reflectionNamedRequest, nil, notFound, true},
		{"the node's not-found, as a lookup returns it", reflectionNamedRequest, nil, asALookupReturnsIt(notFound), true},
		{"a NotFound status", reflectionNamedRequest, nil, status.Error(codes.NotFound, "symbol not found"), true},
		{"a service the node's list leaves out", reflectionNamedRequest, nil, fmt.Errorf("%w: service x is not in the node's service list", errNotDescribed), true},
		{"the service list, answered", reflectionListRequest, nil, nil, true},

		{"the node's not-found on a stream whose trailer names a wait", reflectionNamedRequest, pushback, notFound, false},
		{"a NotFound status for the service list", reflectionListRequest, nil, status.Error(codes.NotFound, "not found"), false},
		{"a node that serves no reflection", reflectionNamedRequest, nil, noReflection, false},
		{"a node that serves no reflection, as a lookup returns it", reflectionNamedRequest, nil, asALookupReturnsIt(noReflection), false},
		{"RESOURCE_EXHAUSTED", reflectionNamedRequest, nil, throttled, false},
		{"RESOURCE_EXHAUSTED with a wait, a rate limit", reflectionNamedRequest, pushback, rateLimitedLookup(throttled, pushback), false},
		{"UNAVAILABLE", reflectionNamedRequest, nil, status.Error(codes.Unavailable, "connection refused"), false},
		{"a deadline status", reflectionNamedRequest, nil, status.Error(codes.DeadlineExceeded, "context deadline exceeded"), false},
		{"the session's budget", reflectionNamedRequest, nil, context.DeadlineExceeded, false},
		{"the connection's closing", reflectionNamedRequest, nil, ErrGRPCConnectionClosed, false},
	} {
		failure := reflectionFailure(c.err, c.request, c.trailer)
		if c.answered {
			require.NoError(t, failure, c.name)
			continue
		}
		require.Equal(t, c.err, failure, "%s: a failure is told as the node gave it", c.name)
	}
}

// A session keeps its first failure, and a not-found the node answered a named request with is not
// one.
func TestReflectionTrailers_KeepsTheFirstRequestTheNodeDidNotAnswer(t *testing.T) {
	session := &reflectionTrailers{}
	session.note(nil, reflectionListRequest)
	session.note(status.Error(codes.NotFound, "symbol not found"), reflectionNamedRequest)
	require.NoError(t, session.failed(), "every request answered")

	first := status.Error(codes.ResourceExhausted, "reflection quota exceeded")
	session.note(first, reflectionNamedRequest)
	session.note(status.Error(codes.Unavailable, "connection refused"), reflectionNamedRequest)
	session.note(nil, reflectionNamedRequest)
	require.Same(t, first, session.failed())
}
