package rpcsmartrouter

import (
	"testing"
	"time"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// MAG-5853: a stream the node ends with a refusal the client gets as the node wrote it carries the
// node's trailers back as a single-reply call's error does, filtered the same way: the names the
// spec passes on a reply, from the method's collection or the interface, and nothing the router
// mints. A refusal of the router's own credentials ends the stream as Unavailable with none of them.

// nodeRefusalTrailer is what the node sends with its refusal: two names the spec passes, one at the
// collection and one at the interface, a vendor name it does not, and a router-owned name.
func nodeRefusalTrailer() metadata.MD {
	return metadata.Pairs(
		"x-node-request-id", "req-7",
		"x-node-ledger", "1234",
		"x-vendor-edge", "edge-3",
		"router-provider-address", "forged",
	)
}

// endOfStream opens host's stream through conn and returns the status and trailer it ends with.
func endOfStream(t *testing.T, manager *DirectGRPCSubscriptionManager, host string) (*status.Status, metadata.MD) {
	t.Helper()
	manager.SetReplyHeaderDirectives(func() []*spectypes.Header {
		return []*spectypes.Header{{Name: "x-node-ledger", Kind: spectypes.Header_pass_reply}}
	})
	conn := dialRestoreListenerWithHeaders(t, manager, []*spectypes.Header{
		{Name: "x-node-request-id", Kind: spectypes.Header_pass_reply},
		{Name: "router-provider-address", Kind: spectypes.Header_pass_reply},
	})
	stream := openClientStream(t, conn, host)
	received := make(chan error, 1)
	go func() {
		var reply []byte
		received <- stream.RecvMsg(&reply)
	}()
	select {
	case err := <-received:
		return status.Convert(err), stream.Trailer()
	case <-time.After(5 * time.Second):
		t.Fatal("the client's stream did not end within 5s")
		return nil, nil
	}
}

func TestGRPCSubscriptionRestore_TheClientGetsTheRefusalsTrailers(t *testing.T) {
	t.Run("a refusal of the request: the node's trailers the spec passes", func(t *testing.T) {
		upstream := startRestoreUpstream(t)
		upstream.reject("bad", codes.InvalidArgument)
		upstream.trailWith("bad", nodeRefusalTrailer())
		manager := newManagerAgainstUpstream(t, upstream.addr)
		defer manager.Stop()

		got, trailer := endOfStream(t, manager, "bad")
		require.Equal(t, codes.InvalidArgument, got.Code())
		require.Equal(t, "the upstream rejected bad", got.Message())
		require.Equal(t, []string{"req-7"}, trailer.Get("x-node-request-id"), "the collection passes it")
		require.Equal(t, []string{"1234"}, trailer.Get("x-node-ledger"), "the interface passes it")
		require.Empty(t, trailer.Get("x-vendor-edge"), "no directive passes it")
		require.Empty(t, trailer.Get("router-provider-address"), "a spec cannot pass a name the router mints")
	})

	t.Run("a refusal after the node's headers: the headers the spec passes come back in the trailers", func(t *testing.T) {
		// A server that sends its headers before the status (grpc-go does when a handler set any)
		// sends a header block and then the trailers. A single-reply call's error carries the node's
		// headers that the spec passes in its trailers, so the stream's end does too.
		upstream := startRestoreUpstream(t)
		upstream.reject("bad", codes.InvalidArgument)
		upstream.headWith("bad", nodeRefusalTrailer())
		manager := newManagerAgainstUpstream(t, upstream.addr)
		defer manager.Stop()

		got, trailer := endOfStream(t, manager, "bad")
		require.Equal(t, codes.InvalidArgument, got.Code())
		require.Equal(t, []string{"req-7"}, trailer.Get("x-node-request-id"), "the collection passes it")
		require.Equal(t, []string{"1234"}, trailer.Get("x-node-ledger"), "the interface passes it")
		require.Empty(t, trailer.Get("x-vendor-edge"), "no directive passes it")
		require.Empty(t, trailer.Get("router-provider-address"), "a spec cannot pass a name the router mints")
	})

	t.Run("a refusal of the router's credentials: none of the node's trailers", func(t *testing.T) {
		upstream := startRestoreUpstream(t)
		upstream.reject("denied", codes.PermissionDenied)
		upstream.trailWith("denied", nodeRefusalTrailer())
		manager := newManagerAgainstUpstream(t, upstream.addr)
		defer manager.Stop()

		got, trailer := endOfStream(t, manager, "denied")
		require.Equal(t, codes.Unavailable, got.Code())
		for _, name := range []string{"x-node-request-id", "x-node-ledger", "x-vendor-edge"} {
			require.Empty(t, trailer.Get(name), name)
		}
	})
}

func TestWithNodeTrailer(t *testing.T) {
	manager := &DirectGRPCSubscriptionManager{}
	manager.SetReplyHeaderDirectives(func() []*spectypes.Header {
		return []*spectypes.Header{{Name: "grpc-status-details-bin", Kind: spectypes.Header_pass_reply}}
	})
	sub := &grpcActiveSubscription{collectionHeaders: []*spectypes.Header{{Name: "x-node-request-id", Kind: spectypes.Header_pass_reply}}}
	refusal := status.Error(codes.NotFound, "no such checkpoint")

	t.Run("the status reads through the trailer it carries", func(t *testing.T) {
		got := manager.withNodeTrailer(refusal, sub, nil, metadata.Pairs("x-node-request-id", "req-7"))
		withTrailer, ok := got.(streamEndWithTrailer)
		require.True(t, ok)
		require.Equal(t, metadata.MD{"x-node-request-id": {"req-7"}}, withTrailer.StreamEndTrailer())
		require.Equal(t, codes.NotFound, status.Code(got))
		require.Equal(t, "no such checkpoint", status.Convert(got).Message())
		require.ErrorIs(t, got, refusal)
	})

	t.Run("the raw status details never travel beside the masked ones, whatever a spec lists", func(t *testing.T) {
		got := manager.withNodeTrailer(refusal, sub, nil, metadata.Pairs("grpc-status-details-bin", "raw"))
		require.Equal(t, refusal, got, "nothing passes, so the status is returned as it is")
	})

	t.Run("no trailer, or none that passes: the status as it is", func(t *testing.T) {
		require.Equal(t, refusal, manager.withNodeTrailer(refusal, sub, nil, nil))
		require.Equal(t, refusal, manager.withNodeTrailer(refusal, sub, nil, metadata.Pairs("x-vendor-edge", "edge-3")))
	})

	t.Run("a refusal of the router's credentials carries none of the node's metadata", func(t *testing.T) {
		require.Equal(t, errUpstreamRefused, manager.withNodeTrailer(errUpstreamRefused, sub, nil, metadata.Pairs("x-node-request-id", "req-7")))
	})
}
