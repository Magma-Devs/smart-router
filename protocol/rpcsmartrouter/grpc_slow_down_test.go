package rpcsmartrouter

import (
	"context"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// MAG-5865: a server asking the router to slow down on its HTTP/2 connection is read on gRPC as it
// is on JSON-RPC and REST (MAG-5487): a rate limit, so the endpoint is held off and not counted as
// unreachable, that may have reached the node. grpc-go words it two ways, and both come only on a
// stream the server took: a stream reset with ENHANCE_YOUR_CALM, and, for a call still in flight
// when the server sent a GOAWAY with that code and closed the connection, an UNAVAILABLE naming the
// GOAWAY. A stream above the GOAWAY's last stream id, one the server never received, grpc-go closes
// with its own draining status, names no code, and sends again by itself. So a write cut off either
// way may have run, and its outcome is unclear.

// slowDownNode is an HTTP/2 node, framed by hand, that reads each call and then asks the router to
// slow down: with a stream reset, or with a GOAWAY and then a closed connection. Reflection streams
// are left unanswered.
type slowDownNode struct {
	goAway bool
	calls  atomic.Int32
}

func startSlowDownNode(t *testing.T, goAway bool) (string, *slowDownNode) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = lis.Close() })
	node := &slowDownNode{goAway: goAway}
	go func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			go node.serve(conn)
		}
	}()
	return lis.Addr().String(), node
}

func (n *slowDownNode) serve(conn net.Conn) {
	defer conn.Close()
	preface := make([]byte, len(http2.ClientPreface))
	if _, err := io.ReadFull(conn, preface); err != nil {
		return
	}
	framer := http2.NewFramer(conn, conn)
	framer.ReadMetaHeaders = hpack.NewDecoder(4096, nil)
	if err := framer.WriteSettings(); err != nil {
		return
	}
	paths := map[uint32]string{}
	for {
		frame, err := framer.ReadFrame()
		if err != nil {
			return
		}
		switch frame := frame.(type) {
		case *http2.SettingsFrame:
			if !frame.IsAck() {
				_ = framer.WriteSettingsAck()
			}
		case *http2.PingFrame:
			if !frame.IsAck() {
				_ = framer.WritePing(true, frame.Data)
			}
		case *http2.MetaHeadersFrame:
			paths[frame.StreamID] = frame.PseudoValue("path")
		case *http2.DataFrame:
			if !frame.StreamEnded() || strings.Contains(paths[frame.StreamID], "ServerReflection") {
				continue
			}
			n.calls.Add(1)
			if !n.goAway {
				_ = framer.WriteRSTStream(frame.StreamID, http2.ErrCodeEnhanceYourCalm)
				continue
			}
			// The call is at or below the GOAWAY's last stream id, so grpc-go keeps it open
			// until the connection closes under it.
			_ = framer.WriteGoAway(frame.StreamID, http2.ErrCodeEnhanceYourCalm, []byte("too_many_pings"))
			time.Sleep(50 * time.Millisecond)
			return
		}
	}
}

var slowDownForms = []struct {
	name   string
	goAway bool
}{
	{"a stream reset with ENHANCE_YOUR_CALM", false},
	{"a GOAWAY with ENHANCE_YOUR_CALM, then a close", true},
}

// The relay reads both forms as no reply from the node: a rate limit that may have reached it,
// released as a rate limit, and never a request the router did not send.
func TestSendGRPCRelay_SlowDownIsARateLimitThatMayHaveReachedTheNode(t *testing.T) {
	for _, tc := range slowDownForms {
		t.Run(tc.name, func(t *testing.T) {
			addr, node := startSlowDownNode(t, tc.goAway)
			result, err := sendGRPCRelayTo(t, addr, 5*time.Second)

			require.Nil(t, result, "the node sent no status, so there is no node answer to carry")
			var lost *common.GRPCReplyLostError
			require.ErrorAs(t, err, &lost, "grpc-go ended the call, not the node")
			verdict := common.AsRouterError(err)
			require.Same(t, common.RouterErrorNodeHTTP2RateLimited, verdict, "%v", err)
			require.True(t, verdict.IsRateLimited(), "healthy but busy: held off, not scored")
			require.True(t, verdict.MayHaveReachedNode, "the server took the stream")
			require.True(t, isRateLimitedRelayOutcome(err, &common.RelayResult{}), "released as a rate limit")
			require.False(t, requestNeverSent(err), "the server received the request")
			require.Equal(t, int32(1), node.calls.Load())
		})
	}
}

func TestRelayInnerDirect_SlowDownIsNotCountedAsUnreachable(t *testing.T) {
	for _, tc := range slowDownForms {
		t.Run(tc.name, func(t *testing.T) {
			benchAfter(t, 1)
			addr, _ := startSlowDownNode(t, tc.goAway)
			nodeUrl := common.NodeUrl{Url: "grpc://" + addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true, ReflectionTimeout: time.Second}}
			directConn, err := routersession.NewDirectRPCConnection(context.Background(), nodeUrl, 5, "")
			require.NoError(t, err)
			t.Cleanup(func() { _ = directConn.Close() })
			endpoint := &routersession.Endpoint{NetworkAddress: nodeUrl.Url, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{directConn}}
			h := &directRelayHarness{
				rpcss: &RPCSmartRouterServer{listenEndpoint: &routersession.RPCEndpoint{ChainID: "GRPCTEST", ApiInterface: "grpc"}},
				session: &routersession.SingleConsumerSession{
					Parent:     &routersession.ConsumerSessionsWithProvider{PublicAddress: "grpc-node-under-test", PairingEpoch: 100, Endpoints: []*routersession.Endpoint{endpoint}},
					Connection: &routersession.DirectRPCSessionConnection{DirectConnection: directConn, EndpointAddress: nodeUrl.Url, Endpoint: endpoint},
				},
				endpoint: endpoint,
			}
			const method = "test.v1.Node/Call"
			msg := &mockChainMessage{
				apiInterface: "grpc",
				api:          &spectypes.Api{Name: method},
				rpcMessage:   &rpcInterfaceMessages.GrpcMessage{Path: method, Msg: []byte{0x08, 0x05}},
			}
			_, _ = h.rpcss.relayInnerDirect(context.Background(), h.session, &common.RelayResult{}, 5*time.Second, 30*time.Second,
				msg, msg.requestData, func() bool { return false }, nil, false)

			require.Zero(t, h.endpoint.ConnectionRefusals, "a request to slow down is not a refused connection")
			require.True(t, h.endpoint.IsEnabled(), "still on at --bench-after 1")
		})
	}
}

// A read whose first provider asks the router to slow down is answered by the next, and the first
// is held off.
func TestGRPCListener_SlowDownReadIsAnsweredByTheNextProviderAndHeldOff(t *testing.T) {
	for _, tc := range slowDownForms {
		t.Run(tc.name, func(t *testing.T) {
			registry := withFreshRelayHoldoff(t)
			slowAddr, slowNode := startSlowDownNode(t, tc.goAway)
			goodAddr := startStalledReflectionNode(t)
			client := startGRPCRouterOverNodes(t, replyLostAPI(common.NO_STATE), grpcReplyLostNode{"node-slow", slowAddr}, grpcReplyLostNode{"node-good", goodAddr})

			reply, _, err := callRouter(t, client, "node-slow")
			require.NoError(t, err)
			require.Equal(t, int64(1), reply.GetValue(), "the next provider's answer")
			require.Equal(t, int32(1), slowNode.calls.Load(), "the provider asked first")
			require.True(t, registry.HeldOff(holdoff.ProviderKey("GRPCTEST", spectypes.APIInterfaceGrpc, "node-slow"), "grpc://"+slowAddr),
				"the provider that asked to slow down is held off")
		})
	}
}

// A read every provider asks to slow down is answered as one no provider answered, as JSON-RPC and
// REST answer it (their 502): UNAVAILABLE, NO_PROVIDER_ANSWER, each provider held off. It used to
// get grpc-go's own RESOURCE_EXHAUSTED or UNAVAILABLE and its text, as if a node had sent it
// (MAG-5865).
func TestGRPCListener_SlowDownReadOfEveryProviderIsNoProviderAnswer(t *testing.T) {
	for _, tc := range slowDownForms {
		t.Run(tc.name, func(t *testing.T) {
			registry := withFreshRelayHoldoff(t)
			addrA, nodeA := startSlowDownNode(t, tc.goAway)
			addrB, nodeB := startSlowDownNode(t, tc.goAway)
			client := startGRPCRouterOverNodes(t, replyLostAPI(common.NO_STATE), grpcReplyLostNode{"node-a", addrA}, grpcReplyLostNode{"node-b", addrB})

			_, trailer, err := callRouter(t, client, "")
			requireGRPCRouterReply(t, err, trailer, codes.Unavailable, chainlib.RouterReplyNoProviderAnswer)
			require.Equal(t, "the router could not complete the request", status.Convert(err).Message(),
				"the router's general sentence: 2025 is not a code that means no upstream answered")
			require.Positive(t, nodeA.calls.Load(), "each provider was asked")
			require.Positive(t, nodeB.calls.Load(), "each provider was asked")
			for name, addr := range map[string]string{"node-a": addrA, "node-b": addrB} {
				require.True(t, registry.HeldOff(holdoff.ProviderKey("GRPCTEST", spectypes.APIInterfaceGrpc, name), "grpc://"+addr),
					"%s asked the router to slow down: held off", name)
			}
		})
	}
}

// A write asked to slow down by every provider is sent once to each, and the client is told it may
// have run: each server took the stream it reset or closed. The request to slow down is still a rate
// limit: each provider is held off, as after a read.
func TestGRPCListener_SlowDownWriteMayHaveRun(t *testing.T) {
	for _, tc := range slowDownForms {
		t.Run(tc.name, func(t *testing.T) {
			registry := withFreshRelayHoldoff(t)
			addrA, nodeA := startSlowDownNode(t, tc.goAway)
			addrB, nodeB := startSlowDownNode(t, tc.goAway)
			client := startGRPCRouterOverNodes(t, replyLostAPI(common.CONSISTENCY_SELECT_ALL_PROVIDERS), grpcReplyLostNode{"node-a", addrA}, grpcReplyLostNode{"node-b", addrB})

			_, trailer, err := callRouter(t, client, "")
			requireGRPCRouterReply(t, err, trailer, codes.Unknown, chainlib.RouterReplyOutcomeUnknown)
			require.Equal(t, errUnclearWriteAnswerLost.Error(), status.Convert(err).Message(), "may have run, not \"not sent\"")
			time.Sleep(200 * time.Millisecond)
			require.Equal(t, int32(1), nodeA.calls.Load(), "one copy to each provider")
			require.Equal(t, int32(1), nodeB.calls.Load(), "one copy to each provider")
			for name, addr := range map[string]string{"node-a": addrA, "node-b": addrB} {
				require.True(t, registry.HeldOff(holdoff.ProviderKey("GRPCTEST", spectypes.APIInterfaceGrpc, name), "grpc://"+addr),
					"%s asked the router to slow down: held off, though the write may have run", name)
			}
		})
	}
}
