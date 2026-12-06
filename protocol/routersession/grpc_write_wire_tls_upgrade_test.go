package routersession

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils/testcert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

// wireBytesCodec carries messages as their wire bytes, so the test node needs no schema.
type wireBytesCodec struct{}

func (wireBytesCodec) Marshal(v any) ([]byte, error) {
	b, ok := v.([]byte)
	if !ok {
		return nil, fmt.Errorf("cannot marshal %T", v)
	}
	return b, nil
}

func (wireBytesCodec) Unmarshal(data []byte, v any) error {
	b, ok := v.(*[]byte)
	if !ok {
		return fmt.Errorf("cannot unmarshal into %T", v)
	}
	*b = append([]byte(nil), data...)
	return nil
}
func (wireBytesCodec) Name() string { return "proto" }

// A node that serves TLS, configured as grpc:// with no use-tls. The pooled connection upgrades
// such an endpoint to TLS on its own (createConnection), so reads work; a transaction must reach
// the node over the same transport, once, and come back as the node's reply.
func TestTransactionWireFollowsThePoolsTLSUpgrade(t *testing.T) {
	serverTLS, ca, _ := testcert.SelfSigned(t)
	var reads, writes atomic.Int64
	reply := []byte{10, 5, 18, 3, 'A', 'B', 'C'}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(serverTLS)), grpc.ForceServerCodec(wireBytesCodec{}), grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		method, _ := grpc.MethodFromServerStream(stream)
		if strings.Contains(method, "ServerReflection") {
			return status.Error(codes.Unimplemented, "no reflection")
		}
		var body []byte
		if err := stream.RecvMsg(&body); err != nil {
			return err
		}
		if method == "/"+wireTransactionMethod {
			writes.Add(1)
			return stream.SendMsg(reply)
		}
		reads.Add(1)
		return stream.SendMsg([]byte{8, 1})
	}))
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)

	nodeUrl := common.NodeUrl{Url: "grpc://" + lis.Addr().String(), AuthConfig: common.AuthConfig{CaCert: ca}, GrpcConfig: common.GrpcConfig{AllowInsecure: true, ReflectionTimeout: time.Second}}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	connection, err := NewDirectRPCConnection(ctx, nodeUrl, 5, "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close() })

	response, err := connection.SendRequest(ctx, []byte{8, 1}, map[string]string{GRPCMethodHeader: "test.v1.Query/Read"})
	require.NoError(t, err, "the pool upgraded the endpoint to TLS")
	require.Equal(t, []byte{8, 1}, response.Data)

	response, err = connection.SendRequest(ctx, []byte{10, 3, 1, 2, 3, 16, 2}, map[string]string{GRPCMethodHeader: wireTransactionMethod})
	require.NoError(t, err)
	require.Equal(t, reply, response.Data)
	require.EqualValues(t, 1, writes.Load(), "the transaction reached the node once")
	require.EqualValues(t, 1, reads.Load())
}
