package rpcsmartrouter

import (
	"encoding/json"
	"fmt"
	"net"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
)

// jsonShapedReplyMethod answers with a bytes field, as a CosmWasm smart query does.
const jsonShapedReplyMethod = "cosmwasm.wasm.v1.Query/SmartContractState"

// startRawReplyNode serves a node that ends every call with the given reply bytes, or with err.
func startRawReplyNode(t *testing.T, reply []byte, err error) string {
	t.Helper()
	lis, listenErr := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, listenErr)
	srv := grpc.NewServer(grpc.ForceServerCodec(grpcproxy.RawBytesCodec{}), grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		var request []byte
		if recvErr := stream.RecvMsg(&request); recvErr != nil {
			return recvErr
		}
		if err != nil {
			return err
		}
		return stream.SendMsg(reply)
	}))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

// TestGRPCListener_AReplyWhoseBytesReadAsJSONIsServed sends each reply through the real listener,
// router and gRPC connection. A CosmWasm smart query answers with the contract's JSON in protobuf
// field 1. The field's tag is a line feed, and its length byte is JSON whitespace when the contract
// wrote 9, 10, 13 or 32 bytes, so the whole message then reads as a JSON object.
func TestGRPCListener_AReplyWhoseBytesReadAsJSONIsServed(t *testing.T) {
	for _, contractJSON := range []string{
		`{"a":"bc"}`,                       // 10 bytes: a line feed
		`{"a":"b"}`,                        // 9 bytes: a tab
		`{"count":123}`,                    // 13 bytes: a carriage return
		`{"balance":"250000000000000000"}`, // 32 bytes: a space; a token balance of 18 digits
		`{"error_code":5,"error_msg":"x"}`, // 32 bytes, with a name the router's own error JSON has
	} {
		t.Run(fmt.Sprintf("%d bytes %s", len(contractJSON), contractJSON), func(t *testing.T) {
			reply := protowire.AppendBytes(protowire.AppendTag(nil, 1, protowire.BytesType), []byte(contractJSON))
			require.True(t, json.Valid(reply), "setup: the reply reads as JSON")

			client := startRelayEndGRPCRouter(t, `{"name": "`+jsonShapedReplyMethod+`", "enabled": true, "compute_units": 10, "category": {"deterministic": true, "stateful": 0}}`,
				startRawReplyNode(t, reply, nil))
			var got []byte
			err := client.Invoke(callCtx(t), "/"+jsonShapedReplyMethod, []byte{}, &got, grpc.ForceCodec(grpcproxy.RawBytesCodec{}))
			require.NoError(t, err)
			require.Equal(t, reply, got, "the client gets the node's bytes")
		})
	}
}

// TestGRPCListener_ANodesErrorStatusStaysItsStatus is the other side: the JSON a node's error status
// travels in is still turned back into that status, and never served as a reply.
func TestGRPCListener_ANodesErrorStatusStaysItsStatus(t *testing.T) {
	client := startRelayEndGRPCRouter(t, `{"name": "`+jsonShapedReplyMethod+`", "enabled": true, "compute_units": 10, "category": {"deterministic": true, "stateful": 0}}`,
		startRawReplyNode(t, nil, status.Error(codes.InvalidArgument, "bad contract address")))
	var got []byte
	err := client.Invoke(callCtx(t), "/"+jsonShapedReplyMethod, []byte{}, &got, grpc.ForceCodec(grpcproxy.RawBytesCodec{}))
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.Equal(t, "bad contract address", status.Convert(err).Message())
	require.Empty(t, got)
}
