package chainlib

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest/fixture"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	specutils "github.com/magma-Devs/smart-router/utils/keeper"
)

// MAG-6269: a verification check or a head read whose request the node refused (HTTP 401, 402 or
// 403, gRPC 7 or 16) carries the status and the body on its error (NodeRefusal), for the router's
// refusal path. The error's text and every other reading of it stay as they were.

func TestSendRefusal_ReadsTheStatusAloneOnEveryHTTPErrorType(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		status int
	}{
		{"the chainlib proxies' 401", rpcclient.HTTPError{StatusCode: http.StatusUnauthorized, Body: []byte(`{"error":"invalid api key"}`)}, 401},
		{"402 behind a classified verdict", common.NewRouterErrorWrapping(common.RouterErrorNodeAccessDenied, rpcclient.HTTPError{StatusCode: http.StatusPaymentRequired, Body: []byte("pay")}), 402},
		{"the direct senders' 403", fmt.Errorf("wrapped: %w", &routersession.HTTPStatusError{StatusCode: http.StatusForbidden, Body: []byte("forbidden")}), 403},
		{"gRPC UNAUTHENTICATED", status.Error(codes.Unauthenticated, "invalid api key"), int(codes.Unauthenticated)},
		{"gRPC PERMISSION_DENIED", status.Error(codes.PermissionDenied, "denied"), int(codes.PermissionDenied)},
		{"a gateway's 403 in grpc-go's message", status.Error(codes.Unavailable, "unexpected HTTP status code received from server: 403 (Forbidden); transport: received unexpected content-type \"text/html\""), http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			refusal := sendRefusal(tc.err)
			require.NotNil(t, refusal)
			require.Equal(t, tc.status, refusal.Status)
		})
	}
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"a 429", rpcclient.HTTPError{StatusCode: http.StatusTooManyRequests}},
		{"a 503", &routersession.HTTPStatusError{StatusCode: http.StatusServiceUnavailable}},
		{"a 404 behind a classified verdict", common.NewRouterError(common.RouterErrorNodeAccessDenied, "404")},
		{"gRPC UNAVAILABLE", status.Error(codes.Unavailable, "connection refused")},
		{"a transport error", errors.New("connection reset by peer")},
	} {
		t.Run("not a refusal: "+tc.name, func(t *testing.T) {
			require.Nil(t, sendRefusal(tc.err))
		})
	}
}

func TestReplyRefusal_ReadsAReplyAProxyHandedBack(t *testing.T) {
	grpcMessage := rpcMessageOnly{rpcMessage: &rpcInterfaceMessages.GrpcMessage{Path: "routertest.v1.BlockService/GetLatestBlock"}}
	restMessage := rpcMessageOnly{rpcMessage: &rpcInterfaceMessages.RestMessage{}}
	unauthenticated, err := json.Marshal(GrpcNodeErrorResponse{ErrorCode: uint32(codes.Unauthenticated), ErrorMessage: "invalid api key"})
	require.NoError(t, err)
	unknown, err := json.Marshal(GrpcNodeErrorResponse{ErrorCode: uint32(codes.Unknown), ErrorMessage: "not allowed"})
	require.NoError(t, err)
	reply := func(statusCode int, data []byte) *RelayReplyWrapper {
		return &RelayReplyWrapper{StatusCode: statusCode, RelayReply: &pairingtypes.RelayReply{Data: data}}
	}

	refusal := replyRefusal(reply(int(codes.Unauthenticated), unauthenticated), grpcMessage)
	require.NotNil(t, refusal)
	require.Equal(t, int(codes.Unauthenticated), refusal.Status)
	require.Equal(t, "invalid api key", string(refusal.Body))
	require.Nil(t, replyRefusal(reply(int(codes.Unknown), unknown), grpcMessage))
	require.Nil(t, replyRefusal(reply(http.StatusOK, []byte{0x08}), grpcMessage))

	refusal = replyRefusal(reply(http.StatusPaymentRequired, []byte(`{"message":"plan expired"}`)), restMessage)
	require.NotNil(t, refusal)
	require.Equal(t, http.StatusPaymentRequired, refusal.Status)
	require.Nil(t, replyRefusal(reply(http.StatusNotFound, nil), restMessage))
	require.Nil(t, replyRefusal(reply(http.StatusOK, []byte(`{}`)), restMessage))
}

// unauthenticatedBlockService refuses every GetLatestBlock as a node with a revoked key does.
type unauthenticatedBlockService struct{}

func (unauthenticatedBlockService) GetLatestBlock(context.Context, *dynamicpb.Message) (*dynamicpb.Message, error) {
	return nil, status.Error(codes.Unauthenticated, "invalid api key")
}

// A gRPC node that answers UNAUTHENTICATED to a verification and to the head read: both errors carry
// the refusal, and read as before (the node's own status and message). The control is
// methodRefusingBlockService's status Unknown, which is no refusal.
func TestGrpcVerificationCarriesTheNodesRefusalOfTheRouter_MAG6269(t *testing.T) {
	fixture.UseMockLogLevel()
	for _, tc := range []struct {
		name    string
		service any
		refused bool
	}{
		{"UNAUTHENTICATED", unauthenticatedBlockService{}, true},
		{"control: Unknown", methodRefusingBlockService{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			spec, err := specutils.GetSpecFromLocalDirs([]string{"../../testdata/specs/"}, "GRPCTEST")
			require.NoError(t, err)
			chainParser, err := NewChainParser(spectypes.APIInterfaceGrpc)
			require.NoError(t, err)
			chainParser.SetSpec(spec)
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			srv := grpc.NewServer()
			srv.RegisterService(&fixture.BlockServiceDesc, tc.service)
			reflection.Register(srv)
			go func() { _ = srv.Serve(lis) }()
			t.Cleanup(srv.Stop)
			endpoint := &routersession.RPCProviderEndpoint{
				ChainID: "GRPCTEST", ApiInterface: spectypes.APIInterfaceGrpc, NodeUrls: []common.NodeUrl{{Url: lis.Addr().String()}},
			}
			chainRouter, err := GetChainRouter(ctx, 1, endpoint, chainParser)
			require.NoError(t, err)
			chainFetcher := NewChainFetcher(ctx, &ChainFetcherOptions{ChainRouter: chainRouter, ChainParser: chainParser, Endpoint: endpoint})
			parsing, apiCollection, ok := chainParser.GetParsingByTag(spectypes.FUNCTION_TAG_GET_BLOCKNUM)
			require.True(t, ok)
			directive := *parsing
			directive.FunctionTag = spectypes.FUNCTION_TAG_VERIFICATION
			verification := VerificationContainer{ConnectionType: apiCollection.CollectionData.Type, Name: "chain-id", ParseDirective: directive, Value: "expected-chain"}

			verifyErr := chainFetcher.verifyVia(ctx, chainRouter, chainParser, verification, 0)
			_, headErr := chainFetcher.FetchLatestBlockNum(ctx)
			for _, err := range []error{verifyErr, headErr} {
				require.Error(t, err)
				refusal := RefusalOf(err)
				if !tc.refused {
					require.Nil(t, refusal)
					continue
				}
				require.NotNil(t, refusal)
				require.Equal(t, int(codes.Unauthenticated), refusal.Status)
				require.Contains(t, string(refusal.Body), "invalid api key")
				require.Contains(t, err.Error(), "gRPC status Unauthenticated", "the error reads as before")
			}
			require.Equal(t, ReasonNodeError, FailureReason(verifyErr), "the check's reason is unchanged")
		})
	}
}
