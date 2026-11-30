package routersession

import (
	"context"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestGRPCWriteReceiveLimitProvenance(t *testing.T) {
	connection := &GRPCDirectRPCConnection{}
	failure := status.Error(codes.ResourceExhausted, "grpc: received message larger than max (100 vs. 10)")
	response, err := connection.handleGRPCError(context.Background(), failure, nil, nil, grpcCallUnanswered)
	require.Nil(t, response)
	var lost *common.GRPCReplyLostError
	require.ErrorAs(t, err, &lost)
	response, err = connection.handleGRPCError(context.Background(), failure, nil, nil, grpcCallAnswered)
	require.NotNil(t, response)
	var node *GRPCStatusError
	require.ErrorAs(t, err, &node)
	require.EqualValues(t, codes.ResourceExhausted, node.Code)
}
