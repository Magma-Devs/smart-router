package relaycore

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// An attempt the router never sent is filed by its sender's verdict, before its text is read
// (MAG-5134): a lookup that timed out names a deadline in its text, which the rows read as the
// attempt's own timeout, and a missing definition alone read as UNKNOWN_ERROR. With no verdict
// attached, the sentinel gives it. The same text on an attempt that was sent is still read by its
// text.
func TestSetErrorResponse_AnAttemptNeverSentIsFiledByItsVerdict(t *testing.T) {
	failed := func(err error) *RelayResponse {
		return &RelayResponse{Err: err, RelayResult: common.RelayResult{ProviderInfo: common.ProviderInfo{ProviderAddress: "grpc-node-0"}}}
	}
	rm := newResultsManager(1, "GRPCTEST", common.ErrorSourceClient, false)
	rm.setErrorResponse(failed(fmt.Errorf("failed to get method descriptor: %w: lookup: %w", routersession.ErrNoMethodDescriptor, context.DeadlineExceeded)), nil)
	rm.setErrorResponse(failed(common.NewRouterErrorWrapping(common.RouterErrorUserInvalidParams, fmt.Errorf("convert: %w", routersession.ErrGRPCRequestNotValidJSON))), nil)
	rm.setErrorResponse(failed(fmt.Errorf("convert: %w", routersession.ErrTypeLookupFailed)), nil)
	rm.setErrorResponse(failed(fmt.Errorf("convert: %w", routersession.ErrGRPCRequestNotValidJSON)), nil)
	rm.setErrorResponse(failed(fmt.Errorf("lookup: %w", context.DeadlineExceeded)), nil)

	_, _, protocolErrors := rm.GetResultsData()
	require.Len(t, protocolErrors, 5)
	require.Equal(t, common.RouterErrorNodeUnimplemented, protocolErrors[0].RouterError, "a definition the router lacks, whatever its text says")
	require.Equal(t, common.RouterErrorUserInvalidParams, protocolErrors[1].RouterError, "the sender's verdict")
	require.Equal(t, common.RouterErrorNodeUnimplemented, protocolErrors[2].RouterError, "a type lookup the node failed")
	require.Equal(t, common.RouterErrorUserInvalidParams, protocolErrors[3].RouterError, "JSON the message does not read, with no verdict attached")
	require.NotEqual(t, common.RouterErrorNodeUnimplemented, protocolErrors[4].RouterError, "the control: a sent attempt is read by its text")
}
