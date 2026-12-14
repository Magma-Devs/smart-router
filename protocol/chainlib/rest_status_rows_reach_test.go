package chainlib

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/common"
)

// TestRESTRouteRefusalTextIsReadByItsStatusBeyondClassifyError guards the reach of the REST status
// rows beyond ClassifyError.
//
// TestRESTStatusRowsDoNotReachOtherTransports only exercises ClassifyError with an explicit
// transport, and that is not the whole story: IsUnsupportedMethodError here, and
// common.IsUnsupportedMethodError / IsNonRetryableNodeError, LOOP over every transport including
// REST whatever the caller's transport is. ExtractNodeErrorDetails returns a bare
// rpcclient.HTTPError's status as the error code, so a gateway's reply reaches the REST table's
// CodeEquals rows from the protocol-error path in relay_processor.
//
// A body that names a missing route or a disallowed method is read by its status there too
// (MAG-5840): a 400 is the caller's and not retried, a 404 or a 405 is asked of another provider,
// and none of them is a router-terminal unsupported method.
func TestRESTRouteRefusalTextIsReadByItsStatusBeyondClassifyError(t *testing.T) {
	for _, tc := range []struct {
		status       int
		body         string
		want         *common.RouterError
		nonRetryable bool
	}{
		{400, "method not allowed", common.RouterErrorUserInvalidRequest, true},
		{400, "route not found", common.RouterErrorUserInvalidRequest, true},
		{400, `{"message":"endpoint not found"}`, common.RouterErrorUserInvalidRequest, true},
		{404, "route not found", common.RouterErrorNodeDataNotHeld, false},
		{405, `{"message":"method not allowed","error_code":"web_framework_error"}`, common.RouterErrorNodeMethodNotAllowed, false},
		{500, "path not found", common.RouterErrorNodeInternalError, false},
	} {
		t.Run(fmt.Sprintf("%d %.24s", tc.status, tc.body), func(t *testing.T) {
			require.Equal(t, tc.want, common.ClassifyError(nil, common.ChainFamilyUnknown, common.TransportREST, tc.status, tc.body),
				"a %d saying %q is read by its status", tc.status, tc.body)
			require.Equal(t, tc.nonRetryable, common.IsNonRetryableNodeError("", tc.status, tc.body),
				"and the transport loop agrees on whether another provider is asked")
			err := rpcclient.HTTPError{
				StatusCode: tc.status,
				Status:     fmt.Sprintf("%d", tc.status),
				Body:       []byte(tc.body),
			}
			require.False(t, IsUnsupportedMethodError(err), "not a router-terminal unsupported method")
			require.False(t, common.IsUnsupportedMethodError("", tc.status, tc.body), "and the common helper must agree")
		})
	}
}

// TestRESTAccessDeniedRowDoesNotLeakUnsupportedMethod: NODE_ACCESS_DENIED carries
// SubCategoryNodeCapability so the endpoint is not blamed. That label must NOT be
// SubCategoryUnsupportedMethod, which ShouldRetryErrorWithContext hard-stops on regardless of the
// Retryable flag — a 403 has to keep travelling to another provider.
//
// Asserted on the REST transport explicitly, because that is the only transport whose table has
// these rows. ShouldRetryError is hardcoded to TransportJsonRPC and never reads the REST table, so
// it is not the helper that decides a REST retry; the REST relay path takes its verdict from
// RelayResult.ApplyNodeErrorClassification, which passes common.TransportREST.
func TestRESTAccessDeniedRowDoesNotLeakUnsupportedMethod(t *testing.T) {
	for _, status := range []int{401, 402, 403, 407, 426, 451} {
		err := rpcclient.HTTPError{StatusCode: status, Status: fmt.Sprintf("%d", status), Body: []byte("denied")}
		require.False(t, IsUnsupportedMethodError(err), "REST %d is not an unsupported method", status)
		require.True(t, ShouldRetryErrorWithContext(err, -1, common.TransportREST),
			"REST %d must still be retried on another provider", status)
	}
}
