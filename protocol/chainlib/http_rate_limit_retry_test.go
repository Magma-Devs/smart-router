package chainlib

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/stretchr/testify/require"
)

func TestRetryHTTPRateLimitWithJSONRPCErrorCode(t *testing.T) {
	for _, code := range []int{-32005, -32601, -32602} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			err := &routersession.HTTPStatusError{
				StatusCode: http.StatusTooManyRequests,
				Body:       []byte(fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"error":{"code":%d,"message":"You've exceeded the RPS limit available on the current plan"}}`, code)),
			}
			for _, wrapped := range []error{err, fmt.Errorf("direct relay: %w", err)} {
				require.True(t, ShouldRetryError(wrapped), "HTTP 429 must permit the next provider")
				require.True(t, ShouldRetryErrorWithContext(wrapped, common.ChainFamilySolana, common.TransportJsonRPC))
			}
		})
	}
}

func TestRetryDoesNotPromoteNonRateLimitHTTPError(t *testing.T) {
	for _, status := range []int{http.StatusBadRequest, http.StatusInternalServerError} {
		err := &routersession.HTTPStatusError{
			StatusCode: status,
			Body:       []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"invalid params, requested block 429"}}`),
		}
		require.False(t, ShouldRetryError(err), "an invalid request stays non-retryable")
	}
}
