package common

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// MAG-5200: the no-answer sentence names the kind of failure from the registry code, and nothing
// else: no url, host, address or transport text can reach it.
func TestNoAnswerMessage(t *testing.T) {
	for _, tc := range []struct {
		routerErr *RouterError
		want      string
	}{
		{RouterErrorConnectionRefused, "no answer from upstream: connection refused"},
		{RouterErrorDNSFailure, "no answer from upstream: DNS lookup failed"},
		{RouterErrorTLSMismatch, "no answer from upstream: HTTP/HTTPS protocol mismatch"},
		{RouterErrorConnectionReset, "no answer from upstream: connection reset"},
		{RouterErrorConnectionClosed, "no answer from upstream: connection closed"},
		{RouterErrorNetworkUnreachable, "no answer from upstream: network unreachable"},
		{RouterErrorProviderUnavailable, "no answer from upstream: provider unavailable"},
	} {
		cf := ClientFacingError{RouterErrorCode: tc.routerErr.Code, RouterErrorName: tc.routerErr.Name}
		require.Equal(t, tc.want, cf.NoAnswerMessage(), tc.routerErr.Name)
	}
	require.Equal(t, "no answer from upstream", (&ClientFacingError{}).NoAnswerMessage(), "no code: no kind")
	require.Equal(t, "no answer from upstream within 10s", (&ClientFacingError{TimedOut: true, Timeout: 10 * time.Second}).NoAnswerMessage())
	require.Equal(t, "no answer from upstream within the request's timeout", (&ClientFacingError{TimedOut: true}).NoAnswerMessage())
}
