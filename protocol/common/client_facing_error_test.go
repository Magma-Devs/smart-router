package common

import (
	"strings"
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
	require.Equal(t, "no answer from upstream", (&ClientFacingError{RouterErrorCode: RouterErrorUnknown.Code}).NoAnswerMessage(), "not a no-answer code: no kind")
	require.Equal(t, "no answer from upstream within 10s", (&ClientFacingError{TimedOut: true, Timeout: 10 * time.Second}).NoAnswerMessage())
	require.Equal(t, "no answer from upstream within the request's timeout", (&ClientFacingError{TimedOut: true}).NoAnswerMessage())
}

// Every code in the one no-answer list is either a timeout, with the timeout's sentence, or names
// its kind: a code added without one would read "no answer from upstream" with nothing after it.
// Each is a registered code, and NoAnswerFailure gives the relay the same verdict.
func TestNoAnswerFailures_EveryCodeHasItsSentence(t *testing.T) {
	require.NotEmpty(t, noAnswerFailures)
	for code, failure := range noAnswerFailures {
		registered, found := errorRegistry[code]
		require.True(t, found, "code %d is in the registry", code)
		timedOut, noAnswer := NoAnswerFailure(code)
		require.True(t, noAnswer, registered.Name)
		require.Equal(t, failure.timedOut, timedOut, registered.Name)

		cf := ClientFacingError{TimedOut: timedOut, RouterErrorCode: code, RouterErrorName: registered.Name}
		if timedOut {
			require.Empty(t, failure.kind, "%s: a timeout has its own sentence", registered.Name)
			require.Equal(t, "no answer from upstream within the request's timeout", cf.NoAnswerMessage(), registered.Name)
			continue
		}
		require.True(t, strings.HasPrefix(cf.NoAnswerMessage(), "no answer from upstream: "), "%s: %q", registered.Name, cf.NoAnswerMessage())
	}
	_, noAnswer := NoAnswerFailure(RouterErrorUnknown.Code)
	require.False(t, noAnswer, "an unclassified error is not a no-answer")
}
