package common

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Every code in the one no-answer list is a registered code, and NoAnswerFailure gives the relay the
// list's verdict: a timeout for the two timeout codes, another failure for the rest.
func TestNoAnswerFailures_EveryCodeIsRegistered(t *testing.T) {
	require.NotEmpty(t, noAnswerFailures)
	for code, failure := range noAnswerFailures {
		registered, found := errorRegistry[code]
		require.True(t, found, "code %d is in the registry", code)
		timedOut, noAnswer := NoAnswerFailure(code)
		require.True(t, noAnswer, registered.Name)
		require.Equal(t, failure.timedOut, timedOut, registered.Name)
	}
	for _, code := range []uint32{RouterErrorConnectionTimeout.Code, RouterErrorContextDeadline.Code} {
		timedOut, _ := NoAnswerFailure(code)
		require.True(t, timedOut, code)
	}
	_, noAnswer := NoAnswerFailure(RouterErrorUnknown.Code)
	require.False(t, noAnswer, "an unclassified error is not a no-answer")
}
