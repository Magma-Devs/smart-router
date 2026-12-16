package common

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestUnscoredReply_VerdictsAndPauses pins which verdicts leave the provider's score untouched and
// which of them end a running pause (rulebook Part I, glossary, Scoring and Hold-off; the class table;
// MAG-5248 round 3): a C3 ends one, a refusal and an unknown reply do not.
func TestUnscoredReply_VerdictsAndPauses(t *testing.T) {
	require.Equal(t, UnscoredUnknown, RouterErrorNodeUnrecognizedError.Unscored())
	require.Equal(t, UnscoredRefusal, RouterErrorNodeUnauthorized.Unscored())
	require.Equal(t, UnscoredRefusal, RouterErrorNodeAccessDenied.Unscored())
	require.Equal(t, UnscoredCannotServe, RouterErrorNodeRefusedRequest.Unscored())
	require.Equal(t, UnscoredCannotServe, RouterErrorNodeParseError.Unscored())
	for _, scored := range []*RouterError{nil, RouterErrorUnknown, RouterErrorNodeMethodNotSupported, RouterErrorNodeRateLimited, RouterErrorNodeMalformedReply} {
		require.Equal(t, ScoredAsBefore, scored.Unscored(), "%v", scored)
	}
	require.Equal(t, ScoredAsBefore, NodeErrorClassification{}.Unscored, "an unmatched error says nothing")
	require.Equal(t, UnscoredRefusal, nodeErrorClassificationOf(RouterErrorNodeAccessDenied).Unscored)

	for _, tc := range []struct {
		reason UnscoredReply
		status int
		clears bool
	}{
		{UnscoredUnknown, 200, false}, // an unread error under a 2xx: unknown
		{UnscoredUnknown, 301, false}, // a redirect: unknown
		{UnscoredUnknown, 101, false},
		{UnscoredUnknown, 400, true}, // a bare 4xx no row names: C3
		{UnscoredUnknown, 409, true},
		{UnscoredRefusal, 401, false}, // C6
		{UnscoredRefusal, 402, false},
		{UnscoredRefusal, 403, false},
		{UnscoredRefusal, 200, false}, // a body row's refusal
		{UnscoredRefusal, 451, true},  // REST's 407, 426 and 451 are C3
		{UnscoredCannotServe, 200, true},
		{UnscoredCannotServe, 413, true},
		{ScoredAsBefore, 400, false},
	} {
		require.Equal(t, tc.clears, tc.reason.ClearsPause(tc.status), "reason %d, status %d", tc.reason, tc.status)
	}
}
