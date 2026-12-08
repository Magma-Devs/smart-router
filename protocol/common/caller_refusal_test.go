package common

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// HoldsCallerRefusal finds a refusal of the caller's request wherever it sits in an error's chain,
// a joined error's branches included, and nothing else (MAG-5250: the success rate counts it as the
// caller's error).
func TestHoldsCallerRefusal(t *testing.T) {
	refusal := NewCallerRefusal("invalid cross-validation max-participants: must be a positive integer")
	require.True(t, HoldsCallerRefusal(refusal))
	require.True(t, HoldsCallerRefusal(fmt.Errorf("parsing the request: %w", refusal)), "wrapped")
	require.True(t, HoldsCallerRefusal(errors.Join(errors.New("other"), refusal)), "a joined branch")
	require.True(t, HoldsCallerRefusal(WithRouterSentence("Invalid headers.", refusal)), "under a sentence of the router's")

	require.False(t, HoldsCallerRefusal(nil))
	require.False(t, HoldsCallerRefusal(errors.New("connection refused")))
	require.False(t, HoldsCallerRefusal(NewRouterSentence("No pairings available.")), "a sentence that refuses nothing of the caller's")
}
