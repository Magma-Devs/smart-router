package common

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// A refusal's own words around a sentinel are its sentence for the caller, and everything else about
// the error is the wrapped one's: its text, and errors.Is and errors.As through it.
func TestWithRouterSentence_TheOutermostSentenceIsTheCallers(t *testing.T) {
	sentinel := NewRouterSentence("the sentinel's sentence")
	inner := fmt.Errorf("the refusal's words ErrMsg: %w {field:value}", sentinel)

	err := WithRouterSentence("the refusal's words", inner)

	require.Equal(t, inner.Error(), err.Error(), "the text, and so the log line, is the wrapped error's")
	require.ErrorIs(t, err, sentinel)
	var sentence RouterSentence
	require.ErrorAs(t, err, &sentence)
	require.Equal(t, "the refusal's words", sentence.RouterSentence())

	// Wrapped again by text that is not the router's sentence, the refusal's still comes first.
	var outer RouterSentence
	require.ErrorAs(t, fmt.Errorf("failed relay ErrMsg: %w", err), &outer)
	require.Equal(t, "the refusal's words", outer.RouterSentence())

	// Without it, the sentinel's is the one found.
	var bare RouterSentence
	require.ErrorAs(t, inner, &bare)
	require.Equal(t, "the sentinel's sentence", bare.RouterSentence())

	require.NoError(t, WithRouterSentence("the refusal's words", nil))
	require.False(t, errors.Is(err, NewRouterSentence("the sentinel's sentence")), "each sentence is its own sentinel")
}
