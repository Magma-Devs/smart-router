package utils

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A head cut that leaves part of the redaction out ends with its marker, also when the head's search
// read the text to its end: a text no longer than the cut's reach, with no split point past the
// window. Only a text whose whole redaction fits the cut comes back without the marker.
func TestCutHeadRedacted_ACutHeadEndsWithItsMarker(t *testing.T) {
	withConfiguredSecrets(t)
	for _, tc := range []struct {
		name, msg string
		max       int
	}{
		{"one run with a dot", "a.b" + strings.Repeat("x", 77), 54},
		{"a script-like body", "window.app.config=" + strings.Repeat("Q", 1500), 1024},
		{"a token with dots", "eyJhbGciOiJIUzI1NiJ9." + strings.Repeat("e", 1300) + ".sig", 1024},
	} {
		whole := RedactSecrets(tc.msg)
		require.Greater(t, len(whole), tc.max, "%s: the redaction is longer than the cut", tc.name)
		got := CutHeadRedacted(tc.msg, tc.max, "...")
		require.True(t, strings.HasSuffix(got, "..."), "%s: %d bytes came back with no marker", tc.name, len(got))
		head := strings.TrimSuffix(got, "...")
		require.True(t, strings.HasPrefix(whole, head), "%s: the head starts the redaction", tc.name)
		require.LessOrEqual(t, len(head), tc.max, tc.name)
	}
	// A text whose whole redaction fits the cut comes back whole, with no marker.
	short := "https://node.example.com/v2/" + strings.Repeat("k", 1100)
	require.Equal(t, RedactSecrets(short), CutHeadRedacted(short, 1024, "..."))
}
