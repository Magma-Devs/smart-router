package utils

import (
	"errors"
	"fmt"
	"io"
	"reflect"
	"testing"

	zerolog "github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// atLevel sets the level gate to level, with a stderr sink that discards, until the test ends.
func atLevel(t *testing.T, level zerolog.Level) {
	t.Helper()
	prevLevel := currentLogLevel()
	restore := SetStdLogger(zerolog.New(io.Discard).Level(level))
	t.Cleanup(func() {
		restore()
		globalLogLevel.Store(int32(prevLevel))
	})
	globalLogLevel.Store(int32(level))
}

// A Format* call the level drops returns its description as the error's text, the same error a
// caller got from fmt.Errorf("%s", description): its text and its type, whatever the description
// holds. A call with an error returns that error itself.
func TestFormatDropped_ReturnsTheDescription(t *testing.T) {
	atLevel(t, zerolog.ErrorLevel)
	// A production build writes FormatProduction at warn, so error drops it too.
	prevExtended := ExtendedLogLevel
	ExtendedLogLevel = "production"
	t.Cleanup(func() { ExtendedLogLevel = prevExtended })
	for _, description := range []string{"", "plain", "100% of %d %s %!v", "a {k:v} line", "ünïcødé ✓", "https://node.example/v2/key", "invalid \xff\xfe utf-8", "nul \x00 byte"} {
		for name, err := range map[string]error{
			"FormatTrace":                  FormatTrace(description, LogAttr("k", 1)),
			"FormatDebug":                  FormatDebug(description, LogAttr("k", 1)),
			"FormatDebugErr":               FormatDebugErr(description, nil, LogAttr("k", 1)),
			"FormatInfo":                   FormatInfo(description, LogAttr("k", 1)),
			"FormatWarning":                FormatWarning(description, nil, LogAttr("k", 1)),
			"FormatWarning, no attributes": FormatWarning(description, nil),
			"FormatProduction":             FormatProduction(description, nil, LogAttr("k", 1), LogAttr("url", "https://node.example/v2/key")),
		} {
			want := fmt.Errorf("%s", description)
			require.Equal(t, want.Error(), err.Error(), "%s(%q)", name, description)
			require.Equal(t, reflect.TypeOf(want), reflect.TypeOf(err), "%s(%q)", name, description)
		}
	}

	cause := errors.New("upstream answered 503")
	require.Same(t, cause, FormatWarning("dropped", cause, LogAttr("k", 1)))
	require.Same(t, cause, FormatDebugErr("dropped", cause, LogAttr("k", 1)))
	require.Same(t, cause, FormatProduction("dropped", cause, LogAttr("k", 1)))
}

// A dropped call allocates its returned error and nothing else: no formatting of a line nobody reads.
func TestFormatDropped_AllocatesOnlyTheError(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector changes what allocates")
	}
	atLevel(t, zerolog.WarnLevel)
	var sink error
	allocs := testing.AllocsPerRun(1000, func() { sink = FormatDebug("relay attempt done") })
	require.NotNil(t, sink)
	require.Equal(t, float64(1), allocs)
}
