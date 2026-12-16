package utils

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	zerolog "github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

type testEvent struct{}

func (testEvent) MarshalZerologObject(e *zerolog.Event) {
	e.Str("event", "test_end").Int("schema", 1).Bool("flag", true)
}

// jsonLines parses every non-empty line of out as one JSON object.
func jsonLines(t *testing.T, out string) []map[string]any {
	t.Helper()
	var lines []map[string]any
	for _, raw := range strings.Split(strings.TrimSpace(out), "\n") {
		if raw == "" {
			continue
		}
		var line map[string]any
		require.NoError(t, json.Unmarshal([]byte(raw), &line), raw)
		lines = append(lines, line)
	}
	return lines
}

// A router runs at warn unless a tenant overrides it, and readers rely on the event at either
// level, so the configured level filters the narrative lines and never the event.
func TestLogEvent_WrittenWhateverTheLevel(t *testing.T) {
	for _, level := range []zerolog.Level{zerolog.DebugLevel, zerolog.InfoLevel, zerolog.WarnLevel, zerolog.ErrorLevel} {
		t.Run(level.String(), func(t *testing.T) {
			out := captureLog(t, level, func() {
				FormatInfo("narrative line")
				LogEvent("test_end", testEvent{})
			})

			var events, narrative int
			for _, line := range jsonLines(t, out) {
				switch line["message"] {
				case "narrative line":
					narrative++
				case "test_end":
					events++
					require.Equal(t, "info", line["level"])
					require.Equal(t, "test_end", line["event"])
					require.Equal(t, float64(1), line["schema"], "typed fields stay typed")
					require.Equal(t, true, line["flag"])
				}
			}
			require.Equal(t, 1, events, "the event is written once at every level")
			if level <= zerolog.InfoLevel {
				require.Equal(t, 1, narrative)
			} else {
				require.Zero(t, narrative, "the level still filters ordinary lines")
			}
		})
	}
}

func TestLogEvent_ReachesEveryEnabledSink(t *testing.T) {
	prevRolling := rollingLogLogger
	t.Cleanup(func() { rollingLogLogger = prevRolling })
	var rolling bytes.Buffer
	rollingLogLogger = zerolog.New(&rolling).Level(zerolog.ErrorLevel)

	EnableDebugLogBuffer(100)
	t.Cleanup(DisableDebugLogBuffer)

	captureLog(t, zerolog.ErrorLevel, func() { LogEvent("test_end", testEvent{}) })

	require.Len(t, jsonLines(t, rolling.String()), 1, "the rolling file's own level does not filter the event either")
	var buffered int
	for _, record := range ReadDebugLogBuffer("", time.Time{}, time.Time{}, 0) {
		if strings.Contains(string(record), `"event":"test_end"`) {
			buffered++
		}
	}
	require.Equal(t, 1, buffered)
}

// A JSONBool attribute is written as a JSON boolean, on a declared event and on a plain line; a plain
// bool keeps being written as a string (MAG-6269: access_refused's probe is a bool).
func TestFormatEvent_JSONBoolIsABoolean(t *testing.T) {
	declared := DeclaredEvent{Name: "test_bool", Schema: 1}
	out := captureLog(t, zerolog.InfoLevel, func() {
		FormatEvent(LOG_INFO, declared, "typed", nil, LogAttr("probe", JSONBool(true)), LogAttr("client", JSONBool(false)), LogAttr("plain", true))
		FormatInfo("plain line", LogAttr("probe", JSONBool(false)))
	})
	lines := jsonLines(t, out)
	require.Len(t, lines, 2)
	require.Equal(t, true, lines[0]["probe"])
	require.Equal(t, false, lines[0]["client"])
	require.Equal(t, "true", lines[0]["plain"], "a plain bool stays a string")
	require.Equal(t, false, lines[1]["probe"])

	err := FormatEvent(LOG_INFO, declared, "typed", nil, LogAttr("probe", JSONBool(true)))
	require.Contains(t, err.Error(), "probe:true", "the returned text names it as the other attributes")
}

// A declared narrative line keeps its level, message and string fields, adds event and schema, and is
// written at every configured level; the level still filters the plain lines around it.
func TestFormatEvent_WrittenWhateverTheLevel(t *testing.T) {
	declared := DeclaredEvent{Name: "test_lifecycle", Schema: 1}
	for _, level := range []zerolog.Level{zerolog.DebugLevel, zerolog.InfoLevel, zerolog.WarnLevel, zerolog.ErrorLevel} {
		t.Run(level.String(), func(t *testing.T) {
			out := captureLog(t, level, func() {
				FormatInfo("narrative line")
				FormatEvent(LOG_INFO, declared, "provider changed", nil, LogAttr("address", "node-a"), LogAttr("url", testSecretURL), LogAttr("count", 3))
				FormatEvent(LOG_WARN, declared, "provider failed", errors.New("dial "+testSecretURL+": refused"))
			})

			var info, warn, narrative int
			for _, line := range jsonLines(t, out) {
				switch line["message"] {
				case "narrative line":
					narrative++
				case "provider changed":
					info++
					require.Equal(t, "info", line["level"])
					require.Equal(t, "test_lifecycle", line["event"])
					require.Equal(t, float64(1), line["schema"])
					require.Equal(t, "node-a", line["address"])
					require.Equal(t, "3", line["count"], "fields stay strings, as FormatLog writes them")
				case "provider failed":
					warn++
					require.Equal(t, "warn", line["level"])
					require.Equal(t, "test_lifecycle", line["event"])
				}
			}
			require.Equal(t, 1, info, "the INFO event is written once at every level")
			require.Equal(t, 1, warn, "the WARN event is written once at every level")
			require.NotContains(t, out, testSecretKey, "the event is redacted as FormatLog redacts")
			if level <= zerolog.InfoLevel {
				require.Equal(t, 1, narrative)
			} else {
				require.Zero(t, narrative, "the level still filters ordinary lines")
			}
		})
	}
}
