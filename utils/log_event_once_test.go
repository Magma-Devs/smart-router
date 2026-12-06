package utils

import (
	"bytes"
	"strings"
	"testing"
	"time"

	zerolog "github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// richEvent has the field kinds an event writes: strings that need escaping, numbers, a bool, a
// null-able pointer, an array of objects, a nested object.
type richEvent struct{}

func (richEvent) MarshalZerologObject(e *zerolog.Event) {
	e.Str("event", "rich_end").Int("schema", 1).Str("quoted", `say "hi" \ back`).Str("unicode", "ünï €\u0001").
		Int64("big", -1<<62).Uint64("ubig", 1<<63).Float64("ratio", 0.25).Bool("ok", true).Interface("nothing", nil).
		Dict("nested", zerolog.Dict().Str("k", "v").Int("n", 2)).
		Array("attempts", zerolog.Arr().Dict(zerolog.Dict().Str("upstream", "prov-1 (a1b2)").Str("outcome", "ok")))
}

type emptyEvent struct{}

func (emptyEvent) MarshalZerologObject(*zerolog.Event) {}

// escapedKeyEvent's first key is one the encoder escapes.
type escapedKeyEvent struct{}

func (escapedKeyEvent) MarshalZerologObject(e *zerolog.Event) {
	e.Str(`a"key`, "v").Str("event", "escaped_end")
}

// countingEvent counts how many times it is marshalled.
type countingEvent struct{ marshals *int }

func (c countingEvent) MarshalZerologObject(e *zerolog.Event) {
	*c.marshals++
	testEvent{}.MarshalZerologObject(e)
}

// withEverySink runs fn with stderr in format (json or text), the rolling log in the same format, and
// the /debug/logs buffer on, all at warn, at a fixed time, and returns what each sink was given.
func withEverySink(t *testing.T, format string, fn func()) (std, rolling string, ring []string) {
	t.Helper()
	prevTimestamp := zerolog.TimestampFunc
	zerolog.TimestampFunc = func() time.Time { return time.Unix(1796339390, 436709000) }
	var stdOut, rollingOut bytes.Buffer
	prevRolling := rollingLogLogger
	t.Cleanup(func() { zerolog.TimestampFunc = prevTimestamp; rollingLogLogger = prevRolling })
	if format == "json" {
		captureStd(t, zerolog.New(&stdOut).With().Timestamp().Logger().Level(zerolog.WarnLevel))
		rollingLogLogger = zerolog.New(&rollingOut).Level(zerolog.WarnLevel).With().Timestamp().Logger()
	} else {
		captureStd(t, zerolog.New(zerolog.ConsoleWriter{Out: &stdOut, NoColor: true, TimeFormat: time.StampNano}).With().Timestamp().Logger().Level(zerolog.WarnLevel))
		rollingLogLogger = zerolog.New(zerolog.ConsoleWriter{Out: &rollingOut, NoColor: true, TimeFormat: time.Stamp}).Level(zerolog.WarnLevel).With().Timestamp().Logger()
	}
	EnableDebugLogBuffer(100)
	t.Cleanup(DisableDebugLogBuffer)
	fn()
	for _, record := range ReadDebugLogBuffer("", time.Time{}, time.Time{}, 0) {
		ring = append(ring, string(record))
	}
	return stdOut.String(), rollingOut.String(), ring
}

func captureStd(t *testing.T, logger zerolog.Logger) {
	t.Helper()
	prevLevel := currentLogLevel()
	restore := SetStdLogger(logger)
	globalLogLevel.Store(int32(zerolog.WarnLevel))
	t.Cleanup(func() { restore(); globalLogLevel.Store(int32(prevLevel)) })
}

// marshalledBySink is what each sink wrote when it marshalled the event itself: every sink's own
// logger given EmbedObject(fields).
func marshalledBySink(t *testing.T, format, message string, fields zerolog.LogObjectMarshaler) (std, rolling string, ring []string) {
	t.Helper()
	return withEverySink(t, format, func() {
		std := stdLogger.Load().Level(zerolog.TraceLevel)
		std.Info().EmbedObject(fields).Msg(message)
		rolling := rollingLogLogger.Level(zerolog.TraceLevel)
		rolling.Info().EmbedObject(fields).Msg(message)
		debugBufferLogger.Load().Info().EmbedObject(fields).Msg(message)
	})
}

// LogEvent marshals an event once and every sink writes the bytes it wrote when it marshalled the
// event itself: a JSON sink and a console sink, stderr, the rolling log and the /debug/logs buffer,
// for every kind of field, no field, and a first key the encoder escapes.
func TestLogEvent_EverySinkWritesTheBytesItsOwnMarshalWrote(t *testing.T) {
	for _, format := range []string{"json", "text"} {
		for name, fields := range map[string]zerolog.LogObjectMarshaler{
			"test":        testEvent{},
			"rich":        richEvent{},
			"empty":       emptyEvent{},
			"escaped key": escapedKeyEvent{},
		} {
			t.Run(format+"/"+name, func(t *testing.T) {
				wantStd, wantRolling, wantRing := marshalledBySink(t, format, "an_event", fields)
				gotStd, gotRolling, gotRing := withEverySink(t, format, func() { LogEvent("an_event", fields) })
				require.NotEmpty(t, wantStd)
				require.Equal(t, wantStd, gotStd, "stderr")
				require.Equal(t, wantRolling, gotRolling, "the rolling log")
				require.Equal(t, wantRing, gotRing, "the /debug/logs buffer")

				var gotLine []byte
				withEverySink(t, format, func() { gotLine = LogEventLine("an_event", fields) })
				var wantLine bytes.Buffer
				lineLogger := zerolog.New(&wantLine).With().Timestamp().Logger()
				withEverySink(t, format, func() { lineLogger.Info().EmbedObject(fields).Msg("an_event") })
				require.Equal(t, strings.TrimSuffix(wantLine.String(), "\n"), string(gotLine), "the line LogEventLine returns")
			})
		}
	}
}

// With three sinks and the returned line, the event is marshalled once; with stderr alone, once.
func TestLogEvent_MarshalsTheEventOnce(t *testing.T) {
	var marshals int
	withEverySink(t, "json", func() { LogEventLine("test_end", countingEvent{&marshals}) })
	require.Equal(t, 1, marshals, "stderr, the rolling log, the /debug/logs buffer and the line")

	marshals = 0
	captureStd(t, zerolog.New(&bytes.Buffer{}))
	LogEvent("test_end", countingEvent{&marshals})
	require.Equal(t, 1, marshals, "stderr alone")
}
