package utils

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	zerolog "github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// payloadEvent carries its own id and a payload whose length follows the id, so a buffer reused
// between events would show as a line holding another event's bytes.
type payloadEvent struct{ id int }

func (p payloadEvent) MarshalZerologObject(e *zerolog.Event) {
	e.Str("event", "payload_end").Int("id", p.id).Str("payload", payloadOf(p.id))
}

func payloadOf(id int) string {
	return strings.Repeat(strconv.Itoa(id%10), 1+id%97) + "-" + strconv.Itoa(id)
}

// Events written at once from many goroutines, on stderr, the rolling log and the /debug/logs
// buffer, each reach every sink and the returned line with their own fields, and a returned line
// keeps its bytes after later events, larger ones included, reuse the encoder.
func TestLogEvent_ConcurrentEventsKeepTheirOwnBytes(t *testing.T) {
	const events = 400
	var stdOut, rollingOut bytes.Buffer
	prevRolling := rollingLogLogger
	t.Cleanup(func() { rollingLogLogger = prevRolling })
	captureStd(t, zerolog.New(zerolog.SyncWriter(&stdOut)).With().Timestamp().Logger().Level(zerolog.WarnLevel))
	rollingLogLogger = zerolog.New(zerolog.SyncWriter(&rollingOut)).Level(zerolog.WarnLevel).With().Timestamp().Logger()
	EnableDebugLogBuffer(2 * events)
	t.Cleanup(DisableDebugLogBuffer)

	lines := make([][]byte, events)
	snapshots := make([]string, events)
	var wg sync.WaitGroup
	for id := range events {
		wg.Add(1)
		go func() {
			defer wg.Done()
			lines[id] = LogEventLine("payload_end", payloadEvent{id})
			snapshots[id] = string(lines[id])
		}()
	}
	wg.Wait()
	// Later, larger events through the same pool.
	for id := events; id < events+50; id++ {
		LogEventLine("payload_end", payloadEvent{id * 1000})
	}

	check := func(t *testing.T, sink string, records []string) {
		t.Helper()
		seen := map[int]bool{}
		for _, record := range records {
			var fields struct {
				ID      int    `json:"id"`
				Payload string `json:"payload"`
			}
			require.NoError(t, json.Unmarshal([]byte(record), &fields), "%s: %s", sink, record)
			require.Equal(t, payloadOf(fields.ID), fields.Payload, "%s: %s", sink, record)
			seen[fields.ID] = true
		}
		for id := range events {
			require.True(t, seen[id], "%s holds event %d", sink, id)
		}
	}
	for id, line := range lines {
		require.Equal(t, snapshots[id], string(line), "a returned line keeps its bytes")
	}
	asStrings := func(lines [][]byte) []string {
		out := make([]string, 0, len(lines))
		for _, line := range lines {
			out = append(out, string(line))
		}
		return out
	}
	check(t, "the returned lines", asStrings(lines))
	check(t, "stderr", strings.Split(strings.TrimSpace(stdOut.String()), "\n"))
	check(t, "the rolling log", strings.Split(strings.TrimSpace(rollingOut.String()), "\n"))
	check(t, "the /debug/logs buffer", asStrings(ReadDebugLogBuffer("", time.Time{}, time.Time{}, 0)))
}
