package utils

import (
	"bytes"
	"strings"
	"sync"
	"unicode/utf8"

	zerolog "github.com/rs/zerolog"
)

// LogEvent writes a declared event, a line a reader parses by its fields rather than its text, at
// INFO on every enabled sink whatever the configured log level: a level filter would make a contract
// optional. It redacts nothing, so fields must carry only redacted text.
//
// The fields are marshalled once, whatever the number of sinks: with more than one, each sink frames
// the same encoded fields (eventFields), so every sink writes the bytes it wrote when it marshalled
// them itself.
func LogEvent(message string, fields zerolog.LogObjectMarshaler) {
	logEvent(message, fields, nil)
}

// LogEventLine is LogEvent, and returns the event as a line of its own: the fields at INFO, the time
// and the message, with no newline, as a JSON sink writes it. The sinks and the line share one
// marshal of the fields.
func LogEventLine(message string, fields zerolog.LogObjectMarshaler) []byte {
	var line bytes.Buffer
	logEvent(message, fields, &line)
	return bytes.TrimSuffix(line.Bytes(), []byte("\n"))
}

func logEvent(message string, fields zerolog.LogObjectMarshaler, line *bytes.Buffer) {
	std := stdLogger.Load().Level(zerolog.TraceLevel)
	rolling := rollingLogLogger.Level(zerolog.TraceLevel)
	rollingOn := rollingLogLogger.GetLevel() != zerolog.Disabled
	dbgLogger := debugBufferLogger.Load()
	dbgOn := dbgLogger.GetLevel() != zerolog.Disabled
	if !rollingOn && !dbgOn && line == nil {
		std.Info().EmbedObject(fields).Msg(message)
		return
	}
	encoded := encodeEventFields(fields)
	defer encoded.release()
	encoded.embedIn(std.Info()).Msg(message)
	if rollingOn {
		encoded.embedIn(rolling.Info()).Msg(message)
	}
	if dbgOn {
		encoded.embedIn(dbgLogger.Info()).Msg(message)
	}
	if line != nil {
		lineLogger := zerolog.New(line).With().Timestamp().Logger()
		encoded.embedIn(lineLogger.Info()).Msg(message)
	}
}

// EventCallerText is text a caller sent, as a declared event writes it: valid UTF-8, each run of
// invalid bytes replaced with U+FFFD, and cut to limit bytes at a rune boundary.
func EventCallerText(text string, limit int) string {
	text = strings.ToValidUTF8(text, string(utf8.RuneError))
	if len(text) <= limit {
		return text
	}
	cut := limit
	for !utf8.RuneStart(text[cut]) {
		cut--
	}
	return text[:cut]
}

// eventFields is an event's fields encoded once, for each sink's event to embed (embedIn). It is
// the writer of the logger that encodes them, and holds what that logger wrote: {"k":v,...}\n.
type eventFields struct {
	encoded []byte
	fields  zerolog.LogObjectMarshaler
}

var eventFieldsPool = sync.Pool{New: func() any { return new(eventFields) }}

func encodeEventFields(fields zerolog.LogObjectMarshaler) *eventFields {
	encoded, ok := eventFieldsPool.Get().(*eventFields)
	if !ok {
		encoded = new(eventFields)
	}
	encoded.fields = fields
	encoder := zerolog.New(encoded)
	// Log has no level, so the object holds the fields alone.
	encoder.Log().EmbedObject(fields).Send()
	return encoded
}

func (f *eventFields) Write(p []byte) (int, error) {
	f.encoded = append(f.encoded[:0], p...)
	return len(p), nil
}

func (f *eventFields) WriteLevel(_ zerolog.Level, p []byte) (int, error) {
	return f.Write(p)
}

func (f *eventFields) release() {
	f.encoded = f.encoded[:0]
	f.fields = nil
	eventFieldsPool.Put(f)
}

// embedIn adds the encoded fields to e as EmbedObject adds them. RawJSON writes a key and then raw
// bytes, so the first field's key goes in as the key and everything after its colon as the bytes. A
// first key the encoder escaped would be escaped again, so for one the fields are marshalled again.
func (f *eventFields) embedIn(e *zerolog.Event) *zerolog.Event {
	object := bytes.TrimSuffix(f.encoded, []byte("\n"))
	if len(object) < 2 || object[0] != '{' || object[len(object)-1] != '}' {
		return e.EmbedObject(f.fields)
	}
	body := object[1 : len(object)-1]
	if len(body) == 0 {
		return e
	}
	keyEnd := bytes.IndexByte(body[1:], '"') + 1
	if body[0] != '"' || keyEnd < 1 || bytes.IndexByte(body[1:keyEnd], '\\') >= 0 || keyEnd+1 >= len(body) || body[keyEnd+1] != ':' {
		return e.EmbedObject(f.fields)
	}
	return e.RawJSON(string(body[1:keyEnd]), body[keyEnd+2:])
}
