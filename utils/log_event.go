package utils

import (
	"strings"
	"unicode/utf8"

	zerolog "github.com/rs/zerolog"
)

// LogEvent writes a declared event, a line a reader parses by its fields rather than its text, at
// INFO on every enabled sink whatever the configured log level: a level filter would make a contract
// optional. It redacts nothing, so fields must carry only redacted text.
func LogEvent(message string, fields zerolog.LogObjectMarshaler) {
	std := stdLogger.Load().Level(zerolog.TraceLevel)
	std.Info().EmbedObject(fields).Msg(message)
	if rollingLogLogger.GetLevel() != zerolog.Disabled {
		rolling := rollingLogLogger.Level(zerolog.TraceLevel)
		rolling.Info().EmbedObject(fields).Msg(message)
	}
	if dbgLogger := debugBufferLogger.Load(); dbgLogger.GetLevel() != zerolog.Disabled {
		dbgLogger.Info().EmbedObject(fields).Msg(message)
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
