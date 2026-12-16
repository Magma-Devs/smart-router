package utils

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	zerolog "github.com/rs/zerolog"
	zerologlog "github.com/rs/zerolog/log"
	"gopkg.in/natefinch/lumberjack.v2"
)

// wrappedRouterError wraps a cause error and preserves error chain traversal
// for callers using errors.Is() or pkg-errors Cause().
type wrappedRouterError struct {
	msg   string
	cause error
}

func (e *wrappedRouterError) Error() string { return e.msg }
func (e *wrappedRouterError) Cause() error  { return e.cause }
func (e *wrappedRouterError) Unwrap() error { return e.cause }

const (
	LOG_TRACE = iota
	LOG_DEBUG
	LOG_INFO
	LOG_WARN
	LOG_ERROR
	LOG_FATAL
	LOG_PANIC
	LOG_PRODUCTION
	NoColor = true
)

const (
	KEY_REQUEST_ID     = "request_id"
	KEY_TASK_ID        = "task_id"
	KEY_TRANSACTION_ID = "tx_id"
)

var (
	JsonFormat = false
	// if set to production, this will replace some errors to warning that can be caused by misuse instead of bugs
	ExtendedLogLevel = "development"
	rollingLogLogger = zerolog.New(os.Stderr).Level(zerolog.Disabled) // this is the singleton rolling logger.
)

var (
	// stdLogger is the stderr sink every Format* call writes to, and globalLogLevel (a
	// zerolog.Level) gates those calls before any formatting. Atomic, because
	// SetGlobalLoggingLevel and SetStdLogger replace them while other goroutines log.
	stdLogger      atomic.Pointer[zerolog.Logger]
	globalLogLevel atomic.Int32
)

// beforeFatalLine runs before FormatLog writes a FATAL line. The line's write ends the process and
// closes the writer it went to, so anything that must be written on the way out is written here.
var beforeFatalLine atomic.Pointer[func()]

// SetBeforeFatalLine sets what runs before a FATAL line ends the process, and returns what puts the
// previous one back. nil runs nothing.
func SetBeforeFatalLine(before func()) (restore func()) {
	var next *func()
	if before != nil {
		next = &before
	}
	previous := beforeFatalLine.Swap(next)
	return func() { beforeFatalLine.Store(previous) }
}

func currentLogLevel() zerolog.Level {
	return zerolog.Level(globalLogLevel.Load())
}

// newStdLogger builds the stderr sink at level, in the format JsonFormat selects.
func newStdLogger(level zerolog.Level, timeFormat string) *zerolog.Logger {
	var logger zerolog.Logger
	if JsonFormat {
		logger = zerologlog.Output(os.Stderr).Level(level)
	} else {
		logger = zerologlog.Output(zerolog.ConsoleWriter{Out: os.Stderr, NoColor: NoColor, TimeFormat: timeFormat}).Level(level)
	}
	return &logger
}

// SetStdLogger replaces the stderr sink and returns a function that puts the previous one back.
// Tests use it to capture what Format* writes.
func SetStdLogger(logger zerolog.Logger) (restore func()) {
	prev := stdLogger.Swap(&logger)
	return func() { stdLogger.Store(prev) }
}

// debugRingWriter is a mutex-guarded fixed-capacity circular buffer of raw log
// records. It implements io.Writer so a zerolog sink can write JSON records into
// it. Used only in debug mode (--debug-address) as a forensic in-memory log
// buffer fetched via /debug/logs.
type debugRingWriter struct {
	mu  sync.Mutex
	buf [][]byte
	cap int
}

func newDebugRingWriter(capacity int) *debugRingWriter {
	if capacity <= 0 {
		capacity = 1
	}
	return &debugRingWriter{
		buf: make([][]byte, 0, capacity),
		cap: capacity,
	}
}

// Write copies p (zerolog reuses its write buffer, so we MUST copy) and appends
// it to the ring, evicting the oldest record when at capacity.
func (d *debugRingWriter) Write(p []byte) (int, error) {
	cp := make([]byte, len(p))
	copy(cp, p)
	d.mu.Lock()
	if len(d.buf) >= d.cap {
		// evict the oldest record
		d.buf = d.buf[1:]
	}
	d.buf = append(d.buf, cp)
	d.mu.Unlock()
	return len(p), nil
}

// snapshot returns a copy of the current ring contents in oldest-to-newest order.
func (d *debugRingWriter) snapshot() [][]byte {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([][]byte, len(d.buf))
	copy(out, d.buf)
	return out
}

// clear empties the ring.
func (d *debugRingWriter) clear() {
	d.mu.Lock()
	d.buf = d.buf[:0]
	d.mu.Unlock()
}

var (
	// debugBufferLogger is the THIRD zerolog sink (alongside the std logger and
	// rollingLogLogger). Disabled by default; enabled only in debug mode.
	//
	// Held in an atomic.Pointer because EnableDebugLogBuffer swaps the logger
	// at startup while goroutines spawned by Start (epoch timer, monitoring)
	// may already be logging — a plain assignment would be a data race on the
	// read sites in FormatLog.
	debugBufferLogger atomic.Pointer[zerolog.Logger]
	debugRingMu       sync.Mutex
	debugRing         *debugRingWriter
)

func init() {
	disabled := zerolog.New(io.Discard).Level(zerolog.Disabled)
	debugBufferLogger.Store(&disabled)
}

// EnableDebugLogBuffer turns on the in-memory ring-buffer log sink with the
// given capacity (number of records). Debug-mode only — called from
// rpcsmartrouter.Start when --debug-address is set. It records, as
// machine-parseable JSON, every line at or above --log-level, the level FormatLog
// checks before it writes to any sink, and every LogEvent event: a line below
// --log-level reaches no sink, this one included.
func EnableDebugLogBuffer(maxLines int) {
	if maxLines <= 0 {
		maxLines = 5000
	}
	debugRingMu.Lock()
	debugRing = newDebugRingWriter(maxLines)
	ring := debugRing
	debugRingMu.Unlock()
	logger := zerolog.New(ring).Level(zerolog.TraceLevel).With().Timestamp().Logger()
	debugBufferLogger.Store(&logger)
}

// DisableDebugLogBuffer turns the ring-buffer sink back off and drops the ring.
// EnableDebugLogBuffer swaps a process-global sink, so a test that enables it must
// restore this state — otherwise every later log call in the binary keeps paying the
// copy-and-append, and the sink's "disabled by default" contract is broken for
// anything that inspects it afterwards.
func DisableDebugLogBuffer() {
	disabled := zerolog.New(io.Discard).Level(zerolog.Disabled)
	debugBufferLogger.Store(&disabled)
	debugRingMu.Lock()
	debugRing = nil
	debugRingMu.Unlock()
}

// ClearDebugLogBuffer drops every record currently in the ring. No-op when the
// buffer was never enabled.
func ClearDebugLogBuffer() {
	debugRingMu.Lock()
	ring := debugRing
	debugRingMu.Unlock()
	if ring != nil {
		ring.clear()
	}
}

// ReadDebugLogBuffer returns the buffered log records, filtered by requestID
// and/or time window, with the most recent `limit` records retained (tail).
//
//   - requestID != "": keep only records whose "request_id" field equals it. A
//     record that fails to JSON-parse is skipped when a requestID filter is
//     active, and kept when it is not.
//   - from/to (non-zero): keep records whose "time" field (Unix-nano integer,
//     since the package sets zerolog.TimeFieldFormat = TimeFormatUnixNano) falls
//     within [from, to].
//   - both given → ANDed.
//   - limit <= 0 defaults to 5000.
func ReadDebugLogBuffer(requestID string, from, to time.Time, limit int) [][]byte {
	if limit <= 0 {
		limit = 5000
	}
	debugRingMu.Lock()
	ring := debugRing
	debugRingMu.Unlock()
	if ring == nil {
		return [][]byte{}
	}
	records := ring.snapshot()

	filterRequest := requestID != ""
	filterFrom := !from.IsZero()
	filterTo := !to.IsZero()
	var fromNano, toNano int64
	if filterFrom {
		fromNano = from.UnixNano()
	}
	if filterTo {
		toNano = to.UnixNano()
	}

	out := make([][]byte, 0, len(records))
	for _, rec := range records {
		var fields map[string]json.RawMessage
		parsed := json.Unmarshal(rec, &fields) == nil

		if !parsed {
			// Unparseable lines: keep only when no requestID filter is active.
			if filterRequest {
				continue
			}
			out = append(out, rec)
			continue
		}

		if filterRequest {
			raw, ok := fields[KEY_REQUEST_ID]
			if !ok {
				continue
			}
			var rid string
			if err := json.Unmarshal(raw, &rid); err != nil || rid != requestID {
				continue
			}
		}

		if filterFrom || filterTo {
			raw, ok := fields["time"]
			if !ok {
				continue
			}
			var ts int64
			if err := json.Unmarshal(raw, &ts); err != nil {
				continue
			}
			if filterFrom && ts < fromNano {
				continue
			}
			if filterTo && ts > toNano {
				continue
			}
		}

		out = append(out, rec)
	}

	// Apply limit LAST: keep the most recent `limit` records (tail).
	if len(out) > limit {
		out = out[len(out)-limit:]
	}
	return out
}

type Attribute struct {
	Key   string
	Value interface{}
}

func LogAttr(key string, value interface{}) Attribute {
	return Attribute{Key: key, Value: value}
}

// JSONBool is an attribute value the Format* functions write as a JSON boolean (true or false)
// rather than as the string every other value becomes, for a declared event whose contract types the
// field a bool (access_refused's probe, MAG-6269). A plain bool value keeps being written as a
// string: the lines that pass one already are read that way.
type JSONBool bool

func init() {
	zerolog.TimeFieldFormat = zerolog.TimeFormatUnixNano
	globalLogLevel.Store(int32(zerolog.DebugLevel))
	logger := newStdLogger(zerolog.DebugLevel, time.StampNano)
	zerologlog.Logger = *logger
	stdLogger.Store(logger)
}

// logLevels are the level names the --log-level flags accept.
var logLevels = map[string]zerolog.Level{
	"trace": zerolog.TraceLevel,
	"debug": zerolog.DebugLevel,
	"info":  zerolog.InfoLevel,
	"warn":  zerolog.WarnLevel,
	"error": zerolog.ErrorLevel,
	"fatal": zerolog.FatalLevel,
}

// getLogLevel reads a level name; an unknown one is info.
func getLogLevel(logLevel string) zerolog.Level {
	if level, ok := logLevels[logLevel]; ok {
		return level
	}
	return zerolog.InfoLevel
}

// SetGlobalLoggingLevel sets the level of the stderr sink and rebuilds it in the format JsonFormat
// selects. zerolog's own global level is left alone: it would also cap the rolling log, which keeps
// its own level.
func SetGlobalLoggingLevel(logLevel string) {
	level := getLogLevel(logLevel)
	globalLogLevel.Store(int32(level))
	stdLogger.Store(newStdLogger(level, time.Stamp))
	FormatInfo("setting log level", Attribute{Key: "loglevel", Value: logLevel})
}

// IsDebugEnabled reports whether debug-level logging is currently active.
// Use this to guard expensive pre-call computations that are only needed when
// a debug log will actually be emitted.
func IsDebugEnabled() bool {
	return currentLogLevel() <= zerolog.DebugLevel
}

// IsInfoEnabled reports whether info-level logging is currently active: the same test FormatInfo
// makes before it writes. Use it as IsDebugEnabled, for the arguments of an info line.
func IsInfoEnabled() bool {
	return currentLogLevel() <= zerolog.InfoLevel
}

func RollingLoggerSetup(rollingLogLevel string, filePath string, maxSize string, maxBackups string, maxAge string, stdFormat string) func() {
	maxSizeNumber, err := strconv.Atoi(maxSize)
	if err != nil {
		FormatFatal("strconv.Atoi(maxSize)", err, LogAttr("maxSize", maxSize))
	}
	maxBackupsNumber, err := strconv.Atoi(maxBackups)
	if err != nil {
		FormatFatal("strconv.Atoi(maxSize)", err, LogAttr("maxBackups", maxBackups))
	}
	maxAgeNumber, err := strconv.Atoi(maxAge)
	if err != nil {
		FormatFatal("strconv.Atoi(maxSize)", err, LogAttr("maxAge", maxAge))
	}

	rollingLogOutput := &lumberjack.Logger{
		Filename:   filePath,
		MaxSize:    maxSizeNumber,
		MaxBackups: maxBackupsNumber,
		MaxAge:     maxAgeNumber,
		Compress:   true,
	}
	if rollingLogLevel == "off" {
		return func() {} // default is disabled.
	}
	logLevel, ok := logLevels[rollingLogLevel]
	if !ok {
		FormatFatal("unsupported case for rollingLoggerSetup", nil, LogAttr("rollingLogLevel", rollingLogLevel))
	}
	// set the rolling log level.
	if stdFormat == "json" {
		rollingLogLogger = zerolog.New(rollingLogOutput).Level(logLevel).With().Timestamp().Logger()
	} else {
		rollingLogLogger = zerolog.New(zerolog.ConsoleWriter{Out: rollingLogOutput, NoColor: NoColor, TimeFormat: time.Stamp}).Level(logLevel).With().Timestamp().Logger()
	}
	rollingLogLogger.Debug().Msg("Starting Rolling Logger")
	return func() { rollingLogOutput.Close() }
}

func StrValueForLog(val interface{}, key string, idx int, attributes []Attribute) string {
	st_val := ""
	switch value := val.(type) {
	case context.Context:
		// we don't want to print the whole context so change it
		switch key {
		case "GUID":
			guid, found := GetUniqueIdentifier(value)
			if found {
				st_val = strconv.FormatUint(guid, 10)
				attributes[idx] = Attribute{Key: key, Value: guid}
			} else {
				attributes[idx] = Attribute{Key: key, Value: "no-guid"}
			}
		case KEY_REQUEST_ID:
			reqId, found := GetRequestId(value)
			if found {
				st_val = reqId
				attributes[idx] = Attribute{Key: key, Value: reqId}
			} else {
				attributes[idx] = Attribute{Key: key, Value: ""}
			}
		case KEY_TASK_ID:
			taskId, found := GetTaskId(value)
			if found {
				st_val = taskId
				attributes[idx] = Attribute{Key: key, Value: taskId}
			} else {
				attributes[idx] = Attribute{Key: key, Value: ""}
			}
		case KEY_TRANSACTION_ID:
			txId, found := GetTxId(value)
			if found {
				st_val = txId
				attributes[idx] = Attribute{Key: key, Value: txId}
			} else {
				attributes[idx] = Attribute{Key: key, Value: ""}
			}
		default:
			attributes[idx] = Attribute{Key: key, Value: "context-masked"}
		}
	default:
		st_val = StrValue(val)
	}
	return st_val
}

func StrValue(val interface{}) string {
	st_val := ""
	switch value := val.(type) {
	case context.Context:
		// we don't want to print the whole context so change it
	case bool:
		if value {
			st_val = "true"
		} else {
			st_val = "false"
		}
	case fmt.Stringer:
		// Use a defer/recover to catch panics from String() method
		// This is particularly important for protobuf messages which can panic
		// if they have nil internal fields
		func() {
			defer func() {
				if r := recover(); r != nil {
					FormatWarning("protobuf String() panic detected",
						fmt.Errorf("panic: %v", r),
						LogAttr("type", fmt.Sprintf("%T", value)))
					st_val = fmt.Sprintf("<panic in String(): %v>", r)
				}
			}()
			st_val = value.String()
		}()
	case string:
		st_val = value
	case int:
		st_val = strconv.Itoa(value)
	case int64:
		st_val = strconv.FormatInt(value, 10)
	case uint64:
		st_val = strconv.FormatUint(value, 10)
	case error:
		st_val = value.Error()
	case []error:
		for _, err := range value {
			if err == nil {
				continue
			}
			st_val += err.Error() + ";"
		}
	case []string:
		st_val = strings.Join(value, ",")
	// needs to come after stringer so byte inheriting objects will use their string method if implemented (like AccAddress)
	case []byte:
		st_val = string(value)
	case nil:
		st_val = ""
	default:
		st_val = fmt.Sprintf("%+v", value)
	}
	return st_val
}

func FormatLog(description string, err error, attributes []Attribute, severity uint) error {
	return formatLog(description, err, attributes, severity, nil)
}

// DeclaredEvent names a narrative line that is also a declared event: readers select it by its
// `event` field and read its fields by the event's `schema`, while its message and fields stay
// what text readers match.
type DeclaredEvent struct {
	Name   string
	Schema int
}

// FormatEvent writes a declared narrative line: FormatLog's line at severity, with `event` and
// `schema` before its fields, on every enabled sink whatever the configured log level. Its message
// and attributes are redacted as FormatLog redacts them. For LOG_INFO and LOG_WARN only.
func FormatEvent(severity uint, declared DeclaredEvent, description string, err error, attributes ...Attribute) error {
	return formatLog(description, err, attributes, severity, &declared)
}

func formatLog(description string, err error, attributes []Attribute, severity uint, declared *DeclaredEvent) error {
	// OPTIMIZATION: Early return if log level is not enabled
	// This prevents expensive string formatting and attribute processing
	// when logs would be filtered anyway
	// depending on the build flag, this log function will log either a warning or an error.
	// the purpose of this function is to fail E2E tests and not allow unexpected behavior to reach main.
	// while in production some errors may occur as consumers / providers might set up their processes in the wrong way.
	// in test environment we don't expect to have these errors and if they occur we would like to fail the test.
	if severity == LOG_PRODUCTION {
		if ExtendedLogLevel == "production" {
			severity = LOG_WARN
		} else {
			severity = LOG_ERROR
		}
	}

	// Check if this log level is enabled before doing expensive work
	var logLevelEnabled bool
	level := currentLogLevel()
	switch severity {
	case LOG_TRACE:
		logLevelEnabled = level <= zerolog.TraceLevel
	case LOG_DEBUG:
		logLevelEnabled = level <= zerolog.DebugLevel
	case LOG_INFO:
		logLevelEnabled = level <= zerolog.InfoLevel
	case LOG_WARN:
		logLevelEnabled = level <= zerolog.WarnLevel
	case LOG_ERROR, LOG_FATAL, LOG_PANIC:
		logLevelEnabled = true // Always process errors, fatal, and panic
	default:
		logLevelEnabled = true
	}

	// Early return if log level not enabled - skip all expensive formatting. A declared event is
	// written at every level.
	if declared != nil {
		logLevelEnabled = true
	}
	if !logLevelEnabled {
		if err != nil {
			return err // Return original error without formatting
		}
		// Still return an error based on description to maintain the contract
		// that Format* functions always return an error when called. errors.New is
		// what fmt.Errorf("%s", description) returns, without formatting it.
		return errors.New(description)
	}
	// One event per sink: stderr, then the rolling log and the debug buffer when they are on.
	// stderr comes first because a PANIC or FATAL event ends the process on Msg; the debug
	// buffer records those two as errors.
	var events [3]*zerolog.Event
	std, rolling := stdLogger.Load(), &rollingLogLogger
	if declared != nil {
		// Copies with the level filter off, as LogEvent writes.
		unfilteredStd, unfilteredRolling := std.Level(zerolog.TraceLevel), rollingLogLogger.Level(zerolog.TraceLevel)
		std, rolling = &unfilteredStd, &unfilteredRolling
	}
	events[0] = eventAt(std, severity)
	if rollingLogLogger.GetLevel() != zerolog.Disabled {
		events[1] = eventAt(rolling, severity)
	}
	if dbgLogger := debugBufferLogger.Load(); dbgLogger.GetLevel() != zerolog.Disabled {
		debugSeverity := severity
		if severity == LOG_PANIC || severity == LOG_FATAL {
			debugSeverity = LOG_ERROR
		}
		events[2] = eventAt(dbgLogger, debugSeverity)
	}
	if declared != nil {
		for i := range events {
			events[i] = events[i].Str("event", declared.Name).Int("schema", declared.Schema)
		}
	}
	// Everything below is written to a log sink or embedded in the returned
	// error's message, and upstream node-urls carry api keys in their path and
	// query. Redact once here rather than at every call site.
	description = RedactSecrets(description)
	output := description
	attrStrings := []string{}
	if err != nil {
		// The log sinks get the redacted message; the returned error keeps err
		// itself as its cause, so errors.Is/As are unaffected.
		logErr := RedactSecretsErr(err)
		for i := range events {
			events[i] = events[i].Err(logErr)
		}
		output = fmt.Sprintf("%s ErrMsg: %s", output, logErr.Error())
	}
	if len(attributes) > 0 {
		for idx, attr := range attributes {
			key := attr.Key
			val := attr.Value
			if flag, ok := val.(JSONBool); ok {
				for i := range events {
					events[i] = events[i].Bool(key, bool(flag))
				}
				attrStrings = append(attrStrings, fmt.Sprintf("%s:%t", key, bool(flag)))
				continue
			}
			st_val := RedactSecrets(StrValueForLog(val, key, idx, attributes))
			for i := range events {
				events[i] = events[i].Str(key, st_val)
			}
			attrStrings = append(attrStrings, fmt.Sprintf("%s:%s", attr.Key, st_val))
		}
		attributesStr := "{" + strings.Join(attrStrings, ",") + "}"
		output = fmt.Sprintf("%s %+v", output, attributesStr)
	}
	if severity == LOG_FATAL {
		if before := beforeFatalLine.Load(); before != nil {
			(*before)()
		}
	}
	for _, event := range events {
		event.Msg(description)
	}
	// Return a wrappedRouterError that supports both Unwrap() (stdlib) and
	// Cause() (pkg-errors causer interface), preserving error chain
	// traversal for callers using errors.Is().
	if err != nil {
		return &wrappedRouterError{msg: output, cause: err}
	}
	return fmt.Errorf("%s", output)
}

// eventAt starts an event on logger at a LOG_* severity; nil for any other.
func eventAt(logger *zerolog.Logger, severity uint) *zerolog.Event {
	switch severity {
	case LOG_PANIC:
		return logger.Panic()
	case LOG_FATAL:
		return logger.Fatal()
	case LOG_ERROR:
		return logger.Error()
	case LOG_WARN:
		return logger.Warn()
	case LOG_INFO:
		return logger.Info()
	case LOG_DEBUG:
		return logger.Debug()
	case LOG_TRACE:
		return logger.Trace()
	}
	return nil
}

func FormatFatal(description string, err error, attributes ...Attribute) {
	attributes = append(attributes, Attribute{Key: "StackTrace", Value: debug.Stack()})
	FormatLog(description, err, attributes, LOG_FATAL)
}

// see documentation in FormatLog function
func FormatProduction(description string, err error, attributes ...Attribute) error {
	return FormatLog(description, err, attributes, LOG_PRODUCTION)
}

func FormatError(description string, err error, attributes ...Attribute) error {
	return FormatLog(description, err, attributes, LOG_ERROR)
}

// FormatErrorSilent returns the error FormatError returns, word for word, and writes no
// line: for a failure a declared event already records, which a second line would count twice.
func FormatErrorSilent(description string, err error, attributes ...Attribute) error {
	output := RedactSecrets(description)
	if err != nil {
		output = fmt.Sprintf("%s ErrMsg: %s", output, RedactSecretsErr(err).Error())
	}
	if len(attributes) > 0 {
		attrStrings := make([]string, 0, len(attributes))
		for idx, attr := range attributes {
			attrStrings = append(attrStrings, fmt.Sprintf("%s:%s", attr.Key, RedactSecrets(StrValueForLog(attr.Value, attr.Key, idx, attributes))))
		}
		output = fmt.Sprintf("%s %+v", output, "{"+strings.Join(attrStrings, ",")+"}")
	}
	if err != nil {
		return &wrappedRouterError{msg: output, cause: err}
	}
	return fmt.Errorf("%s", output)
}

func FormatWarning(description string, err error, attributes ...Attribute) error {
	return FormatLog(description, err, attributes, LOG_WARN)
}

func FormatInfo(description string, attributes ...Attribute) error {
	return FormatLog(description, nil, attributes, LOG_INFO)
}

func FormatDebug(description string, attributes ...Attribute) error {
	return FormatLog(description, nil, attributes, LOG_DEBUG)
}

// FormatDebugErr logs at debug severity while keeping err as the returned error's
// cause, so errors.Is/As still see it through the wrap. Passing err as an Attribute to
// FormatDebug instead severs the chain: the attribute form returns a plain
// fmt.Errorf with no Unwrap, and typed errors (rate limits above all) become unreadable.
func FormatDebugErr(description string, err error, attributes ...Attribute) error {
	return FormatLog(description, err, attributes, LOG_DEBUG)
}

func FormatTrace(description string, attributes ...Attribute) error {
	return FormatLog(description, nil, attributes, LOG_TRACE)
}

// FormatLongString shortens a msg longer than maxCharacters bytes to its first two thirds and its
// last third of maxCharacters, joined by "...truncated...", with CutMiddle's rune-boundary cuts. A
// maxCharacters of 0 keeps msg whole.
func FormatLongString(msg string, maxCharacters int) string {
	if maxCharacters != 0 && len(msg) > maxCharacters {
		postfixLen := maxCharacters / 3
		return CutMiddle(msg, maxCharacters-postfixLen, postfixLen, "...truncated...")
	}
	return msg
}

// CutMiddle returns msg's first head bytes and its last tail bytes joined by marker, for a log line.
// Each cut lands on a rune boundary, so a valid UTF-8 msg stays valid UTF-8: a rune the cut would
// split is left out, and each kept part may be up to three bytes short. A msg the cut would not
// shorten (head+tail at least len(msg)), or a negative head or tail, comes back whole: the cut
// would index past msg and panic in the middle of a log call.
func CutMiddle(msg string, head, tail int, marker string) string {
	if head < 0 || tail < 0 || head+tail >= len(msg) {
		return msg
	}
	return msg[:runeStartAtOrBefore(msg, head)] + marker + msg[runeStartAtOrAfter(msg, len(msg)-tail):]
}

// runeStartAtOrBefore returns the last index at or before at where a rune of s starts, so s[:i]
// ends on a whole rune. It looks back no further than one rune's length: bytes that are not UTF-8
// leave at where it is.
func runeStartAtOrBefore(s string, at int) int {
	for i := at; i >= 0 && i > at-utf8.UTFMax; i-- {
		if utf8.RuneStart(s[i]) {
			return i
		}
	}
	return at
}

// runeStartAtOrAfter returns the first index at or after at where a rune of s starts, or len(s), so
// s[i:] begins on a whole rune. It looks ahead no further than one rune's length: bytes that are not
// UTF-8 leave at where it is.
func runeStartAtOrAfter(s string, at int) int {
	for i := at; i < at+utf8.UTFMax; i++ {
		if i == len(s) || utf8.RuneStart(s[i]) {
			return i
		}
	}
	return at
}

func ToHexString(hash string) string {
	return hex.EncodeToString([]byte(hash))
}
