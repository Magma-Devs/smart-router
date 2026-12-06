package utils

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"testing"

	zerolog "github.com/rs/zerolog"
)

// The cost of a log call on the request path, by what the call site pays.
//
//	go test ./utils/ -run '^$' -bench 'FormatDropped|LogEventSinks|RedactSecretsText' -benchmem -count 5 -p 1
var (
	benchMethod   = "eth_getBlockByNumber"
	benchAttempt  = 123456
	benchBlock    = uint64(98765432)
	benchGUID     = WithUniqueIdentifier(context.Background(), 777)
	benchProvider = benchStringer{"prov-1", "jsonrpc"}
	benchErr      = errors.New("upstream answered 503: service unavailable")
	benchErrSink  error
	benchTextSink string
)

type benchStringer struct{ name, iface string }

func (s benchStringer) String() string { return s.name + "/" + s.iface }

// benchAtLevel sets the level gate and a JSON stderr sink to io.Discard at the same level.
func benchAtLevel(b *testing.B, level zerolog.Level) {
	b.Helper()
	prevLevel := globalLogLevel.Load()
	globalLogLevel.Store(int32(level))
	restore := SetStdLogger(zerolog.New(io.Discard).Level(level))
	b.Cleanup(func() { restore(); globalLogLevel.Store(prevLevel) })
}

// BenchmarkFormatDropped is a Format* call the level drops, five attributes written inline as a
// call site writes them.
func BenchmarkFormatDropped(b *testing.B) {
	b.Run("Debug/attrs=5", func(b *testing.B) {
		benchAtLevel(b, zerolog.WarnLevel)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			benchErrSink = FormatDebug("relay attempt done", LogAttr("method", benchMethod), LogAttr("attempt", benchAttempt), LogAttr("block", benchBlock), LogAttr("GUID", benchGUID), LogAttr("provider", benchProvider))
		}
	})
	b.Run("Warning/err=set/attrs=5", func(b *testing.B) {
		benchAtLevel(b, zerolog.ErrorLevel)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			benchErrSink = FormatWarning("relay attempt done", benchErr, LogAttr("method", benchMethod), LogAttr("attempt", benchAttempt), LogAttr("block", benchBlock), LogAttr("GUID", benchGUID), LogAttr("provider", benchProvider))
		}
	})
	b.Run("Debug/guarded/attrs=5", func(b *testing.B) {
		benchAtLevel(b, zerolog.WarnLevel)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if IsDebugEnabled() {
				benchErrSink = FormatDebug("relay attempt done", LogAttr("method", benchMethod), LogAttr("attempt", benchAttempt), LogAttr("block", benchBlock), LogAttr("GUID", benchGUID), LogAttr("provider", benchProvider))
			}
		}
	})
}

type benchEvent struct{}

func (benchEvent) MarshalZerologObject(e *zerolog.Event) {
	e.Str("event", "relay_end").Int("schema", 1).Str("guid", strconv.FormatUint(benchBlock, 10)).Str("method", benchMethod).
		Str("chain", "ETH1").Str("api_interface", "jsonrpc").Str("served_by", "prov-1").Int("status", 200).
		Int64("duration_ms", 42).Bool("cached", false)
}

// BenchmarkLogEventSinks is one event written to stderr alone, with the rolling log, and with the
// rolling log and the /debug/logs buffer.
func BenchmarkLogEventSinks(b *testing.B) {
	for _, sinks := range []int{1, 2, 3} {
		b.Run(fmt.Sprintf("sinks=%d", sinks), func(b *testing.B) {
			benchAtLevel(b, zerolog.WarnLevel)
			prevRolling := rollingLogLogger
			if sinks >= 2 {
				rollingLogLogger = zerolog.New(io.Discard).Level(zerolog.InfoLevel).With().Timestamp().Logger()
			}
			if sinks >= 3 {
				EnableDebugLogBuffer(5000)
			}
			b.Cleanup(func() { rollingLogLogger = prevRolling; DisableDebugLogBuffer() })
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				LogEvent("relay_end", benchEvent{})
			}
		})
	}
}

// BenchmarkRedactSecretsText is RedactSecrets over the values a log line carries.
func BenchmarkRedactSecretsText(b *testing.B) {
	for _, tc := range []struct{ name, text string }{
		{"noDelimiter", "upstream answered 503: service unavailable"},
		{"providerSlashInterface", "prov-1/jsonrpc"},
		{"restPathNoDot", "/cosmos/bank/v1beta1/balances/cosmos1abcdef"},
		{"restPathWithDot", "/cosmos/bank/v1beta1/balances/cosmos1abcdef?pagination.limit=10"},
		{"errorWithURL", `Post "https://node.example/v2/abcdef0123456789?key=secret": dial tcp: i/o timeout`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				benchTextSink = RedactSecrets(tc.text)
			}
		})
	}
}
