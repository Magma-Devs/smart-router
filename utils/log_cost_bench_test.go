package utils

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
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

// BenchmarkRedactSecretsEscapedQuotedValue is RedactSecrets and ReplaceURLs over texts that hold a
// query value in escaped quotes, `=\"…\"`, as a transport error writes one: a log line, a 1 MB JSON
// body with one such value among its strings, and 1 MB of transport errors, one in eight of them
// with such a value, or every one.
//
//	go test ./utils/ -run '^$' -bench 'RedactSecretsEscapedQuotedValue' -benchmem -count 5 -p 1
func BenchmarkRedactSecretsEscapedQuotedValue(b *testing.B) {
	const (
		escaped = `Get "https://node.example.com:26657/abci_query?path=\"/store/acc/key\"&data=\"0x0a2d\"&apikey=Xg5uCr6Md1Yn3Sp8": EOF`
		plain   = `Post "https://node.example.com/v2/Zp7wNa4Ks8Dj1Fh6?chain=cosmoshub": EOF`
		mb      = 1 << 20
	)
	logLine := "relay failed: " + escaped + "; provider=node-1 chain=COSMOSHUB api=tendermintrpc attempt=2 latency=1.203s" +
		" url=https://node.example.com:26657/abci_query fallback=https://backup.example.com/v2/Wf4tDs7Ne2Zo4Rq9" +
		` request={"jsonrpc":"2.0","id":7,"method":"abci_query","params":{"path":"/store/acc/key","data":"0x0a2d","height":"0","prove":false}}`
	var body strings.Builder
	body.WriteString(`{"jsonrpc":"2.0","id":1,"result":{"txs":[`)
	for i := 0; body.Len() < mb; i++ {
		if i == 2000 {
			body.WriteString(`{"query":"https://node.example.com/tx_search?query=\"tx.height=5\"&apikey=Xg5uCr6Md1Yn3Sp8"},`)
		}
		fmt.Fprintf(&body, `{"height":"%d","hash":"0x%064x","events":[{"type":"transfer","attributes":[{"key":"recipient","value":"cosmos1qypqxpq9qcrsszg2pvxq6rs0zqg3yyc5lzv7xu"},{"key":"amount","value":"100uatom"}]}]},`, 1234567+i, i)
	}
	body.WriteString(`{}]}}`)
	errors := func(every int) string {
		var text strings.Builder
		for i := 0; text.Len() < mb; i++ {
			line := plain
			if i%every == 0 {
				line = escaped
			}
			text.WriteString(strings.Replace(line, "node.", "node-"+strconv.Itoa(i)+".", 1) + "\n")
		}
		return text.String()
	}
	for _, tc := range []struct{ name, text string }{
		{"logLine", logLine},
		{"json1MB", body.String()},
		{"transportErrors1MB/oneInEight", errors(8)},
		{"transportErrors1MB/every", errors(1)},
	} {
		b.Run(tc.name+"/RedactSecrets", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				benchTextSink = RedactSecrets(tc.text)
			}
		})
		b.Run(tc.name+"/ReplaceURLs", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				benchTextSink = ReplaceURLs(tc.text, "[address]")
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
